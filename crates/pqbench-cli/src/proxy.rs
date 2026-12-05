//! `pqbench proxy`: a local HTTP caching and pacing reverse proxy for catalog
//! endpoints (Unity Catalog, Iceberg REST, and OAuth token minting).
//!
//! The core `pqbench` library stays a plain HTTP client with no rate limiter or
//! cross-process cache. When many `pqbench` processes share one catalog (a
//! shell pipeline, `pqbench-driver` workers, or parallel tests), point
//! `PQB_ENDPOINT` at `pqbench proxy`:
//!
//! - **Pacing**: upstream misses pass through one strict-interval pacer
//!   (`--rps`, default 15/s under Unity, unpaced under Iceberg); `429` holds
//!   the pacer for its `Retry-After`.
//! - **Caching**: `200` responses for OAuth tokens (`/oidc/v1/token`), vended
//!   credentials (`/temporary-table-credentials`, Iceberg `/credentials` and
//!   `vended-credentials`), and read-only catalog `GET`s are cached in memory
//!   keyed by method, path, headers, and body. A credential route also caches
//!   an ambient `400`/`403`/`404`/`501` — a catalog that does not vend — for a
//!   cached `GET`'s TTL; `401` and `5xx` are never cached. Concurrent misses
//!   for the same key coalesce onto one upstream call.
//! - **Explicit lifecycle**: prints the bound proxy endpoint URL as one line
//!   on stdout when ready, runs single-threaded until `SIGINT`/`SIGTERM`, and
//!   writes no files or sockets to disk.

use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{BufRead, Read, Write};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Args;
use pqbench::http::{Method, Request};
use pqbench::{Dialect, Workspace};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::LocalSet;
use url::Url;

use crate::CliError;

const DEFAULT_UNITY_RPS: u32 = 15;
const DEFAULT_GET_TTL_SECS: u64 = 60;
const DEFAULT_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const DEFAULT_OAUTH_LIFETIME_SECS: u64 = 3600;
const DEFAULT_LEASE_LIFETIME_SECS: u64 = 3600;
const REFRESH_MARGIN_SECS: u64 = 300;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_CACHE_ENTRIES: usize = 4096;

#[derive(Args)]
pub(crate) struct ProxyArgs {
    /// Local address to listen on (port 0 chooses an ephemeral port).
    #[arg(long, default_value = "127.0.0.1:0", value_name = "ADDR")]
    pub(crate) bind: String,

    /// Upstream catalog requests per second; 0 is unpaced (default: 15 under
    /// unity, unpaced under iceberg)
    #[arg(long, value_name = "RPS")]
    pub(crate) rps: Option<u32>,

    /// Cache TTL in seconds for read-only catalog GET responses; 0 disables
    /// GET caching while keeping OAuth and credential caches active.
    #[arg(long, default_value_t = DEFAULT_GET_TTL_SECS, value_name = "SECS")]
    pub(crate) ttl: u64,

    /// Start in the background, print the URL, and exit once ready.
    #[arg(long)]
    pub(crate) daemon: bool,

    /// Write the proxy's process id to this file once bound.
    #[arg(long, value_name = "PATH")]
    pub(crate) pid_file: Option<PathBuf>,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    method: MethodKey,
    target: String,
    authorization: Option<String>,
    content_type: Option<String>,
    delegation: Option<String>,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum MethodKey {
    Get,
    Post,
    Head,
}

impl MethodKey {
    fn http_method(self) -> Method {
        match self {
            MethodKey::Get => Method::Get,
            MethodKey::Post => Method::Post,
            MethodKey::Head => Method::Head,
        }
    }
}

#[derive(Clone)]
struct CachedResponse {
    status: u16,
    headers: Vec<(String, String)>,
    bytes: Vec<u8>,
}

struct CacheEntry {
    response: CachedResponse,
    expiration_time: Instant,
}

struct RateState {
    interval: Option<Duration>,
    next: Instant,
}

impl RateState {
    fn new(rps: Option<u32>) -> Self {
        let interval = rps
            .filter(|rate| *rate > 0)
            .map(|rate| Duration::from_secs_f64(1.0 / f64::from(rate)));
        Self {
            interval,
            next: Instant::now(),
        }
    }

    fn reserve(&mut self) -> Option<Instant> {
        let interval = self.interval?;
        let now = Instant::now();
        let slot = now.max(self.next);
        self.next = slot + interval;
        (slot > now).then_some(slot)
    }

    fn hold(&mut self, retry_delay: Option<Duration>) {
        if self.interval.is_none() {
            return;
        }
        let hold = retry_delay.unwrap_or(DEFAULT_BACKOFF).min(MAX_BACKOFF);
        let until = Instant::now() + hold;
        if until > self.next {
            self.next = until;
        }
    }
}

struct CacheState {
    entries: HashMap<CacheKey, CacheEntry>,
    inflight: HashMap<CacheKey, Rc<Notify>>,
}

impl CacheState {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            inflight: HashMap::new(),
        }
    }

    fn lookup(&mut self, key: &CacheKey, now: Instant) -> Option<CachedResponse> {
        if let Some(entry) = self.entries.get(key) {
            if now < entry.expiration_time {
                return Some(entry.response.clone());
            }
            self.entries.remove(key);
        }
        None
    }

    fn store(&mut self, key: CacheKey, response: CachedResponse, ttl: Duration, now: Instant) {
        if ttl.is_zero() {
            return;
        }
        if self.entries.len() >= MAX_CACHE_ENTRIES {
            self.entries.retain(|_, entry| now < entry.expiration_time);
            if self.entries.len() >= MAX_CACHE_ENTRIES {
                if let Some(oldest) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.expiration_time)
                    .map(|(entry_key, _)| entry_key.clone())
                {
                    self.entries.remove(&oldest);
                }
            }
        }
        self.entries.insert(
            key,
            CacheEntry {
                response,
                expiration_time: now + ttl,
            },
        );
    }
}

struct InflightGuard {
    cache: Rc<RefCell<CacheState>>,
    key: CacheKey,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Some(notify) = self.cache.borrow_mut().inflight.remove(&self.key) {
            notify.notify_waiters();
        }
    }
}

struct ProxyState {
    workspace: Workspace,
    upstream_origin: String,
    get_ttl: Option<Duration>,
    rate: RefCell<RateState>,
    cache: Rc<RefCell<CacheState>>,
}

struct ParsedRequest {
    method: MethodKey,
    target: String,
    headers: Vec<(String, String)>,
    bytes: Vec<u8>,
    keep_alive: bool,
}

struct PidFileGuard {
    path: PathBuf,
    pid: u32,
}

impl PidFileGuard {
    fn create(path: &PathBuf) -> Result<Self, CliError> {
        let pid = std::process::id();
        std::fs::write(path, format!("{pid}\n"))
            .map_err(|error| format!("cannot write pid file {}: {error}", path.display()))?;
        Ok(Self {
            path: path.clone(),
            pid,
        })
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        if let Ok(text) = std::fs::read_to_string(&self.path) {
            if text.trim().parse::<u32>().ok() == Some(self.pid) {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}

/// Spawn `pqbench proxy` detached in the background, wait for it to bind and
/// print its URL, echo that URL on stdout, and exit.
pub(crate) fn spawn_daemon() -> Result<(), CliError> {
    let exe = std::env::current_exe()?;
    let child_args: Vec<OsString> = std::env::args_os()
        .skip(1)
        .filter(|arg| arg != "--daemon")
        .collect();
    let mut command = Command::new(exe);
    command
        .args(child_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    command.process_group(0);

    let mut child = command
        .spawn()
        .map_err(|error| format!("cannot start pqbench proxy daemon: {error}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or("pqbench proxy daemon has no standard output")?;
    let mut reader = std::io::BufReader::new(stdout);
    let mut line = String::new();
    let read = reader.read_line(&mut line)?;
    let url = line.trim();
    if read > 0 && !url.is_empty() {
        let mut out = std::io::stdout().lock();
        writeln!(out, "{url}")?;
        out.flush()?;
        return Ok(());
    }

    let mut stderr = String::new();
    if let Some(mut child_stderr) = child.stderr.take() {
        let _ = child_stderr.read_to_string(&mut stderr);
    }
    let _ = child.wait();
    let detail = stderr.trim();
    if detail.is_empty() {
        Err("pqbench proxy daemon exited before printing its endpoint".into())
    } else {
        Err(detail.into())
    }
}

pub(crate) async fn run(workspace: &Workspace, args: &ProxyArgs) -> Result<(), CliError> {
    let config = workspace.config();
    let (upstream_origin, base_path) = split_upstream(&config.endpoint)?;
    let rps = resolve_rps(args.rps, config.dialect);
    let listener = TcpListener::bind(&args.bind)
        .await
        .map_err(|error| format!("cannot bind {}: {error}", args.bind))?;
    let local_addr = listener.local_addr()?;
    let _pid_guard = match &args.pid_file {
        Some(path) => Some(PidFileGuard::create(path)?),
        None => None,
    };

    let advertised = format!("http://{local_addr}{base_path}");
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{advertised}")?;
    stdout.flush()?;
    drop(stdout);

    let state = Rc::new(ProxyState {
        workspace: workspace.clone(),
        upstream_origin,
        get_ttl: (args.ttl > 0).then(|| Duration::from_secs(args.ttl)),
        rate: RefCell::new(RateState::new(rps)),
        cache: Rc::new(RefCell::new(CacheState::new())),
    });

    let local = LocalSet::new();
    local.run_until(accept_loop(listener, state)).await
}

async fn accept_loop(listener: TcpListener, state: Rc<ProxyState>) -> Result<(), CliError> {
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let conn_state = Rc::clone(&state);
                tokio::task::spawn_local(async move {
                    serve_connection(stream, conn_state).await;
                });
            }
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn serve_connection(stream: TcpStream, state: Rc<ProxyState>) {
    let mut reader = BufReader::new(stream);
    loop {
        let request = match read_http_request(&mut reader).await {
            Ok(Some(request)) => request,
            Ok(None) => break,
            Err(status) => {
                let _ = write_http_response(
                    reader.get_mut(),
                    &CachedResponse {
                        status,
                        headers: Vec::new(),
                        bytes: Vec::new(),
                    },
                    false,
                )
                .await;
                break;
            }
        };
        let keep_alive = request.keep_alive;
        let response = handle_request(&state, request).await;
        if write_http_response(reader.get_mut(), &response, keep_alive)
            .await
            .is_err()
        {
            break;
        }
        if !keep_alive {
            break;
        }
    }
}

async fn handle_request(state: &Rc<ProxyState>, request: ParsedRequest) -> CachedResponse {
    let authorization = header_value(&request.headers, "authorization").map(str::to_string);
    let content_type = header_value(&request.headers, "content-type").map(str::to_string);
    let delegation =
        header_value(&request.headers, "x-iceberg-access-delegation").map(str::to_string);
    let key = CacheKey {
        method: request.method,
        target: request.target.clone(),
        authorization: authorization.clone(),
        content_type: content_type.clone(),
        delegation: delegation.clone(),
        bytes: request.bytes.clone(),
    };
    let cacheable = may_cache(
        request.method,
        &request.target,
        delegation.is_some(),
        state.get_ttl.is_some(),
    );

    if cacheable {
        if let Some(hit) = wait_or_hit(&state.cache, &key).await {
            return hit;
        }
    }

    let guard = if cacheable {
        let notify = Rc::new(Notify::new());
        state
            .cache
            .borrow_mut()
            .inflight
            .insert(key.clone(), notify);
        Some(InflightGuard {
            cache: Rc::clone(&state.cache),
            key: key.clone(),
        })
    } else {
        None
    };

    let upstream = build_upstream_request(&state.upstream_origin, &request);
    let delay = state.rate.borrow_mut().reserve();
    if let Some(slot) = delay {
        tokio::time::sleep_until(tokio::time::Instant::from_std(slot)).await;
    }

    let response = match pqbench::http::forward(&state.workspace, upstream).await {
        Ok(response) => {
            if response.status == 429 {
                state
                    .rate
                    .borrow_mut()
                    .hold(parse_retry_delay(&response.headers));
            }
            CachedResponse {
                status: response.status,
                headers: response.headers,
                bytes: response.bytes,
            }
        }
        Err(error) => CachedResponse {
            status: 502,
            headers: vec![("content-type".to_string(), "text/plain".to_string())],
            bytes: format!("proxy upstream error: {error}").into_bytes(),
        },
    };

    if cacheable {
        let ttl = response_ttl(
            request.method,
            &request.target,
            delegation.is_some(),
            response.status,
            &response.bytes,
            state.get_ttl,
        );
        if let Some(ttl) = ttl {
            state
                .cache
                .borrow_mut()
                .store(key, response.clone(), ttl, Instant::now());
        }
    }
    drop(guard);
    response
}

async fn wait_or_hit(cache: &RefCell<CacheState>, key: &CacheKey) -> Option<CachedResponse> {
    for _ in 0..2 {
        let waiter = {
            let mut state = cache.borrow_mut();
            if let Some(hit) = state.lookup(key, Instant::now()) {
                return Some(hit);
            }
            state.inflight.get(key).cloned()
        };
        waiter?.notified().await;
    }
    cache.borrow_mut().lookup(key, Instant::now())
}

fn build_upstream_request(origin: &str, request: &ParsedRequest) -> Request {
    let url = format!("{origin}{}", request.target);
    let mut out = match request.method.http_method() {
        Method::Get => Request::get(url, None),
        Method::Head => Request::head(url, None),
        Method::Post => Request::post(
            url,
            None,
            String::from_utf8_lossy(&request.bytes).into_owned(),
        ),
    };
    for (name, value) in &request.headers {
        if forward_request_header(name) {
            out = out.header(name.clone(), value.clone());
        }
    }
    out
}

fn forward_request_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "authorization"
            | "content-type"
            | "accept"
            | "x-iceberg-access-delegation"
            | "x-databricks-org-id"
    )
}

fn forward_response_header(name: &str) -> bool {
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "transfer-encoding"
            | "content-length"
            | "content-encoding"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "upgrade"
    )
}

async fn read_http_request(
    reader: &mut BufReader<TcpStream>,
) -> Result<Option<ParsedRequest>, u16> {
    let Some(request_line) = read_line(reader).await? else {
        return Ok(None);
    };
    let (method, target, version) = parse_request_line(&request_line)?;

    let (headers, content_length, chunked) = read_headers(reader).await?;
    let bytes = read_body(reader, content_length, chunked).await?;

    let connection = header_value(&headers, "connection").unwrap_or("");
    let keep_alive = keep_alive(version, connection);
    Ok(Some(ParsedRequest {
        method,
        target,
        headers,
        keep_alive,
        bytes,
    }))
}

/// One CRLF-terminated line, or `None` when the peer sent nothing more.
async fn read_line(reader: &mut BufReader<TcpStream>) -> Result<Option<String>, u16> {
    let mut line = String::new();
    let read = reader.read_line(&mut line).await.map_err(|_| 400u16)?;
    Ok((read > 0).then_some(line))
}

/// A request line's method, target, and HTTP version.
fn parse_request_line(line: &str) -> Result<(MethodKey, String, &str), u16> {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let mut parts = trimmed.split_whitespace();
    let method = match parts.next() {
        Some("GET") => MethodKey::Get,
        Some("POST") => MethodKey::Post,
        Some("HEAD") => MethodKey::Head,
        Some(_) => return Err(405),
        None => return Err(400),
    };
    let target = parts.next().ok_or(400u16)?;
    if !target.starts_with('/') {
        return Err(400);
    }
    let version = parts.next().ok_or(400u16)?;
    Ok((method, target.to_string(), version))
}

/// The request's body: the chunked framing when the peer sent it, otherwise
/// exactly the length its `Content-Length` declared.
async fn read_body(
    reader: &mut BufReader<TcpStream>,
    content_length: usize,
    chunked: bool,
) -> Result<Vec<u8>, u16> {
    if chunked {
        return read_chunked_body(reader).await;
    }
    if content_length == 0 {
        return Ok(Vec::new());
    }
    if content_length > MAX_BODY_BYTES {
        return Err(413);
    }
    let mut bytes = vec![0u8; content_length];
    reader.read_exact(&mut bytes).await.map_err(|_| 400u16)?;
    Ok(bytes)
}

/// Whether the connection stays open after one exchange: HTTP/1.0 keeps it
/// only when asked, HTTP/1.1 until the peer closes it.
fn keep_alive(version: &str, connection: &str) -> bool {
    if version == "HTTP/1.0" {
        connection.eq_ignore_ascii_case("keep-alive")
    } else {
        !connection.eq_ignore_ascii_case("close")
    }
}

async fn read_headers(
    reader: &mut BufReader<TcpStream>,
) -> Result<(Vec<(String, String)>, usize, bool), u16> {
    let mut headers = Vec::new();
    let mut total_bytes = 0usize;
    let mut content_length = 0usize;
    let mut chunked = false;
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).await.map_err(|_| 400u16)?;
        if read == 0 {
            return Err(400);
        }
        total_bytes += read;
        if total_bytes > MAX_HEADER_BYTES {
            return Err(431);
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        let Some((name, value)) = trimmed.split_once(':') else {
            return Err(400);
        };
        let name = name.trim().to_string();
        let value = value.trim().to_string();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.parse::<usize>().map_err(|_| 400u16)?;
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            && value.to_ascii_lowercase().contains("chunked")
        {
            chunked = true;
        }
        headers.push((name, value));
    }
    Ok((headers, content_length, chunked))
}

async fn read_chunked_body(reader: &mut BufReader<TcpStream>) -> Result<Vec<u8>, u16> {
    let mut body = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.map_err(|_| 400u16)? == 0 {
            return Err(400);
        }
        let hex = line.trim().split(';').next().unwrap_or("");
        let size = usize::from_str_radix(hex, 16).map_err(|_| 400u16)?;
        if size == 0 {
            let mut trailer = String::new();
            let _ = reader.read_line(&mut trailer).await;
            break;
        }
        if body.len().saturating_add(size) > MAX_BODY_BYTES {
            return Err(413);
        }
        let start = body.len();
        body.resize(start + size, 0);
        reader
            .read_exact(&mut body[start..])
            .await
            .map_err(|_| 400u16)?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await.map_err(|_| 400u16)?;
    }
    Ok(body)
}

async fn write_http_response(
    stream: &mut TcpStream,
    response: &CachedResponse,
    keep_alive: bool,
) -> std::io::Result<()> {
    let reason = status_reason(response.status);
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let mut head = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: {conn}\r\n",
        response.status,
        response.bytes.len()
    );
    for (name, value) in &response.headers {
        if forward_response_header(name) {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&response.bytes).await?;
    stream.flush().await
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        server_error => server_status_reason(server_error),
    }
}

/// The reason phrase for a status the proxy or the catalog failed with.
fn server_status_reason(status: u16) -> &'static str {
    match status {
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

fn header_value<'a>(headers: &'a [(String, String)], needle: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(needle))
        .map(|(_, value)| value.as_str())
}

fn resolve_rps(flag: Option<u32>, dialect: Dialect) -> Option<u32> {
    match flag {
        Some(0) => None,
        Some(rate) => Some(rate),
        None => (dialect == Dialect::Unity).then_some(DEFAULT_UNITY_RPS),
    }
}

fn split_upstream(endpoint: &str) -> Result<(String, String), CliError> {
    let parsed = Url::parse(endpoint)
        .map_err(|error| format!("invalid upstream endpoint {endpoint:?}: {error}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("upstream endpoint has no host: {endpoint:?}"))?;
    let origin = match parsed.port() {
        Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
        None => format!("{}://{host}", parsed.scheme()),
    };
    let path = parsed.path().trim_end_matches('/');
    let base_path = if path.is_empty() {
        String::new()
    } else {
        path.to_string()
    };
    Ok((origin, base_path))
}

fn target_path(target: &str) -> &str {
    target.split('?').next().unwrap_or(target)
}

fn may_cache(method: MethodKey, target: &str, delegation: bool, get_cache: bool) -> bool {
    let path = target_path(target);
    match method {
        MethodKey::Post => {
            path.ends_with("/oidc/v1/token") || path.ends_with("/temporary-table-credentials")
        }
        MethodKey::Get => get_cache || delegation || path.ends_with("/credentials"),
        MethodKey::Head => get_cache,
    }
}

/// Whether the route vends a table's storage credentials: Unity's
/// `temporary-table-credentials`, or Iceberg REST's `credentials` /
/// `vended-credentials` delegation.
fn vends_credentials(method: MethodKey, target: &str, delegation: bool) -> bool {
    let path = target_path(target);
    match method {
        MethodKey::Post => path.ends_with("/temporary-table-credentials"),
        MethodKey::Get => delegation || path.ends_with("/credentials"),
        MethodKey::Head => false,
    }
}

/// A status that says "this catalog does not vend for this table", not "your
/// bearer is wrong" (`401`) or "try again" (`5xx`).
fn ambient_status(status: u16) -> bool {
    matches!(status, 400 | 403 | 404 | 501)
}

/// How long an answer may be served from the cache; `None` means it must not
/// be cached.
///
/// A `200` is held for the lifetime its upstream reported. A credential-vending
/// route also holds the ambient "this catalog does not vend" statuses briefly,
/// so a catalog that serves no vending route is asked once per proxy rather
/// than once per file; `401` and a `5xx` are never held, because an auth
/// failure or a transient server error is not an ambient answer.
fn response_ttl(
    method: MethodKey,
    target: &str,
    delegation: bool,
    status: u16,
    body: &[u8],
    get_ttl: Option<Duration>,
) -> Option<Duration> {
    if vends_credentials(method, target, delegation) && ambient_status(status) {
        return Some(get_ttl.unwrap_or(Duration::from_secs(DEFAULT_GET_TTL_SECS)));
    }
    if status != 200 {
        return None;
    }
    let path = target_path(target);
    if method == MethodKey::Post && path.ends_with("/oidc/v1/token") {
        let lifetime = json_u64(body, "expires_in").unwrap_or(DEFAULT_OAUTH_LIFETIME_SECS);
        return Some(fresh_lifetime(Duration::from_secs(lifetime)));
    }
    if method == MethodKey::Post && path.ends_with("/temporary-table-credentials") {
        return Some(epoch_ms_ttl(
            json_u64(body, "expiration_time"),
            Duration::from_secs(DEFAULT_LEASE_LIFETIME_SECS),
        ));
    }
    if method == MethodKey::Get && (delegation || path.ends_with("/credentials")) {
        let fallback = get_ttl.unwrap_or(Duration::from_secs(DEFAULT_GET_TTL_SECS));
        return Some(epoch_ms_ttl(iceberg_expiry_ms(body), fallback));
    }
    get_ttl
}

fn fresh_lifetime(lifetime: Duration) -> Duration {
    let margin = Duration::from_secs(REFRESH_MARGIN_SECS);
    if lifetime >= margin * 2 {
        lifetime - margin
    } else {
        lifetime / 2
    }
}

fn epoch_ms_ttl(expires_at_ms: Option<u64>, fallback: Duration) -> Duration {
    let Some(expires_ms) = expires_at_ms else {
        return fresh_lifetime(fallback);
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        });
    let remaining_ms = expires_ms.saturating_sub(now_ms);
    fresh_lifetime(Duration::from_millis(remaining_ms))
}

fn json_u64(body: &[u8], field: &str) -> Option<u64> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    value.get(field)?.as_u64()
}

fn iceberg_expiry_ms(body: &[u8]) -> Option<u64> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let mut earliest: Option<u64> = None;
    let mut inspect_config = |config: &serde_json::Value| {
        let parsed = config
            .get("s3.session-token-expires-at-ms")
            .and_then(|entry| {
                entry
                    .as_u64()
                    .or_else(|| entry.as_str().and_then(|text| text.parse::<u64>().ok()))
            });
        if let Some(ms) = parsed {
            earliest = Some(earliest.map_or(ms, |current| current.min(ms)));
        }
    };
    if let Some(config) = value.get("config") {
        inspect_config(config);
    }
    if let Some(items) = value
        .get("storage-credentials")
        .and_then(serde_json::Value::as_array)
    {
        for item in items {
            if let Some(config) = item.get("config") {
                inspect_config(config);
            }
        }
    }
    earliest
}

/// The hold a `Retry-After` header names, in its delta-seconds form.
fn parse_retry_delay(headers: &[(String, String)]) -> Option<Duration> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_upstream_preserves_origin_and_base_path() {
        assert_eq!(
            split_upstream("https://example.test/api/2.1/unity-catalog").unwrap(),
            (
                "https://example.test".to_string(),
                "/api/2.1/unity-catalog".to_string()
            )
        );
        assert_eq!(
            split_upstream("http://127.0.0.1:8181/v1/").unwrap(),
            ("http://127.0.0.1:8181".to_string(), "/v1".to_string())
        );
        assert_eq!(
            split_upstream("https://example.test/").unwrap(),
            ("https://example.test".to_string(), String::new())
        );
    }

    #[test]
    fn retry_header_is_delta_seconds() {
        let headers = |name: &str, value: &str| vec![(name.to_string(), value.to_string())];
        assert_eq!(
            parse_retry_delay(&headers("Retry-After", " 12 ")),
            Some(Duration::from_secs(12))
        );
        assert_eq!(
            parse_retry_delay(&headers("retry-after", "0")),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_delay(&headers("Retry-After", "soon")), None);
    }

    #[test]
    fn rate_state_spaces_slots_and_caps_backoff() {
        let mut rate = RateState::new(Some(10));
        let first = rate.reserve();
        let second = rate.reserve().expect("second slot delayed");
        assert!(first.is_none());
        assert!(second >= Instant::now() + Duration::from_millis(80));

        rate.hold(Some(Duration::from_secs(600)));
        let remaining = rate.next.saturating_duration_since(Instant::now());
        assert!(remaining <= Duration::from_secs(60));
        assert!(remaining >= Duration::from_secs(59));
    }

    #[test]
    fn response_ttl_reads_oauth_and_credential_lifetimes() {
        assert_eq!(
            response_ttl(
                MethodKey::Post,
                "/oidc/v1/token",
                false,
                200,
                br#"{"access_token":"t","expires_in":3600}"#,
                Some(Duration::from_secs(60)),
            ),
            Some(Duration::from_secs(3300))
        );
        assert_eq!(
            response_ttl(
                MethodKey::Get,
                "/api/2.1/unity-catalog/tables/a.b.c",
                false,
                200,
                br#"{}"#,
                Some(Duration::from_secs(60)),
            ),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            response_ttl(
                MethodKey::Post,
                "/api/2.1/unity-catalog/other",
                false,
                200,
                br#"{}"#,
                Some(Duration::from_secs(60)),
            ),
            Some(Duration::from_secs(60))
        );
        assert!(!may_cache(
            MethodKey::Post,
            "/api/2.1/unity-catalog/other",
            false,
            true
        ));
    }

    /// A catalog that does not vend credentials answers the vending route with
    /// an ambient refusal, and the proxy holds it briefly so a walk does not
    /// re-hit upstream for every file. An auth failure and a transient server
    /// error are never held.
    #[test]
    fn a_vending_route_caches_an_ambient_refusal_briefly() {
        let ttl = Some(Duration::from_secs(60));
        let unity = "/api/2.1/unity-catalog/temporary-table-credentials";
        let iceberg = "/v1/namespaces/s/tables/t/credentials";
        for status in [400, 403, 404, 501] {
            assert_eq!(
                response_ttl(MethodKey::Post, unity, false, status, b"{}", ttl),
                ttl,
                "a {status} on the Unity vending route is ambient"
            );
            assert_eq!(
                response_ttl(MethodKey::Get, iceberg, false, status, b"{}", ttl),
                ttl,
                "a {status} on the Iceberg credentials route is ambient"
            );
        }
        for status in [401, 500, 502, 503] {
            assert_eq!(
                response_ttl(MethodKey::Post, unity, false, status, b"{}", ttl),
                None,
                "a {status} is not an ambient answer"
            );
        }
        assert_eq!(
            response_ttl(MethodKey::Post, unity, false, 404, b"{}", None,),
            Some(Duration::from_secs(DEFAULT_GET_TTL_SECS)),
            "a disabled GET cache still holds the ambient vending answer"
        );
        assert_eq!(
            response_ttl(
                MethodKey::Get,
                "/api/2.1/unity-catalog/tables/a.b.c",
                false,
                404,
                b"{}",
                ttl,
            ),
            None,
            "a catalog GET holds only its 200"
        );
    }
}
