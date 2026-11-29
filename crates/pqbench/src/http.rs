//! The endpoint request path the resource commands share: one request, one
//! parsed JSON document; and [`paginate`], the page walk those documents are
//! listed through.
//!
//! The transport is [`crate::third_party::reqwest`]; this module owns the
//! response policy (a 200 status and a JSON body), the bearer the workspace
//! resolves, and the pacing that keeps the catalog under its ceiling, so each
//! command's `impl` names neither the status nor the JSON error type.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use futures_util::stream::{self, Stream};
use futures_util::TryStreamExt;
use serde::de::DeserializeOwned;

use crate::third_party::reqwest::{Error as TransportError, Request, Response};
use crate::Workspace;

/// Errors from an endpoint request.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The request could not be sent.
    Transport(TransportError),
    /// The bearer could not be minted.
    Oauth(crate::oauth::Error),
    /// The endpoint answered with a non-200 status.
    Status {
        /// The HTTP status.
        status: u16,
        /// The response body, lossily decoded.
        body: String,
    },
    /// The response body was not the expected JSON document.
    Body(serde_json::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Transport(_) => write!(f, "the request could not be sent"),
            Error::Oauth(_) => write!(f, "the catalog's bearer could not be minted"),
            Error::Status { status, body } => {
                write!(f, "the endpoint returned HTTP {status}: {body}")
            }
            Error::Body(_) => write!(f, "the response was not the expected document"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Transport(error) => Some(error),
            Error::Oauth(error) => Some(error),
            Error::Body(error) => Some(error),
            Error::Status { .. } => None,
        }
    }
}

/// One GET returning a parsed JSON document: paced, under the workspace's
/// bearer, through the pooled transport.
///
/// # Errors
/// Fails when the bearer cannot be minted, the request cannot be sent, the
/// endpoint answers a status other than 200, or the body is not the expected
/// JSON document.
pub(crate) async fn get_json<T: DeserializeOwned>(
    workspace: &Workspace,
    url: &str,
) -> Result<T, Error> {
    let token = workspace.bearer().await.map_err(Error::Oauth)?;
    let response = get(workspace, url, token).await?;
    document(&response)
}

/// One GET's HTTP status, the reachability probe `pqbench setup --check`
/// reports. Paced and sent under the workspace's bearer, like every other
/// catalog request.
///
/// # Errors
/// Fails when the bearer cannot be minted or the request cannot be sent.
pub async fn probe(workspace: &Workspace, url: &str) -> Result<u16, Error> {
    let token = workspace.bearer().await.map_err(Error::Oauth)?;
    Ok(get(workspace, url, token).await?.status)
}

/// Send one GET after the workspace's pacing turn, and hold the pacer when the
/// answer was throttled.
pub(crate) async fn get(
    workspace: &Workspace,
    url: &str,
    token: Option<String>,
) -> Result<Response, Error> {
    workspace.pace().await;
    let response = workspace
        .http()
        .request(Request::get(url, token))
        .await
        .map_err(Error::Transport)?;
    throttled(workspace, &response).await;
    Ok(response)
}

/// Hold the workspace's pacing after the catalog answered HTTP `429`: its
/// `Retry-After`, or a default backoff when it named none.
pub(crate) async fn throttled(workspace: &Workspace, response: &Response) {
    if response.status == 429 {
        workspace
            .backoff(parse_retry_delay(&response.headers))
            .await;
    }
}

/// The parsed JSON document a 200 answer carries.
fn document<T: DeserializeOwned>(response: &Response) -> Result<T, Error> {
    if response.status != 200 {
        return Err(Error::Status {
            status: response.status,
            body: String::from_utf8_lossy(&response.bytes).into_owned(),
        });
    }
    serde_json::from_slice(&response.bytes).map_err(Error::Body)
}

/// The hold a `Retry-After` header names, in its delta-seconds form.
fn parse_retry_delay(headers: &[(String, String)]) -> Option<Duration> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

/// The rows one page of a paginated listing reports, and the token that names
/// the page after it.
pub(crate) struct Page<T, Token> {
    /// The page's rows.
    pub(crate) rows: Vec<T>,
    /// The token of the next page; `None` on the endpoint's last page.
    pub(crate) next_page_token: Option<Token>,
}

/// Walk a paginated listing one page at a time: fetch a page, yield its rows,
/// then fetch the next with the token that page named.
///
/// `first_page_token` is the token of the first page (`None` when the listing
/// takes none), and `fetch_page` is the request for one page. The walk ends
/// when a page carries no next token; a page that fails is one `Err` item, so
/// the rows of the pages before it have already been yielded.
pub(crate) fn paginate<T, Token, E, F, Fut>(
    first_page_token: Option<Token>,
    fetch_page: F,
) -> impl Stream<Item = Result<T, E>>
where
    F: FnMut(Option<Token>) -> Fut,
    Fut: Future<Output = Result<Page<T, Token>, E>>,
{
    stream::try_unfold(
        (Some(first_page_token), fetch_page),
        |(page_token, mut fetch_page)| async move {
            let Some(page_token) = page_token else {
                return Ok(None);
            };
            let page = fetch_page(page_token).await?;
            // The next state is the token the page named; a last page names
            // none, which ends the walk.
            let rows = page.rows.into_iter();
            let next = page.next_page_token.map(Some);
            Ok(Some((rows, (next, fetch_page))))
        },
    )
    .map_ok(|rows| stream::iter(rows.map(Ok)))
    .try_flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A throttled answer's `Retry-After` header is read case-insensitively,
    /// and its HTTP-date form is ignored rather than guessed at.
    #[test]
    fn a_retry_header_is_delta_seconds() {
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
        assert_eq!(
            parse_retry_delay(&headers("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT")),
            None
        );
    }
}
