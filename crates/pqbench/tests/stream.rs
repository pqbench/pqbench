//! Blackbox tests for [`pqbench::stream`].

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use futures_util::stream::{self, StreamExt};

use pqbench::stream::{
    try_flatten_future, BoxStream, LocalBoxStream, ParStreamExt, ParTryStreamExt,
};

#[tokio::test]
async fn par_map_preserves_order_and_bounds_concurrency() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let items: Vec<usize> = stream::iter(0..12)
        .par_map(3, |n| {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            async move {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                // Yield more times for earlier items so later ones finish first.
                for _ in 0..(12 - n) {
                    tokio::task::yield_now().await;
                }
                active.fetch_sub(1, Ordering::SeqCst);
                n * 10
            }
        })
        .collect()
        .await;

    assert_eq!(items, (0..12).map(|n| n * 10).collect::<Vec<_>>());
    assert_eq!(peak.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn par_map_zero_concurrency_clamps_to_one() {
    let out: Vec<usize> = stream::iter([1, 2, 3])
        .par_map(0, |n| async move { n + 1 })
        .collect()
        .await;
    assert_eq!(out, vec![2, 3, 4]);
}

#[tokio::test]
async fn local_stream_works_with_non_send_state() {
    let log = Rc::new(RefCell::new(Vec::new()));
    let log_ref = Rc::clone(&log);

    let s: LocalBoxStream<'_, usize> = stream::iter(1..=4)
        .par_map(2, move |n| {
            let log = Rc::clone(&log_ref);
            async move {
                log.borrow_mut().push(n);
                n * 2
            }
        })
        .boxed_local();

    let out: Vec<usize> = s.collect().await;
    assert_eq!(out, vec![2, 4, 6, 8]);
    assert_eq!(*log.borrow(), vec![1, 2, 3, 4]);
}

#[tokio::test]
async fn par_try_map_passes_errors_through_in_order() {
    let calls = Arc::new(AtomicUsize::new(0));
    let input = vec![Ok(1), Err("upstream"), Ok(2), Ok(3)];

    let out: Vec<Result<usize, &'static str>> = stream::iter(input)
        .par_try_map(2, |n| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if n == 2 {
                    Err("inner")
                } else {
                    Ok(n * 10)
                }
            }
        })
        .collect()
        .await;

    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(out, vec![Ok(10), Err("upstream"), Err("inner"), Ok(30)]);
}

#[tokio::test]
async fn par_try_flat_map_reports_upstream_open_and_inner_errors() {
    let input = vec![Ok(1), Err("upstream"), Ok(2), Ok(3)];

    let s: BoxStream<'static, Result<usize, &'static str>> = stream::iter(input)
        .par_try_flat_map(3, |n| {
            try_flatten_future(async move {
                match n {
                    1 => Ok(stream::iter(vec![Ok(10), Ok(11)])),
                    2 => Err("open-failed"),
                    _ => Ok(stream::iter(vec![Ok(30), Err("inner-failed")])),
                }
            })
        })
        .boxed();

    let mut out = tokio::spawn(async move { s.collect::<Vec<_>>().await })
        .await
        .unwrap();
    out.sort();
    assert_eq!(
        out,
        vec![
            Ok(10),
            Ok(11),
            Ok(30),
            Err("inner-failed"),
            Err("open-failed"),
            Err("upstream"),
        ]
    );
}

#[tokio::test]
async fn pipe_passes_stream_into_sink() {
    let total: usize = stream::iter(1..=4usize)
        .pipe(|s| async move { s.fold(0, |acc, n| async move { acc + n }).await })
        .await;
    assert_eq!(total, 10);
}
