//! Functional concurrent combinators over [`futures_util::Stream`].
//!
//! Two extension traits mirror `futures_util`'s split between infallible and
//! fallible streams:
//!
//! - [`ParStreamExt`] works on any [`Stream`] with no `Result` requirement.
//! - [`ParTryStreamExt`] works on [`TryStream`] (`Stream<Item = Result<T, E>>`),
//!   passing upstream errors through without aborting the stream so a caller can
//!   either short-circuit (`try_collect`, `try_fold`) or report errors and
//!   continue.
//!
//! Every combinator returns a concrete `futures_util` adaptor type, so `Send`
//! and `Unpin` propagate automatically — the same methods work on multi-threaded
//! `BoxStream` pipelines and single-threaded `LocalBoxStream` pipelines, with no
//! runtime dependency.

use std::future::{self, Future};
use std::pin::Pin;

use futures_util::future::Either;
use futures_util::stream::{self, Stream, StreamExt, TryStream, TryStreamExt};

pub use futures_util::stream::{BoxStream, LocalBoxStream};

/// Stream returned by [`ParStreamExt::par_map`].
pub type ParMap<St, F> = stream::Buffered<stream::Map<St, F>>;

type EvalResult<Fut, U, E> = Either<Fut, future::Ready<Result<U, E>>>;

/// Stream returned by [`ParTryStreamExt::par_try_map`].
pub type ParTryMap<St, F, Fut, U, E> = stream::Buffered<
    stream::Map<stream::MapOk<St, F>, fn(Result<Fut, E>) -> EvalResult<Fut, U, E>>,
>;

type PinnedTryBranch<S, U, E> = Pin<Box<Either<S, stream::Once<future::Ready<Result<U, E>>>>>>;

/// Stream returned by [`ParTryStreamExt::par_try_flat_map`].
pub type ParTryFlatMap<St, F, S, U, E> = stream::FlattenUnordered<
    stream::Map<stream::MapOk<St, F>, fn(Result<S, E>) -> PinnedTryBranch<S, U, E>>,
>;

/// Turn a future that opens a fallible stream into a stream of its items.
///
/// If the future fails, the stream yields that error as its only item.
pub fn try_flatten_future<Fut, S, T, E>(future: Fut) -> stream::TryFlatten<stream::Once<Fut>>
where
    Fut: Future<Output = Result<S, E>>,
    S: Stream<Item = Result<T, E>>,
{
    stream::once(future).try_flatten()
}

/// Concurrent combinators for any [`Stream`].
pub trait ParStreamExt: Stream + Sized {
    /// Evaluate `f` for each item with at most `concurrency` futures in flight,
    /// yielding results in input order.
    fn par_map<U, F, Fut>(self, concurrency: usize, f: F) -> ParMap<Self, F>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future<Output = U>,
    {
        self.map(f).buffered(concurrency.max(1))
    }

    /// Pass this stream into a pipe or sink function fluently (`stream.pipe(sink)`).
    fn pipe<Out>(self, f: impl FnOnce(Self) -> Out) -> Out {
        f(self)
    }
}

impl<S: Stream + Sized> ParStreamExt for S {}

/// Concurrent combinators for fallible streams (`Stream<Item = Result<T, E>>`).
pub trait ParTryStreamExt: TryStream + Sized {
    /// Evaluate `f` for each `Ok` item with at most `concurrency` futures in
    /// flight, preserving input order and passing upstream errors through.
    fn par_try_map<U, F, Fut>(
        self,
        concurrency: usize,
        f: F,
    ) -> ParTryMap<Self, F, Fut, U, Self::Error>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<U, Self::Error>>,
    {
        self.map_ok(f)
            .map(eval_result as fn(Result<Fut, Self::Error>) -> EvalResult<Fut, U, Self::Error>)
            .buffered(concurrency.max(1))
    }

    /// Expand each `Ok` item into a fallible stream and poll at most
    /// `concurrency` inner streams concurrently, passing upstream errors
    /// through.
    fn par_try_flat_map<S, U, F>(
        self,
        concurrency: usize,
        f: F,
    ) -> ParTryFlatMap<Self, F, S, U, Self::Error>
    where
        F: FnMut(Self::Ok) -> S,
        S: Stream<Item = Result<U, Self::Error>>,
    {
        self.map_ok(f)
            .map(pin_try_branch as fn(Result<S, Self::Error>) -> PinnedTryBranch<S, U, Self::Error>)
            .flatten_unordered(Some(concurrency.max(1)))
    }
}

impl<S: TryStream + Sized> ParTryStreamExt for S {}

fn eval_result<Fut, U, E>(item: Result<Fut, E>) -> EvalResult<Fut, U, E>
where
    Fut: Future<Output = Result<U, E>>,
{
    match item {
        Ok(fut) => Either::Left(fut),
        Err(err) => Either::Right(future::ready(Err(err))),
    }
}

fn pin_try_branch<S, U, E>(item: Result<S, E>) -> PinnedTryBranch<S, U, E>
where
    S: Stream<Item = Result<U, E>>,
{
    match item {
        Ok(stream) => Box::pin(Either::Left(stream)),
        Err(err) => Box::pin(Either::Right(stream::once(future::ready(Err(err))))),
    }
}
