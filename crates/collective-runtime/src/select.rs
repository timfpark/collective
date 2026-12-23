//! Deterministic priority-ordered future selection (`select_biased`).
//!
//! Unlike ambient-randomized `tokio::select!`, every combinator and macro in
//! this module polls futures strictly in their declared order on every poll so
//! ready ties resolve identically across runs (ADR 0005).

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

/// Outcome of a two-branch [`select_biased`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either<A, B> {
    /// The higher-priority (first) future completed first.
    First(A),
    /// The lower-priority (second) future completed first.
    Second(B),
}

/// Outcome of a three-branch [`select_biased_3`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either3<A, B, C> {
    /// The first future completed first.
    First(A),
    /// The second future completed first.
    Second(B),
    /// The third future completed first.
    Third(C),
}

/// Outcome of a four-branch [`select_biased_4`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either4<A, B, C, D> {
    /// The first future completed first.
    First(A),
    /// The second future completed first.
    Second(B),
    /// The third future completed first.
    Third(C),
    /// The fourth future completed first.
    Fourth(D),
}

/// Future returned by [`select_biased`].
#[derive(Debug)]
pub struct SelectBiased2<A, B> {
    first: A,
    second: B,
}

impl<A, B> Future for SelectBiased2<A, B>
where
    A: Future + Unpin,
    B: Future + Unpin,
{
    type Output = Either<A::Output, B::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(value) = Pin::new(&mut self.first).poll(cx) {
            return Poll::Ready(Either::First(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.second).poll(cx) {
            return Poll::Ready(Either::Second(value));
        }
        Poll::Pending
    }
}

/// Poll `first` and `second` in strict declared priority order (`first` before
/// `second` on every poll).
///
/// For `!Unpin` futures (such as `async` blocks), either pin them with
/// [`core::pin::pin!`] or use the [`select_biased!`](crate::select_biased!)
/// macro.
#[must_use]
pub fn select_biased<A, B>(first: A, second: B) -> SelectBiased2<A, B>
where
    A: Future + Unpin,
    B: Future + Unpin,
{
    SelectBiased2 { first, second }
}

/// Future returned by [`select_biased_3`].
#[derive(Debug)]
pub struct SelectBiased3<A, B, C> {
    first: A,
    second: B,
    third: C,
}

impl<A, B, C> Future for SelectBiased3<A, B, C>
where
    A: Future + Unpin,
    B: Future + Unpin,
    C: Future + Unpin,
{
    type Output = Either3<A::Output, B::Output, C::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(value) = Pin::new(&mut self.first).poll(cx) {
            return Poll::Ready(Either3::First(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.second).poll(cx) {
            return Poll::Ready(Either3::Second(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.third).poll(cx) {
            return Poll::Ready(Either3::Third(value));
        }
        Poll::Pending
    }
}

/// Poll three `Unpin` futures strictly in declared priority order
/// (`first`, then `second`, then `third`).
#[must_use]
pub fn select_biased_3<A, B, C>(first: A, second: B, third: C) -> SelectBiased3<A, B, C>
where
    A: Future + Unpin,
    B: Future + Unpin,
    C: Future + Unpin,
{
    SelectBiased3 {
        first,
        second,
        third,
    }
}

/// Future returned by [`select_biased_4`].
#[derive(Debug)]
pub struct SelectBiased4<A, B, C, D> {
    first: A,
    second: B,
    third: C,
    fourth: D,
}

impl<A, B, C, D> Future for SelectBiased4<A, B, C, D>
where
    A: Future + Unpin,
    B: Future + Unpin,
    C: Future + Unpin,
    D: Future + Unpin,
{
    type Output = Either4<A::Output, B::Output, C::Output, D::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(value) = Pin::new(&mut self.first).poll(cx) {
            return Poll::Ready(Either4::First(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.second).poll(cx) {
            return Poll::Ready(Either4::Second(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.third).poll(cx) {
            return Poll::Ready(Either4::Third(value));
        }
        if let Poll::Ready(value) = Pin::new(&mut self.fourth).poll(cx) {
            return Poll::Ready(Either4::Fourth(value));
        }
        Poll::Pending
    }
}

/// Poll four `Unpin` futures strictly in declared priority order.
#[must_use]
pub fn select_biased_4<A, B, C, D>(
    first: A,
    second: B,
    third: C,
    fourth: D,
) -> SelectBiased4<A, B, C, D>
where
    A: Future + Unpin,
    B: Future + Unpin,
    C: Future + Unpin,
    D: Future + Unpin,
{
    SelectBiased4 {
        first,
        second,
        third,
        fourth,
    }
}

/// Future returned by [`select_biased_all`].
#[derive(Debug)]
pub struct SelectBiasedAll<F> {
    futures: Option<Vec<F>>,
}

impl<F> Future for SelectBiasedAll<F>
where
    F: Future + Unpin,
{
    type Output = (usize, F::Output, Vec<F>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let futures = self
            .futures
            .as_mut()
            .expect("SelectBiasedAll polled after completion");
        let mut ready = None;
        for (idx, future) in futures.iter_mut().enumerate() {
            if let Poll::Ready(value) = Pin::new(future).poll(cx) {
                ready = Some((idx, value));
                break;
            }
        }
        if let Some((idx, value)) = ready {
            let mut remaining = self.futures.take().expect("futures present");
            remaining.remove(idx);
            Poll::Ready((idx, value, remaining))
        } else {
            Poll::Pending
        }
    }
}

/// Poll a list of `Unpin` futures in strict ascending index order (`0`, `1`,
/// `2`, ...), returning `(winning_index, output, remaining_futures)`.
///
/// # Panics
///
/// Panics if `futures` is empty.
#[must_use]
pub fn select_biased_all<F>(futures: Vec<F>) -> SelectBiasedAll<F>
where
    F: Future + Unpin,
{
    assert!(
        !futures.is_empty(),
        "select_biased_all requires at least one future"
    );
    SelectBiasedAll {
        futures: Some(futures),
    }
}

/// Poll one or more futures in strict top-to-bottom priority order without
/// ambient randomization, `unsafe` code, or heap allocation.
///
/// All losing futures are dropped before the winning branch body executes, so
/// borrows held by losing branches are released before entering the handler.
///
/// # Example
///
/// ```
/// use core::future::{Future, ready};
/// use core::pin::pin;
/// use core::task::{Context, Poll, Waker};
/// use collective_runtime::select_biased;
///
/// let fut = pin!(async {
///     select_biased! {
///         a = ready("high-priority") => a,
///         b = ready("low-priority") => b,
///     }
/// });
/// let mut cx = Context::from_waker(Waker::noop());
/// assert_eq!(fut.poll(&mut cx), Poll::Ready("high-priority"));
/// ```
#[macro_export]
macro_rules! select_biased {
    (@poll_chain $single:expr) => {
        $single
    };
    (@poll_chain $first:expr, $($rest:expr),+) => {
        async {
            let mut __first = ::core::pin::pin!($first);
            let mut __rest = ::core::pin::pin!($crate::select_biased!(@poll_chain $($rest),+));
            ::core::future::poll_fn(|cx| {
                if let ::core::task::Poll::Ready(v) =
                    ::core::future::Future::poll(__first.as_mut(), cx)
                {
                    ::core::task::Poll::Ready($crate::Either::First(v))
                } else if let ::core::task::Poll::Ready(v) =
                    ::core::future::Future::poll(__rest.as_mut(), cx)
                {
                    ::core::task::Poll::Ready($crate::Either::Second(v))
                } else {
                    ::core::task::Poll::Pending
                }
            })
            .await
        }
    };
    (@match_chain $val:expr; $pat:pat => $body:expr) => {
        {
            let $pat = $val;
            $body
        }
    };
    (@match_chain $val:expr; $pat:pat => $body:expr; $($rest_pat:pat => $rest_body:expr);+) => {
        match $val {
            $crate::Either::First($pat) => $body,
            $crate::Either::Second(__rest) => {
                $crate::select_biased!(@match_chain __rest; $($rest_pat => $rest_body);+)
            }
        }
    };
    ($($pat:pat = $fut:expr => $body:expr),+ $(,)?) => {
        {
            let __selected = ($crate::select_biased!(@poll_chain $($fut),+)).await;
            $crate::select_biased!(@match_chain __selected; $($pat => $body);+)
        }
    };
}
