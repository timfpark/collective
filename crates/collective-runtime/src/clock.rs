//! Exact integer-nanosecond time types and the object-safe [`Clock`] trait.
//!
//! All timing arithmetic uses exact integer nanoseconds (never floating-point
//! virtual timestamps) so event ordering and timeouts are identical across
//! CPUs, platforms, and runs (ADR 0005).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::BoxFuture;

/// An exact non-negative duration measured in integer nanoseconds.
///
/// Covers up to ~584.9 years (`u64::MAX` nanoseconds) without floating-point
/// rounding drift.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurationNs(pub u64);

impl DurationNs {
    /// Zero duration (`0ns`).
    pub const ZERO: Self = Self(0);

    /// Maximum representable duration (`u64::MAX` nanoseconds).
    pub const MAX: Self = Self(u64::MAX);

    /// Nanoseconds per microsecond.
    pub const NANOS_PER_MICRO: u64 = 1_000;

    /// Nanoseconds per millisecond.
    pub const NANOS_PER_MILLI: u64 = 1_000_000;

    /// Nanoseconds per second.
    pub const NANOS_PER_SEC: u64 = 1_000_000_000;

    /// Construct a duration from exact nanoseconds.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Construct a duration from microseconds, saturating at [`Self::MAX`].
    #[must_use]
    pub const fn from_micros(micros: u64) -> Self {
        Self(micros.saturating_mul(Self::NANOS_PER_MICRO))
    }

    /// Construct a duration from microseconds, returning `None` on overflow.
    #[must_use]
    pub const fn checked_from_micros(micros: u64) -> Option<Self> {
        match micros.checked_mul(Self::NANOS_PER_MICRO) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Construct a duration from milliseconds, saturating at [`Self::MAX`].
    #[must_use]
    pub const fn from_millis(millis: u64) -> Self {
        Self(millis.saturating_mul(Self::NANOS_PER_MILLI))
    }

    /// Construct a duration from milliseconds, returning `None` on overflow.
    #[must_use]
    pub const fn checked_from_millis(millis: u64) -> Option<Self> {
        match millis.checked_mul(Self::NANOS_PER_MILLI) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Construct a duration from whole seconds, saturating at [`Self::MAX`].
    #[must_use]
    pub const fn from_secs(secs: u64) -> Self {
        Self(secs.saturating_mul(Self::NANOS_PER_SEC))
    }

    /// Construct a duration from whole seconds, returning `None` on overflow.
    #[must_use]
    pub const fn checked_from_secs(secs: u64) -> Option<Self> {
        match secs.checked_mul(Self::NANOS_PER_SEC) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Construct a duration from whole minutes, saturating at [`Self::MAX`].
    #[must_use]
    pub const fn from_mins(mins: u64) -> Self {
        Self(mins.saturating_mul(60 * Self::NANOS_PER_SEC))
    }

    /// Construct a duration from whole hours, saturating at [`Self::MAX`].
    #[must_use]
    pub const fn from_hours(hours: u64) -> Self {
        Self(hours.saturating_mul(3_600 * Self::NANOS_PER_SEC))
    }

    /// Return the total number of nanoseconds.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Return the total number of whole microseconds.
    #[must_use]
    pub const fn as_micros(self) -> u64 {
        self.0 / Self::NANOS_PER_MICRO
    }

    /// Return the total number of whole milliseconds.
    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0 / Self::NANOS_PER_MILLI
    }

    /// Return the total number of whole seconds.
    #[must_use]
    pub const fn as_secs(self) -> u64 {
        self.0 / Self::NANOS_PER_SEC
    }

    /// Return the fractional nanoseconds part (`0..1_000_000_000`).
    #[must_use]
    pub const fn subsec_nanos(self) -> u32 {
        (self.0 % Self::NANOS_PER_SEC) as u32
    }

    /// Return `true` if this duration is zero nanoseconds.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Checked duration addition.
    #[must_use]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating duration addition.
    #[must_use]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    /// Checked duration subtraction.
    #[must_use]
    pub const fn checked_sub(self, rhs: Self) -> Option<Self> {
        match self.0.checked_sub(rhs.0) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating duration subtraction.
    #[must_use]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }

    /// Checked integer multiplication.
    #[must_use]
    pub const fn checked_mul(self, rhs: u64) -> Option<Self> {
        match self.0.checked_mul(rhs) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating integer multiplication.
    #[must_use]
    pub const fn saturating_mul(self, rhs: u64) -> Self {
        Self(self.0.saturating_mul(rhs))
    }

    /// Checked integer division.
    #[must_use]
    pub const fn checked_div(self, rhs: u64) -> Option<Self> {
        match self.0.checked_div(rhs) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Convert to [`core::time::Duration`].
    #[must_use]
    pub const fn to_std(self) -> Duration {
        Duration::from_nanos(self.0)
    }

    /// Try to convert from [`core::time::Duration`], returning `None` if it
    /// exceeds `u64::MAX` nanoseconds.
    #[must_use]
    pub fn try_from_std(duration: Duration) -> Option<Self> {
        u64::try_from(duration.as_nanos()).ok().map(Self)
    }

    /// Convert from [`core::time::Duration`], saturating at [`Self::MAX`].
    #[must_use]
    pub fn saturating_from_std(duration: Duration) -> Self {
        Self(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
    }
}

impl From<DurationNs> for Duration {
    fn from(value: DurationNs) -> Self {
        value.to_std()
    }
}

impl TryFrom<Duration> for DurationNs {
    type Error = core::num::TryFromIntError;

    fn try_from(value: Duration) -> Result<Self, Self::Error> {
        u64::try_from(value.as_nanos()).map(Self)
    }
}

impl fmt::Display for DurationNs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 < Self::NANOS_PER_MICRO {
            write!(f, "{}ns", self.0)
        } else if self.0 < Self::NANOS_PER_MILLI {
            fmt_scaled_decimal(f, self.0, Self::NANOS_PER_MICRO, 3, "us")
        } else if self.0 < Self::NANOS_PER_SEC {
            fmt_scaled_decimal(f, self.0, Self::NANOS_PER_MILLI, 6, "ms")
        } else {
            fmt_scaled_decimal(f, self.0, Self::NANOS_PER_SEC, 9, "s")
        }
    }
}

fn fmt_scaled_decimal(
    f: &mut fmt::Formatter<'_>,
    value: u64,
    scale: u64,
    frac_digits: usize,
    unit: &str,
) -> fmt::Result {
    let whole = value / scale;
    let mut rem = value % scale;
    if rem == 0 {
        return write!(f, "{whole}{unit}");
    }
    let mut buf = [b'0'; 9];
    for slot in buf[..frac_digits].iter_mut().rev() {
        *slot = b'0' + (rem % 10) as u8;
        rem /= 10;
    }
    let mut end = frac_digits;
    while end > 0 && buf[end - 1] == b'0' {
        end -= 1;
    }
    let frac = core::str::from_utf8(&buf[..end]).unwrap_or("");
    write!(f, "{whole}.{frac}{unit}")
}

/// An exact monotonic timestamp measured in integer nanoseconds from an
/// execution-defined origin.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstantNs(pub u64);

impl InstantNs {
    /// Origin timestamp (`T+0.000000000s`).
    pub const ZERO: Self = Self(0);

    /// Maximum representable monotonic timestamp (`u64::MAX` nanoseconds).
    pub const MAX: Self = Self(u64::MAX);

    /// Construct an instant from exact nanoseconds since the clock origin.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Return the exact nanosecond offset since the clock origin.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Checked addition of a duration to this instant.
    #[must_use]
    pub const fn checked_add(self, duration: DurationNs) -> Option<Self> {
        match self.0.checked_add(duration.0) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating addition of a duration to this instant.
    #[must_use]
    pub const fn saturating_add(self, duration: DurationNs) -> Self {
        Self(self.0.saturating_add(duration.0))
    }

    /// Checked subtraction of a duration from this instant.
    #[must_use]
    pub const fn checked_sub(self, duration: DurationNs) -> Option<Self> {
        match self.0.checked_sub(duration.0) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating subtraction of a duration from this instant.
    #[must_use]
    pub const fn saturating_sub(self, duration: DurationNs) -> Self {
        Self(self.0.saturating_sub(duration.0))
    }

    /// Checked elapsed duration since `earlier`, returning `None` if
    /// `earlier > self`.
    #[must_use]
    pub const fn checked_duration_since(self, earlier: Self) -> Option<DurationNs> {
        match self.0.checked_sub(earlier.0) {
            Some(ns) => Some(DurationNs(ns)),
            None => None,
        }
    }

    /// Saturating elapsed duration since `earlier`, returning
    /// [`DurationNs::ZERO`] if `earlier > self`.
    #[must_use]
    pub const fn saturating_duration_since(self, earlier: Self) -> DurationNs {
        DurationNs(self.0.saturating_sub(earlier.0))
    }
}

impl fmt::Display for InstantNs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0 / DurationNs::NANOS_PER_SEC;
        let subsec = self.0 % DurationNs::NANOS_PER_SEC;
        write!(f, "T+{secs}.{subsec:09}s")
    }
}

/// An injected wall-clock timestamp measured in integer nanoseconds since the
/// Unix epoch (`1970-01-01T00:00:00Z`), intended solely for human-facing
/// display.
///
/// Core protocol logic must use monotonic [`InstantNs`] for ordering, leases,
/// and timeouts rather than wall-clock timestamps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WallTimeNs(pub u128);

impl WallTimeNs {
    /// `1970-01-01T00:00:00.000000000Z`.
    pub const UNIX_EPOCH: Self = Self(0);

    /// Construct a wall-clock timestamp from exact Unix nanoseconds.
    #[must_use]
    pub const fn from_unix_nanos(nanos: u128) -> Self {
        Self(nanos)
    }

    /// Construct a wall-clock timestamp from whole Unix seconds.
    #[must_use]
    pub const fn from_unix_secs(secs: u64) -> Self {
        Self((secs as u128) * (DurationNs::NANOS_PER_SEC as u128))
    }

    /// Return the total nanoseconds since the Unix epoch.
    #[must_use]
    pub const fn as_unix_nanos(self) -> u128 {
        self.0
    }

    /// Return the whole seconds since the Unix epoch.
    #[must_use]
    pub const fn unix_secs(self) -> u128 {
        self.0 / (DurationNs::NANOS_PER_SEC as u128)
    }

    /// Return the fractional nanoseconds part (`0..1_000_000_000`).
    #[must_use]
    pub const fn subsec_nanos(self) -> u32 {
        (self.0 % (DurationNs::NANOS_PER_SEC as u128)) as u32
    }

    /// Checked addition of a duration.
    #[must_use]
    pub const fn checked_add(self, duration: DurationNs) -> Option<Self> {
        match self.0.checked_add(duration.0 as u128) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating addition of a duration.
    #[must_use]
    pub const fn saturating_add(self, duration: DurationNs) -> Self {
        Self(self.0.saturating_add(duration.0 as u128))
    }

    /// Checked subtraction of a duration.
    #[must_use]
    pub const fn checked_sub(self, duration: DurationNs) -> Option<Self> {
        match self.0.checked_sub(duration.0 as u128) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    /// Saturating subtraction of a duration.
    #[must_use]
    pub const fn saturating_sub(self, duration: DurationNs) -> Self {
        Self(self.0.saturating_sub(duration.0 as u128))
    }
}

impl fmt::Display for WallTimeNs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const SECS_PER_DAY: u128 = 86_400;
        let total_secs = self.unix_secs();
        let subsec = self.subsec_nanos();
        let days_u128 = total_secs / SECS_PER_DAY;
        let sec_of_day = (total_secs % SECS_PER_DAY) as u64;

        // Guard against extreme timestamps that cannot fit in civil calendar arithmetic.
        let Ok(days) = i64::try_from(days_u128) else {
            return write!(f, "unix+{total_secs}.{subsec:09}s");
        };
        let Some(z) = days.checked_add(719_468) else {
            return write!(f, "unix+{total_secs}.{subsec:09}s");
        };

        // Howard Hinnant's exact civil-from-days integer algorithm.
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097) as u64;
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
        let y = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = y + i64::from(month <= 2);

        let hour = sec_of_day / 3_600;
        let minute = (sec_of_day % 3_600) / 60;
        let second = sec_of_day % 60;

        write!(
            f,
            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{subsec:09}Z"
        )
    }
}

/// Anchors human-facing [`WallTimeNs`] display timestamps to an injected
/// monotonic origin so simulated and real clocks compute display times without
/// reading ambient OS wall clocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WallClockEpoch {
    origin_monotonic: InstantNs,
    origin_wall: WallTimeNs,
}

impl WallClockEpoch {
    /// Create a display wall-clock anchor mapping `origin_monotonic` to
    /// `origin_wall`.
    #[must_use]
    pub const fn new(origin_monotonic: InstantNs, origin_wall: WallTimeNs) -> Self {
        Self {
            origin_monotonic,
            origin_wall,
        }
    }

    /// Create a display wall-clock anchor from a whole Unix second timestamp.
    #[must_use]
    pub const fn from_unix_secs(origin_monotonic: InstantNs, unix_secs: u64) -> Self {
        Self::new(origin_monotonic, WallTimeNs::from_unix_secs(unix_secs))
    }

    /// Return the anchored monotonic origin.
    #[must_use]
    pub const fn origin_monotonic(self) -> InstantNs {
        self.origin_monotonic
    }

    /// Return the anchored wall-clock origin.
    #[must_use]
    pub const fn origin_wall(self) -> WallTimeNs {
        self.origin_wall
    }

    /// Project a monotonic instant onto the anchored wall-clock timeline.
    #[must_use]
    pub const fn wall_time_at(self, instant: InstantNs) -> WallTimeNs {
        if let Some(forward) = instant.checked_duration_since(self.origin_monotonic) {
            self.origin_wall.saturating_add(forward)
        } else {
            let backward = self.origin_monotonic.saturating_duration_since(instant);
            self.origin_wall.saturating_sub(backward)
        }
    }
}

/// Error returned when a [`timeout`] or [`timeout_at`] deadline elapses before
/// the inner future completes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeoutError {
    /// Monotonic deadline at which the timeout expired.
    pub deadline: InstantNs,
}

impl TimeoutError {
    /// Create a timeout error for `deadline`.
    #[must_use]
    pub const fn new(deadline: InstantNs) -> Self {
        Self { deadline }
    }
}

impl fmt::Display for TimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "operation timed out at {}", self.deadline)
    }
}

impl std::error::Error for TimeoutError {}

/// Runtime-neutral, object-safe monotonic clock and timer contract.
///
/// Implementations live in `collective-sim` (discrete-event virtual clock) and
/// `collective-tokio` (production monotonic clock and Tokio timers). Core host
/// code uses `&dyn Clock` or `Arc<dyn Clock>` and never calls ambient OS clocks.
pub trait Clock: Send + Sync {
    /// Read the current monotonic instant in exact integer nanoseconds.
    fn now(&self) -> InstantNs;

    /// Sleep until the monotonic clock reaches or passes `deadline`.
    ///
    /// If `deadline <= self.now()`, the returned future resolves immediately on
    /// its first poll.
    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()>;

    /// Sleep for `duration` from [`Clock::now`].
    fn sleep(&self, duration: DurationNs) -> BoxFuture<'_, ()> {
        self.sleep_until(self.now().saturating_add(duration))
    }

    /// Optional display wall-clock timestamp rooted at an injected epoch.
    ///
    /// Intended strictly for logs and human-facing output; returns `None` when
    /// no wall-clock epoch was configured.
    fn display_wall_time(&self) -> Option<WallTimeNs> {
        None
    }
}

impl<C: Clock + ?Sized> Clock for &C {
    fn now(&self) -> InstantNs {
        (**self).now()
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        (**self).sleep_until(deadline)
    }

    fn sleep(&self, duration: DurationNs) -> BoxFuture<'_, ()> {
        (**self).sleep(duration)
    }

    fn display_wall_time(&self) -> Option<WallTimeNs> {
        (**self).display_wall_time()
    }
}

impl<C: Clock + ?Sized> Clock for Box<C> {
    fn now(&self) -> InstantNs {
        (**self).now()
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        (**self).sleep_until(deadline)
    }

    fn sleep(&self, duration: DurationNs) -> BoxFuture<'_, ()> {
        (**self).sleep(duration)
    }

    fn display_wall_time(&self) -> Option<WallTimeNs> {
        (**self).display_wall_time()
    }
}

impl<C: Clock + ?Sized> Clock for Arc<C> {
    fn now(&self) -> InstantNs {
        (**self).now()
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        (**self).sleep_until(deadline)
    }

    fn sleep(&self, duration: DurationNs) -> BoxFuture<'_, ()> {
        (**self).sleep(duration)
    }

    fn display_wall_time(&self) -> Option<WallTimeNs> {
        (**self).display_wall_time()
    }
}

/// Bound `future` to complete within `duration` on `clock`.
///
/// The deadline is anchored to `clock.now()` when `timeout` is called. If both
/// `future` and the deadline timer are ready on the same poll, `future` wins
/// deterministically (biased priority order).
pub fn timeout<'a, C, F>(
    clock: &'a C,
    duration: DurationNs,
    future: F,
) -> impl Future<Output = Result<F::Output, TimeoutError>> + 'a
where
    C: Clock + ?Sized,
    F: Future + 'a,
{
    let deadline = clock.now().saturating_add(duration);
    timeout_at(clock, deadline, future)
}

/// Bound `future` to complete before `clock` reaches `deadline`.
///
/// If both `future` and the deadline timer are ready on the same poll, `future`
/// wins deterministically (biased priority order).
pub fn timeout_at<'a, C, F>(
    clock: &'a C,
    deadline: InstantNs,
    future: F,
) -> impl Future<Output = Result<F::Output, TimeoutError>> + 'a
where
    C: Clock + ?Sized,
    F: Future + 'a,
{
    let mut sleep = clock.sleep_until(deadline);
    async move {
        let mut future = core::pin::pin!(future);
        core::future::poll_fn(|cx| {
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                Poll::Ready(Ok(output))
            } else if sleep.as_mut().poll(cx).is_ready() {
                Poll::Ready(Err(TimeoutError { deadline }))
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// Ergonomic timeout helpers for any [`Clock`] (including `dyn Clock`).
pub trait ClockExt: Clock {
    /// Bound `future` to complete within `duration`, returning a boxed `Send`
    /// future.
    fn timeout<'a, F>(
        &'a self,
        duration: DurationNs,
        future: F,
    ) -> BoxFuture<'a, Result<F::Output, TimeoutError>>
    where
        F: Future + Send + 'a,
        F::Output: Send + 'a,
    {
        let deadline = self.now().saturating_add(duration);
        self.timeout_at(deadline, future)
    }

    /// Bound `future` to complete before `deadline`, returning a boxed `Send`
    /// future.
    fn timeout_at<'a, F>(
        &'a self,
        deadline: InstantNs,
        future: F,
    ) -> BoxFuture<'a, Result<F::Output, TimeoutError>>
    where
        F: Future + Send + 'a,
        F::Output: Send + 'a,
    {
        let sleep = self.sleep_until(deadline);
        Box::pin(async move {
            let mut sleep = sleep;
            let mut future = core::pin::pin!(future);
            core::future::poll_fn(|cx| {
                if let Poll::Ready(output) = future.as_mut().poll(cx) {
                    Poll::Ready(Ok(output))
                } else if sleep.as_mut().poll(cx).is_ready() {
                    Poll::Ready(Err(TimeoutError { deadline }))
                } else {
                    Poll::Pending
                }
            })
            .await
        })
    }
}

impl<C: Clock + ?Sized> ClockExt for C {}

impl dyn Clock + '_ {
    /// Bound `future` to complete within `duration` directly on a `dyn Clock`
    /// trait object without needing to import [`ClockExt`].
    pub fn timeout<'a, F>(
        &'a self,
        duration: DurationNs,
        future: F,
    ) -> BoxFuture<'a, Result<F::Output, TimeoutError>>
    where
        F: Future + Send + 'a,
        F::Output: Send + 'a,
    {
        ClockExt::timeout(self, duration, future)
    }

    /// Bound `future` to complete before `deadline` directly on a `dyn Clock`
    /// trait object without needing to import [`ClockExt`].
    pub fn timeout_at<'a, F>(
        &'a self,
        deadline: InstantNs,
        future: F,
    ) -> BoxFuture<'a, Result<F::Output, TimeoutError>>
    where
        F: Future + Send + 'a,
        F::Output: Send + 'a,
    {
        ClockExt::timeout_at(self, deadline, future)
    }
}

#[derive(Debug)]
struct ManualClockState {
    now: InstantNs,
    next_seq: u64,
    // Ordered strictly by (deadline, registration sequence) for exact tie-breaking.
    waiters: BTreeMap<(InstantNs, u64), Waker>,
    wall_epoch: Option<WallClockEpoch>,
}

/// Deterministic, manually driven [`Clock`] backed by a `(InstantNs, seq)`
/// ordered timer map.
///
/// Useful for contract and host unit tests that want exact virtual-time control
/// without depending on `collective-sim`.
#[derive(Clone, Debug)]
pub struct ManualClock {
    state: Arc<Mutex<ManualClockState>>,
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl ManualClock {
    /// Create a clock starting at [`InstantNs::ZERO`] with no wall-clock epoch.
    #[must_use]
    pub fn new() -> Self {
        Self::starting_at(InstantNs::ZERO)
    }

    /// Create a clock starting at `start` with no wall-clock epoch.
    #[must_use]
    pub fn starting_at(start: InstantNs) -> Self {
        Self {
            state: Arc::new(Mutex::new(ManualClockState {
                now: start,
                next_seq: 0,
                waiters: BTreeMap::new(),
                wall_epoch: None,
            })),
        }
    }

    /// Create a clock anchored to an injected [`WallClockEpoch`], starting at
    /// `epoch.origin_monotonic()`.
    #[must_use]
    pub fn with_wall_clock_epoch(epoch: WallClockEpoch) -> Self {
        Self {
            state: Arc::new(Mutex::new(ManualClockState {
                now: epoch.origin_monotonic(),
                next_seq: 0,
                waiters: BTreeMap::new(),
                wall_epoch: Some(epoch),
            })),
        }
    }

    /// Advance virtual time by `delta` and wake all expired timers in strict
    /// `(deadline, registration_seq)` order.
    pub fn advance(&self, delta: DurationNs) -> InstantNs {
        let target = {
            let state = self.state.lock().expect("manual clock lock poisoned");
            state.now.saturating_add(delta)
        };
        self.advance_to(target)
    }

    /// Advance virtual time to `target` and wake all expired timers in strict
    /// `(deadline, registration_seq)` order.
    ///
    /// # Panics
    ///
    /// Panics if `target < self.now()`.
    pub fn advance_to(&self, target: InstantNs) -> InstantNs {
        let wakers = {
            let mut state = self.state.lock().expect("manual clock lock poisoned");
            assert!(
                target >= state.now,
                "cannot move monotonic clock backwards from {} to {target}",
                state.now
            );
            state.now = target;

            let mut ready = Vec::new();
            while let Some((&(deadline, _), _)) = state.waiters.first_key_value() {
                if deadline > target {
                    break;
                }
                if let Some((_, waker)) = state.waiters.pop_first() {
                    ready.push(waker);
                }
            }
            ready
        };

        for waker in wakers {
            waker.wake();
        }
        target
    }

    /// Return the earliest pending timer deadline, if any.
    #[must_use]
    pub fn next_deadline(&self) -> Option<InstantNs> {
        let state = self.state.lock().expect("manual clock lock poisoned");
        state
            .waiters
            .first_key_value()
            .map(|(&(deadline, _), _)| deadline)
    }

    /// Jump directly to the next scheduled timer deadline and wake all timers
    /// due at that instant.
    pub fn advance_to_next_deadline(&self) -> Option<InstantNs> {
        let next = self.next_deadline()?;
        Some(self.advance_to(next))
    }

    /// Return the number of currently registered pending timers.
    #[must_use]
    pub fn pending_timers(&self) -> usize {
        let state = self.state.lock().expect("manual clock lock poisoned");
        state.waiters.len()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> InstantNs {
        let state = self.state.lock().expect("manual clock lock poisoned");
        state.now
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        Box::pin(ManualSleep {
            state: Arc::clone(&self.state),
            deadline,
            key: None,
        })
    }

    fn display_wall_time(&self) -> Option<WallTimeNs> {
        let state = self.state.lock().expect("manual clock lock poisoned");
        state.wall_epoch.map(|epoch| epoch.wall_time_at(state.now))
    }
}

struct ManualSleep {
    state: Arc<Mutex<ManualClockState>>,
    deadline: InstantNs,
    key: Option<(InstantNs, u64)>,
}

impl Future for ManualSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (poll_res, displaced_waker) = {
            let mut state = this.state.lock().expect("manual clock lock poisoned");
            if state.now >= this.deadline {
                let removed = this.key.take().and_then(|key| state.waiters.remove(&key));
                (Poll::Ready(()), removed)
            } else {
                let key = match this.key {
                    Some(existing) => existing,
                    None => {
                        let seq = state.next_seq;
                        state.next_seq = state
                            .next_seq
                            .checked_add(1)
                            .expect("timer sequence counter exhausted");
                        let key = (this.deadline, seq);
                        this.key = Some(key);
                        key
                    }
                };
                let old = state.waiters.insert(key, cx.waker().clone());
                (Poll::Pending, old)
            }
        };
        drop(displaced_waker);
        poll_res
    }
}

impl Drop for ManualSleep {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let removed_waker = {
                let Ok(mut state) = self.state.lock() else {
                    return;
                };
                state.waiters.remove(&key)
            };
            drop(removed_waker);
        }
    }
}
