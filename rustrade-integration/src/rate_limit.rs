//! A venue's request-weight limit, shared by every client that draws on it.
//!
//! Some venues meter requests by weight per fixed time window, per IP address, across every
//! process behind that address, and report in each response how much of the window's weight the
//! address has used. A [`RequestWeightPool`] follows one such limit: the weight the venue last
//! reported, a pause for routine requests once that nears the limit, and a cooldown after the
//! venue refused a request for the rate limit. Share one, through an [`Arc`](std::sync::Arc),
//! between every client that draws on the same limit, so that a refusal one of them receives
//! holds the others back before they send.

use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use jiff::Timestamp;
use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{debug, info, warn};

/// A venue's request-weight limit per fixed time window, shared by the clients that draw on it.
///
/// It keeps three things, which every client sharing it sees:
/// - **the weight used**, as the venue last reported it ([`observe_used`](Self::observe_used));
/// - **a pause** for [`RequestClass::Routine`] requests, from when a reported weight reaches the
///   pause threshold ([`with_pause_percent`](Self::with_pause_percent), 90% by default) until the
///   window it was counted in ends. The weight left stays free for
///   [`RequestClass::Reserved`] requests, such as orders and cancels;
/// - **a cooldown** after the venue refused a request for the rate limit
///   ([`hold_for`](Self::hold_for)), which every request waits for.
///
/// Callers [`wait`](Self::wait) before each request, and report what each response says.
///
/// # Windows
/// Windows are fixed, and start at whole multiples of their length since the Unix epoch, as a
/// per-minute counter that resets on each UTC minute does. A request counts in the window it was
/// sent in, by this host's clock, plus a slack for skew between this host's clock and the venue's
/// ([`with_clock_slack`](Self::with_clock_slack), 1 s by default).
///
/// # Limitations
/// - The pause follows the weight the venue reports, so it sees other processes' requests, but
///   only once a response reports them. Requests sent between two responses are not counted: the
///   threshold's headroom is what covers them.
/// - A cooldown is shared only between clients in this process that share this pool. Another
///   process learns of a refusal only from its own.
#[derive(Debug)]
pub struct RequestWeightPool {
    name: String,
    window: Duration,
    /// `window` in whole milliseconds, the unit the window arithmetic works in.
    window_ms: i64,
    pause_percent: u8,
    /// The clock slack in whole milliseconds.
    clock_slack_ms: i64,
    max_cooldown_sleep: Duration,
    /// The weight allowed per window. Outside `state`, so a response under the pause threshold,
    /// and a limit report that changes nothing, read it without the lock.
    limit: AtomicU32,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// The latest weight the venue reported, and the start of the window it was counted in, in
    /// Unix milliseconds.
    used: Option<(i64, u32)>,
    /// Until when routine requests wait: a reported weight neared the limit.
    paused_until: Option<Instant>,
    /// Until when every request waits: the venue refused one for the rate limit.
    cooldown_until: Option<Instant>,
}

/// Which waits a request honours: see [`RequestWeightPool::wait`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RequestClass {
    /// Waits for the pause near the limit and for a cooldown: reads that can wait for the next
    /// window.
    Routine,
    /// Waits only for a cooldown, so it can use the weight left once routine requests pause:
    /// orders, cancels, and reads that cannot wait.
    Reserved,
}

/// A request held back unsent: the pool's cooldown has more than its
/// [`max_cooldown_sleep`](RequestWeightPool::with_max_cooldown_sleep) left.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[error("rate-limit cooldown active for {remaining:?} more; request not sent")]
pub struct CooldownActive {
    /// How long the cooldown has left.
    pub remaining: Duration,
}

impl RequestWeightPool {
    /// The default share of the limit, in percent, at which routine requests pause.
    pub const DEFAULT_PAUSE_PERCENT: u8 = 90;
    /// The default slack added to the end of a window, for skew between this host's clock and the
    /// venue's.
    pub const DEFAULT_CLOCK_SLACK: Duration = Duration::from_secs(1);
    /// The default longest cooldown a request sleeps through before it is sent.
    pub const DEFAULT_MAX_COOLDOWN_SLEEP: Duration = Duration::from_secs(10);

    /// A pool named `name` (used in its log lines), allowing `limit` weight per `window`.
    ///
    /// # Panics
    /// If `limit` is 0, which would pause every routine request, or `window` is shorter than a
    /// millisecond.
    pub fn new(name: impl Into<String>, limit: u32, window: Duration) -> Self {
        assert!(limit > 0, "a request-weight limit must be above 0");
        assert!(
            window >= Duration::from_millis(1),
            "a request-weight window must last at least a millisecond"
        );
        Self {
            name: name.into(),
            window,
            window_ms: duration_ms(window),
            pause_percent: Self::DEFAULT_PAUSE_PERCENT,
            clock_slack_ms: duration_ms(Self::DEFAULT_CLOCK_SLACK),
            max_cooldown_sleep: Self::DEFAULT_MAX_COOLDOWN_SLEEP,
            limit: AtomicU32::new(limit),
            state: Mutex::new(State {
                used: None,
                paused_until: None,
                cooldown_until: None,
            }),
        }
    }

    /// The pool, pausing routine requests once a reported weight reaches `percent` of the limit.
    ///
    /// # Panics
    /// If `percent` is 0 or over 100.
    #[must_use]
    pub fn with_pause_percent(mut self, percent: u8) -> Self {
        assert!(
            (1..=100).contains(&percent),
            "the pause threshold is a percentage from 1 to 100, not {percent}"
        );
        self.pause_percent = percent;
        self
    }

    /// The pool, adding `slack` to the end of a window before a pause ends, for skew between this
    /// host's clock and the venue's.
    #[must_use]
    pub fn with_clock_slack(mut self, slack: Duration) -> Self {
        self.clock_slack_ms = duration_ms(slack);
        self
    }

    /// The pool, sleeping through a cooldown of at most `max` before a request is sent. A request
    /// facing a longer one fails at once with [`CooldownActive`], rather than hanging through a
    /// ban that can last days.
    #[must_use]
    pub fn with_max_cooldown_sleep(mut self, max: Duration) -> Self {
        self.max_cooldown_sleep = max;
        self
    }

    /// The pool's name, as its log lines give it.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The length of the pool's windows.
    pub fn window(&self) -> Duration {
        self.window
    }

    /// The longest cooldown a request sleeps through before it is sent
    /// ([`with_max_cooldown_sleep`](Self::with_max_cooldown_sleep)). A caller deciding whether to
    /// wait for the cooldown itself should use this, so it agrees with [`wait`](Self::wait).
    pub fn max_cooldown_sleep(&self) -> Duration {
        self.max_cooldown_sleep
    }

    /// The weight allowed per window.
    pub fn limit(&self) -> u32 {
        // Relaxed: the limit guards no other data, and a reader seeing the old value for one
        // more response only shifts the threshold that one response is checked against.
        self.limit.load(Ordering::Relaxed)
    }

    /// Replace the weight allowed per window, as when the venue reports it. A limit of 0 is
    /// ignored, since it would pause every routine request: the last good value stays.
    pub fn set_limit(&self, limit: u32) {
        // A load first: most reports repeat the limit, and need not write the shared line.
        if limit == 0 || self.limit.load(Ordering::Relaxed) == limit {
            return;
        }
        let previous = self.limit.swap(limit, Ordering::Relaxed);
        if previous != limit {
            debug!(
                pool = %self.name,
                previous,
                limit,
                "Request-weight limit updated"
            );
        }
    }

    /// The weight the venue last reported as used in the current window, or `None` when no
    /// response reported one during it.
    pub fn used(&self) -> Option<u32> {
        self.used_at(Timestamp::now().as_millisecond())
    }

    /// [`used`](Self::used), with the current window the one `now_ms` (Unix milliseconds) falls in.
    fn used_at(&self, now_ms: i64) -> Option<u32> {
        let current = window_start_ms(now_ms, self.window_ms);
        self.state
            .lock()
            .used
            .filter(|(window, _)| *window == current)
            .map(|(_, used)| used)
    }

    /// Record `used`, the weight a response reported as used in its window, for a request sent at
    /// `sent`. Pauses routine requests until that window ends, plus the clock slack, once `used`
    /// reaches the pause threshold.
    ///
    /// A response observed after its window has ended describes a counter that has since reset,
    /// so it pauses nothing.
    pub fn observe_used(&self, used: u32, sent: Timestamp) {
        let sent_ms = sent.as_millisecond();
        let window = window_start_ms(sent_ms, self.window_ms);
        {
            let mut state = self.state.lock();
            // Responses can arrive out of order: keep the highest weight of the latest window.
            state.used = match state.used {
                Some((latest, previous)) if latest > window => Some((latest, previous)),
                Some((latest, previous)) if latest == window => Some((window, previous.max(used))),
                _ => Some((window, used)),
            };
        }
        let limit = self.limit();
        if u64::from(used) * 100 < u64::from(limit) * u64::from(self.pause_percent) {
            return;
        }
        let Some(pause) = pause_after(
            sent_ms,
            Timestamp::now().as_millisecond(),
            self.window_ms,
            self.clock_slack_ms,
        ) else {
            return;
        };
        let now = Instant::now();
        let was_paused = extend_deadline(&mut self.state.lock().paused_until, now, pause);
        // info!, not warn!: nothing was refused. The pause keeps the next request from being.
        if !was_paused {
            info!(
                pool = %self.name,
                used,
                limit,
                pause_ms = duration_ms(pause),
                "Request weight near the limit, pausing routine requests until the window ends"
            );
        }
    }

    /// Pause routine requests for `pause`, as [`observe_used`](Self::observe_used) does near the
    /// limit: for a caller that learns the weight is near the limit from a source the pool does not
    /// read. Extends a pause already active when `pause` ends later; never shortens one.
    pub fn pause_for(&self, pause: Duration) {
        extend_deadline(&mut self.state.lock().paused_until, Instant::now(), pause);
    }

    /// Hold every request back for `delay`, as after the venue refused one for the rate limit and
    /// asked for that wait. Extends a cooldown already active when `delay` ends later; never
    /// shortens one.
    pub fn hold_for(&self, delay: Duration) {
        let was_held =
            extend_deadline(&mut self.state.lock().cooldown_until, Instant::now(), delay);
        // A warning only on entry: callers retrying into the cooldown extend it quietly.
        if was_held {
            debug!(pool = %self.name, delay_secs = delay.as_secs(), "Rate-limit cooldown extended");
        } else {
            warn!(pool = %self.name, delay_secs = delay.as_secs(), "Rate-limit cooldown started");
        }
    }

    /// How long the cooldown has left, or `None` when none is active.
    pub fn cooldown_remaining(&self) -> Option<Duration> {
        remaining(self.state.lock().cooldown_until, Instant::now())
    }

    /// How long routine requests stay paused near the limit, or `None` when they are not.
    pub fn pause_remaining(&self) -> Option<Duration> {
        remaining(self.state.lock().paused_until, Instant::now())
    }

    /// Sleep until the waits `class` honours have passed; returns at once when none is active.
    ///
    /// Checks again after each sleep, since another caller may have extended a wait meanwhile.
    ///
    /// # Errors
    /// [`CooldownActive`], at once or after sleeping, when the cooldown has more than the pool's
    /// [`max_cooldown_sleep`](Self::with_max_cooldown_sleep) left: the request must not be sent.
    ///
    /// # Panics
    /// When it has to sleep outside a Tokio runtime with the time driver enabled.
    ///
    /// # Cancel safety
    /// Cancel safe: it records nothing, so dropping it before it returns loses nothing.
    pub async fn wait(&self, class: RequestClass) -> Result<(), CooldownActive> {
        loop {
            let now = Instant::now();
            let (cooldown, deadline) = {
                let state = self.state.lock();
                let deadline = match class {
                    RequestClass::Reserved => state.cooldown_until,
                    // `None` orders below `Some`, so this is whichever deadline is later.
                    RequestClass::Routine => state.cooldown_until.max(state.paused_until),
                };
                (remaining(state.cooldown_until, now), deadline)
            };
            if let Some(remaining) = cooldown
                && remaining > self.max_cooldown_sleep
            {
                return Err(CooldownActive { remaining });
            }
            match deadline {
                Some(until) if until > now => {
                    debug!(
                        pool = %self.name,
                        delay_ms = duration_ms(until - now),
                        ?class,
                        "Request held back, waiting"
                    );
                    tokio::time::sleep_until(until).await;
                }
                _ => return Ok(()),
            }
        }
    }
}

/// The start of the window `at_ms` falls in, for windows of `window_ms` from the Unix epoch.
fn window_start_ms(at_ms: i64, window_ms: i64) -> i64 {
    at_ms - at_ms.rem_euclid(window_ms)
}

/// How long routine requests pause, observed at `now_ms`, for a request sent at `sent_ms` (all
/// Unix milliseconds): until `slack_ms` after the window it was sent in ends, or `None` once that
/// has passed.
fn pause_after(sent_ms: i64, now_ms: i64, window_ms: i64, slack_ms: i64) -> Option<Duration> {
    let resume_ms = window_start_ms(sent_ms, window_ms)
        .saturating_add(window_ms)
        .saturating_add(slack_ms);
    let remaining_ms = resume_ms.saturating_sub(now_ms);
    (remaining_ms > 0).then(|| Duration::from_millis(remaining_ms.unsigned_abs()))
}

/// Push `deadline` out to `now + delay` unless it is already later, and return whether it was
/// still active at `now`.
fn extend_deadline(deadline: &mut Option<Instant>, now: Instant, delay: Duration) -> bool {
    let was_active = deadline.is_some_and(|until| until > now);
    // A wait a venue sends is not bounded, and one past the clock's range would panic on `+`.
    // `u32::MAX` seconds (~136 years) stands in for it: the cooldown still outlasts the process.
    let new_deadline = now
        .checked_add(delay)
        .unwrap_or_else(|| now + Duration::from_secs(u64::from(u32::MAX)));
    *deadline = Some(deadline.map_or(new_deadline, |existing| existing.max(new_deadline)));
    was_active
}

/// The time left from `now` until `deadline`, or `None` when it has passed or there is none.
fn remaining(deadline: Option<Instant>, now: Instant) -> Option<Duration> {
    deadline
        .map(|until| until.saturating_duration_since(now))
        .filter(|left| !left.is_zero())
}

/// `duration` in whole milliseconds, saturating.
fn duration_ms(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    fn pool() -> RequestWeightPool {
        RequestWeightPool::new("test", 1_000, MINUTE)
    }

    #[test]
    fn a_pause_runs_to_the_slack_past_the_end_of_the_sending_window() {
        let ms = Duration::from_millis;
        let start = 1_700_000_040_000; // a whole minute
        assert_eq!(pause_after(start, start, 60_000, 1_000), Some(ms(61_000)));
        assert_eq!(
            pause_after(start + 59_000, start + 59_500, 60_000, 1_000),
            Some(ms(1_500))
        );
        // Sent in the previous window, observed during the slack: only the slack's rest.
        assert_eq!(
            pause_after(start - 100, start + 400, 60_000, 1_000),
            Some(ms(600))
        );
        // Observed after the window and its slack ended: the counter has reset.
        assert_eq!(pause_after(start - 100, start + 1_000, 60_000, 1_000), None);
        assert_eq!(pause_after(start, start + 61_000, 60_000, 1_000), None);
        assert_eq!(pause_after(start, start + 70_000, 60_000, 1_000), None);
    }

    #[test]
    fn windows_start_at_whole_multiples_from_the_epoch() {
        assert_eq!(
            window_start_ms(1_700_000_059_999, 60_000),
            1_700_000_040_000
        );
        assert_eq!(
            window_start_ms(1_700_000_040_000, 60_000),
            1_700_000_040_000
        );
        assert_eq!(window_start_ms(-1, 60_000), -60_000);
    }

    #[test]
    fn a_deadline_is_extended_never_shortened() {
        let now = Instant::now();
        let mut deadline = None;
        assert!(!extend_deadline(&mut deadline, now, Duration::from_secs(5)));
        assert!(extend_deadline(&mut deadline, now, Duration::from_secs(2)));
        assert_eq!(deadline, Some(now + Duration::from_secs(5)));
        assert!(extend_deadline(&mut deadline, now, Duration::from_secs(9)));
        assert_eq!(deadline, Some(now + Duration::from_secs(9)));
        // A wait past the clock's range saturates rather than panicking.
        extend_deadline(&mut deadline, now, Duration::MAX);
        assert!(deadline.unwrap() > now + Duration::from_secs(9));
    }

    #[tokio::test(start_paused = true)]
    async fn a_weight_at_the_threshold_pauses_routine_requests_only() {
        let pool = pool();
        pool.observe_used(899, Timestamp::now());
        assert_eq!(pool.pause_remaining(), None, "under 90% pauses nothing");
        pool.observe_used(900, Timestamp::now());
        let pause = pool.pause_remaining().expect("90% pauses routine requests");
        assert!(pause > Duration::ZERO && pause <= MINUTE + Duration::from_secs(1));

        let started = Instant::now();
        pool.wait(RequestClass::Reserved).await.unwrap();
        assert_eq!(
            Instant::now(),
            started,
            "reserved requests do not wait for the pause"
        );
        pool.wait(RequestClass::Routine).await.unwrap();
        assert_eq!(
            Instant::now() - started,
            pause,
            "routine requests wait it out"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_pause_threshold_follows_the_configured_percentage() {
        let pool = pool().with_pause_percent(50);
        pool.observe_used(499, Timestamp::now());
        assert_eq!(pool.pause_remaining(), None);
        pool.observe_used(500, Timestamp::now());
        assert!(pool.pause_remaining().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_report_from_an_ended_window_pauses_nothing() {
        let pool = pool();
        let long_ago = Timestamp::now() - jiff::SignedDuration::from_secs(120);
        pool.observe_used(1_000, long_ago);
        assert_eq!(pool.pause_remaining(), None);
        assert_eq!(pool.used(), None, "nor is it the current window's weight");
    }

    /// A whole minute in Unix milliseconds, for tests of the window arithmetic at fixed times.
    const MINUTE_START_MS: i64 = 1_700_000_040_000;

    fn at(ms: i64) -> Timestamp {
        Timestamp::from_millisecond(ms).unwrap()
    }

    #[test]
    fn used_is_the_highest_weight_reported_in_the_current_window() {
        let pool = pool();
        let now = MINUTE_START_MS + 30_000;
        assert_eq!(pool.used_at(now), None);
        pool.observe_used(30, at(now));
        pool.observe_used(12, at(now));
        assert_eq!(
            pool.used_at(now),
            Some(30),
            "a late, lower report does not lower it"
        );
        pool.observe_used(45, at(now));
        assert_eq!(pool.used_at(now), Some(45));
        pool.observe_used(900, at(now - 120_000));
        assert_eq!(
            pool.used_at(now),
            Some(45),
            "an older window's report does not replace it"
        );
        assert_eq!(
            pool.used_at(now + 60_000),
            None,
            "nor does it outlast its window"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cooldown_holds_every_request_and_is_shared_through_an_arc() {
        let pool = std::sync::Arc::new(pool());
        let other_client = std::sync::Arc::clone(&pool);
        pool.hold_for(Duration::from_secs(3));
        assert_eq!(
            other_client.cooldown_remaining(),
            Some(Duration::from_secs(3))
        );

        let started = Instant::now();
        other_client.wait(RequestClass::Reserved).await.unwrap();
        assert_eq!(Instant::now() - started, Duration::from_secs(3));
        assert_eq!(pool.cooldown_remaining(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cooldown_longer_than_the_sleep_cap_refuses_at_once() {
        let pool = pool().with_max_cooldown_sleep(Duration::from_secs(10));
        pool.hold_for(Duration::from_secs(11));
        let started = Instant::now();
        assert_eq!(
            pool.wait(RequestClass::Reserved).await,
            Err(CooldownActive {
                remaining: Duration::from_secs(11)
            })
        );
        assert_eq!(Instant::now(), started, "refused without sleeping");
        pool.hold_for(Duration::from_secs(2));
        assert_eq!(
            pool.cooldown_remaining(),
            Some(Duration::from_secs(11)),
            "a shorter wait never shortens the cooldown"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cooldown_extended_during_a_sleep_is_waited_for_again() {
        let pool = std::sync::Arc::new(pool());
        pool.hold_for(Duration::from_secs(2));
        let extender = std::sync::Arc::clone(&pool);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            extender.hold_for(Duration::from_secs(4));
        });
        let started = Instant::now();
        pool.wait(RequestClass::Reserved).await.unwrap();
        assert_eq!(Instant::now() - started, Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_set_by_hand_holds_routine_requests_and_never_shortens() {
        let pool = pool();
        pool.pause_for(Duration::from_secs(30));
        pool.pause_for(Duration::from_secs(5));
        assert_eq!(pool.pause_remaining(), Some(Duration::from_secs(30)));
        assert_eq!(pool.cooldown_remaining(), None, "a pause is no cooldown");
        let started = Instant::now();
        pool.wait(RequestClass::Routine).await.unwrap();
        assert_eq!(Instant::now() - started, Duration::from_secs(30));
    }

    #[test]
    fn a_deadline_reached_exactly_now_is_no_longer_active() {
        let now = Instant::now();
        let mut deadline = Some(now);
        assert!(!extend_deadline(&mut deadline, now, Duration::from_secs(1)));
        assert_eq!(remaining(Some(now), now), None);
    }

    #[test]
    fn a_pool_reports_its_settings() {
        let pool = pool().with_max_cooldown_sleep(Duration::from_secs(30));
        assert_eq!(pool.name(), "test");
        assert_eq!(pool.window(), MINUTE);
        assert_eq!(pool.max_cooldown_sleep(), Duration::from_secs(30));
    }

    #[test]
    fn used_reads_the_current_window_by_this_hosts_clock() {
        let pool = pool();
        let before = Timestamp::now();
        pool.observe_used(30, before);
        let used = pool.used();
        let window = |at: Timestamp| window_start_ms(at.as_millisecond(), 60_000);
        // The minute may end between the two clock reads; then the report is rightly stale.
        if window(before) == window(Timestamp::now()) {
            assert_eq!(used, Some(30));
        }
    }

    #[test]
    fn a_report_from_a_new_window_replaces_the_last_windows_weight() {
        let pool = pool();
        let now = MINUTE_START_MS + 30_000;
        pool.observe_used(900, at(now - 120_000));
        pool.observe_used(12, at(now));
        assert_eq!(
            pool.used_at(now),
            Some(12),
            "the old window's higher weight does not carry over"
        );
    }

    #[test]
    fn a_report_sent_earlier_in_the_current_window_still_counts() {
        let pool = pool();
        pool.observe_used(30, at(MINUTE_START_MS));
        assert_eq!(pool.used_at(MINUTE_START_MS + 59_999), Some(30));
    }

    #[tokio::test(start_paused = true)]
    async fn a_report_from_the_last_window_pauses_until_its_slack_ends() {
        let pool = pool().with_clock_slack(Duration::from_secs(120));
        let now = Timestamp::now().as_millisecond();
        let last_window = window_start_ms(now, 60_000) - 1;
        pool.observe_used(1_000, Timestamp::from_millisecond(last_window).unwrap());
        let pause = pool
            .pause_remaining()
            .expect("the slack outlasts the window by two minutes");
        assert!(
            pause > Duration::from_secs(59) && pause <= Duration::from_secs(120),
            "{pause:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cooldown_equal_to_the_sleep_cap_is_slept_through() {
        let pool = pool().with_max_cooldown_sleep(Duration::from_secs(10));
        pool.hold_for(Duration::from_secs(10));
        let started = Instant::now();
        pool.wait(RequestClass::Reserved).await.unwrap();
        assert_eq!(Instant::now() - started, Duration::from_secs(10));
    }

    #[test]
    fn a_zero_limit_is_ignored() {
        let pool = pool();
        pool.set_limit(0);
        assert_eq!(pool.limit(), 1_000);
        pool.set_limit(6_000);
        assert_eq!(pool.limit(), 6_000);
    }

    #[test]
    #[should_panic(expected = "limit must be above 0")]
    fn a_zero_limit_at_construction_panics() {
        let _ = RequestWeightPool::new("test", 0, MINUTE);
    }

    #[test]
    #[should_panic(expected = "percentage from 1 to 100")]
    fn a_pause_threshold_over_100_percent_panics() {
        let _ = pool().with_pause_percent(101);
    }
}
