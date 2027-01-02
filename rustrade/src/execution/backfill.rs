//! Reading the fills an account stream missed while it was down.
//!
//! When the execution manager reopens an account stream that ended, fills made in between never
//! reach the engine. This module reads that span through
//! [`fetch_trades`](rustrade_execution::client::ExecutionClient::fetch_trades) so the manager can deliver those fills before the new
//! snapshot, and report what it could not read as a [`FillRecoveryGap`].
//!
//! The span starts at a watermark: the last moment the manager knows it was in sync, less an
//! overlap, so a fill made right at the edge is read twice rather than missed. Reading a fill
//! twice is harmless because the manager drops duplicates with an
//! [`AccountEventDeduper`](rustrade_execution::client::dedup::AccountEventDeduper).
//!
//! The venue reads the span on its own clock, which can differ from this host's. So the span is
//! placed on the venue's clock, as a
//! [`VenueClock`] estimates it from the
//! times the venue stamped on the fills delivered, counted on from there on tokio's monotonic
//! clock. A step of this
//! host's wall clock, before the stream ended or while it was down, does not move the span.

use jiff::{SignedDuration, Timestamp};
use rustrade_execution::{
    AccountConnection, AccountEvent, AccountEventKind,
    client::venue_clock::{HostMoment, VenueClock},
    error::UnindexedClientError,
    fill_recovery::{FillRecoveryFailure, FillRecoveryGap, FillRecoveryScope},
    trade::{TimeSource, Trade, TradesRead},
};
use rustrade_instrument::{
    asset::name::AssetNameExchange, instrument::name::InstrumentNameExchange,
};
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};
use tokio::time::Instant;

/// Reads of the fills missed across a re-opened account stream: what to read and how much effort
/// to spend. [`Default`] is the one in
/// [`AccountStreamOptions::default`](super::manager::AccountStreamOptions), which
/// [`ExecutionBuilder::add_live`](super::builder::ExecutionBuilder::add_live) uses.
///
/// Recovery is on whenever the manager reopens a stream. It never blocks the reopening: a read
/// that fails or runs out of budget is reported in-band as a
/// [`FillRecoveryGaveUp`](AccountEventKind::FillRecoveryGaveUp) and the stream still opens.
///
/// Built from [`Default`] and the `with_*` methods, so fields can be added without a breaking
/// change. Venues differ in how many fills one call returns and how long they keep them, so the
/// budget is set per venue.
///
/// A field missing from its serialised form takes its default, so a form written before a field
/// was added still loads. Each [`Duration`] is serialised as `secs` and `nanos`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(default)]
pub struct FillRecoveryConfig {
    /// How far before the watermark the read starts. Covers the delay between a fill and its
    /// delivery, so a fill delivered just before the stream ended is read again, not missed.
    pub overlap: Duration,
    /// The difference between this host's clock and the venue's that is allowed for without
    /// a warning, and the margin for it where it cannot be measured:
    /// - Once a fill has been delivered, the venue's clock is estimated from the time it stamped
    ///   on it, and the read is placed on that clock. A difference beyond this allowance is
    ///   logged as a warning at each reopening, and the read still covers it.
    /// - Before any fill, the venue's clock is unknown, and the read starts this much before the
    ///   local time the last event arrived. A host clock further ahead of the venue's than this
    ///   can then miss fills.
    /// - The read runs this much past the later of the local time and the venue's estimated
    ///   time, to cover a venue clock ahead of the estimate. A fill it reads that the new stream
    ///   also delivers is delivered once.
    pub max_clock_skew: Duration,
    /// The time the whole read may take, across all its calls. Measured on the tokio clock, not
    /// on the manager's [`Clock`](super::manager::Clock).
    pub read_timeout: Duration,
    /// The most calls to `fetch_trades` one read makes; at least one call is always made.
    pub max_pages: u32,
    /// The longest span one read covers. What lies further back is reported as a gap, not read.
    pub max_span: Duration,
}

impl Default for FillRecoveryConfig {
    fn default() -> Self {
        Self {
            overlap: Duration::from_secs(2),
            max_clock_skew: Duration::from_secs(30),
            read_timeout: Duration::from_secs(30),
            max_pages: 20,
            max_span: Duration::from_secs(24 * 60 * 60),
        }
    }
}

impl FillRecoveryConfig {
    /// Sets [`overlap`](Self::overlap).
    #[must_use]
    pub const fn with_overlap(self, overlap: Duration) -> Self {
        Self { overlap, ..self }
    }

    /// Sets [`max_clock_skew`](Self::max_clock_skew).
    #[must_use]
    pub const fn with_max_clock_skew(self, max_clock_skew: Duration) -> Self {
        Self {
            max_clock_skew,
            ..self
        }
    }

    /// Sets [`read_timeout`](Self::read_timeout).
    #[must_use]
    pub const fn with_read_timeout(self, read_timeout: Duration) -> Self {
        Self {
            read_timeout,
            ..self
        }
    }

    /// Sets [`max_pages`](Self::max_pages).
    #[must_use]
    pub const fn with_max_pages(self, max_pages: u32) -> Self {
        Self { max_pages, ..self }
    }

    /// Sets [`max_span`](Self::max_span).
    #[must_use]
    pub const fn with_max_span(self, max_span: Duration) -> Self {
        Self { max_span, ..self }
    }
}

/// The last moment the manager knows its account stream was in sync with the venue, from what it
/// has delivered.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Watermark {
    /// When this host last received an event, or opened the stream before any arrived: by the
    /// manager's clock, and on tokio's monotonic clock.
    last: HostMoment,
    /// The venue's clock, from the times it stamped on the fills delivered.
    venue: VenueClock,
}

impl Watermark {
    /// A stream opened at `now`, read at `instant` on tokio's clock, with nothing delivered yet.
    pub(crate) fn opened(now: Timestamp, instant: Instant) -> Self {
        Self {
            last: HostMoment::new(now, instant),
            venue: VenueClock::new(),
        }
    }

    /// Records an event delivered at `now`, read at `instant` on tokio's clock.
    ///
    /// A [`StreamTerminated`](AccountEventKind::StreamTerminated) is not a sign of sync but the
    /// end of it: the stream can have lost events before it says so, as on a lagged buffer, so it
    /// leaves the watermark where the last event before it put it. A client that reports its
    /// connection [`Lost`](AccountConnection::Lost) is in the same position, so that leaves it too.
    /// Other events lost while the stream stays open are not seen here.
    ///
    /// A fill's time is the only one taken for the venue's clock, as some clients stamp other
    /// events with this host's time. A fill whose [`time_source`](Trade::time_source) is
    /// [`TimeSource::Host`] is not taken: its time is this host's, filled in for a fill the venue
    /// sent without one, and would read as a venue clock skewed as far as this host's is. A fill
    /// stamped `max_span` or more before `now` is not taken either: it is an old fill delivered
    /// late, such as one a venue replays on subscribing, and a read placed by it would start
    /// further back than any read covers. A replayed fill younger than that is taken, because it
    /// cannot be told apart from a venue clock that far behind. Until a fill delivered on time
    /// replaces it, each read starts as far back as its stamp, and the clock difference it implies
    /// is warned of. The read is longer, but misses nothing. The same holds for the fills a
    /// client redelivers after reconnecting by itself, such as those its own recovery reads or
    /// those a venue's resubscription snapshot carries: each is older than the venue's clock when
    /// it arrives, so it never displaces a sample delivered on time.
    pub(crate) fn delivered<K, A, I>(
        &mut self,
        now: Timestamp,
        instant: Instant,
        event: &AccountEvent<K, A, I>,
        config: &FillRecoveryConfig,
    ) {
        match &event.kind {
            AccountEventKind::StreamTerminated(_)
            | AccountEventKind::Connection(AccountConnection::Lost) => return,
            AccountEventKind::Trade(trade) if trade.time_source == TimeSource::Venue => {
                let recent = to_delta(config.max_span)
                    .is_none_or(|span| now.duration_since(trade.time_exchange) < span);
                if recent {
                    self.venue.observe(trade.time_exchange, instant);
                }
            }
            _ => {}
        }
        self.last = HostMoment::new(now, instant);
    }

    /// Where a read to cover everything missed starts, less `overlap`.
    ///
    /// The venue's time when the last event arrived, as estimated from the fills delivered, or
    /// the local time it arrived if that is earlier, as on a local clock behind the venue's or a
    /// simulated one. With no fill delivered the venue's clock is unknown, and the read starts
    /// `max_clock_skew` before the local time instead.
    pub(crate) fn read_from(&self, config: &FillRecoveryConfig) -> Timestamp {
        let bound = self
            .venue
            .span_start(self.last)
            .unwrap_or_else(|| earlier(self.last.time, config.max_clock_skew));
        earlier(bound, config.overlap)
    }

    /// Where a read started at `now`, read at `instant` on tokio's clock, ends: `max_clock_skew`
    /// past the latest of `now`, the venue's estimated time, and the local time of the last event
    /// counted on to `instant` on tokio's clock. So neither a local clock behind the venue's nor
    /// one stepped back since the last event cuts the read short, with or without a fill.
    pub(crate) fn read_to(
        &self,
        now: Timestamp,
        instant: Instant,
        config: &FillRecoveryConfig,
    ) -> Timestamp {
        let end = self
            .venue
            .span_end(self.last, HostMoment::new(now, instant));
        later(end, config.max_clock_skew)
    }

    /// How far this host's clock leads the venue's at `now`, read at `instant` on tokio's clock,
    /// when that is beyond `max_clock_skew` either way, or `None` within it or with no fill
    /// delivered.
    ///
    /// A lead is overstated by the delivery delay of the fill it was measured from, never
    /// understated, so a host clock behind the venue's is reported only when it is surely beyond
    /// the allowance. A replayed fill taken for the venue's clock (see
    /// [`delivered`](Self::delivered)) overstates it by its age.
    pub(crate) fn skew_beyond_allowance(
        &self,
        now: Timestamp,
        instant: Instant,
        config: &FillRecoveryConfig,
    ) -> Option<SignedDuration> {
        let lead = self.venue.host_lead(now, instant)?;
        let allowance = to_delta(config.max_clock_skew)?;
        (lead.abs() > allowance).then_some(lead)
    }
}

/// `duration` as a [`SignedDuration`], or `None` beyond its range.
fn to_delta(duration: Duration) -> Option<SignedDuration> {
    SignedDuration::try_from(duration).ok()
}

/// `duration` after `time`, or the latest time held if that is beyond it.
fn later(time: Timestamp, duration: Duration) -> Timestamp {
    to_delta(duration)
        .and_then(|delta| time.checked_add(delta).ok())
        .unwrap_or(Timestamp::MAX)
}

/// `duration` before `time`, or the earliest time held if that is beyond it.
fn earlier(time: Timestamp, duration: Duration) -> Timestamp {
    to_delta(duration)
        .and_then(|delta| time.checked_sub(delta).ok())
        .unwrap_or(Timestamp::MIN)
}

/// What one [`backfill`] read: the fills it got, oldest first, and the spans it gave up on.
#[derive(Debug)]
pub(crate) struct Backfill {
    pub(crate) trades: Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    pub(crate) gaps: Vec<FillRecoveryGap<InstrumentNameExchange>>,
}

/// Reads `[start, end]` within `config`'s budget, one call of `fetch(from, to)` per page: the
/// client's [`fetch_trades`](rustrade_execution::client::ExecutionClient::fetch_trades) for
/// `instruments`. An empty `instruments` means every instrument.
///
/// Never fails: whatever it could not read is a gap in the result, so the caller reopens the
/// stream either way.
pub(crate) async fn backfill<Fetch, Fut>(
    mut fetch: Fetch,
    instruments: &[InstrumentNameExchange],
    start: Timestamp,
    end: Timestamp,
    config: &FillRecoveryConfig,
) -> Backfill
where
    Fetch: FnMut(Timestamp, Timestamp) -> Fut,
    Fut: Future<
        Output = Result<
            TradesRead<AssetNameExchange, InstrumentNameExchange>,
            UnindexedClientError,
        >,
    >,
{
    let deadline = Instant::now() + config.read_timeout;
    let scope = || {
        if instruments.is_empty() {
            FillRecoveryScope::AllInstruments
        } else {
            FillRecoveryScope::Instruments(instruments.to_vec())
        }
    };
    let gap = |start, end, reason| FillRecoveryGap::new(scope(), start, end, 1, reason);

    let mut result = Backfill {
        trades: Vec::new(),
        gaps: Vec::new(),
    };

    let oldest = to_delta(config.max_span)
        .and_then(|span| end.checked_sub(span).ok())
        .unwrap_or(start);
    let mut cursor = if start < oldest {
        result.gaps.push(gap(
            start,
            oldest - SignedDuration::from_millis(1),
            FillRecoveryFailure::SpanLimit {
                max_span_secs: config.max_span.as_secs(),
            },
        ));
        oldest
    } else {
        start
    };

    let mut pages = 0;
    loop {
        pages += 1;
        let read = match tokio::time::timeout_at(deadline, fetch(cursor, end)).await {
            Ok(Ok(read)) => read,
            Ok(Err(error)) => {
                result.gaps.push(gap(
                    cursor,
                    end,
                    FillRecoveryFailure::Request(error.to_string()),
                ));
                break;
            }
            Err(_) => {
                result.gaps.push(gap(
                    cursor,
                    end,
                    FillRecoveryFailure::TimedOut {
                        timeout_secs: config.read_timeout.as_secs(),
                    },
                ));
                break;
            }
        };

        if pages == 1
            && let Some(held_since) = read.held_since.filter(|held| *held > cursor)
        {
            result.gaps.push(gap(
                cursor,
                (held_since - SignedDuration::from_millis(1)).max(cursor),
                FillRecoveryFailure::VenueRetention { held_since },
            ));
        }

        result.trades.extend(read.trades);

        let Some(resume) = read.resume else { break };
        if resume <= cursor {
            // A call that read on from `cursor` and came back no further is not progress.
            result.gaps.push(gap(
                cursor,
                end,
                FillRecoveryFailure::Truncated {
                    fills_read: result.trades.len(),
                },
            ));
            break;
        }
        cursor = resume;
        if pages >= config.max_pages {
            result.gaps.push(gap(
                cursor,
                end,
                FillRecoveryFailure::PageLimit {
                    max_pages: config.max_pages,
                },
            ));
            break;
        }
    }

    result.trades.sort_by_key(|trade| trade.time_exchange);
    result
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::{SignedDuration, Timestamp};
    use rust_decimal::Decimal;
    use rustrade_execution::{
        order::id::{OrderId, StrategyId},
        trade::{AssetFees, TradeId},
    };
    use rustrade_instrument::Side;
    use std::{collections::VecDeque, sync::Mutex};

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(1_800_000_000 + secs).unwrap()
    }

    fn trade(id: &str, secs: i64) -> Trade<AssetNameExchange, InstrumentNameExchange> {
        Trade::new(
            TradeId::new(id),
            OrderId::new("o"),
            InstrumentNameExchange::new("btc_usdt"),
            StrategyId::unknown(),
            at(secs),
            Side::Buy,
            Decimal::ONE,
            Decimal::ONE,
            None,
            AssetFees::new(AssetNameExchange::from("usdt"), Decimal::ZERO, None),
        )
    }

    /// When every read in these tests runs.
    const NOW: i64 = 100;

    type Read = Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError>;

    /// Runs `backfill` against scripted answers, returning the result and each call's `from`.
    async fn run(
        answers: Vec<Read>,
        start: i64,
        config: &FillRecoveryConfig,
    ) -> (Backfill, Vec<Timestamp>) {
        let answers = Mutex::new(VecDeque::from(answers));
        let calls = Mutex::new(Vec::new());
        let result = backfill(
            |from, _| {
                calls.lock().unwrap().push(from);
                let answer = answers.lock().unwrap().pop_front();
                async move { answer.expect("a call beyond the scripted answers") }
            },
            &[InstrumentNameExchange::new("btc_usdt")],
            at(start),
            at(NOW),
            config,
        )
        .await;
        (result, calls.into_inner().unwrap())
    }

    #[tokio::test]
    async fn a_complete_read_returns_its_trades_oldest_first_and_no_gap() {
        let read = TradesRead::complete(vec![trade("b", 20), trade("a", 10)]);

        let (result, calls) = run(vec![Ok(read)], 0, &FillRecoveryConfig::default()).await;

        assert_eq!(calls, [at(0)]);
        let ids = result
            .trades
            .iter()
            .map(|t| t.id.0.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["a", "b"]);
        assert!(result.gaps.is_empty());
    }

    #[tokio::test]
    async fn a_read_that_stops_at_its_bound_reads_on_from_resume() {
        let first = TradesRead::new(vec![trade("a", 10)], Some(at(10)));
        let second = TradesRead::complete(vec![trade("b", 30)]);

        let (result, calls) = run(
            vec![Ok(first), Ok(second)],
            0,
            &FillRecoveryConfig::default(),
        )
        .await;

        assert_eq!(calls, [at(0), at(10)]);
        assert_eq!(result.trades.len(), 2);
        assert!(result.gaps.is_empty());
    }

    #[tokio::test]
    async fn a_read_that_does_not_advance_is_a_truncated_gap() {
        let stuck = TradesRead::new(vec![trade("a", 0)], Some(at(0)));

        let (result, calls) = run(vec![Ok(stuck)], 0, &FillRecoveryConfig::default()).await;

        assert_eq!(calls.len(), 1);
        assert_eq!(result.trades.len(), 1);
        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!((gap.start, gap.end), (at(0), at(100)));
        assert_eq!(gap.reason, FillRecoveryFailure::Truncated { fills_read: 1 });
    }

    #[tokio::test]
    async fn the_page_limit_leaves_the_unread_rest_as_a_gap() {
        let page = |resume| Ok(TradesRead::new(vec![], Some(at(resume))));
        let config = FillRecoveryConfig {
            max_pages: 2,
            ..FillRecoveryConfig::default()
        };

        let (result, calls) = run(vec![page(10), page(20)], 0, &config).await;

        assert_eq!(calls, [at(0), at(10)]);
        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!((gap.start, gap.end), (at(20), at(100)));
        assert_eq!(gap.reason, FillRecoveryFailure::PageLimit { max_pages: 2 });
    }

    #[tokio::test]
    async fn a_failed_call_is_a_gap_from_where_it_read_and_keeps_what_was_read() {
        let first = Ok(TradesRead::new(vec![trade("a", 10)], Some(at(10))));
        let failed = Err(UnindexedClientError::Internal("boom".into()));

        let (result, _) = run(vec![first, failed], 0, &FillRecoveryConfig::default()).await;

        assert_eq!(result.trades.len(), 1);
        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!((gap.start, gap.end), (at(10), at(100)));
        assert!(matches!(&gap.reason, FillRecoveryFailure::Request(m) if m.contains("boom")));
        assert_eq!(gap.attempts, 1);
    }

    #[tokio::test]
    async fn a_span_older_than_the_maximum_is_a_gap_and_the_rest_is_read() {
        let config = FillRecoveryConfig {
            max_span: Duration::from_secs(60),
            ..FillRecoveryConfig::default()
        };

        let (result, calls) = run(vec![Ok(TradesRead::complete(vec![]))], 0, &config).await;

        assert_eq!(calls, [at(40)]);
        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!(
            (gap.start, gap.end),
            (at(0), at(40) - SignedDuration::from_millis(1))
        );
        assert_eq!(
            gap.reason,
            FillRecoveryFailure::SpanLimit { max_span_secs: 60 }
        );
    }

    #[tokio::test]
    async fn fills_the_venue_no_longer_holds_are_a_gap_before_held_since() {
        let read = TradesRead::complete(vec![trade("a", 50)]).with_held_since(Some(at(40)));

        let (result, _) = run(vec![Ok(read)], 0, &FillRecoveryConfig::default()).await;

        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!(
            (gap.start, gap.end),
            (at(0), at(40) - SignedDuration::from_millis(1))
        );
        assert_eq!(
            gap.reason,
            FillRecoveryFailure::VenueRetention { held_since: at(40) }
        );
        assert_eq!(result.trades.len(), 1);
    }

    #[tokio::test]
    async fn a_held_since_less_than_a_millisecond_after_the_start_is_a_gap_of_that_moment() {
        let held_since = at(0) + SignedDuration::from_micros(500);
        let read = TradesRead::complete(vec![]).with_held_since(Some(held_since));

        let (result, _) = run(vec![Ok(read)], 0, &FillRecoveryConfig::default()).await;

        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!((gap.start, gap.end), (at(0), at(0)));
    }

    #[tokio::test]
    async fn a_held_since_at_or_before_the_start_is_no_gap() {
        let read = TradesRead::complete(vec![]).with_held_since(Some(at(0)));

        let (result, _) = run(vec![Ok(read)], 0, &FillRecoveryConfig::default()).await;

        assert!(result.gaps.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_outlasts_the_timeout_is_a_timed_out_gap() {
        let config = FillRecoveryConfig {
            read_timeout: Duration::from_secs(5),
            ..FillRecoveryConfig::default()
        };

        let result = backfill(
            |_, _| std::future::pending::<Read>(),
            &[],
            at(0),
            at(NOW),
            &config,
        )
        .await;

        let [gap] = result.gaps.as_slice() else {
            panic!("one gap, got {:?}", result.gaps)
        };
        assert_eq!(
            gap.reason,
            FillRecoveryFailure::TimedOut { timeout_secs: 5 }
        );
        assert_eq!(gap.scope, FillRecoveryScope::AllInstruments);
    }

    fn fill(secs: i64) -> AccountEvent<usize, usize, usize> {
        AccountEvent {
            exchange: 0usize,
            kind: AccountEventKind::Trade(Trade::new(
                TradeId::new("t"),
                OrderId::new("o"),
                0,
                StrategyId::unknown(),
                at(secs),
                Side::Buy,
                Decimal::ONE,
                Decimal::ONE,
                None,
                AssetFees::new(0, Decimal::ZERO, None),
            )),
        }
    }

    /// An event that carries no time of the venue's.
    fn snapshot() -> AccountEvent<usize, usize, usize> {
        AccountEvent {
            exchange: 0usize,
            kind: AccountEventKind::Snapshot(rustrade_execution::AccountSnapshot::new(
                0,
                vec![],
                vec![],
            )),
        }
    }

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// The venue's time `secs` after the sample stamped `stamped`, less the 100 ppm drift
    /// allowance.
    fn counted_on(stamped: i64, secs: u64) -> Timestamp {
        let elapsed = Duration::from_secs(secs);
        at(stamped) + (elapsed - elapsed / 10_000)
    }

    #[test]
    fn with_no_fill_delivered_the_read_starts_the_skew_allowance_before_the_receipt_time() {
        let config = FillRecoveryConfig::default();

        let watermark = Watermark::opened(at(100), Instant::now());

        assert_eq!(watermark.read_from(&config), at(100 - 30 - 2));
    }

    /// The issue this watermark exists for: a host clock 190 s ahead of the venue's, far beyond
    /// the 30 s allowance, still places the read on the venue's clock.
    #[test]
    fn a_host_clock_ahead_of_the_venue_beyond_the_allowance_reads_from_the_venues_time() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(200), base);

        watermark.delivered(at(200), base, &fill(10), &config);
        // The last event, 5 s later, carries no venue time.
        watermark.delivered(at(205), base + secs(5), &snapshot(), &config);

        assert_eq!(watermark.read_from(&config), counted_on(10, 5) - secs(2));
    }

    #[test]
    fn a_host_clock_behind_the_venue_reads_from_the_receipt_time() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(0), base);

        watermark.delivered(at(0), base, &fill(500), &config);

        assert_eq!(watermark.read_from(&config), at(0) - secs(2));
    }

    #[test]
    fn a_host_clock_stepped_forward_after_the_last_event_does_not_move_the_start() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(100), base);
        watermark.delivered(at(100), base, &fill(100), &config);

        // The read is placed after the host clock jumped an hour ahead.
        let start = watermark.read_from(&config);

        assert_eq!(start, at(98));
        assert_eq!(
            watermark.read_to(at(3_700), base + secs(10), &config),
            at(3_700) + secs(30)
        );
    }

    /// The issue's second case: the host clock steps back before the reconnect, so its "now" is
    /// before the outage ended. The read still runs past the venue's time, here 50 s ahead of the
    /// host's even before the step.
    #[test]
    fn a_host_clock_stepped_back_before_the_reconnect_still_reads_to_the_venues_time() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(100), base);
        watermark.delivered(at(100), base, &fill(150), &config);

        // 60 s later the host clock reads 100 s earlier than at the fill.
        let end = watermark.read_to(at(0), base + secs(60), &config);

        assert_eq!(end, counted_on(150, 60) + secs(30));
        assert!(end > at(210), "{end} ends before the venue's 210");
    }

    /// With no fill the venue's clock is unknown, but the host's own time is counted on from the
    /// last event on tokio's clock, so a step back since then does not end the read early.
    #[test]
    fn with_no_fill_delivered_a_host_clock_stepped_back_still_reads_past_the_outage() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(100), base);
        watermark.delivered(at(100), base, &snapshot(), &config);

        // 60 s later the host clock reads 100 s earlier than at the last event.
        assert_eq!(
            watermark.read_to(at(0), base + secs(60), &config),
            at(160 + 30)
        );
    }

    #[test]
    fn an_allowance_beyond_the_time_range_saturates_rather_than_panics() {
        let config = FillRecoveryConfig::default()
            .with_max_clock_skew(Duration::MAX)
            .with_overlap(Duration::MAX);
        let base = Instant::now();
        let watermark = Watermark::opened(at(100), base);

        assert_eq!(watermark.read_from(&config), Timestamp::MIN);
        assert_eq!(watermark.read_to(at(100), base, &config), Timestamp::MAX);
    }

    #[test]
    fn with_no_fill_delivered_the_read_ends_the_allowance_past_now() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let watermark = Watermark::opened(at(100), base);

        assert_eq!(
            watermark.read_to(at(150), base + secs(50), &config),
            at(180)
        );
    }

    #[test]
    fn a_fill_stamped_the_span_back_is_not_taken_for_the_venues_clock() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(100_000), base);

        // Exactly a day old: a replayed fill, not a venue clock a day behind.
        watermark.delivered(at(100_000), base, &fill(100_000 - 86_400), &config);

        assert_eq!(watermark.read_from(&config), at(100_000 - 30 - 2));
    }

    /// A fill stamped with this host's time, for one the venue sent without a time, says nothing
    /// of the venue's clock: the read starts as with no fill delivered.
    #[test]
    fn a_fill_stamped_with_this_hosts_time_is_not_taken_for_the_venues_clock() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(200), base);
        let mut host_stamped = fill(10);
        if let AccountEventKind::Trade(trade) = host_stamped.kind {
            host_stamped.kind = AccountEventKind::Trade(trade.with_time_source(TimeSource::Host));
        }

        watermark.delivered(at(200), base, &host_stamped, &config);

        assert_eq!(watermark.read_from(&config), at(200 - 30 - 2));
    }

    #[test]
    fn a_fill_stamped_just_within_the_span_is_taken_for_the_venues_clock() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(100_000), base);

        watermark.delivered(at(100_000), base, &fill(100_000 - 86_399), &config);

        assert_eq!(watermark.read_from(&config), at(100_000 - 86_399 - 2));
    }

    #[test]
    fn delivering_an_event_moves_the_receipt_time_on_both_clocks() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(0), base);

        watermark.delivered(at(100), base + secs(1), &snapshot(), &config);

        assert_eq!(watermark.last, HostMoment::new(at(100), base + secs(1)));
    }

    #[test]
    fn a_stream_terminated_leaves_the_watermark_where_it_was() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(0), base);
        let terminated = AccountEvent {
            exchange: 0usize,
            kind: AccountEventKind::<usize, usize, usize>::StreamTerminated(
                rustrade_execution::error::StreamTerminationReason::Error("lagged".to_owned()),
            ),
        };

        watermark.delivered(at(100), base + secs(1), &terminated, &config);

        assert_eq!(watermark.last, HostMoment::new(at(0), base));
        assert_eq!(watermark.venue, VenueClock::new());
    }

    /// The client found the loss some time after its last event, so a read after the stream ends
    /// starts at that event. Once the connection is restored, what came before is recovered.
    #[test]
    fn a_lost_connection_leaves_the_watermark_and_a_restored_one_moves_it() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(0), base);
        let report = |connection| AccountEvent {
            exchange: 0usize,
            kind: AccountEventKind::<usize, usize, usize>::Connection(connection),
        };

        let lost = report(AccountConnection::Lost);
        watermark.delivered(at(100), base + secs(1), &lost, &config);
        assert_eq!(watermark.last, HostMoment::new(at(0), base));

        let restored = report(AccountConnection::Restored);
        watermark.delivered(at(200), base + secs(2), &restored, &config);
        assert_eq!(watermark.last, HostMoment::new(at(200), base + secs(2)));
    }

    #[test]
    fn the_skew_warning_fires_above_the_allowance_and_not_at_or_below_it() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let mut watermark = Watermark::opened(at(0), base);
        watermark.delivered(at(0), base, &fill(100), &config);
        let beyond = |host: i64| watermark.skew_beyond_allowance(at(host), base, &config);

        assert_eq!(beyond(131), Some(SignedDuration::from_secs(31)));
        assert_eq!(beyond(130), None);
        assert_eq!(beyond(100), None);
        assert_eq!(beyond(70), None);
        assert_eq!(beyond(69), Some(SignedDuration::from_secs(-31)));
    }

    #[test]
    fn with_no_fill_delivered_no_skew_is_reported() {
        let config = FillRecoveryConfig::default();
        let base = Instant::now();
        let watermark = Watermark::opened(at(0), base);

        assert_eq!(
            watermark.skew_beyond_allowance(at(10_000), base, &config),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_finishes_within_the_timeout_is_not_a_gap() {
        let config = FillRecoveryConfig {
            read_timeout: Duration::from_secs(5),
            ..FillRecoveryConfig::default()
        };

        let result = backfill(
            |_, _| async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(TradesRead::complete(vec![trade("a", 10)]))
            },
            &[],
            at(0),
            at(NOW),
            &config,
        )
        .await;

        assert_eq!(result.trades.len(), 1);
        assert!(result.gaps.is_empty());
    }

    #[tokio::test]
    async fn a_span_exactly_the_maximum_long_is_read_whole_with_no_gap() {
        let config = FillRecoveryConfig {
            max_span: Duration::from_secs(100),
            ..FillRecoveryConfig::default()
        };

        let (result, calls) = run(vec![Ok(TradesRead::complete(vec![]))], 0, &config).await;

        assert_eq!(calls, [at(0)]);
        assert!(result.gaps.is_empty());
    }

    #[test]
    fn the_config_serialises_each_duration_as_secs_and_nanos_and_loads_a_partial_form() {
        let config = FillRecoveryConfig::default();
        let json = serde_json::to_value(config).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "overlap": { "secs": 2, "nanos": 0 },
                "max_clock_skew": { "secs": 30, "nanos": 0 },
                "read_timeout": { "secs": 30, "nanos": 0 },
                "max_pages": 20,
                "max_span": { "secs": 86_400, "nanos": 0 },
            })
        );
        assert_eq!(
            serde_json::from_value::<FillRecoveryConfig>(json).unwrap(),
            config
        );

        let partial: FillRecoveryConfig =
            serde_json::from_value(serde_json::json!({ "max_pages": 3 })).unwrap();
        assert_eq!(partial, config.with_max_pages(3));
    }

    #[test]
    fn the_setters_set_only_their_field() {
        let second = Duration::from_secs(1);
        let base = FillRecoveryConfig::default();
        assert_eq!(
            base.with_overlap(second),
            FillRecoveryConfig {
                overlap: second,
                ..base
            }
        );
        assert_eq!(
            base.with_max_clock_skew(second),
            FillRecoveryConfig {
                max_clock_skew: second,
                ..base
            }
        );
        assert_eq!(
            base.with_read_timeout(second),
            FillRecoveryConfig {
                read_timeout: second,
                ..base
            }
        );
        assert_eq!(
            base.with_max_pages(3),
            FillRecoveryConfig {
                max_pages: 3,
                ..base
            }
        );
        assert_eq!(
            base.with_max_span(second),
            FillRecoveryConfig {
                max_span: second,
                ..base
            }
        );
    }
}
