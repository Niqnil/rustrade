//! Settling a request whose outcome is unknown by looking its order up at the venue.
//!
//! A request whose answer is lost, or whose answer does not say what became of the order, leaves
//! the order's state unknown. Guessing either way is wrong: an open taken as failed may be live, a
//! cancel taken as refused may have cancelled the order, and a cancel answered "not live" may have
//! met an order that filled. The venue knows, so the order is looked up by its client order id
//! with [`OrderStatusClient::fetch_order_status`], as an [`UnknownOutcomeLookup`] says.
//!
//! [`settle_cancel`] does this for a cancel, for a caller that sends cancels itself, outside an
//! execution manager; [`look_up_cancel`] is its lookup alone. [`look_up_order`] is the loop both
//! are built on, for other requests.

use crate::{
    client::{OrderStatusClient, VenueOrderStatus},
    error::{ConnectivityError, UnindexedClientError, UnindexedOrderError},
    order::{Order, UnindexedInactiveOrder, UnindexedOrderKey, state::Cancelled, state::Open},
};
use rustrade_instrument::{exchange::ExchangeId, instrument::name::InstrumentNameExchange};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, warn};

/// How a request whose outcome is unknown is settled by looking its order up at the venue.
/// [`Default`] is the policy the engine's execution manager uses unless told otherwise.
///
/// # Why a lookup
/// A request that times out, or fails with a connectivity error, may still have reached the
/// venue (see
/// [`OrderError::is_outcome_unknown`](crate::error::OrderError::is_outcome_unknown) for an open
/// and [`OrderError::is_cancel_outcome_unknown`](crate::error::OrderError::is_cancel_outcome_unknown)
/// for a cancel). Rather than guess, the order is looked up by its client order id with
/// [`OrderStatusClient::fetch_order_status`], waiting [`first_delay`](Self::first_delay) before the
/// first lookup and twice as long before each later one. The first answer that settles the request
/// ends the lookups.
///
/// # Concluding from what the venue does not show
/// A venue may take a moment to show what it has just done: to list an order it has just
/// accepted, or to stop listing one it has just cancelled. So one answer that shows nothing of the
/// request proves nothing. The lookups conclude from such answers (an open never placed, an amend
/// or a cancel not made) only after [`unknowns_to_conclude`](Self::unknowns_to_conclude) of them in
/// a row, each received at least [`grace`](Self::grace) after the request was handed to the client.
/// A failed lookup is not an answer: it never counts, and it breaks the run. Such an answer within
/// the grace period neither counts nor breaks the run.
///
/// So the conclusion is reachable only when the lookups that end after the grace period number at
/// least `unknowns_to_conclude`. A policy with fewer, as with `unknowns_to_conclude` above
/// `attempts`, never concludes it.
///
/// # When the lookups run out
/// After [`attempts`](Self::attempts) lookups with no conclusion, the request stays unsettled.
/// The engine's execution manager logs a warning and leaves the order in flight, for the engine's
/// in-flight deadline to flag; [`settle_cancel`] returns [`CancelSettlement::Unresolved`]. What to
/// do then is the caller's decision. `attempts` of zero turns the lookups off.
///
/// # What the lookups cost
/// Each lookup is one [`fetch_order_status`](OrderStatusClient::fetch_order_status), which by
/// default is two reads at the venue: its ended orders, then its open orders on the instrument.
/// They count against the venue's rate limit like any other request, and each order whose outcome
/// is unknown has its own lookups, so an outage that leaves many opens or cancels unanswered
/// multiplies them. A lookup the rate limit holds back past its timeout counts as failed. Where
/// that cost matters, lower `attempts`, or have the client override `fetch_order_status` with a
/// cheaper read.
///
/// Built from [`Default`] and the `with_*` methods, so fields can be added without a breaking
/// change. Venues differ in how late an order they accepted can show up, so the policy is set per
/// venue. Each [`Duration`] is serialised as `secs` and `nanos`; a missing field takes its default.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(default)]
pub struct UnknownOutcomeLookup {
    /// How many lookups to make at most.
    pub attempts: u32,
    /// The wait before the first lookup. Each later wait doubles the one before it.
    pub first_delay: Duration,
    /// How many answers in a row that show nothing of the request conclude it was not made. Zero
    /// is treated as one. Above [`attempts`](Self::attempts), the conclusion is never reached.
    pub unknowns_to_conclude: u32,
    /// How long after the request was handed to the client an answer that shows nothing of it
    /// starts to count. One longer than the lookups last leaves the conclusion out of reach.
    pub grace: Duration,
}

impl Default for UnknownOutcomeLookup {
    /// Five lookups, 1, 2, 4, 8 and 16 seconds apart, the first one second after the outcome
    /// came back unknown; three answers in a row that show nothing of the request, from five
    /// seconds after it was handed to the client, conclude it was not made.
    fn default() -> Self {
        Self {
            attempts: 5,
            first_delay: Duration::from_secs(1),
            unknowns_to_conclude: 3,
            grace: Duration::from_secs(5),
        }
    }
}

impl UnknownOutcomeLookup {
    /// Sets [`attempts`](Self::attempts).
    #[must_use]
    pub const fn with_attempts(self, attempts: u32) -> Self {
        Self { attempts, ..self }
    }

    /// Sets [`first_delay`](Self::first_delay).
    #[must_use]
    pub const fn with_first_delay(self, first_delay: Duration) -> Self {
        Self {
            first_delay,
            ..self
        }
    }

    /// Sets [`unknowns_to_conclude`](Self::unknowns_to_conclude).
    #[must_use]
    pub const fn with_unknowns_to_conclude(self, unknowns_to_conclude: u32) -> Self {
        Self {
            unknowns_to_conclude,
            ..self
        }
    }

    /// Sets [`grace`](Self::grace).
    #[must_use]
    pub const fn with_grace(self, grace: Duration) -> Self {
        Self { grace, ..self }
    }

    /// The longest the lookups can take in all, from the moment the outcome came back unknown,
    /// when each lookup is given up after `lookup_timeout`: the waits before each lookup, plus
    /// `lookup_timeout` for each.
    ///
    /// The engine's execution manager gives each lookup its `request_timeout`.
    pub fn longest(&self, lookup_timeout: Duration) -> Duration {
        // From lookup `u32::BITS` on, the wait stops doubling, so those lookups are summed at once
        // and a large `attempts` costs no more than a small one.
        let doubling = self.attempts.min(u32::BITS);
        let doubled = (0..doubling)
            .map(|attempt| self.delay(attempt).saturating_add(lookup_timeout))
            .fold(Duration::ZERO, Duration::saturating_add);
        let level = self
            .delay(u32::BITS)
            .saturating_add(lookup_timeout)
            .saturating_mul(self.attempts - doubling);
        doubled.saturating_add(level)
    }

    /// The wait before lookup number `attempt`, counting from zero: `first_delay` doubled
    /// `attempt` times, the factor capped at `u32::MAX`.
    fn delay(&self, attempt: u32) -> Duration {
        let factor = 2_u32.checked_pow(attempt).unwrap_or(u32::MAX);
        self.first_delay.saturating_mul(factor)
    }
}

/// What one lookup's answer means to [`look_up_order`], as the caller's reading of it says.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum LookupStep<T, U = ()> {
    /// The request is settled: the lookups end with this.
    Found(T),
    /// The answer shows nothing of the request yet: it counts towards the conclusion that the
    /// request was not made, once past the grace period. The last one counted is what
    /// [`LookupEnd::Concluded`] carries.
    Unknown(U),
    /// The answer says nothing either way: it neither counts nor breaks the run of `Unknown`s.
    Retry,
}

/// What [`look_up_order`] found.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum LookupEnd<T, U = ()> {
    /// A lookup settled the request.
    Found(T),
    /// As many `Unknown` answers in a row after the grace period as the policy asks: the request
    /// was not made. Carries the last of them.
    Concluded(U),
    /// The lookups ran out without settling the request.
    Exhausted,
}

/// Look the order under `key` up at the venue as `policy` says, reading each answer with `read`,
/// until one settles the request handed to the client at `sent`, or as many
/// [`Unknown`](LookupStep::Unknown) answers in a row after the grace period as the policy asks
/// conclude it was not made, or the lookups run out.
///
/// Each lookup is one [`OrderStatusClient::fetch_order_status`], given up after
/// `lookup_timeout`. A failed or timed-out lookup never counts as an answer, and breaks the run
/// of `Unknown`s. `request` names the request in the logs ("open", "cancel").
///
/// Needs a Tokio runtime with its timer. Holds nothing across its waits but its own count, so
/// dropping the future part way loses nothing but the lookups not yet made.
pub async fn look_up_order<Client, T, U>(
    client: &Client,
    key: &UnindexedOrderKey,
    sent: Instant,
    policy: UnknownOutcomeLookup,
    lookup_timeout: Duration,
    request: &'static str,
    read: impl Fn(VenueOrderStatus) -> LookupStep<T, U>,
) -> LookupEnd<T, U>
where
    Client: OrderStatusClient + Sync,
{
    let unknowns_to_conclude = policy.unknowns_to_conclude.max(1);
    let mut unknowns = 0;
    for attempt in 0..policy.attempts {
        tokio::time::sleep(policy.delay(attempt)).await;
        let status = tokio::time::timeout(lookup_timeout, client.fetch_order_status(key))
            .await
            .unwrap_or(Err(UnindexedClientError::Connectivity(
                ConnectivityError::Timeout,
            )));
        match status.map(&read) {
            Ok(LookupStep::Found(found)) => return LookupEnd::Found(found),
            Ok(LookupStep::Unknown(last)) if sent.elapsed() >= policy.grace => {
                unknowns += 1;
                debug!(
                    instrument = %key.instrument,
                    cid = %key.cid,
                    request,
                    unknowns,
                    "looked up an order whose request's outcome is unknown: no sign of the request yet"
                );
                if unknowns >= unknowns_to_conclude {
                    return LookupEnd::Concluded(last);
                }
            }
            // Too soon after the send to count: the venue may not yet show what it just did.
            Ok(LookupStep::Unknown(_) | LookupStep::Retry) => {}
            Err(error) => {
                warn!(
                    instrument = %key.instrument,
                    cid = %key.cid,
                    request,
                    attempt,
                    ?error,
                    "could not look up an order whose request's outcome is unknown"
                );
                unknowns = 0;
            }
        }
    }
    LookupEnd::Exhausted
}

/// What looking up the order of a cancel left unknown found. See [`look_up_cancel`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CancelLookup {
    /// The order has ended, as this says, with what filled before it ended: cancelled (by this
    /// cancel or otherwise), filled, expired or rejected.
    Ended(Box<UnindexedInactiveOrder>),
    /// The venue went on listing the order as live, in this state, past the grace period: the
    /// cancel was not made, and the order is working.
    StillLive(Box<Order<ExchangeId, InstrumentNameExchange, Open>>),
    /// The lookups ran out without settling the cancel, or the policy makes none. The venue
    /// either never answered or never listed the order, so it may be working or may have ended.
    Unresolved,
}

/// Look up the order under `key`, whose cancel was handed to the client at `sent` and answered
/// in a way that leaves unknown whether the order still works
/// ([`OrderError::is_cancel_outcome_unknown`](crate::error::OrderError::is_cancel_outcome_unknown):
/// a lost answer, or a venue answer that the order is not live without saying why), as `policy`
/// says, each lookup given up after `lookup_timeout`:
/// - found ended: [`Ended`](CancelLookup::Ended), with its fills, whoever ended it;
/// - listed live [`unknowns_to_conclude`](UnknownOutcomeLookup::unknowns_to_conclude) times in a
///   row after the [`grace`](UnknownOutcomeLookup::grace) period:
///   [`StillLive`](CancelLookup::StillLive), with the order as last listed. Listed live sooner,
///   it is asked about again, since the venue may not have applied the cancel yet;
/// - not listed at all: asked about again, never concluded, since the order was live before the
///   cancel and a venue that drops an order from both its listings does not say how it ended;
/// - the lookups run out: [`Unresolved`](CancelLookup::Unresolved). Never taken as cancelled.
///
/// [`settle_cancel`] calls this for such an answer and returns every other answer as it is.
///
/// # Caller obligations
/// - Call it only for a cancel whose answer leaves the order's state unknown: it looks the order
///   up whatever the answer was.
/// - `sent` is the instant just before the cancel was handed to the client, so the grace period
///   is measured from the send.
/// - Each lookup is one [`OrderStatusClient::fetch_order_status`], by default two reads against
///   the venue's rate limit.
/// - Needs a Tokio runtime with its timer. Dropping the future part way loses nothing but the
///   lookups not yet made.
/// - On [`Unresolved`](CancelLookup::Unresolved), what to do next is the caller's: the order may
///   still be working.
pub async fn look_up_cancel<Client>(
    client: &Client,
    key: &UnindexedOrderKey,
    sent: Instant,
    policy: UnknownOutcomeLookup,
    lookup_timeout: Duration,
) -> CancelLookup
where
    Client: OrderStatusClient + Sync,
{
    let found = look_up_order(
        client,
        key,
        sent,
        policy,
        lookup_timeout,
        "cancel",
        |status| match status {
            VenueOrderStatus::Ended(order) => LookupStep::Found(order),
            VenueOrderStatus::Live(order) => LookupStep::Unknown(order),
            VenueOrderStatus::Unknown => LookupStep::Retry,
        },
    )
    .await;
    match found {
        LookupEnd::Found(order) => CancelLookup::Ended(order),
        LookupEnd::Concluded(order) => CancelLookup::StillLive(order),
        LookupEnd::Exhausted => CancelLookup::Unresolved,
    }
}

/// How a cancel was settled: by its own answer, or by looking the order up. See
/// [`settle_cancel`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CancelSettlement {
    /// The venue cancelled the order, as the cancel's answer says.
    Cancelled(Cancelled),
    /// The cancel's answer proves the order had already ended, and says how
    /// ([`OrderError::proves_order_ended`](crate::error::OrderError::proves_order_ended):
    /// cancelled, filled or expired). It carries no fills: they arrive as trades on the account
    /// stream, or by [`OrderStatusClient::fetch_ended_orders`].
    EndProven(UnindexedOrderError),
    /// The venue refused the cancel, and the order is working as it was.
    Refused(UnindexedOrderError),
    /// The answer left the order's state unknown, and a lookup found the order ended. See
    /// [`CancelLookup::Ended`].
    Ended(Box<UnindexedInactiveOrder>),
    /// The answer left the order's state unknown, and the venue went on listing the order live:
    /// the cancel was not made. See [`CancelLookup::StillLive`].
    StillLive(Box<Order<ExchangeId, InstrumentNameExchange, Open>>),
    /// The answer left the order's state unknown, and the lookups did not settle it. See
    /// [`CancelLookup::Unresolved`].
    Unresolved,
}

impl From<CancelLookup> for CancelSettlement {
    fn from(lookup: CancelLookup) -> Self {
        match lookup {
            CancelLookup::Ended(order) => Self::Ended(order),
            CancelLookup::StillLive(order) => Self::StillLive(order),
            CancelLookup::Unresolved => Self::Unresolved,
        }
    }
}

/// Settle the cancel of the order under `key`, handed to the client at `sent` and answered with
/// `answer`.
///
/// An answer that settles the cancel by itself is returned with no lookup: a cancel made
/// ([`Cancelled`](CancelSettlement::Cancelled)), an answer that proves how the order ended
/// ([`EndProven`](CancelSettlement::EndProven)), or a refusal
/// ([`Refused`](CancelSettlement::Refused)). One that leaves unknown whether the order still
/// works is settled by [`look_up_cancel`], as `policy` says, each lookup given up after
/// `lookup_timeout`.
///
/// This is the settlement the engine's execution manager applies to the cancels it sends, for a
/// caller that sends cancels itself.
///
/// # Caller obligations
/// See [`look_up_cancel`], for an answer that is looked up.
pub async fn settle_cancel<Client>(
    client: &Client,
    key: &UnindexedOrderKey,
    sent: Instant,
    answer: Result<Cancelled, UnindexedOrderError>,
    policy: UnknownOutcomeLookup,
    lookup_timeout: Duration,
) -> CancelSettlement
where
    Client: OrderStatusClient + Sync,
{
    match answer {
        Ok(cancelled) => CancelSettlement::Cancelled(cancelled),
        Err(error) if error.proves_order_ended() => CancelSettlement::EndProven(error),
        Err(error) if error.is_cancel_outcome_unknown() => {
            look_up_cancel(client, key, sent, policy, lookup_timeout)
                .await
                .into()
        }
        Err(error) => CancelSettlement::Refused(error),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panicking on a bad fixture is acceptable
mod tests {
    use super::*;
    use crate::{
        client::tests::{ListingClient, cancelled_state, listed, open_state},
        error::{ApiError, OrderError},
        order::id::{ClientOrderId, OrderId, StrategyId},
    };
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use std::cell::Cell;

    fn key() -> UnindexedOrderKey {
        UnindexedOrderKey {
            exchange: ExchangeId::Simulated,
            instrument: InstrumentNameExchange::new("btc_usdt"),
            strategy: StrategyId::new("test"),
            cid: ClientOrderId::new("stop"),
        }
    }

    const LOOKUP_TIMEOUT: Duration = Duration::from_secs(1);

    /// Looks the order up with `policy`, the client listing nothing, and reads the lookups'
    /// answers as `steps` gives them in turn (`Retry` once they run out). Returns how the lookups
    /// ended and how many were made.
    async fn look_up_scripted(
        policy: UnknownOutcomeLookup,
        steps: Vec<LookupStep<u32, u32>>,
    ) -> (LookupEnd<u32, u32>, u32) {
        let made = Cell::new(0);
        let end = look_up_order(
            &ListingClient::default(),
            &key(),
            Instant::now(),
            policy,
            LOOKUP_TIMEOUT,
            "test",
            |status| {
                assert_eq!(status, VenueOrderStatus::Unknown);
                let attempt = made.get();
                made.set(attempt + 1);
                steps
                    .get(attempt as usize)
                    .cloned()
                    .unwrap_or(LookupStep::Retry)
            },
        )
        .await;
        (end, made.get())
    }

    /// An `Unknown` counts only once the grace period has passed since the send, and as many in
    /// a row as the policy asks conclude the lookups with the last of them.
    #[tokio::test(start_paused = true)]
    async fn look_up_order_concludes_on_a_run_of_unknowns_after_the_grace_period() {
        // Lookups at 0.1, 0.3, 0.7, 1.5 and 3.1 s after the send: the first three fall within
        // the grace period, so the fourth and fifth make the run.
        let policy = UnknownOutcomeLookup::default()
            .with_attempts(8)
            .with_first_delay(Duration::from_millis(100))
            .with_grace(Duration::from_secs(1))
            .with_unknowns_to_conclude(2);
        let steps = (0..8).map(LookupStep::Unknown).collect();

        assert_eq!(
            look_up_scripted(policy, steps).await,
            (LookupEnd::Concluded(4), 5)
        );
    }

    /// A `Retry` neither counts towards the run nor breaks it; a `Found` ends the lookups at
    /// once; lookups that settle nothing run out.
    #[tokio::test(start_paused = true)]
    async fn look_up_order_skips_retries_ends_on_found_and_runs_out() {
        let policy = UnknownOutcomeLookup::default()
            .with_attempts(6)
            .with_first_delay(Duration::from_millis(100))
            .with_grace(Duration::ZERO)
            .with_unknowns_to_conclude(2);

        let steps = vec![
            LookupStep::Unknown(0),
            LookupStep::Retry,
            LookupStep::Unknown(2),
        ];
        assert_eq!(
            look_up_scripted(policy, steps).await,
            (LookupEnd::Concluded(2), 3)
        );

        let steps = vec![
            LookupStep::Retry,
            LookupStep::Found(1),
            LookupStep::Found(2),
        ];
        assert_eq!(
            look_up_scripted(policy, steps).await,
            (LookupEnd::Found(1), 2)
        );

        assert_eq!(
            look_up_scripted(policy, Vec::new()).await,
            (LookupEnd::Exhausted, 6)
        );
    }

    /// `settle_cancel` returns an answer that settles the cancel without looking the order up.
    /// One left unknown is looked up: found ended, listed live past the grace period, or
    /// unresolved when the policy makes no lookups.
    #[tokio::test(start_paused = true)]
    async fn settle_cancel_looks_up_only_a_cancel_left_unknown() {
        let policy = UnknownOutcomeLookup::default();
        // Lists nothing: an answer looked up by mistake would come back `Unresolved`.
        let empty = ListingClient::default();
        let cancelled = Cancelled::new(OrderId::new("venue-id"), DateTime::<Utc>::MIN_UTC, None);
        let filled = OrderError::Rejected(ApiError::OrderAlreadyFullyFilled);
        let refused = OrderError::Rejected(ApiError::OrderRejected("no".to_string()));
        for (answer, settled) in [
            (
                Ok(cancelled.clone()),
                CancelSettlement::Cancelled(cancelled),
            ),
            (Err(filled.clone()), CancelSettlement::EndProven(filled)),
            (Err(refused.clone()), CancelSettlement::Refused(refused)),
        ] {
            assert_eq!(
                settle_cancel(
                    &empty,
                    &key(),
                    Instant::now(),
                    answer,
                    policy,
                    LOOKUP_TIMEOUT
                )
                .await,
                settled
            );
        }

        let lost = Err(OrderError::Connectivity(ConnectivityError::Timeout));
        let not_live = Err(OrderError::Rejected(ApiError::OrderNotLive("gone".into())));
        let live = ListingClient {
            ended: Vec::new(),
            open: vec![listed("btc_usdt", "stop", Decimal::ONE, open_state())],
        };
        assert_eq!(
            settle_cancel(
                &live,
                &key(),
                Instant::now(),
                lost.clone(),
                policy.with_attempts(0),
                LOOKUP_TIMEOUT
            )
            .await,
            CancelSettlement::Unresolved
        );
        for answer in [lost.clone(), not_live] {
            assert!(matches!(
                settle_cancel(&live, &key(), Instant::now(), answer, policy, LOOKUP_TIMEOUT)
                    .await,
                CancelSettlement::StillLive(order) if order.key == key()
            ));
        }

        let ended = ListingClient {
            ended: vec![listed("btc_usdt", "stop", Decimal::ONE, cancelled_state())],
            open: Vec::new(),
        };
        assert!(matches!(
            settle_cancel(&ended, &key(), Instant::now(), lost, policy, LOOKUP_TIMEOUT).await,
            CancelSettlement::Ended(order) if order.key == key()
        ));
    }

    #[test]
    fn each_setter_sets_its_field_alone() {
        let set = UnknownOutcomeLookup::default()
            .with_attempts(7)
            .with_first_delay(Duration::from_millis(250))
            .with_unknowns_to_conclude(4)
            .with_grace(Duration::from_secs(9));
        assert_eq!(
            set,
            UnknownOutcomeLookup {
                attempts: 7,
                first_delay: Duration::from_millis(250),
                unknowns_to_conclude: 4,
                grace: Duration::from_secs(9),
            }
        );
    }

    #[test]
    fn longest_sums_the_doubling_waits_and_a_timeout_per_lookup() {
        let policy = UnknownOutcomeLookup::default()
            .with_attempts(3)
            .with_first_delay(Duration::from_millis(500));
        // Waits of 0.5, 1 and 2 s, each lookup given 3 s.
        assert_eq!(
            policy.longest(Duration::from_secs(3)),
            Duration::from_millis(500 + 1_000 + 2_000 + 3 * 3_000)
        );
        assert_eq!(
            policy.with_attempts(0).longest(Duration::from_secs(3)),
            Duration::ZERO
        );
    }

    /// Past the doubling, `longest` still sums every lookup, and does so without counting them
    /// one by one.
    #[test]
    fn longest_sums_the_lookups_past_the_doubling() {
        let policy = UnknownOutcomeLookup::default().with_first_delay(Duration::from_nanos(1));
        let timeout = Duration::from_nanos(7);
        for attempts in [31, 32, 33, 40] {
            let one_by_one = (0..attempts)
                .map(|attempt| policy.delay(attempt) + timeout)
                .sum::<Duration>();
            assert_eq!(
                policy.with_attempts(attempts).longest(timeout),
                one_by_one,
                "{attempts} attempts"
            );
        }
        assert_eq!(
            UnknownOutcomeLookup::default()
                .with_attempts(u32::MAX)
                .with_first_delay(Duration::from_secs(2))
                .longest(Duration::from_secs(1)),
            Duration::MAX,
            "saturates rather than overflowing"
        );
    }
}
