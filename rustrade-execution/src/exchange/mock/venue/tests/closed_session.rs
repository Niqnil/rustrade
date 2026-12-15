//! An instrument whose trading session is closed: what the venue does with orders arriving,
//! resting, held and amended outside the session under each [`ClosedSessionPolicy`], and how it
//! matches them once the session opens.

use super::{
    amend::{amend, amended, price},
    *,
};
use crate::client::mock::{
    ClosedSessionPolicy, SessionCalendarConfig, SessionConfig, SessionOverrides,
};
use rustrade_instrument::calendar::{CalendarError, DailySession, Session, SessionCalendar};
use std::time::Duration;

// November 2023, New York on EST (UTC-5): sessions from 14:30 to 21:00 UTC.

/// Tuesday 2023-11-14, 10:00 in New York: in the session.
const TUE_MORNING: &str = "2023-11-14T15:00:00Z";
/// Tuesday's close.
const TUE_CLOSE: &str = "2023-11-14T21:00:00Z";
/// Tuesday, 17:00 in New York: after the close.
const TUE_EVENING: &str = "2023-11-14T22:00:00Z";
/// Tuesday, 19:00 in New York: after-hours trading.
const TUE_LATE: &str = "2023-11-15T00:00:00Z";
/// Midnight in New York after Tuesday's session, where some feeds stamp Tuesday's daily bar.
const TUE_MIDNIGHT: &str = "2023-11-15T05:00:00Z";
/// Wednesday, 08:00 in New York: pre-market.
const WED_PREMARKET: &str = "2023-11-15T13:00:00Z";
/// Wednesday's open.
const WED_OPEN: &str = "2023-11-15T14:30:00Z";
/// Wednesday, a minute after the open.
const WED_OPENED: &str = "2023-11-15T14:31:00Z";
/// Wednesday's close.
const WED_CLOSE: &str = "2023-11-15T21:00:00Z";

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// 09:30 to 16:00 New York, every weekday.
fn new_york() -> SessionCalendarConfig {
    SessionCalendarConfig::Daily(
        DailySession::new(
            Time::new(9, 30, 0, 0).unwrap(),
            Time::new(16, 0, 0, 0).unwrap(),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    )
}

/// A venue holding 10 BTC and 10,000 USDT that trades BTCUSDT in New York's hours, under
/// `policy` while closed.
fn config_under(policy: ClosedSessionPolicy) -> MockExecutionConfig {
    spot_config("10", "10000", FeeModelConfig::default())
        .with_sessions(SessionConfig::new(new_york()).with_when_closed(policy))
}

/// A venue under `config` at `now`, whose BTCUSDT last traded at 100 then.
fn venue_from(config: &MockExecutionConfig, now: &str) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, at(now));
    assert!(seen(&mut venue, now, traded("100")).is_empty());
    venue
}

/// A venue under `policy` at `now`, whose BTCUSDT last traded at 100 then.
fn venue_at(policy: ClosedSessionPolicy, now: &str) -> SimulatedVenue {
    venue_from(&config_under(policy), now)
}

/// Feeds an observation of `snapshot` at `when`.
fn seen(
    venue: &mut SimulatedVenue,
    when: &str,
    snapshot: MarketSnapshot,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(snapshot),
        at(when),
    )
}

/// Feeds a bar at 98 at `when`, lasting `period` if given.
fn bar_seen(
    venue: &mut SimulatedVenue,
    when: &str,
    period: Option<Duration>,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(&instrument_name(), bar_at(period), at(when))
}

fn bar_at(period: Option<Duration>) -> MarketObservation {
    let bar = MarketBar::new(d("98"), d("98"), d("98"), d("98"));
    let bar = match period {
        Some(period) => bar.with_period(period),
        None => bar,
    };
    MarketObservation::new(traded("98")).with_bar(Some(bar))
}

/// Why an open was refused on arrival, having moved nothing.
fn open_refusal(outcome: &OpenOutcome) -> UnindexedApiError {
    assert!(
        outcome.events.is_empty(),
        "a refused open reports nothing: {:?}",
        outcome.events
    );
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(error))) => {
            error.clone()
        }
        other => panic!("expected the open to be refused, got: {other:?}"),
    }
}

/// Asserts `error` refuses for a closed session, saying `says`.
fn assert_closed(error: &UnindexedApiError, says: &str) {
    match error {
        ApiError::NotTrading(VenueTradingState::Closed, reason) => {
            assert!(reason.contains(says), "{reason}");
        }
        other => panic!("expected a closed-session refusal, got: {other:?}"),
    }
}

/// The client order id and price of each trade in `events`, in order.
fn fills(events: &[UnindexedAccountEvent]) -> Vec<(String, Decimal)> {
    trades_in(events)
        .iter()
        .map(|trade| {
            (
                trade
                    .client_order_id
                    .as_ref()
                    .map(|cid| cid.0.to_string())
                    .unwrap_or_default(),
                trade.price,
            )
        })
        .collect()
}

fn resting<'a>(venue: &'a SimulatedVenue, cid: &str) -> &'a RestingOrder {
    venue
        .account
        .orders()
        .resting_order(&ClientOrderId::new(cid))
        .unwrap_or_else(|| panic!("{cid} is open"))
}

fn holds(venue: &SimulatedVenue) -> bool {
    venue.account.orders().holds(&instrument_name())
}

fn buy(cid: &str, limit: &str) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    limit_request(cid, Side::Buy, "1", limit, gtc())
}

// --- The default -------------------------------------------------------------------------------

#[test]
fn by_default_a_venue_with_sessions_trades_at_every_hour() {
    assert_eq!(ClosedSessionPolicy::default(), ClosedSessionPolicy::Off);
    assert_eq!(
        SessionConfig::from(new_york()).when_closed,
        ClosedSessionPolicy::Off
    );

    let mut venue = venue_at(ClosedSessionPolicy::Off, TUE_EVENING);
    let outcome = venue.open_order(buy("evening", "105"));
    assert_eq!(fills(&outcome.events), [("evening".to_owned(), d("100"))]);

    let _ = venue.open_order(buy("resting", "95"));
    let events = seen(&mut venue, TUE_LATE, traded("94"));
    assert_eq!(fills(&events), [("resting".to_owned(), d("95"))]);
}

// --- Matching ----------------------------------------------------------------------------------

#[test]
fn under_hold_a_limit_order_arriving_after_the_close_rests_until_the_session_opens() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);

    let outcome = venue.open_order(buy("queued", "105"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert!(
        trades_in(&outcome.events).is_empty(),
        "it crosses 100 but waits"
    );
    assert_eq!(resting(&venue, "queued").queued_until, Some(at(WED_OPEN)));

    for when in [TUE_LATE, TUE_MIDNIGHT, WED_PREMARKET] {
        assert!(
            trades_in(&seen(&mut venue, when, traded("101"))).is_empty(),
            "nothing at {when} crosses it"
        );
    }

    let events = seen(&mut venue, WED_OPEN, traded("102"));
    let trade = trades_in(&events)[0];
    assert_eq!(
        (trade.price, trade.time_exchange),
        (d("105"), at(WED_OPEN)),
        "filled at its limit by the first observation in the session, stamped at it"
    );
}

#[test]
fn under_hold_a_resting_order_does_not_fill_on_after_hours_prints() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("resting", "95"));
    assert_eq!(resting(&venue, "resting").queued_until, None);

    assert!(trades_in(&seen(&mut venue, TUE_EVENING, traded("90"))).is_empty());
    assert!(trades_in(&seen(&mut venue, WED_PREMARKET, traded("90"))).is_empty());

    let events = seen(&mut venue, WED_OPENED, traded("94"));
    assert_eq!(fills(&events), [("resting".to_owned(), d("95"))]);
}

#[test]
fn under_hold_a_print_stamped_at_the_close_still_fills() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("resting", "95"));

    let events = seen(&mut venue, TUE_CLOSE, traded("94"));
    assert_eq!(fills(&events), [("resting".to_owned(), d("95"))]);
}

#[test]
fn under_hold_a_market_order_arriving_while_closed_is_held_until_the_first_fresh_observation_in_the_session()
 {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);

    let outcome = venue.open_order(gtc_buy("held", "1"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert!(holds(&venue));

    assert!(trades_in(&seen(&mut venue, TUE_LATE, traded("101"))).is_empty());
    assert!(holds(&venue), "an after-hours print releases nothing");

    let events = seen(&mut venue, WED_OPEN, traded("102"));
    assert_eq!(fills(&events), [("held".to_owned(), d("102"))]);
    assert!(!holds(&venue));
}

#[test]
fn under_hold_a_day_order_sent_after_the_close_works_the_next_session_and_expires_at_its_close() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    let _ = venue.open_order(limit_request(
        "day",
        Side::Buy,
        "1",
        "90",
        TimeInForce::GoodUntilEndOfDay,
    ));
    let close = at(WED_CLOSE) + SignedDuration::from_nanos(1);
    assert_eq!(resting(&venue, "day").deadline, Some(close));

    assert!(trades_in(&seen(&mut venue, TUE_LATE, traded("89"))).is_empty());
    assert!(trades_in(&seen(&mut venue, WED_OPENED, traded("91"))).is_empty());

    let events = venue.advance_time(close);
    assert_eq!(
        events.len(),
        2,
        "its balance freed and its expiry: {events:?}"
    );
    assert!(
        venue
            .account
            .orders()
            .resting_order(&ClientOrderId::new("day"))
            .is_none()
    );
}

// --- Refusals ----------------------------------------------------------------------------------

#[test]
fn under_hold_an_immediate_order_is_refused_while_closed() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    for (cid, time_in_force) in [
        ("ioc", TimeInForce::ImmediateOrCancel),
        ("fok", TimeInForce::FillOrKill),
    ] {
        let outcome = venue.open_order(limit_request(cid, Side::Buy, "1", "105", time_in_force));
        assert_closed(&open_refusal(&outcome), "does not wait for it to open");
    }
}

#[test]
fn a_deadline_reached_while_closed_still_expires_the_order() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    let _ = venue.open_order(limit_request(
        "gtd",
        Side::Buy,
        "1",
        "90",
        TimeInForce::GoodTillDate {
            expiry: at(TUE_LATE),
        },
    ));
    assert!(
        venue
            .account
            .orders()
            .resting_order(&ClientOrderId::new("gtd"))
            .is_some()
    );

    let events = venue.advance_time(at(TUE_MIDNIGHT));
    assert_eq!(
        events.len(),
        2,
        "its balance freed and its expiry: {events:?}"
    );
    assert!(
        venue
            .account
            .orders()
            .resting_order(&ClientOrderId::new("gtd"))
            .is_none()
    );
}

#[test]
fn a_closed_session_queues_an_order_for_the_open_even_under_halt_policy_reject() {
    let config =
        config_under(ClosedSessionPolicy::Hold).with_halt_policy(crate::fill::HaltPolicy::Reject);
    let mut venue = venue_from(&config, TUE_EVENING);
    let halted = MarketObservation::new(traded("100"))
        .with_fresh(false)
        .with_trading(Some(VenueTradingState::Halted));
    assert!(
        venue
            .apply_market(&instrument_name(), halted, at(TUE_EVENING))
            .is_empty()
    );

    // The session decides first: the order waits for the open, whatever the feed reports then.
    let outcome = venue.open_order(buy("queued", "105"));
    assert!(
        outcome
            .events
            .iter()
            .all(|event| trades_in(std::slice::from_ref(event)).is_empty())
    );
    assert_eq!(resting(&venue, "queued").queued_until, Some(at(WED_OPEN)));
}

#[test]
fn under_hold_limits_a_market_order_is_refused_and_a_limit_order_held() {
    let mut venue = venue_at(ClosedSessionPolicy::HoldLimits, TUE_EVENING);

    let outcome = venue.open_order(gtc_buy("market", "1"));
    assert_closed(
        &open_refusal(&outcome),
        "ClosedSessionPolicy::HoldLimits refuses a market order",
    );

    let outcome = venue.open_order(buy("limit", "105"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    let events = seen(&mut venue, WED_OPEN, traded("102"));
    assert_eq!(fills(&events), [("limit".to_owned(), d("105"))]);
}

#[test]
fn under_reject_every_order_and_amend_is_refused_while_closed_and_a_cancel_taken() {
    let mut venue = venue_at(ClosedSessionPolicy::Reject, TUE_MORNING);
    let _ = venue.open_order(buy("resting", "95"));
    advance(&mut venue, at(TUE_EVENING));

    assert_closed(
        &open_refusal(&venue.open_order(buy("evening", "95"))),
        "ClosedSessionPolicy::Reject refuses an order",
    );
    match amend(&mut venue, "resting", price("96")).response.state {
        Err(OrderError::Rejected(error)) => {
            assert_closed(&error, "ClosedSessionPolicy::Reject refuses an amend")
        }
        other => panic!("expected the amend to be refused, got: {other:?}"),
    }

    let outcome = venue.cancel_order(OrderEvent {
        key: OrderKey {
            exchange: EXCHANGE,
            instrument: instrument_name(),
            strategy: StrategyId::new("test"),
            cid: ClientOrderId::new("resting"),
        },
        state: RequestCancel { id: None },
    });
    assert!(
        outcome.response.state.is_ok(),
        "{:?}",
        outcome.response.state
    );
}

// --- Amends ------------------------------------------------------------------------------------

#[test]
fn an_order_queued_for_the_open_cannot_be_amended_until_it_opens_but_one_resting_from_the_session_can()
 {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("resting", "90"));
    advance(&mut venue, at(TUE_EVENING));
    let _ = venue.open_order(buy("queued", "90"));

    assert!(matches!(
        amend(&mut venue, "queued", price("91")).response.state,
        Err(OrderError::AmendRefused(AmendRefusal::NotYetAccepted))
    ));

    // Through the 100 the venue holds, which an amend while closed is not decided against.
    let outcome = amend(&mut venue, "resting", price("105"));
    assert_eq!(amended(&outcome).price, Some(d("105")));
    assert!(trades_in(&outcome.events).is_empty());

    advance(&mut venue, at(WED_OPEN));
    let outcome = amend(&mut venue, "queued", price("91"));
    assert_eq!(amended(&outcome).price, Some(d("91")));
}

/// An order queued for the open is answered not yet accepted only for an amend that could be made
/// once it opens: an amend the instrument's rules refuse is refused for that, as a live client
/// refuses it unsent.
#[test]
fn an_amend_of_an_order_queued_for_the_open_that_its_rules_refuse_is_refused_for_them() {
    use crate::rules::{AmendRule, OrderRules, ValueRule};
    let none = ValueRule::new(d("0"), d("0"), d("0"));
    let whole_prices = OrderRules::new(ValueRule::new(d("0"), d("0"), d("1")), none, none, none);
    for rules in [whole_prices, whole_prices.with_amend(AmendRule::Refused)] {
        let config =
            config_under(ClosedSessionPolicy::Hold).with_order_rules(instrument_name(), rules);
        let mut venue = venue_from(&config, TUE_EVENING);
        let _ = venue.open_order(buy("queued", "90"));

        let refused = amend(&mut venue, "queued", price("91.5")).response.state;
        match rules.amend {
            AmendRule::Refused => assert!(
                matches!(
                    &refused,
                    Err(OrderError::AmendRefused(AmendRefusal::Venue(reason)))
                        if reason.contains("takes no amend")
                ),
                "{refused:?}"
            ),
            _ => {
                assert!(
                    matches!(refused, Err(OrderError::InvalidPrecision(_))),
                    "{refused:?}"
                );
                assert!(matches!(
                    amend(&mut venue, "queued", price("91")).response.state,
                    Err(OrderError::AmendRefused(AmendRefusal::NotYetAccepted))
                ));
            }
        }
    }
}

#[test]
fn a_queued_order_restored_from_a_snapshot_stays_queued() {
    let config = config_under(ClosedSessionPolicy::Hold);
    let mut venue = venue_from(&config, TUE_EVENING);
    let _ = venue.open_order(buy("queued", "90"));

    let mut restored =
        SimulatedVenue::from_snapshot(&config, spot_instruments(), venue.snapshot()).unwrap();
    assert_eq!(
        resting(&restored, "queued").queued_until,
        Some(at(WED_OPEN))
    );
    assert!(matches!(
        amend(&mut restored, "queued", price("91")).response.state,
        Err(OrderError::AmendRefused(AmendRefusal::NotYetAccepted))
    ));
}

// --- The open ----------------------------------------------------------------------------------

#[test]
fn after_the_open_an_order_waits_for_a_market_observed_in_the_session() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    advance(&mut venue, at(WED_OPENED));

    // The 100 the venue holds is from before the open.
    let outcome = venue.open_order(limit_request(
        "ioc",
        Side::Buy,
        "1",
        "105",
        TimeInForce::ImmediateOrCancel,
    ));
    match open_refusal(&outcome) {
        ApiError::OrderRejected(reason) => assert!(
            reason.contains("nothing has been observed since"),
            "{reason}"
        ),
        other => panic!("expected the IOC to be refused, got: {other:?}"),
    }

    let outcome = venue.open_order(buy("waiting", "105"));
    assert!(
        trades_in(&outcome.events).is_empty(),
        "not filled at the 100 from before the open"
    );
    assert_eq!(
        resting(&venue, "waiting").queued_until,
        None,
        "the session is open, so it is not queued"
    );
    let events = seen(&mut venue, WED_OPENED, traded("102"));
    assert_eq!(fills(&events), [("waiting".to_owned(), d("105"))]);

    let outcome = venue.open_order(buy("after", "105"));
    assert_eq!(fills(&outcome.events), [("after".to_owned(), d("102"))]);
}

#[test]
fn an_observation_stamped_at_the_open_is_in_the_session() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    advance(&mut venue, at(WED_OPEN));
    assert!(seen(&mut venue, WED_OPEN, traded("102")).is_empty());
    advance(&mut venue, at(WED_OPENED));

    // The 102 observed at the open counts as observed since it, so an IOC fills against it.
    let outcome = venue.open_order(limit_request(
        "ioc",
        Side::Buy,
        "1",
        "105",
        TimeInForce::ImmediateOrCancel,
    ));
    assert_eq!(fills(&outcome.events), [("ioc".to_owned(), d("102"))]);
}

#[test]
fn a_bar_stamped_at_the_open_is_from_before_it() {
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_EVENING);
    let _ = venue.open_order(buy("queued", "105"));
    let minute = Some(Duration::from_secs(60));

    // The minute before the open, stamped where it ends.
    assert!(!venue.fills_ahead_of(&instrument_name(), &bar_at(minute), at(WED_OPEN)));
    assert!(trades_in(&bar_seen(&mut venue, WED_OPEN, minute)).is_empty());

    // Nor does it count as observed since the open.
    advance(&mut venue, at(WED_OPENED));
    let outcome = venue.open_order(limit_request(
        "ioc",
        Side::Buy,
        "1",
        "105",
        TimeInForce::ImmediateOrCancel,
    ));
    match open_refusal(&outcome) {
        ApiError::OrderRejected(reason) => assert!(
            reason.contains("nothing has been observed since"),
            "{reason}"
        ),
        other => panic!("expected the IOC to be refused, got: {other:?}"),
    }

    let events = seen(&mut venue, WED_OPENED, traded("102"));
    assert_eq!(fills(&events), [("queued".to_owned(), d("105"))]);
}

// --- Bars --------------------------------------------------------------------------------------

#[test]
fn a_bar_with_a_period_is_in_the_session_if_any_of_it_is_and_one_without_always_is() {
    let day = Duration::from_secs(86_400);
    let minute = Duration::from_secs(60);

    // A daily bar stamped at midnight after Tuesday's session.
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("daily", "99"));
    advance(&mut venue, at(TUE_MIDNIGHT));
    assert_eq!(
        fills(&bar_seen(&mut venue, TUE_MIDNIGHT, Some(day))),
        [("daily".to_owned(), d("99"))]
    );

    // An after-hours minute bar is outside it.
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("minute", "99"));
    advance(&mut venue, at(TUE_LATE));
    assert!(trades_in(&bar_seen(&mut venue, TUE_LATE, Some(minute))).is_empty());

    // A bar without a period is taken as in the session whatever its instant.
    let mut venue = venue_at(ClosedSessionPolicy::Hold, TUE_MORNING);
    let _ = venue.open_order(buy("unknown", "99"));
    advance(&mut venue, at(TUE_LATE));
    assert_eq!(
        fills(&bar_seen(&mut venue, TUE_LATE, None)),
        [("unknown".to_owned(), d("99"))]
    );
}

#[test]
fn a_bar_releases_a_held_order_ahead_of_its_observation_only_in_the_session() {
    let config = config_under(ClosedSessionPolicy::Hold)
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, at(TUE_MORNING));
    let _ = bar_seen(&mut venue, TUE_MORNING, None);
    advance(&mut venue, at(TUE_EVENING));
    let _ = venue.open_order(gtc_buy("held", "1"));
    assert!(holds(&venue));

    let minute = Some(Duration::from_secs(60));
    let after_hours = bar_at(minute);
    assert!(!venue.fills_ahead_of(&instrument_name(), &after_hours, at(TUE_LATE)));
    assert!(trades_in(&bar_seen(&mut venue, TUE_LATE, minute)).is_empty());
    assert!(holds(&venue), "an after-hours bar releases nothing");

    assert!(venue.fills_ahead_of(&instrument_name(), &bar_at(minute), at(WED_OPENED)));
    assert_eq!(
        fills(&bar_seen(&mut venue, WED_OPENED, minute)),
        [("held".to_owned(), d("98"))]
    );
}

// --- Mixed hours and broken calendars ----------------------------------------------------------

#[test]
fn an_instruments_own_session_entry_decides_over_the_venues() {
    // The venue holds while closed; the instrument's own entry trades at every hour.
    let config = config_under(ClosedSessionPolicy::Hold).with_session_overrides(
        SessionOverrides::new().with_name(instrument_name(), SessionConfig::new(new_york())),
    );
    let mut venue = venue_from(&config, TUE_EVENING);
    let outcome = venue.open_order(buy("evening", "105"));
    assert_eq!(fills(&outcome.events), [("evening".to_owned(), d("100"))]);

    // The venue trades at every hour; the instrument's own entry refuses while closed.
    let config = spot_config("10", "10000", FeeModelConfig::default()).with_session_overrides(
        SessionOverrides::new().with_name(
            instrument_name(),
            SessionConfig::new(new_york()).with_when_closed(ClosedSessionPolicy::Reject),
        ),
    );
    let mut venue = venue_from(&config, TUE_EVENING);
    let outcome = venue.open_order(buy("evening", "105"));
    assert_closed(&open_refusal(&outcome), "ClosedSessionPolicy::Reject");
}

#[test]
fn an_instrument_trading_around_the_clock_is_never_closed_and_takes_no_day_order() {
    let config = config_under(ClosedSessionPolicy::Hold).with_session_overrides(
        SessionOverrides::new().with_name(
            instrument_name(),
            SessionConfig::new(SessionCalendarConfig::Continuous),
        ),
    );
    let mut venue = venue_from(&config, TUE_EVENING);

    let outcome = venue.open_order(buy("evening", "105"));
    assert_eq!(fills(&outcome.events), [("evening".to_owned(), d("100"))]);

    let outcome = venue.open_order(limit_request(
        "day",
        Side::Buy,
        "1",
        "90",
        TimeInForce::GoodUntilEndOfDay,
    ));
    assert!(
        matches!(
            outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(
                OrderError::UnsupportedTimeInForce { .. }
            ))
        ),
        "{:?}",
        outcome.response.state
    );
}

/// A calendar that knows no date.
#[derive(Debug)]
struct Unknowing;

impl SessionCalendar for Unknowing {
    fn zone(&self) -> &jiff::tz::TimeZone {
        rustrade_instrument::zone::new_york()
    }

    fn session_on(&self, date: jiff::civil::Date) -> Result<Option<Session>, CalendarError> {
        Err(CalendarError::out_of_range(date))
    }
}

#[test]
fn a_calendar_that_cannot_place_the_session_trades_as_if_open_and_warns_once() {
    let config = spot_config("10", "10000", FeeModelConfig::default());
    let (mut venue, events) = rustrade_instrument::test_utils::logs::capture(|| {
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
            .with_session_calendar(Arc::new(Unknowing), ClosedSessionPolicy::Hold)
            .unwrap();
        advance(&mut venue, at(TUE_EVENING));
        assert!(seen(&mut venue, TUE_EVENING, traded("100")).is_empty());
        let _ = venue.open_order(buy("resting", "95"));
        assert_eq!(
            fills(&seen(&mut venue, TUE_LATE, traded("94"))),
            [("resting".to_owned(), d("95"))]
        );
        venue
    });
    let warnings = events
        .iter()
        .filter(|event| event.level == tracing::Level::WARN)
        .count();
    assert_eq!(warnings, 1, "{events:?}");

    let outcome = venue.open_order(buy("evening", "105"));
    assert_eq!(fills(&outcome.events), [("evening".to_owned(), d("94"))]);
}
