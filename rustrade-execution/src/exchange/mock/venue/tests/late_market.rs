//! An observation given to the venue after the instant it shows, as a live feed delivers every one:
//! the market is dated by its own instant, and what the venue does by the venue's clock.

use super::*;
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig},
    fill::{BarShare, NextBarPrice},
};
use jiff::civil::Time;
use rustrade_instrument::calendar::DailySession;

const MINUTE: Duration = Duration::from_secs(60);

fn venue_from(config: &MockExecutionConfig, now: i64) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(now));
    venue
}

/// A venue whose BTCUSDT last traded at 100 at `time(-1)`, before the first bar began.
fn venue() -> SimulatedVenue {
    let mut venue = venue_from(&spot_config("10", "10000", FeeModelConfig::default()), -1);
    assert!(give(&mut venue, -1, print("100", "1"), -1).is_empty());
    venue
}

/// The same, on a venue that caps what a resting order fills by what traded.
fn capped() -> SimulatedVenue {
    let config = spot_config("10", "10000", FeeModelConfig::default()).with_resting_liquidity(
        RestingLiquidity::Capped {
            bar_share: BarShare::new(Decimal::ONE).unwrap(),
        },
    );
    let mut venue = venue_from(&config, -1);
    assert!(give(&mut venue, -1, print("100", "1"), -1).is_empty());
    venue
}

/// Gives the venue `observation` of the market at `as_of`, at `now`: the fills, as price and size.
fn give(
    venue: &mut SimulatedVenue,
    as_of: i64,
    observation: MarketObservation,
    now: i64,
) -> Vec<(Decimal, Decimal)> {
    let observation = observation.with_as_of(Some(time(as_of)));
    sizes(&venue.apply_market(&instrument_name(), observation, time(now)))
}

fn sizes(events: &[UnindexedAccountEvent]) -> Vec<(Decimal, Decimal)> {
    trades_in(events)
        .iter()
        .map(|trade| (trade.price, trade.quantity))
        .collect()
}

/// A minute bar with a `low`, that opened and closed at 100 and in which 1 traded.
fn dipped_to(low: &str) -> MarketObservation {
    bar("100", low, "100")
}

fn bar(open: &str, low: &str, close: &str) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        ohlc(open, "100", low, close)
            .with_period(MINUTE)
            .with_volume(Some(Decimal::ONE)),
    ))
}

fn print(price: &str, size: &str) -> MarketObservation {
    MarketObservation::new(traded(price))
        .with_trade(Some(MarketTrade::new(d(price)).with_size(Some(d(size)))))
}

/// Rests a buy of `quantity` at 96, sent at `now`.
fn buy_at_96(venue: &mut SimulatedVenue, quantity: &str, now: i64) {
    advance(venue, time(now));
    let outcome = venue.open_order(limit_request("order", Side::Buy, quantity, "96", gtc()));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
}

fn one_at(price: &str) -> Vec<(Decimal, Decimal)> {
    vec![(d(price), Decimal::ONE)]
}

// --- When a bar began --------------------------------------------------------------------------

/// The bar began at 0 and the order came at 5, so the low may have traded before it. Dated by its
/// delivery at 65, the bar would seem to have begun as the order came.
#[test]
fn a_bar_given_late_does_not_fill_an_order_sent_after_it_began() {
    let mut late = venue();
    buy_at_96(&mut late, "1", 5);
    assert_eq!(give(&mut late, 60, dipped_to("95"), 65), []);

    let mut undated = venue();
    buy_at_96(&mut undated, "1", 5);
    let events = undated.apply_market(&instrument_name(), dipped_to("95"), time(65));
    assert_eq!(sizes(&events), one_at("96"), "dated by its delivery");
}

/// A fill is the venue's own doing, so it is stamped by its clock.
#[test]
fn a_bar_given_late_fills_an_order_there_when_it_began_at_the_instant_it_is_given() {
    let mut venue = venue();
    buy_at_96(&mut venue, "1", 0);
    let observation = dipped_to("95").with_as_of(Some(time(60)));
    let events = venue.apply_market(&instrument_name(), observation, time(65));

    assert_eq!(sizes(&events), one_at("96"));
    assert_eq!(trades_in(&events)[0].time_exchange, time(65));
    assert_eq!(venue.time_exchange(), time(65));
    let market = venue.market(&instrument_name()).unwrap();
    assert_eq!(market.time_exchange, time(65));
    assert_eq!(market.fresh_at, Some(time(65)));
}

/// The feed's clock runs 10 s ahead of the venue's, which takes the bar to end now: it began at 0,
/// and not at 10.
#[test]
fn a_bar_stamped_ahead_of_the_clock_is_dated_by_the_clock() {
    let mut venue = venue();
    buy_at_96(&mut venue, "1", 5);
    assert_eq!(give(&mut venue, 70, dipped_to("95"), 60), []);
    assert_eq!(venue.time_exchange(), time(60));
}

/// The venue's clock is at 65 when a bar that ended at 60 is given as of then, by a driver that
/// stamps with the event's own instant.
#[test]
fn a_bar_behind_the_clock_is_dated_by_its_own_instant() {
    let mut venue = venue();
    buy_at_96(&mut venue, "1", 5);
    advance(&mut venue, time(65));
    assert_eq!(give(&mut venue, 60, dipped_to("95"), 60), []);
}

/// The price is where the market stands as far as the venue knows, however old it is.
#[test]
fn a_price_from_before_the_order_given_after_it_fills_it_at_its_limit() {
    for late in [print("95", "1"), bar("100", "95", "95")] {
        let mut venue = venue();
        buy_at_96(&mut venue, "1", 5);
        assert_eq!(give(&mut venue, 4, late, 6), one_at("96"));
    }
}

// --- Trading already matched -------------------------------------------------------------------

/// A print 2 s into the bar filled the order. The bar that holds the print began before it, by its
/// own instant, so its volume is not matched again.
#[test]
fn a_bar_given_late_repeats_the_prints_it_holds() {
    let mut venue = capped();
    buy_at_96(&mut venue, "5", 1);
    assert_eq!(give(&mut venue, 2, print("95", "1"), 3), one_at("96"));
    assert_eq!(give(&mut venue, 60, bar("95", "95", "95"), 65), []);
}

/// The last print before the bar is given after the bar began, and is no trade of it.
#[test]
fn a_print_given_late_is_not_one_of_the_next_bar() {
    let mut venue = capped();
    buy_at_96(&mut venue, "5", 1);
    assert_eq!(give(&mut venue, 59, print("95", "1"), 62), one_at("96"));
    assert_eq!(
        give(&mut venue, 120, bar("95", "95", "95"), 121),
        one_at("96")
    );
}

/// A print from earlier in the bar is given after a later one: the bar still repeats the later.
#[test]
fn a_print_given_out_of_order_takes_back_nothing_matched() {
    let mut venue = capped();
    buy_at_96(&mut venue, "9", 1);
    assert_eq!(give(&mut venue, 70, print("95", "1"), 71), one_at("96"));
    assert_eq!(give(&mut venue, 50, print("95", "1"), 72), one_at("96"));
    assert_eq!(give(&mut venue, 120, bar("95", "95", "95"), 121), []);
}

/// As after a reconnection, a feed gives the same bar again.
#[test]
fn a_bar_given_twice_is_matched_once() {
    let mut venue = capped();
    buy_at_96(&mut venue, "5", 0);
    let bar = bar("95", "95", "95");
    assert_eq!(give(&mut venue, 60, bar, 61), one_at("96"));
    assert_eq!(give(&mut venue, 60, bar, 70), []);
}

// --- Sessions ----------------------------------------------------------------------------------

/// The session opens at `time(60)`, 22:14:20 UTC, and closes at `time(400)`.
const OPEN: i64 = 60;
const CLOSE: i64 = 400;

/// A venue that holds orders while closed, and last saw a bar that ended a minute before the open.
fn before_the_open(timing: MarketOrderTiming) -> SimulatedVenue {
    let calendar = SessionCalendarConfig::Daily(
        DailySession::new(
            Time::new(22, 14, 20, 0).unwrap(),
            Time::new(22, 20, 0, 0).unwrap(),
            jiff::tz::TimeZone::UTC,
        )
        .unwrap(),
    );
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_sessions(SessionConfig::new(calendar).with_when_closed(ClosedSessionPolicy::Hold))
        .with_market_order_timing(timing);
    let mut venue = venue_from(&config, 0);
    assert!(give(&mut venue, 0, dipped_to("100"), 0).is_empty());
    venue
}

/// The last bar of before the open, given 1 s after it.
fn give_bar_ending_at_the_open(venue: &mut SimulatedVenue) -> Vec<(Decimal, Decimal)> {
    give(venue, OPEN, bar("90", "90", "90"), OPEN + 1)
}

fn holds(venue: &SimulatedVenue) -> bool {
    venue.account.orders().holds(&instrument_name())
}

#[test]
fn a_bar_of_before_the_open_given_after_it_fills_nothing() {
    let mut venue = before_the_open(MarketOrderTiming::OnArrival);
    buy_at_96(&mut venue, "1", 0);
    assert_eq!(give_bar_ending_at_the_open(&mut venue), []);
}

/// Nothing of the session was seen before its first bar, which so fills the order at the open.
#[test]
fn a_bar_of_before_the_open_given_after_it_leaves_the_next_the_first_of_its_session() {
    let mut venue = before_the_open(MarketOrderTiming::OnArrival);
    buy_at_96(&mut venue, "1", 0);
    assert_eq!(give_bar_ending_at_the_open(&mut venue), []);
    assert_eq!(
        give(&mut venue, OPEN + 60, bar("91", "90", "92"), OPEN + 61),
        one_at("91")
    );
}

#[test]
fn an_order_does_not_trade_at_a_price_of_before_the_open_given_after_it() {
    let mut venue = before_the_open(MarketOrderTiming::OnArrival);
    assert_eq!(give_bar_ending_at_the_open(&mut venue), []);
    advance(&mut venue, time(OPEN + 2));
    let outcome = venue.open_order(gtc_buy("early", "1"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert!(holds(&venue));
}

/// The session has been seen, and a print of before it given late does not undo that.
#[test]
fn a_print_of_before_the_open_given_out_of_order_leaves_the_session_seen() {
    let mut venue = before_the_open(MarketOrderTiming::OnArrival);
    let _ = give(&mut venue, OPEN + 2, print("100", "1"), OPEN + 3);
    let _ = give(&mut venue, OPEN - 1, print("100", "1"), OPEN + 4);
    advance(&mut venue, time(OPEN + 5));
    let outcome = venue.open_order(gtc_buy("order", "1"));
    assert_eq!(sizes(&outcome.events), one_at("100"));
}

#[test]
fn a_bar_of_the_session_given_after_the_close_still_counts() {
    let mut venue = before_the_open(MarketOrderTiming::OnArrival);
    let _ = give(&mut venue, OPEN + 2, print("100", "1"), OPEN + 2);
    buy_at_96(&mut venue, "1", OPEN + 3);
    assert_eq!(
        give(&mut venue, CLOSE, dipped_to("95"), CLOSE + 1),
        one_at("96")
    );
}

// --- Held orders -------------------------------------------------------------------------------

/// Asks whether the bar releases an order ahead of itself, then gives it: the two agree.
fn release(
    venue: &mut SimulatedVenue,
    as_of: i64,
    bar: MarketObservation,
    now: i64,
) -> Vec<(Decimal, Decimal)> {
    let ahead = venue.fills_ahead_of(
        &instrument_name(),
        &bar.with_as_of(Some(time(as_of))),
        time(now),
    );
    let fills = give(venue, as_of, bar, now);
    assert_eq!(ahead, !fills.is_empty());
    fills
}

#[test]
fn only_a_bar_of_the_session_releases_a_held_order_however_late_it_is_given() {
    let mut venue = before_the_open(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let _ = venue.open_order(gtc_buy("held", "1"));
    assert_eq!(
        release(&mut venue, OPEN, bar("90", "90", "90"), OPEN + 1),
        []
    );
    assert!(holds(&venue));
    assert_eq!(
        release(&mut venue, OPEN + 60, bar("91", "90", "92"), OPEN + 61),
        one_at("91")
    );
}

/// The order was sent on the bar, so the same bar given again is no next bar for it.
#[test]
fn a_bar_given_twice_releases_no_order_sent_between() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = venue_from(&config, 0);
    let _ = give(&mut venue, 60, dipped_to("99"), 61);
    advance(&mut venue, time(62));
    let _ = venue.open_order(gtc_buy("held", "1"));

    assert_eq!(release(&mut venue, 60, dipped_to("99"), 63), []);
    assert!(holds(&venue));
    // A bar given at the instant of the last delivery is a next bar all the same.
    assert_eq!(release(&mut venue, 120, dipped_to("99"), 63), one_at("100"));
}

/// The bar only repeats the print, which came before the order: nothing has traded since that.
#[test]
fn a_bar_given_late_that_repeats_a_print_releases_no_order_sent_after_the_print() {
    let config = stale_config(Duration::from_secs(3600))
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = venue_from(&config, 0);
    let _ = give(&mut venue, 0, dipped_to("99"), 0);
    let _ = give(&mut venue, 2, print("100", "1"), 2);
    advance(&mut venue, time(3));
    let _ = venue.open_order(gtc_buy("held", "1"));

    assert_eq!(release(&mut venue, 60, dipped_to("99"), 65), []);
    assert!(holds(&venue));
}
