//! What a market order held for the next bar trades at when it arrived after that bar began: the
//! open within the grace period, and the close after it.

use super::*;
use crate::client::mock::{
    ClosedSessionPolicy, SessionCalendarConfig, SessionConfig, VenueLatency,
};
use rustrade_instrument::calendar::DailySession;

const MINUTE: Duration = Duration::from_secs(60);

fn millis(at: i64) -> Timestamp {
    time(0) + SignedDuration::from_millis(at)
}

/// Next-bar timing at the open, on a venue 30 ms away and 70 ms back.
fn config() -> MockExecutionConfig {
    let mut config = next_bar_config("10000", NextBarPrice::Open);
    config.latency = VenueLatency::new(Duration::from_millis(30), Duration::from_millis(70));
    config
}

/// A bar lasting `period`, or not saying.
fn observation(bar: MarketBar, period: Option<Duration>) -> MarketObservation {
    let bar = match period {
        Some(period) => bar.with_period(period),
        None => bar,
    };
    bar_observation(bar)
}

fn bar_observation(bar: MarketBar) -> MarketObservation {
    MarketObservation::new(traded(&bar.close.to_string())).with_bar(Some(bar))
}

/// A venue under `config` whose BTCUSDT's last bar ended at `time(60)`.
fn venue_from(config: &MockExecutionConfig, period: Option<Duration>) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(60));
    let first = observation(ohlc("100", "100", "100", "100"), period);
    assert!(
        venue
            .apply_market(&instrument_name(), first, time(60))
            .is_empty()
    );
    venue
}

/// What an order on `side` that arrives at `at` trades at in the bar from `time(60)` to
/// `time(120)`, which opens at 101, reaches 112 and 95, and closes at 110.
fn price_of(
    venue: &mut SimulatedVenue,
    period: Option<Duration>,
    side: Side,
    at: Timestamp,
) -> Decimal {
    advance(venue, at);
    let held = venue.open_order(market_order("held", side, "1", gtc()));
    assert_eq!(rested_open(&held).filled_quantity, Decimal::ZERO);
    let bar = observation(ohlc("101", "112", "95", "110"), period);
    let events = venue.apply_market(&instrument_name(), bar, time(120));
    let trades = trades_in(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(trades[0].time_exchange, time(120));
    trades[0].price
}

/// The grace is two round trips, whether or not the bars say their period.
#[test]
fn an_order_within_two_round_trips_of_the_bars_beginning_trades_at_its_open_and_a_later_one_at_its_close()
 {
    for period in [Some(MINUTE), None] {
        for (at, price) in [
            (60_000, "101"),
            (60_030, "101"),
            (60_200, "101"),
            (60_201, "110"),
            (90_000, "110"),
            (119_999, "110"),
        ] {
            for side in [Side::Buy, Side::Sell] {
                let mut venue = venue_from(&config(), period);
                assert_eq!(
                    price_of(&mut venue, period, side, millis(at)),
                    d(price),
                    "{side:?} at {at} ms, period {period:?}"
                );
            }
        }
    }
}

#[test]
fn the_grace_can_be_set_apart_from_the_latency() {
    for (grace, at, price) in [
        (Duration::ZERO, 60_000, "101"),
        (Duration::ZERO, 60_001, "110"),
        (Duration::from_secs(5), 65_000, "101"),
        (Duration::from_secs(5), 65_001, "110"),
        // Longer than any instant can be: no order is late.
        (Duration::MAX, 119_999, "101"),
    ] {
        let mut venue = venue_from(&config().with_next_bar_grace(grace), Some(MINUTE));
        assert_eq!(
            price_of(&mut venue, Some(MINUTE), Side::Buy, millis(at)),
            d(price),
            "{grace:?} at {at} ms"
        );
    }
}

/// The whole bar's extreme is never better than that of what was left of it.
#[test]
fn the_adverse_extreme_is_the_whole_bars_whenever_the_order_arrived() {
    let mut config = config();
    config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::AdverseExtreme);
    for at in [60_000, 90_000] {
        for (side, price) in [(Side::Buy, "112"), (Side::Sell, "95")] {
            let mut venue = venue_from(&config, Some(MINUTE));
            assert_eq!(
                price_of(&mut venue, Some(MINUTE), side, millis(at)),
                d(price)
            );
        }
    }
}

/// A tick after the last bar does not make the next one begin later.
#[test]
fn a_bar_without_a_period_began_where_the_last_bar_ended_whatever_ticks_came_since() {
    let mut venue = venue_from(&config(), None);
    let _ = observe(&mut venue, 80, traded("104"));
    assert_eq!(
        price_of(&mut venue, None, Side::Buy, time(80)),
        d("110"),
        "it was there for the tick, not for the open"
    );
}

/// An order sent in a gap between bars was there for the open of the bar after it, which only that
/// bar's period can say.
#[test]
fn an_order_sent_in_a_gap_trades_at_the_open_of_a_bar_that_says_it_began_after_it() {
    for (period, price) in [(Some(Duration::from_secs(10)), "101"), (None, "110")] {
        let mut venue = venue_from(&config(), period);
        assert_eq!(
            price_of(&mut venue, period, Side::Buy, time(90)),
            d(price),
            "{period:?}"
        );
    }
}

/// New York's hours, with orders that arrive outside them kept for the open.
fn new_york_hours() -> SessionConfig {
    let hours = DailySession::new(
        Time::new(9, 30, 0, 0).unwrap(),
        Time::new(16, 0, 0, 0).unwrap(),
        rustrade_instrument::zone::new_york().clone(),
    )
    .unwrap();
    SessionConfig::new(SessionCalendarConfig::Daily(hours))
        .with_when_closed(ClosedSessionPolicy::Hold)
}

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// The last hourly bar of a session is half an hour long and still labelled an hour, so it began
/// where the bar before it ended. A print inside it does not change that.
#[test]
fn a_bar_cut_short_by_its_session_began_where_the_bar_before_it_ended() {
    const HOUR: Duration = Duration::from_secs(60 * 60);
    let (last, close) = (at("2023-11-15T20:30:00Z"), at("2023-11-15T21:00:00Z"));
    for printed in [false, true] {
        for (sent, price) in [
            ("2023-11-15T20:30:00.05Z", "101"),
            ("2023-11-15T20:40:00Z", "110"),
        ] {
            let config = config().with_sessions(new_york_hours());
            let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
            advance(&mut venue, last);
            let first = observation(ohlc("100", "100", "100", "100"), Some(HOUR));
            let _ = venue.apply_market(&instrument_name(), first, last);
            advance(&mut venue, at(sent));
            let _ = venue.open_order(gtc_buy("held", "1"));
            if printed {
                let print = MarketObservation::new(traded("104"))
                    .with_trade(Some(MarketTrade::new(d("104"))));
                let at = at("2023-11-15T20:45:00Z");
                assert!(venue.apply_market(&instrument_name(), print, at).is_empty());
            }

            let cut = observation(ohlc("101", "112", "95", "110"), Some(HOUR));
            let events = venue.apply_market(&instrument_name(), cut, close);
            assert_eq!(
                trades_in(&events)[0].price,
                d(price),
                "sent {sent}, printed: {printed}"
            );
        }
    }
}

/// A finer bar inside a coarse one does not make the coarse one begin later.
#[test]
fn a_bar_of_another_timeframe_does_not_move_where_a_bar_began() {
    let mut venue = venue_from(&config(), Some(MINUTE));
    let fine = observation(
        ohlc("104", "104", "104", "104"),
        Some(Duration::from_secs(1)),
    );
    let _ = venue.apply_market(&instrument_name(), fine, time(90));
    assert_eq!(
        price_of(&mut venue, Some(MINUTE), Side::Buy, time(90)),
        d("110")
    );
}

/// A venue restored with an order held has seen no bar, so nothing says when the first one began if
/// it states no period, and an order there by its end is not late for it, even with a calendar.
#[test]
fn a_restored_order_there_by_the_end_of_a_first_bar_with_no_period_is_on_time() {
    for (period, price) in [(None, "101"), (Some(MINUTE), "110")] {
        let config = config().with_sessions(new_york_hours());
        let mut original = SimulatedVenue::new_market_driven(&config, spot_instruments());
        let last = at("2023-11-15T15:00:00Z");
        advance(&mut original, last);
        let bar = observation(ohlc("100", "100", "100", "100"), period);
        let _ = original.apply_market(&instrument_name(), bar, last);
        advance(&mut original, at("2023-11-15T15:00:30Z"));
        let _ = original.open_order(gtc_buy("held", "1"));

        let mut restored =
            SimulatedVenue::from_snapshot(&config, spot_instruments(), original.snapshot())
                .unwrap();
        let first = observation(ohlc("101", "112", "95", "110"), period);
        let next = at("2023-11-15T15:01:00Z");
        let events = restored.apply_market(&instrument_name(), first, next);
        assert_eq!(trades_in(&events)[0].price, d(price), "{period:?}");
    }
}

/// A weekly bar begins at the open of the week's first session, not of the one it ends in, so an
/// order sent midweek was not there for its open.
#[test]
fn an_order_sent_midweek_trades_at_a_weekly_bars_close() {
    const WEEK: Duration = Duration::from_secs(7 * 24 * 60 * 60);
    let (last_friday, friday) = (at("2023-11-10T21:00:00Z"), at("2023-11-17T21:00:00Z"));
    for period in [Some(WEEK), None] {
        for (sent, price) in [
            // At the weekend, and at midday on Wednesday.
            ("2023-11-11T12:00:00Z", "101"),
            ("2023-11-15T17:00:00Z", "110"),
        ] {
            let config = config().with_sessions(new_york_hours());
            let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
            advance(&mut venue, last_friday);
            let last = observation(ohlc("100", "100", "100", "100"), period);
            let _ = venue.apply_market(&instrument_name(), last, last_friday);
            advance(&mut venue, at(sent));
            let _ = venue.open_order(gtc_buy("held", "1"));

            let week = observation(ohlc("101", "112", "95", "110"), period);
            let events = venue.apply_market(&instrument_name(), week, friday);
            assert_eq!(
                trades_in(&events)[0].price,
                d(price),
                "sent {sent}, period {period:?}"
            );
        }
    }
}

/// An order queued while the session is closed is there for the open.
#[test]
fn an_order_queued_for_the_session_trades_at_its_first_bars_open() {
    let config = config().with_sessions(new_york_hours());
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    let tuesday = at("2023-11-14T21:00:00Z");
    advance(&mut venue, tuesday);
    let last = observation(ohlc("100", "100", "100", "100"), Some(MINUTE));
    let _ = venue.apply_market(&instrument_name(), last, tuesday);
    advance(&mut venue, at("2023-11-15T02:00:00Z"));
    assert!(
        venue
            .open_order(gtc_buy("queued", "1"))
            .response
            .state
            .is_accepted()
    );

    let first = observation(ohlc("101", "112", "95", "110"), Some(MINUTE));
    let events = venue.apply_market(&instrument_name(), first, at("2023-11-15T14:31:00Z"));
    assert_eq!(trades_in(&events)[0].price, d("101"));
}

/// The bar's spread is measured around the price the order is given.
#[test]
fn a_late_order_crosses_the_spread_around_the_close() {
    let mut venue = venue_from(&config(), Some(MINUTE));
    venue.fill_model =
        taker_pricing::TakerPricing::new(Arc::new(SimFillConfig::BidAsk(BidAskFillModel)));
    advance(&mut venue, time(90));
    let _ = venue.open_order(gtc_buy("held", "1"));

    let bar = ohlc("101", "112", "95", "110").with_spread(Some(d("4")));
    let bar = observation(bar, Some(MINUTE));
    let events = venue.apply_market(&instrument_name(), bar, time(120));
    assert_eq!(trades_in(&events)[0].price, d("112"));
}

/// A limit order that waited out a stale market is decided against the price a market order would
/// have been given.
#[test]
fn a_limit_order_held_for_the_next_bar_is_decided_at_the_close_if_it_arrived_late() {
    for (at, traded_at) in [(60_050, Some("101")), (90_000, None)] {
        let max_age = Duration::from_millis(20);
        let config = config().with_stale_market(StaleMarketPolicy::Wait { max_age });
        let mut venue = venue_from(&config, Some(MINUTE));
        advance(&mut venue, millis(at));
        let _ = venue.open_order(gtc_limit("waiting", Side::Buy, "1", "105"));
        assert!(venue.account.orders().holds(&instrument_name()));

        let bar = observation(ohlc("101", "112", "101", "110"), Some(MINUTE));
        let events = venue.apply_market(&instrument_name(), bar, time(120));
        let prices = trades_in(&events)
            .iter()
            .map(|trade| trade.price)
            .collect::<Vec<_>>();
        assert_eq!(prices, traded_at.map(d).into_iter().collect::<Vec<_>>());
        let rests = venue
            .account
            .orders()
            .is_queued(&ClientOrderId::new("waiting"));
        assert_eq!(rests, traded_at.is_none(), "the close is beyond its limit");
    }
}

/// A daily bar is labelled from the close before. With a calendar, an order sent overnight was
/// there for its open, and one sent during the session was not. Without one, neither is known to
/// have been.
#[test]
fn an_order_sent_overnight_trades_at_a_daily_bars_open_where_a_calendar_says_when_that_is() {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    let (tuesday, wednesday) = (at("2023-11-14T21:00:00Z"), at("2023-11-15T21:00:00Z"));

    for (sent, with_calendar, without) in [
        ("2023-11-14T21:00:00.03Z", "101", "101"),
        ("2023-11-15T02:00:00Z", "101", "110"),
        ("2023-11-15T14:30:00.1Z", "101", "110"),
        ("2023-11-15T16:00:00Z", "110", "110"),
    ] {
        for (config, price, period) in [
            (
                config().with_sessions(new_york_hours()),
                with_calendar,
                Some(DAY),
            ),
            (
                config().with_sessions(new_york_hours()),
                with_calendar,
                None,
            ),
            (config(), without, Some(DAY)),
            (config(), without, None),
        ] {
            let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
            advance(&mut venue, tuesday);
            let day = |open, close| observation(ohlc(open, "112", "95", close), period);
            let _ = venue.apply_market(&instrument_name(), day("100", "100"), tuesday);
            advance(&mut venue, at(sent));
            let held = venue.open_order(gtc_buy("held", "1"));
            assert!(held.response.state.is_accepted());

            let events = venue.apply_market(&instrument_name(), day("101", "110"), wednesday);
            assert_eq!(
                trades_in(&events)[0].price,
                d(price),
                "sent {sent}, period {period:?}"
            );
        }
    }
}

/// A stored config that does not state the grace has the default.
#[test]
fn the_grace_is_left_out_of_a_stored_config_unless_it_is_set() {
    let unset = config();
    let stored = serde_json::to_value(&unset).unwrap();
    assert!(stored.get("next_bar_grace").is_none());
    assert_eq!(
        serde_json::from_value::<MockExecutionConfig>(stored).unwrap(),
        unset
    );

    let set = unset.with_next_bar_grace(Duration::from_millis(250));
    let stored = serde_json::to_value(&set).unwrap();
    assert_eq!(stored["next_bar_grace"], "PT0.25S");
    assert_eq!(
        serde_json::from_value::<MockExecutionConfig>(stored).unwrap(),
        set
    );
}
