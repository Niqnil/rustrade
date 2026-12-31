//! What fills a resting limit order: a book at the touch, and a trade print or a bar's extreme under
//! [`RestingFill`]; a bar only if it began once the order was queued; and the open of a session's
//! first bar for an order that rested over the gap.

use super::*;
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig},
    fill::RestingFill,
};
use rustrade_instrument::calendar::DailySession;
use std::time::Duration;

const MINUTE: Duration = Duration::from_secs(60);

/// A venue holding 10 BTC and 10,000 USDT under `rule`, whose BTCUSDT last traded at 100 at
/// `time(0)`.
fn venue_under(rule: RestingFill) -> SimulatedVenue {
    venue_from(&spot_config("10", "10000", FeeModelConfig::default()).with_resting_fill(rule))
}

fn venue_from(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(0));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(traded("100")),
                time(0)
            )
            .is_empty()
    );
    venue
}

fn order(
    venue: &mut SimulatedVenue,
    cid: &str,
    side: Side,
    limit: &str,
) -> Vec<UnindexedAccountEvent> {
    let outcome = venue.open_order(limit_request(cid, side, "1", limit, gtc()));
    assert_eq!(
        rested_open(&outcome).filled_quantity,
        Decimal::ZERO,
        "{cid} rests"
    );
    outcome.events
}

fn observe(
    venue: &mut SimulatedVenue,
    observation: MarketObservation,
    at: Timestamp,
) -> Vec<(String, Decimal)> {
    advance(venue, at);
    fills(&venue.apply_market(&instrument_name(), observation, at))
}

/// A bar of `open`, `high`, `low` and `close` lasting a minute, with its close as the last trade.
fn minute_bar(open: &str, high: &str, low: &str, close: &str) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        MarketBar::new(d(open), d(high), d(low), d(close)).with_period(MINUTE),
    ))
}

/// The client order id and price of each trade in `events`, in order.
fn fills(events: &[UnindexedAccountEvent]) -> Vec<(String, Decimal)> {
    trades_in(events)
        .iter()
        .map(|trade| {
            let cid = trade.client_order_id.as_ref().expect("an order's trade");
            (cid.0.to_string(), trade.price)
        })
        .collect()
}

fn filled(cid: &str, price: &str) -> Vec<(String, Decimal)> {
    vec![(cid.to_owned(), d(price))]
}

// --- The setting -------------------------------------------------------------------------------

#[test]
fn trade_through_is_the_default() {
    assert_eq!(RestingFill::default(), RestingFill::TradeThrough);
    assert_eq!(
        spot_config("10", "10000", FeeModelConfig::default()).resting_fill,
        RestingFill::TradeThrough
    );
}

#[test]
fn each_rule_says_which_trade_prices_fill_each_side() {
    let cases = [
        (RestingFill::TradeThrough, Side::Buy, "99", true),
        (RestingFill::TradeThrough, Side::Buy, "100", false),
        (RestingFill::TradeThrough, Side::Buy, "101", false),
        (RestingFill::TradeThrough, Side::Sell, "101", true),
        (RestingFill::TradeThrough, Side::Sell, "100", false),
        (RestingFill::TradeThrough, Side::Sell, "99", false),
        (RestingFill::Touch, Side::Buy, "99", true),
        (RestingFill::Touch, Side::Buy, "100", true),
        (RestingFill::Touch, Side::Buy, "101", false),
        (RestingFill::Touch, Side::Sell, "101", true),
        (RestingFill::Touch, Side::Sell, "100", true),
        (RestingFill::Touch, Side::Sell, "99", false),
    ];
    for (rule, side, price, fills) in cases {
        assert_eq!(
            rule.fills(side, d("100"), d(price)),
            fills,
            "{rule:?} {side:?} at 100, trade at {price}"
        );
    }
}

// --- Trade prints ------------------------------------------------------------------------------

#[test]
fn under_trade_through_a_print_at_the_limit_does_not_fill_and_one_through_it_does() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");
    order(&mut venue, "sell", Side::Sell, "105");

    assert!(observe(&mut venue, MarketObservation::new(traded("95")), time(1)).is_empty());
    assert!(observe(&mut venue, MarketObservation::new(traded("105")), time(2)).is_empty());
    assert_eq!(
        observe(&mut venue, MarketObservation::new(traded("94.99")), time(3)),
        filled("buy", "95")
    );
    assert_eq!(
        observe(
            &mut venue,
            MarketObservation::new(traded("105.01")),
            time(4)
        ),
        filled("sell", "105")
    );
}

#[test]
fn under_touch_a_print_at_the_limit_fills() {
    let mut venue = venue_under(RestingFill::Touch);
    order(&mut venue, "buy", Side::Buy, "95");
    order(&mut venue, "sell", Side::Sell, "105");

    assert_eq!(
        observe(&mut venue, MarketObservation::new(traded("95")), time(1)),
        filled("buy", "95")
    );
    assert_eq!(
        observe(&mut venue, MarketObservation::new(traded("105")), time(2)),
        filled("sell", "105")
    );
}

// --- The book ----------------------------------------------------------------------------------

#[test]
fn under_either_rule_an_offer_at_the_limit_fills_a_resting_buy() {
    for rule in [RestingFill::TradeThrough, RestingFill::Touch] {
        let mut venue = venue_under(rule);
        order(&mut venue, "buy", Side::Buy, "95");
        order(&mut venue, "sell", Side::Sell, "105");

        assert_eq!(
            observe(
                &mut venue,
                MarketObservation::new(book("94", "95")),
                time(1)
            ),
            filled("buy", "95"),
            "{rule:?}"
        );
        assert_eq!(
            observe(
                &mut venue,
                MarketObservation::new(book("105", "106")),
                time(2)
            ),
            filled("sell", "105"),
            "{rule:?}"
        );
    }
}

#[test]
fn a_book_is_not_second_guessed_by_a_last_trade_through_the_limit() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");

    let snapshot = MarketSnapshot {
        last_price: Some(d("94")),
        ..book("94.5", "96")
    };
    assert!(observe(&mut venue, MarketObservation::new(snapshot), time(1)).is_empty());
}

// --- Bars --------------------------------------------------------------------------------------

#[test]
fn a_bar_whose_low_trades_through_a_resting_buy_fills_it_at_its_limit() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");

    // Closes far above the limit, which a close-only test never filled.
    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(60)),
        filled("buy", "95")
    );
}

#[test]
fn a_bar_whose_high_trades_through_a_resting_sell_fills_it_at_its_limit() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "sell", Side::Sell, "105");

    assert_eq!(
        observe(&mut venue, minute_bar("100", "106", "99", "100"), time(60)),
        filled("sell", "105")
    );
}

#[test]
fn a_bar_reaching_the_limit_exactly_fills_only_under_touch() {
    for (rule, fills) in [
        (RestingFill::TradeThrough, false),
        (RestingFill::Touch, true),
    ] {
        let mut venue = venue_under(rule);
        order(&mut venue, "buy", Side::Buy, "95");
        order(&mut venue, "sell", Side::Sell, "105");

        let got = observe(&mut venue, minute_bar("100", "105", "95", "100"), time(60));
        let want = match fills {
            true => vec![("buy".to_owned(), d("95")), ("sell".to_owned(), d("105"))],
            false => vec![],
        };
        assert_eq!(got, want, "{rule:?}");
    }
}

#[test]
fn a_bar_on_a_continuous_venue_opening_through_the_limit_fills_at_the_limit() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");

    assert_eq!(
        observe(&mut venue, minute_bar("90", "92", "89", "91"), time(60)),
        filled("buy", "95"),
        "no session opens, so the gap is not an opening auction"
    );
}

// --- No same-bar test --------------------------------------------------------------------------

#[test]
fn a_bar_that_began_before_the_order_arrived_does_not_fill_it_on_its_extreme() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    // Joins its queue 30 seconds into the bar that ends at 60.
    advance(&mut venue, time(30));
    order(&mut venue, "buy", Side::Buy, "95");

    assert!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(60)).is_empty(),
        "the low may have traded before the order arrived"
    );
    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(120)),
        filled("buy", "95"),
        "the next bar began after it arrived"
    );
}

#[test]
fn a_bar_beginning_as_the_order_arrives_counts_for_it() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    advance(&mut venue, time(60));
    order(&mut venue, "buy", Side::Buy, "95");

    // Began at 60 and covers what traded after it.
    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(120)),
        filled("buy", "95")
    );
}

#[test]
fn a_bar_that_began_before_the_order_arrived_still_fills_it_on_its_close() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    advance(&mut venue, time(30));
    order(&mut venue, "buy", Side::Buy, "95");

    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "93", "94"), time(60)),
        filled("buy", "95"),
        "the close traded after the order arrived"
    );
}

/// [`minute_bar`], which does not say how long it lasted.
fn bar_of_unknown_length(open: &str, high: &str, low: &str, close: &str) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(MarketBar::new(
        d(open),
        d(high),
        d(low),
        d(close),
    )))
}

/// A tick since the last bar, before the order or after it, says nothing of when a bar began.
#[test]
fn a_bar_of_unknown_length_began_where_the_last_bar_ended_whatever_ticks_came_since() {
    let bar = || bar_of_unknown_length("100", "101", "94", "100");
    for tick in [None, Some(20), Some(40)] {
        for (sent, counts) in [(0, true), (30, false)] {
            let mut venue = venue_under(RestingFill::TradeThrough);
            let last = bar_of_unknown_length("100", "100", "100", "100");
            assert!(observe(&mut venue, last, time(0)).is_empty());
            let mut events: Vec<_> = tick.into_iter().map(|at| (at, false)).collect();
            events.push((sent, true));
            events.sort_unstable();
            for (at, order_sent) in events {
                advance(&mut venue, time(at));
                if order_sent {
                    order(&mut venue, "buy", Side::Buy, "95");
                } else {
                    let tick = MarketObservation::new(traded("100"));
                    assert!(observe(&mut venue, tick, time(at)).is_empty());
                }
            }

            let first = observe(&mut venue, bar(), time(60));
            let expected = if counts { filled("buy", "95") } else { vec![] };
            assert_eq!(first, expected, "sent at {sent}, tick at {tick:?}");
            if !counts {
                assert_eq!(observe(&mut venue, bar(), time(120)), filled("buy", "95"));
            }
        }
    }
}

/// Nothing says when the first bar of an instrument began, if it does not. Its close still counts.
#[test]
fn the_first_bar_counts_for_no_order_on_its_extreme_if_it_is_of_unknown_length() {
    for (close, expected) in [("100", vec![]), ("94", filled("buy", "95"))] {
        // A last trade at 0, and an order as it was seen.
        let mut venue = venue_under(RestingFill::TradeThrough);
        order(&mut venue, "buy", Side::Buy, "95");
        let first = bar_of_unknown_length("100", "101", "94", close);
        assert_eq!(observe(&mut venue, first, time(60)), expected, "{close}");
    }
}

/// Such as one that corrects it. It began where the last one did, not where that one ended, and if
/// it is of unknown length, however late it comes.
#[test]
fn a_second_bar_at_the_instant_of_the_last_counts_for_the_orders_that_one_did() {
    type Bar = fn(&str, &str, &str, &str) -> MarketObservation;
    for (bar, late) in [
        (minute_bar as Bar, false),
        (bar_of_unknown_length, false),
        (bar_of_unknown_length, true),
    ] {
        for (sent, counts) in [(0, true), (30, false)] {
            let mut venue = venue_under(RestingFill::TradeThrough);
            assert!(observe(&mut venue, bar("100", "100", "100", "100"), time(0)).is_empty());
            advance(&mut venue, time(sent));
            order(&mut venue, "buy", Side::Buy, "95");
            assert!(observe(&mut venue, bar("100", "101", "96", "100"), time(60)).is_empty());
            if late {
                advance(&mut venue, time(90));
            }
            // Twice, as a feed may correct a bar more than once.
            assert!(observe(&mut venue, bar("100", "101", "95.5", "100"), time(60)).is_empty());
            assert_eq!(
                observe(&mut venue, bar("100", "101", "94", "100"), time(60)),
                if counts { filled("buy", "95") } else { vec![] },
                "sent at {sent}, late: {late}"
            );
        }
    }
}

/// A bar labelled from inside the bar before it began where that one ended, and so did its
/// correction.
#[test]
fn a_correction_of_a_bar_cut_short_begins_where_the_bar_before_it_ended() {
    const HOUR: Duration = Duration::from_secs(60 * 60);
    for (sent, counts) in [(60 * 60, true), (60 * 60 + 1, false)] {
        let mut venue = venue_under(RestingFill::TradeThrough);
        let first = bar_lasting(HOUR, ["100", "100", "100", "100"]);
        assert!(observe(&mut venue, first, time(60 * 60)).is_empty());
        advance(&mut venue, time(sent));
        order(&mut venue, "buy", Side::Buy, "95");
        // Half an hour later, labelled an hour.
        let end = time(90 * 60);
        let short = bar_lasting(HOUR, ["100", "101", "96", "100"]);
        assert!(observe(&mut venue, short, end).is_empty());
        let corrected = bar_lasting(HOUR, ["100", "101", "94", "100"]);
        assert_eq!(
            observe(&mut venue, corrected, end),
            if counts { filled("buy", "95") } else { vec![] },
            "sent at {sent}"
        );
    }
}

#[test]
fn a_better_order_passed_over_by_a_bar_does_not_stop_a_worse_earlier_one_filling() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "early", Side::Buy, "95");
    advance(&mut venue, time(30));
    order(&mut venue, "late", Side::Buy, "97");

    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(60)),
        filled("early", "95"),
    );
    assert!(
        venue
            .account
            .orders()
            .resting_order(&ClientOrderId::new("late"))
            .is_some(),
        "the later, better order still rests"
    );
}

// --- A session's first bar ---------------------------------------------------------------------

// November 2023, New York on EST (UTC-5): sessions from 14:30 to 21:00 UTC.

/// Tuesday, a minute before the close.
const TUE_LAST_MINUTE: &str = "2023-11-14T20:59:00Z";
/// Tuesday's close.
const TUE_CLOSE: &str = "2023-11-14T21:00:00Z";
/// Wednesday, at the open: the end of the minute bar before the session.
const WED_OPEN: &str = "2023-11-15T14:30:00Z";
/// Wednesday, a minute after the open: the end of the session's first minute bar.
const WED_FIRST_MINUTE: &str = "2023-11-15T14:31:00Z";
/// Wednesday, two minutes after the open.
const WED_SECOND_MINUTE: &str = "2023-11-15T14:32:00Z";

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// A venue under `rule` in New York's hours, with orders kept resting while closed, whose BTCUSDT
/// last traded at 100 with a minute bar ending at `now`.
fn session_venue(rule: RestingFill, now: &str) -> SimulatedVenue {
    session_venue_when_closed(rule, now, ClosedSessionPolicy::Hold)
}

/// [`session_venue`] with `when_closed` as its policy outside the session.
fn session_venue_when_closed(
    rule: RestingFill,
    now: &str,
    when_closed: ClosedSessionPolicy,
) -> SimulatedVenue {
    let calendar = SessionCalendarConfig::Daily(
        DailySession::new(
            Time::new(9, 30, 0, 0).unwrap(),
            Time::new(16, 0, 0, 0).unwrap(),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    );
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_sessions(SessionConfig::new(calendar).with_when_closed(when_closed))
        .with_resting_fill(rule);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, at(now));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                minute_bar("100", "100", "100", "100"),
                at(now)
            )
            .is_empty()
    );
    venue
}

#[test]
fn a_session_first_bar_opening_through_a_resting_buy_fills_it_at_the_open() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "buy", Side::Buy, "95");
    order(&mut venue, "sell", Side::Sell, "105");

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "96", "89", "93"),
            at(WED_FIRST_MINUTE)
        ),
        filled("buy", "90"),
        "it rested over the gap, and the open traded through it"
    );
}

#[test]
fn a_session_first_bar_opening_through_a_resting_sell_fills_it_at_the_open() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "sell", Side::Sell, "105");

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("110", "111", "104", "108"),
            at(WED_FIRST_MINUTE)
        ),
        filled("sell", "110")
    );
}

#[test]
fn a_session_first_bar_opening_at_the_limit_fills_at_the_limit() {
    // Under trade-through, an open at the limit is not through it: the low fills it, at the limit.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "buy", Side::Buy, "95");
    assert_eq!(
        observe(
            &mut venue,
            minute_bar("95", "96", "94", "95"),
            at(WED_FIRST_MINUTE)
        ),
        filled("buy", "95")
    );
}

#[test]
fn a_later_bar_in_the_session_opening_through_the_limit_fills_at_the_limit() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    assert!(
        observe(
            &mut venue,
            minute_bar("100", "100", "100", "100"),
            at(WED_FIRST_MINUTE)
        )
        .is_empty()
    );
    order(&mut venue, "buy", Side::Buy, "95");

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "92", "89", "91"),
            at(WED_SECOND_MINUTE)
        ),
        filled("buy", "95"),
        "inside the session it is the maker, and fills at its limit"
    );
}

#[test]
fn an_order_resting_since_the_previous_session_fills_at_the_next_open() {
    // A minute before the close, so the order rests over the gap from inside the session.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_LAST_MINUTE);
    order(&mut venue, "before", Side::Buy, "95");
    assert!(
        observe(
            &mut venue,
            minute_bar("100", "100", "100", "100"),
            at(TUE_CLOSE)
        )
        .is_empty()
    );

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "92", "89", "91"),
            at(WED_FIRST_MINUTE)
        ),
        filled("before", "90")
    );
}

#[test]
fn an_order_placed_during_the_session_first_bar_is_not_filled_at_its_open() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    // Thirty seconds after the open, before anything in the session is observed.
    advance(&mut venue, at("2023-11-15T14:30:30Z"));
    order(&mut venue, "during", Side::Buy, "95");

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "92", "89", "91"),
            at(WED_FIRST_MINUTE)
        ),
        filled("during", "95"),
        "the open traded before it arrived; the close, after, fills it at its limit"
    );
}

/// A bar of `open`, `high`, `low` and `close` lasting `period`, with its close as the last trade.
fn bar_lasting(period: Duration, [open, high, low, close]: [&str; 4]) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        MarketBar::new(d(open), d(high), d(low), d(close)).with_period(period),
    ))
}

/// What a buy at 95 and a sell at 105, sent at `sent`, fill at in `bar`, observed at `end` after a
/// bar as long that ended at Tuesday's close.
fn fills_in(
    venue: &mut SimulatedVenue,
    period: Duration,
    sent: &str,
    bar: [&str; 4],
    end: &str,
) -> Vec<(String, Decimal)> {
    let last = bar_lasting(period, ["100", "100", "100", "100"]);
    assert!(observe(venue, last, at(TUE_CLOSE)).is_empty());
    advance(venue, at(sent));
    order(venue, "buy", Side::Buy, "95");
    order(venue, "sell", Side::Sell, "105");
    observe(venue, bar_lasting(period, bar), at(end))
}

/// A daily bar is a day long by its label, so it begins at the close before, and all it holds
/// traded in its session.
#[test]
fn a_daily_bar_counts_for_an_order_sent_before_its_session_opened() {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    const WED_CLOSE: &str = "2023-11-15T21:00:00Z";
    let both = [filled("buy", "95"), filled("sell", "105")].concat();
    let reaches_both = ["100", "106", "94", "100"];
    for when_closed in [ClosedSessionPolicy::Off, ClosedSessionPolicy::Hold] {
        for (sent, bar, expected) in [
            (TUE_CLOSE, reaches_both, both.clone()),
            // Sent on the close, and there after its latency.
            ("2023-11-14T21:00:00.05Z", reaches_both, both.clone()),
            ("2023-11-15T02:00:00Z", reaches_both, both.clone()),
            (WED_OPEN, reaches_both, both.clone()),
            // The low and the high may have traded before it, and the close did not reach it.
            ("2023-11-15T14:30:01Z", reaches_both, vec![]),
            // Opened through, it fills at the open.
            (
                "2023-11-15T02:00:00Z",
                ["90", "101", "89", "100"],
                filled("buy", "90"),
            ),
            (
                "2023-11-15T02:00:00Z",
                ["110", "111", "99", "100"],
                filled("sell", "110"),
            ),
        ] {
            let mut venue =
                session_venue_when_closed(RestingFill::TradeThrough, TUE_LAST_MINUTE, when_closed);
            assert_eq!(
                fills_in(&mut venue, DAY, sent, bar, WED_CLOSE),
                expected,
                "{when_closed:?}, sent {sent}, {bar:?}"
            );
        }
    }

    // With no calendar, the bar is taken to trade all day.
    for (sent, expected) in [(TUE_CLOSE, both), ("2023-11-15T02:00:00Z", vec![])] {
        let config = spot_config("10", "10000", FeeModelConfig::default());
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        assert_eq!(
            fills_in(&mut venue, DAY, sent, reaches_both, WED_CLOSE),
            expected,
            "no calendar, sent {sent}"
        );
    }
}

/// Stamped after the session, it does not say that it holds its open, so an order it opens through
/// fills at its own limit.
#[test]
fn a_bar_of_unknown_length_opens_a_session_only_if_stamped_in_it() {
    // Midnight in New York, after Wednesday's session.
    const WED_MIDNIGHT: &str = "2023-11-16T05:00:00Z";
    for when_closed in [ClosedSessionPolicy::Off, ClosedSessionPolicy::Hold] {
        for (end, price) in [("2023-11-15T21:00:00Z", "90"), (WED_MIDNIGHT, "95")] {
            let mut venue =
                session_venue_when_closed(RestingFill::TradeThrough, TUE_LAST_MINUTE, when_closed);
            let last = bar_of_unknown_length("100", "100", "100", "100");
            assert!(observe(&mut venue, last, at(TUE_CLOSE)).is_empty());
            advance(&mut venue, at("2023-11-15T02:00:00Z"));
            order(&mut venue, "buy", Side::Buy, "95");
            let bar = bar_of_unknown_length("90", "101", "89", "100");
            assert_eq!(
                observe(&mut venue, bar, at(end)),
                filled("buy", price),
                "{when_closed:?}, stamped {end}"
            );
        }
    }
}

/// An hourly bar over the open is labelled from before it.
#[test]
fn a_bar_over_the_open_counts_for_an_order_sent_before_it() {
    const HOUR: Duration = Duration::from_secs(60 * 60);
    for (sent, expected) in [
        ("2023-11-15T14:15:00Z", filled("buy", "95")),
        ("2023-11-15T14:45:00Z", vec![]),
    ] {
        let mut venue = session_venue(RestingFill::TradeThrough, TUE_LAST_MINUTE);
        let bar = ["100", "101", "94", "100"];
        assert_eq!(
            fills_in(&mut venue, HOUR, sent, bar, "2023-11-15T15:00:00Z"),
            expected,
            "sent {sent}"
        );
    }
}

/// A bar of several sessions begins at the first of them, not at each.
#[test]
fn a_bar_of_several_sessions_does_not_count_for_an_order_sent_between_them() {
    const TWO_DAYS: Duration = Duration::from_secs(2 * 24 * 60 * 60);
    for (sent, expected) in [
        ("2023-11-15T02:00:00Z", filled("buy", "95")),
        ("2023-11-16T02:00:00Z", vec![]),
    ] {
        let mut venue = session_venue(RestingFill::TradeThrough, TUE_LAST_MINUTE);
        let bar = ["100", "101", "94", "100"];
        assert_eq!(
            fills_in(&mut venue, TWO_DAYS, sent, bar, "2023-11-16T21:00:00Z"),
            expected,
            "sent {sent}"
        );
    }
}

#[test]
fn a_bar_ending_at_the_open_does_not_open_the_session() {
    // Off trades at every hour, so the bar before the session matches; it holds nothing from the
    // session, so it fills the order as the maker, at its limit.
    let mut venue = session_venue_when_closed(
        RestingFill::TradeThrough,
        TUE_CLOSE,
        ClosedSessionPolicy::Off,
    );
    order(&mut venue, "buy", Side::Buy, "95");

    assert_eq!(
        observe(&mut venue, minute_bar("90", "92", "89", "91"), at(WED_OPEN)),
        filled("buy", "95")
    );
}

#[test]
fn the_bar_after_one_ending_at_the_open_opens_the_session() {
    let mut venue = session_venue_when_closed(
        RestingFill::TradeThrough,
        TUE_CLOSE,
        ClosedSessionPolicy::Off,
    );
    order(&mut venue, "buy", Side::Buy, "95");
    assert!(
        observe(
            &mut venue,
            minute_bar("100", "100", "100", "100"),
            at(WED_OPEN)
        )
        .is_empty()
    );

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "92", "89", "91"),
            at(WED_FIRST_MINUTE)
        ),
        filled("buy", "90"),
        "the bar before held nothing from the session, so this one is its first"
    );
}

#[test]
fn a_first_observation_of_unknown_length_counts_only_its_close() {
    let config = spot_config("10", "10000", FeeModelConfig::default());
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(0));
    order(&mut venue, "buy", Side::Buy, "95");
    let bar = |close: &str| {
        MarketObservation::new(traded(close)).with_bar(Some(MarketBar::new(
            d("100"),
            d("101"),
            d("90"),
            d(close),
        )))
    };

    assert!(
        observe(&mut venue, bar("100"), time(60)).is_empty(),
        "nothing says when the bar began, so its low may have traded before the order arrived"
    );
    assert_eq!(
        observe(&mut venue, bar("100"), time(120)),
        filled("buy", "95"),
        "the next bar began at the first observation, after the order"
    );
}

#[test]
fn an_order_arriving_while_the_session_is_closed_fills_at_the_next_open() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    // Overnight, held for the open under `Hold`.
    advance(&mut venue, at("2023-11-15T02:00:00Z"));
    order(&mut venue, "overnight", Side::Buy, "95");

    assert_eq!(
        observe(
            &mut venue,
            minute_bar("90", "92", "89", "91"),
            at(WED_FIRST_MINUTE)
        ),
        filled("overnight", "90")
    );
}

/// A daily bar of `open`, `high`, `low` and `close`, with its close as the last trade.
fn daily_bar(open: &str, high: &str, low: &str, close: &str) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        MarketBar::new(d(open), d(high), d(low), d(close)).with_period(DAY),
    ))
}

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

#[test]
fn a_daily_bar_opening_through_the_limit_fills_at_the_open_however_it_is_stamped() {
    // At the close, and at midnight after it: both hold the whole session.
    for stamp in ["2023-11-15T21:00:00Z", "2023-11-16T05:00:00Z"] {
        let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
        order(&mut venue, "buy", Side::Buy, "95");

        assert_eq!(
            observe(&mut venue, daily_bar("90", "96", "89", "93"), at(stamp)),
            filled("buy", "90"),
            "stamped {stamp}"
        );
    }
}

#[test]
fn a_band_tighter_than_the_limit_bounds_the_open_fill() {
    let banded = |observation: MarketObservation| {
        observation.with_band(Some(VenuePriceBand::new(Some(d("93")), None)))
    };

    // Opening through the band's limit: at the open, which is better than either.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "buy", Side::Buy, "95");
    assert_eq!(
        observe(
            &mut venue,
            banded(minute_bar("90", "92", "89", "91")),
            at(WED_FIRST_MINUTE)
        ),
        filled("buy", "90")
    );
    assert_eq!(
        venue.balances(&[quote()])[0].balance.total,
        d("9910"),
        "it paid the open, not its limit"
    );

    // Opening inside the order's limit but beyond the band's: at the band's limit, as the maker.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "buy", Side::Buy, "95");
    assert_eq!(
        observe(
            &mut venue,
            banded(minute_bar("94", "94", "92", "93")),
            at(WED_FIRST_MINUTE)
        ),
        filled("buy", "93")
    );
}

#[test]
fn a_bar_of_no_length_counts_for_an_order_queued_at_its_instant() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    advance(&mut venue, time(60));
    order(&mut venue, "buy", Side::Buy, "95");
    let instant = MarketObservation::new(traded("100")).with_bar(Some(
        MarketBar::new(d("100"), d("100"), d("94"), d("100")).with_period(Duration::ZERO),
    ));

    assert_eq!(observe(&mut venue, instant, time(60)), filled("buy", "95"));
}

#[test]
fn an_amend_that_keeps_the_order_s_place_keeps_the_bars_that_count_for_it() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");
    advance(&mut venue, time(30));
    super::amend::amended(&super::amend::amend(
        &mut venue,
        "buy",
        AmendPatch::default().with_quantity(d("0.5")),
    ));

    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(60)),
        filled("buy", "95"),
        "a smaller quantity keeps its place, queued at 0, when the bar began"
    );
}

#[test]
fn an_amend_that_loses_the_order_s_place_loses_the_bar_it_was_amended_in() {
    let mut venue = venue_under(RestingFill::TradeThrough);
    order(&mut venue, "buy", Side::Buy, "95");
    advance(&mut venue, time(30));
    super::amend::amended(&super::amend::amend(
        &mut venue,
        "buy",
        super::amend::price("96"),
    ));

    assert!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(60)).is_empty(),
        "a new price requeues it at 30, inside the bar"
    );
    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(120)),
        filled("buy", "96")
    );
}

#[test]
fn a_bar_holding_the_end_of_an_observed_session_does_not_open_the_next() {
    // Tuesday noon in New York, inside the session; the order rests from there.
    const TUE_NOON: &str = "2023-11-14T17:00:00Z";
    let long_bar = |period: Duration| {
        MarketObservation::new(traded("93")).with_bar(Some(
            MarketBar::new(d("90"), d("96"), d("89"), d("93")).with_period(period),
        ))
    };

    // A day long, stamped at Wednesday noon: its open traded at Tuesday noon, mid-session.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_NOON);
    order(&mut venue, "buy", Side::Buy, "95");
    assert_eq!(
        observe(&mut venue, long_bar(DAY), at("2023-11-15T17:00:00Z")),
        filled("buy", "95")
    );

    // Thirty-six hours long, stamped at Thursday midnight, after Wednesday's close: it holds the
    // end of Tuesday's session and all of Wednesday's, and its open is from Tuesday's.
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_NOON);
    order(&mut venue, "buy", Side::Buy, "95");
    assert_eq!(
        observe(
            &mut venue,
            long_bar(Duration::from_secs(36 * 60 * 60)),
            at("2023-11-16T05:00:00Z")
        ),
        filled("buy", "95")
    );
}

#[test]
fn an_order_sent_on_a_bar_s_close_with_latency_waits_a_bar_for_extremes() {
    // Sent at 60, as the bar ending there closes, and reaching the venue 50ms later: after the
    // next bar began.
    let mut venue = venue_under(RestingFill::TradeThrough);
    assert!(observe(&mut venue, minute_bar("100", "100", "100", "100"), time(60)).is_empty());
    advance(
        &mut venue,
        time(60)
            .checked_add(jiff::SignedDuration::from_millis(50))
            .unwrap(),
    );
    order(&mut venue, "buy", Side::Buy, "95");

    assert!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(120)).is_empty(),
        "the bar began before the order arrived: only its close tests it"
    );
    assert_eq!(
        observe(&mut venue, minute_bar("100", "101", "94", "100"), time(180)),
        filled("buy", "95")
    );
}

#[test]
fn a_bar_of_unknown_length_stamped_while_closed_does_not_open_a_session() {
    let mut venue = session_venue_when_closed(
        RestingFill::TradeThrough,
        TUE_CLOSE,
        ClosedSessionPolicy::Off,
    );
    order(&mut venue, "buy", Side::Buy, "95");
    let overnight = MarketObservation::new(traded("91")).with_bar(Some(MarketBar::new(
        d("90"),
        d("92"),
        d("89"),
        d("91"),
    )));

    assert_eq!(
        observe(&mut venue, overnight, at("2023-11-15T02:00:00Z")),
        filled("buy", "95"),
        "nothing says it holds a session, so its open is no session's first trade"
    );
}

#[test]
fn a_bar_of_no_length_at_the_open_opens_the_session() {
    let mut venue = session_venue(RestingFill::TradeThrough, TUE_CLOSE);
    order(&mut venue, "buy", Side::Buy, "95");
    let opening = MarketObservation::new(traded("90")).with_bar(Some(
        MarketBar::new(d("90"), d("90"), d("90"), d("90")).with_period(Duration::ZERO),
    ));

    assert_eq!(
        observe(&mut venue, opening, at(WED_OPEN)),
        filled("buy", "90")
    );
}
