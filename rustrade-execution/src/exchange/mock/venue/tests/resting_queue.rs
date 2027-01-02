//! What stands ahead of a resting limit order at its price under [`QueueModel::Displayed`]: the
//! size the feed displays when the order joins, what prints and the book then do to it, and what
//! it leaves of a print for the order.

use super::{
    amend::{amend, amended},
    options::{
        driven_venue, feed, funds, limit as option_limit, option_name, option_position, totals,
    },
    *,
};
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig, SplitConfig},
    fill::{BarShare, QueueModel, RestingFill, RestingLiquidity, StaleMarketPolicy},
    market::{MarketDepth, MarketTrade, VenuePriceBand, VenueTradingState},
    order::amend::AmendPatch,
    order::request::RequestCancel,
    rules::{OrderRules, ValueRule},
};
use rustrade_instrument::{
    calendar::DailySession,
    corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy},
    instrument::kind::option::{OptionKind, OptionSettlement},
};
use std::time::Duration;

const MINUTE: Duration = Duration::from_secs(60);

fn capped(share: &str) -> RestingLiquidity {
    RestingLiquidity::Capped {
        bar_share: BarShare::new(d(share)).expect("a share in range"),
    }
}

// --- Feeds ---------------------------------------------------------------------------------------

/// A book of `bid` and `ask`, with the size displayed at each where given, and no print.
fn levels(
    bid: &str,
    bid_size: Option<&str>,
    ask: &str,
    ask_size: Option<&str>,
) -> MarketObservation {
    MarketObservation::new(book(bid, ask))
        .with_depth(MarketDepth::new(bid_size.map(d), ask_size.map(d)))
}

/// 10 bid at 99, 10 offered at 101: where every venue here starts.
fn standard() -> MarketObservation {
    levels("99", Some("10"), "101", Some("10"))
}

/// A print of `size` at `price` on a feed that carries the book too, whose sizes are those the book
/// last showed, as a driver that has not yet delivered the book update the print causes would.
fn print_in(bid: &str, ask: &str, price: &str, size: Option<&str>) -> MarketObservation {
    MarketObservation::new(MarketSnapshot {
        best_bid: Some(d(bid)),
        best_ask: Some(d(ask)),
        last_price: Some(d(price)),
    })
    .with_depth(MarketDepth::new(Some(d("10")), Some(d("10"))))
    .with_trade(Some(MarketTrade::new(d(price)).with_size(size.map(d))))
}

fn print(price: &str, size: &str) -> MarketObservation {
    print_in("99", "101", price, Some(size))
}

fn unsized_print(price: &str) -> MarketObservation {
    print_in("99", "101", price, None)
}

/// A print on a feed that carries no book: a last price and the trade.
fn bookless_print(price: &str, size: &str) -> MarketObservation {
    MarketObservation::new(traded(price))
        .with_trade(Some(MarketTrade::new(d(price)).with_size(Some(d(size)))))
}

/// A bar of a minute ending at the observation, trading `volume`, with its close as the last
/// trade.
fn bar(open: &str, high: &str, low: &str, close: &str, volume: &str) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        MarketBar::new(d(open), d(high), d(low), d(close))
            .with_period(MINUTE)
            .with_volume(Some(d(volume))),
    ))
}

fn observe(
    venue: &mut SimulatedVenue,
    observation: MarketObservation,
    at: Timestamp,
) -> Vec<UnindexedAccountEvent> {
    advance(venue, at);
    venue.apply_market(&instrument_name(), observation, at)
}

// --- Venues --------------------------------------------------------------------------------------

/// A venue under `config` modelling the queue as `queue` says, which last observed [`standard`] at
/// `time(0)`.
fn venue_with(
    config: MockExecutionConfig,
    queue: QueueModel,
    rule: RestingFill,
    liquidity: RestingLiquidity,
) -> SimulatedVenue {
    let config = config
        .with_resting_queue(queue)
        .with_resting_fill(rule)
        .with_resting_liquidity(liquidity);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    assert!(observe(&mut venue, standard(), time(0)).is_empty());
    venue
}

/// A venue holding 10 BTC and 10,000 USDT.
fn venue_under(
    queue: QueueModel,
    rule: RestingFill,
    liquidity: RestingLiquidity,
) -> SimulatedVenue {
    venue_with(
        spot_config("10", "10000", FeeModelConfig::default()),
        queue,
        rule,
        liquidity,
    )
}

/// Models the queue, under the default fill rule and no cap.
fn displayed() -> SimulatedVenue {
    venue_under(
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    )
}

/// Rests `quantity` of a `side` order at `limit`, which does not cross the market.
fn rest(
    venue: &mut SimulatedVenue,
    cid: &str,
    side: Side,
    quantity: &str,
    limit: &str,
) -> Vec<UnindexedAccountEvent> {
    let outcome = venue.open_order(limit_request(cid, side, quantity, limit, gtc()));
    assert_eq!(
        rested_open(&outcome).filled_quantity,
        Decimal::ZERO,
        "{cid} rests"
    );
    outcome.events
}

fn resting<'v>(venue: &'v SimulatedVenue, cid: &str) -> &'v RestingOrder {
    venue
        .account
        .orders()
        .resting_order(&ClientOrderId::new(cid))
        .unwrap_or_else(|| panic!("{cid} rests"))
}

/// What the venue holds as ahead of the order resting under `cid`.
fn ahead(venue: &SimulatedVenue, cid: &str) -> Option<Decimal> {
    resting(venue, cid).queue_ahead
}

fn some(quantity: &str) -> Option<Decimal> {
    Some(d(quantity))
}

// --- Reading what happened -------------------------------------------------------------------------

/// The client order id, quantity and price of each trade in `events`, in order.
fn fills(events: &[UnindexedAccountEvent]) -> Vec<(String, Decimal, Decimal)> {
    trades_in(events)
        .iter()
        .map(|trade| {
            let cid = trade.client_order_id.as_ref().expect("an order's trade");
            (cid.0.to_string(), trade.quantity, trade.price)
        })
        .collect()
}

fn fill(cid: &str, quantity: &str, price: &str) -> (String, Decimal, Decimal) {
    (cid.to_owned(), d(quantity), d(price))
}

/// The state of the last order snapshot in `events`.
fn last_order(events: &[UnindexedAccountEvent]) -> &UnindexedOrderState {
    let order = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            AccountEventKind::OrderSnapshot(report) => Some(&report.0.order),
            _ => None,
        })
        .expect("an order snapshot");
    &order.state
}

/// What a part-filled order reports having filled, or a panic naming what it reported.
fn open_filled(events: &[UnindexedAccountEvent]) -> Decimal {
    match last_order(events) {
        OrderState::Active(ActiveOrderState::Open(open)) => open.filled_quantity,
        other => panic!("expected a resting order, got: {other:?}"),
    }
}

fn filled_state(events: &[UnindexedAccountEvent]) -> &Filled {
    match last_order(events) {
        OrderState::Inactive(InactiveOrderState::FullyFilled(filled)) => filled,
        other => panic!("expected a filled order, got: {other:?}"),
    }
}

fn free(venue: &SimulatedVenue, asset: AssetNameExchange) -> Decimal {
    venue.balances(&[asset])[0].balance.free
}

fn total(venue: &SimulatedVenue, asset: AssetNameExchange) -> Decimal {
    venue.balances(&[asset])[0].balance.total
}

// --- The setting -----------------------------------------------------------------------------------

#[test]
fn the_queue_is_ignored_by_default_and_a_stored_config_round_trips() {
    assert_eq!(QueueModel::default(), QueueModel::Ignored);
    let config = spot_config("10", "10000", FeeModelConfig::default());
    assert_eq!(config.resting_queue, QueueModel::Ignored);

    let mut json = serde_json::to_value(&config).unwrap();
    assert_eq!(json["resting_queue"], serde_json::json!("Ignored"));
    json.as_object_mut().unwrap().remove("resting_queue");
    let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
    assert_eq!(
        read.resting_queue,
        QueueModel::Ignored,
        "a config stored before the setting existed"
    );

    let config = config.with_resting_queue(QueueModel::Displayed);
    let json = serde_json::to_value(&config).unwrap();
    assert_eq!(json["resting_queue"], serde_json::json!("Displayed"));
    let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
    assert_eq!(read.resting_queue, QueueModel::Displayed);

    let mut refused = serde_json::to_value(&config).unwrap();
    refused["resting_queue"] = serde_json::json!("Probabilistic");
    assert!(serde_json::from_value::<MockExecutionConfig>(refused).is_err());
}

#[test]
fn the_queue_is_a_setting_of_its_own_beside_the_fill_rule_and_the_cap() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_resting_fill(RestingFill::Touch)
        .with_resting_liquidity(capped("0.1"))
        .with_resting_queue(QueueModel::Displayed);
    assert_eq!(config.resting_fill, RestingFill::Touch);
    assert_eq!(config.resting_liquidity, capped("0.1"));
    assert_eq!(config.resting_queue, QueueModel::Displayed);
}

// --- Joining the queue -------------------------------------------------------------------------------

/// What stands ahead of a `side` order at `limit` that rests on a fresh venue under `queue` after
/// `observation`.
fn joined(
    queue: QueueModel,
    observation: MarketObservation,
    side: Side,
    limit: &str,
) -> Option<Decimal> {
    let mut venue = venue_under(
        queue,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    );
    assert!(observe(&mut venue, observation, time(1)).is_empty());
    rest(&mut venue, "order", side, "1", limit);
    ahead(&venue, "order")
}

#[test]
fn an_order_at_the_touch_records_the_size_displayed_there() {
    let book = || levels("99", Some("10"), "101", Some("8"));
    let on = QueueModel::Displayed;
    assert_eq!(joined(on, book(), Side::Buy, "99"), some("10"));
    assert_eq!(joined(on, book(), Side::Sell, "101"), some("8"));
}

#[test]
fn an_order_better_than_the_touch_has_nothing_ahead_of_it() {
    let book = || levels("99", Some("10"), "101", Some("8"));
    let on = QueueModel::Displayed;
    assert_eq!(joined(on, book(), Side::Buy, "100"), some("0"));
    assert_eq!(joined(on, book(), Side::Sell, "100"), some("0"));
}

#[test]
fn an_order_behind_the_touch_has_no_known_queue() {
    let book = || levels("99", Some("10"), "101", Some("8"));
    let on = QueueModel::Displayed;
    assert_eq!(joined(on, book(), Side::Buy, "98"), None);
    assert_eq!(joined(on, book(), Side::Sell, "102"), None);
}

#[test]
fn a_zero_size_is_a_size_and_an_absent_one_is_not() {
    let on = QueueModel::Displayed;
    assert_eq!(
        joined(
            on,
            levels("99", Some("0"), "101", Some("8")),
            Side::Buy,
            "99"
        ),
        some("0"),
        "a size reported as zero says nothing is ahead"
    );
    // Each side reads its own size: an absent bid size leaves the offer's.
    let no_bid_size = || levels("99", None, "101", Some("8"));
    assert_eq!(joined(on, no_bid_size(), Side::Buy, "99"), None);
    assert_eq!(joined(on, no_bid_size(), Side::Sell, "101"), some("8"));
}

#[test]
fn an_order_joining_a_feed_with_no_book_has_no_known_queue() {
    let on = QueueModel::Displayed;
    assert_eq!(
        joined(on, MarketObservation::new(traded("100")), Side::Buy, "99"),
        None
    );
    // A book with the touch on one side only: the other side has none to compare with.
    let one_sided = MarketObservation::new(MarketSnapshot {
        best_bid: None,
        best_ask: Some(d("101")),
        last_price: None,
    })
    .with_depth(MarketDepth::new(None, Some(d("8"))));
    assert_eq!(joined(on, one_sided, Side::Buy, "99"), None);
}

#[test]
fn an_order_records_nothing_unless_the_queue_is_modelled() {
    assert_eq!(
        joined(QueueModel::Ignored, standard(), Side::Buy, "99"),
        None
    );
    assert_eq!(
        joined(QueueModel::Ignored, standard(), Side::Buy, "100"),
        None
    );
}

#[test]
fn an_order_rests_at_the_queue_the_price_band_clips_it_to() {
    // A buy priced through the band's upper limit trades no higher than it, and queues there.
    let mut venue = displayed();
    let band = MarketObservation::new(book("99", "101"))
        .with_depth(MarketDepth::new(Some(d("10")), Some(d("10"))))
        .with_band(Some(VenuePriceBand::new(Some(d("99")), None)));
    assert!(observe(&mut venue, band, time(1)).is_empty());
    rest(&mut venue, "clipped", Side::Buy, "1", "100.5");
    assert_eq!(
        ahead(&venue, "clipped"),
        some("10"),
        "at the band's 99, where the touch is, not better than it at its own 100.5"
    );
}

#[test]
fn a_seeded_order_has_no_known_queue_and_is_judged_by_the_fill_rule() {
    let seeded = |queue: QueueModel| {
        let config = spot_config_holding(
            "10",
            "10000",
            seeded_gtd("seeded", "99", time(0), time(1000)),
        )
        .with_resting_fill(RestingFill::Touch)
        .with_resting_queue(queue);
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        assert!(observe(&mut venue, standard(), time(0)).is_empty());
        venue
    };
    let mut venue = seeded(QueueModel::Displayed);
    assert_eq!(ahead(&venue, "seeded"), None);

    // At its limit under `Touch`, a print fills it whole: nothing is taken to be ahead of it.
    let events = observe(&mut venue, print("99", "0.0001"), time(1));
    assert_eq!(fills(&events), [fill("seeded", "0.01", "99")]);
}

#[test]
fn an_order_with_no_known_queue_falls_back_to_the_fill_rule_for_a_print() {
    // Behind the touch: no queue is known, so a print through it fills it under trade-through, and
    // one at it only under touch.
    for (rule, price, fills_whole) in [
        (RestingFill::TradeThrough, "97", true),
        (RestingFill::TradeThrough, "98", false),
        (RestingFill::Touch, "98", true),
        (RestingFill::Touch, "98.5", false),
    ] {
        let mut venue = venue_under(QueueModel::Displayed, rule, RestingLiquidity::Unlimited);
        rest(&mut venue, "behind", Side::Buy, "1", "98");
        assert_eq!(ahead(&venue, "behind"), None);

        let events = observe(&mut venue, print(price, "0.0001"), time(1));

        let expected = if fills_whole {
            vec![fill("behind", "1", "98")]
        } else {
            vec![]
        };
        assert_eq!(fills(&events), expected, "{rule:?} print at {price}");
    }
}

#[test]
fn a_print_is_evidence_on_a_feed_with_a_book_only_when_the_queue_is_modelled() {
    for (queue, fills_whole) in [(QueueModel::Ignored, false), (QueueModel::Displayed, true)] {
        let mut venue = venue_under(
            queue,
            RestingFill::TradeThrough,
            RestingLiquidity::Unlimited,
        );
        rest(&mut venue, "behind", Side::Buy, "1", "98");

        let events = observe(&mut venue, print("97", "0.5"), time(1));

        assert_eq!(fills(&events).len(), usize::from(fills_whole), "{queue:?}");
    }
}

#[test]
fn an_order_held_for_a_fresh_market_joins_the_queue_the_release_finds() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_stale_market(StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        })
        .with_resting_queue(QueueModel::Displayed);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    assert!(observe(&mut venue, standard(), time(1)).is_empty());
    advance(&mut venue, time(30));

    let held = venue.open_order(limit_request("held", Side::Buy, "1", "99", gtc()));
    assert!(held.response.state.is_accepted());
    assert_eq!(ahead(&venue, "held"), None, "held, it is on no queue");

    let released = observe(
        &mut venue,
        levels("99", Some("7"), "101", Some("8")),
        time(31),
    );
    assert!(trades_in(&released).is_empty(), "{released:?}");
    assert_eq!(ahead(&venue, "held"), some("7"), "the size at its release");
}

// --- A session closed or an instrument halted -----------------------------------------------------

/// New York's hours, as `closed_session.rs` keeps them: Tuesday 2023-11-14 is in the session from
/// 14:30 to 21:00 UTC.
fn session_venue(queue: QueueModel) -> SimulatedVenue {
    let new_york = SessionCalendarConfig::Daily(
        DailySession::new(
            Time::new(9, 30, 0, 0).unwrap(),
            Time::new(16, 0, 0, 0).unwrap(),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    );
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_sessions(SessionConfig::new(new_york).with_when_closed(ClosedSessionPolicy::Hold))
        .with_resting_queue(queue);
    SimulatedVenue::new_market_driven(&config, spot_instruments())
}

#[test]
fn an_order_queued_for_the_open_has_no_known_queue() {
    let mut venue = session_venue(QueueModel::Displayed);
    let morning = "2023-11-14T15:00:00Z".parse::<Timestamp>().unwrap();
    let evening = "2023-11-14T22:00:00Z".parse::<Timestamp>().unwrap();
    advance(&mut venue, morning);
    let _ = venue.apply_market(&instrument_name(), standard(), morning);
    rest(&mut venue, "open", Side::Buy, "1", "99");
    assert_eq!(ahead(&venue, "open"), some("10"), "in the session");

    advance(&mut venue, evening);
    let _ = venue.apply_market(&instrument_name(), standard(), evening);
    let outcome = venue.open_order(limit_request("queued", Side::Buy, "1", "99", gtc()));
    assert!(outcome.response.state.is_accepted());
    assert!(resting(&venue, "queued").queued_until.is_some());
    assert_eq!(
        ahead(&venue, "queued"),
        None,
        "the book it saw is the one the session closed on"
    );
}

#[test]
fn an_order_placed_or_repriced_while_halted_has_no_known_queue() {
    let mut venue = displayed();
    rest(&mut venue, "before", Side::Buy, "1", "99");
    rest(&mut venue, "kept", Side::Buy, "2", "99");
    let halted = MarketObservation::new(book("99", "101"))
        .with_depth(MarketDepth::new(Some(d("10")), Some(d("10"))))
        .with_fresh(false)
        .with_trading(Some(VenueTradingState::Halted));
    assert!(observe(&mut venue, halted, time(1)).is_empty());

    rest(&mut venue, "during", Side::Buy, "1", "99");
    assert_eq!(ahead(&venue, "during"), None);

    // An amend that loses the order's place while the instrument is halted learns no queue; one
    // that keeps it keeps what it had.
    let outcome = amend(
        &mut venue,
        "before",
        AmendPatch::default().with_price(d("100")),
    );
    amended(&outcome);
    assert_eq!(ahead(&venue, "before"), None);
    let outcome = amend(
        &mut venue,
        "kept",
        AmendPatch::default().with_quantity(d("1")),
    );
    amended(&outcome);
    assert_eq!(ahead(&venue, "kept"), some("10"));
}

// --- Prints --------------------------------------------------------------------------------------

#[test]
fn a_print_at_the_price_spends_the_queue_and_the_order_fills_only_from_beyond_it() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    assert_eq!(ahead(&venue, "buy"), some("10"));

    assert!(observe(&mut venue, print("99", "4"), time(1)).is_empty());
    assert_eq!(ahead(&venue, "buy"), some("6"), "4 of the 10 ahead traded");
    assert!(observe(&mut venue, print("99", "6"), time(2)).is_empty());
    assert_eq!(ahead(&venue, "buy"), some("0"), "the queue is spent");

    let events = observe(&mut venue, print("99", "0.4"), time(3));
    assert_eq!(fills(&events), [fill("buy", "0.4", "99")]);
    assert_eq!(open_filled(&events), d("0.4"));
    assert_eq!(ahead(&venue, "buy"), some("0"));

    let events = observe(&mut venue, print("99", "3"), time(4));
    assert_eq!(fills(&events), [fill("buy", "0.6", "99")]);
    assert_eq!(filled_state(&events).filled_quantity, d("1"));
    assert_eq!(
        filled_state(&events).avg_price,
        None,
        "it filled in parts, at one price or perhaps another"
    );
}

#[test]
fn one_print_that_outlasts_the_queue_fills_what_is_beyond_it_up_to_the_remainder() {
    for (size, filled) in [("10.5", "0.5"), ("11", "1"), ("12", "1"), ("1000", "1")] {
        let mut venue = displayed();
        rest(&mut venue, "buy", Side::Buy, "1", "99");

        let events = observe(&mut venue, print("99", size), time(1));

        assert_eq!(
            fills(&events),
            [fill("buy", filled, "99")],
            "print of {size}"
        );
    }
}

#[test]
fn a_print_at_a_sells_price_spends_the_queue_on_the_offer() {
    let mut venue = displayed();
    rest(&mut venue, "sell", Side::Sell, "1", "101");
    assert_eq!(ahead(&venue, "sell"), some("10"));

    assert!(observe(&mut venue, print("101", "4"), time(1)).is_empty());
    assert_eq!(ahead(&venue, "sell"), some("6"));
    // Behind it says nothing.
    assert!(observe(&mut venue, print("100.5", "50"), time(2)).is_empty());
    assert_eq!(ahead(&venue, "sell"), some("6"));

    let events = observe(&mut venue, print("101", "6.25"), time(3));
    assert_eq!(fills(&events), [fill("sell", "0.25", "101")]);
}

#[test]
fn a_print_through_the_price_fills_the_order_whole_whatever_stands_ahead() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    rest(&mut venue, "sell", Side::Sell, "1", "101");

    // Behind the limits: nothing.
    assert!(observe(&mut venue, print("100", "100"), time(1)).is_empty());
    assert_eq!(ahead(&venue, "buy"), some("10"));

    let events = observe(&mut venue, print("98.9", "0.001"), time(2));
    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
    let events = observe(&mut venue, print("101.1", "0.001"), time(3));
    assert_eq!(fills(&events), [fill("sell", "1", "101")]);
}

#[test]
fn a_print_through_the_price_fills_it_whole_under_the_touch_rule_too() {
    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::Touch,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    // At its price a print spends the queue, whatever the touch rule says of an order ahead.
    assert!(observe(&mut venue, print("99", "4"), time(1)).is_empty());
    let events = observe(&mut venue, print("98.5", "0.001"), time(2));
    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
}

#[test]
fn a_book_that_reaches_the_order_fills_it_whole_whatever_stands_ahead() {
    for liquidity in [RestingLiquidity::Unlimited, capped("0.1")] {
        let mut venue = venue_under(QueueModel::Displayed, RestingFill::TradeThrough, liquidity);
        rest(&mut venue, "buy", Side::Buy, "1", "99");

        let events = observe(
            &mut venue,
            levels("98", Some("10"), "99", Some("0.001")),
            time(1),
        );

        assert_eq!(fills(&events), [fill("buy", "1", "99")], "{liquidity:?}");
    }
}

#[test]
fn a_held_last_price_beside_a_one_sided_book_fills_no_order_but_a_print_beside_it_does() {
    let mut venue = displayed();
    rest(&mut venue, "known", Side::Buy, "1", "99");
    rest(&mut venue, "unknown", Side::Buy, "1", "98.5");
    assert_eq!(ahead(&venue, "unknown"), None);

    // The offer is gone from the snapshot, and the last price, below both limits, is one the
    // venue holds from before. A book with bids and no offers has no one selling: neither order
    // fills, whether its queue is known or not.
    let one_sided = |last: &str| MarketSnapshot {
        best_bid: Some(d("99")),
        best_ask: None,
        last_price: Some(d(last)),
    };
    let held =
        MarketObservation::new(one_sided("98")).with_depth(MarketDepth::new(Some(d("10")), None));
    assert!(fills(&observe(&mut venue, held, time(1))).is_empty());
    assert_eq!(ahead(&venue, "known"), some("10"));

    // A print through both limits is a trade, and the queue model takes it as one beside the same
    // one-sided book.
    let traded = MarketObservation::new(one_sided("98"))
        .with_depth(MarketDepth::new(Some(d("10")), None))
        .with_trade(Some(MarketTrade::new(d("98")).with_size(Some(d("20")))));
    let events = observe(&mut venue, traded, time(2));
    assert_eq!(
        fills(&events),
        [fill("known", "1", "99"), fill("unknown", "1", "98.5")]
    );
}

// --- The book ----------------------------------------------------------------------------------

#[test]
fn a_fall_in_the_displayed_size_caps_the_queue_and_a_rise_does_not_lift_it() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    assert!(
        observe(
            &mut venue,
            levels("99", Some("4"), "101", Some("10")),
            time(1)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("4"));
    assert!(
        observe(
            &mut venue,
            levels("99", Some("20"), "101", Some("10")),
            time(2)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("4"), "more joining is behind it");
    // No size at the touch says nothing.
    assert!(observe(&mut venue, levels("99", None, "101", Some("10")), time(3)).is_empty());
    assert_eq!(ahead(&venue, "buy"), some("4"));
    assert!(
        observe(
            &mut venue,
            levels("99", Some("0"), "101", Some("10")),
            time(4)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("0"));

    let events = observe(&mut venue, print("99", "0.3"), time(5));
    assert_eq!(fills(&events), [fill("buy", "0.3", "99")]);
}

#[test]
fn a_fall_in_the_size_on_the_offer_caps_a_sells_queue() {
    let mut venue = displayed();
    rest(&mut venue, "sell", Side::Sell, "1", "101");

    assert!(
        observe(
            &mut venue,
            levels("99", Some("10"), "101", Some("3")),
            time(1)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "sell"), some("3"));
}

#[test]
fn the_touch_moving_away_from_the_price_clears_the_queue() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    rest(&mut venue, "sell", Side::Sell, "1", "101");

    // The bid falls to 98 and the offer rises to 102: the levels they queued at are gone.
    assert!(
        observe(
            &mut venue,
            levels("98", Some("5"), "102", Some("5")),
            time(1)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("0"));
    assert_eq!(ahead(&venue, "sell"), some("0"));

    let events = observe(
        &mut venue,
        print_in("98", "102", "99", Some("0.3")),
        time(2),
    );
    assert_eq!(fills(&events), [fill("buy", "0.3", "99")]);
}

#[test]
fn a_touch_that_moves_ahead_of_the_order_leaves_its_queue_as_it_was() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    // The bid rises to 100 with 5 on it: the order is behind it, and the size at 99 is not read.
    assert!(
        observe(
            &mut venue,
            levels("100", Some("5"), "101", Some("10")),
            time(1)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("10"));

    // A print at its price still spends what is ahead of it.
    let events = observe(&mut venue, print_in("100", "101", "99", Some("4")), time(2));
    assert!(events.is_empty());
    assert_eq!(ahead(&venue, "buy"), some("6"));
}

#[test]
fn a_book_with_no_touch_on_the_orders_side_leaves_its_queue_as_it_was() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    let no_bid = MarketObservation::new(MarketSnapshot {
        best_bid: None,
        best_ask: Some(d("101")),
        last_price: None,
    })
    .with_depth(MarketDepth::new(None, Some(d("10"))));
    assert!(observe(&mut venue, no_bid, time(1)).is_empty());

    assert_eq!(ahead(&venue, "buy"), some("10"));
}

#[test]
fn a_print_is_applied_before_the_book_it_belongs_to_so_its_size_counts_once() {
    // The print and the smaller book it leaves, in the order the venue asks for.
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    assert!(observe(&mut venue, print("99", "4"), time(1)).is_empty());
    assert!(
        observe(
            &mut venue,
            levels("99", Some("6"), "101", Some("10")),
            time(2)
        )
        .is_empty()
    );
    assert_eq!(ahead(&venue, "buy"), some("6"));

    // The other way round counts the 4 twice, as the contract warns: the venue does not guard
    // against a driver that delivers the book first.
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    assert!(
        observe(
            &mut venue,
            levels("99", Some("6"), "101", Some("10")),
            time(1)
        )
        .is_empty()
    );
    assert!(observe(&mut venue, print("99", "4"), time(2)).is_empty());
    assert_eq!(ahead(&venue, "buy"), some("2"));
}

#[test]
fn a_print_and_the_book_it_leaves_in_one_observation_count_the_print_once() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    // 4 traded, and the book already shows what is left: the print spends 4 of the 10, and the
    // book then caps the 6 at 6.
    let both = MarketObservation::new(MarketSnapshot {
        best_bid: Some(d("99")),
        best_ask: Some(d("101")),
        last_price: Some(d("99")),
    })
    .with_depth(MarketDepth::new(Some(d("6")), Some(d("10"))))
    .with_trade(Some(MarketTrade::new(d("99")).with_size(Some(d("4")))));
    assert!(observe(&mut venue, both, time(1)).is_empty());

    assert_eq!(ahead(&venue, "buy"), some("6"));
}

// --- Prints with no size ---------------------------------------------------------------------------

#[test]
fn a_print_at_the_price_with_no_size_fills_nothing_spends_nothing_and_warns() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    let (events, logged) = warnings(|| observe(&mut venue, unsized_print("99"), time(1)));

    assert!(events.is_empty());
    assert_eq!(ahead(&venue, "buy"), some("10"));
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].contains("no size"), "{logged:?}");
    assert!(logged[0].contains("QueueModel"), "{logged:?}");
}

#[test]
fn the_warning_for_a_print_with_no_size_is_rate_limited() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    let mut logged = Vec::new();
    for round in 1..=4_i64 {
        let (events, warned) = warnings(|| observe(&mut venue, unsized_print("99"), time(round)));
        assert!(events.is_empty());
        logged.push(warned.len());
    }
    // The 1st, 2nd and 4th warn: the count's powers of two.
    assert_eq!(logged, [1, 1, 0, 1]);
}

#[test]
fn a_print_through_the_price_with_no_size_fills_whole_and_warns_only_under_a_cap() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    let (events, logged) = warnings(|| observe(&mut venue, unsized_print("98"), time(1)));
    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
    assert!(logged.is_empty(), "{logged:?}");

    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    let (events, logged) = warnings(|| observe(&mut venue, unsized_print("98"), time(1)));
    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].contains("RestingLiquidity::Capped"), "{logged:?}");
}

#[test]
fn a_sized_print_warns_of_nothing() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    let (_, logged) = warnings(|| observe(&mut venue, print("99", "11"), time(1)));

    assert!(logged.is_empty(), "{logged:?}");
}

// --- Orders at one price ---------------------------------------------------------------------------

#[test]
fn two_orders_at_one_price_share_the_print_in_the_order_they_joined() {
    let mut venue = displayed();
    rest(&mut venue, "first", Side::Buy, "1", "99");
    rest(&mut venue, "second", Side::Buy, "1", "99");
    assert_eq!(
        ahead(&venue, "second"),
        some("10"),
        "own orders do not count"
    );

    // 10 ahead of the first, then the first itself: nothing is left for the second.
    let events = observe(&mut venue, print("99", "11"), time(1));
    assert_eq!(fills(&events), [fill("first", "1", "99")]);
    assert_eq!(ahead(&venue, "second"), some("0"));

    let events = observe(&mut venue, print("99", "0.5"), time(2));
    assert_eq!(fills(&events), [fill("second", "0.5", "99")]);
}

#[test]
fn a_print_gives_each_of_two_orders_what_the_one_before_it_leaves() {
    let mut venue = displayed();
    rest(&mut venue, "first", Side::Buy, "1", "99");
    rest(&mut venue, "second", Side::Buy, "1", "99");

    let events = observe(&mut venue, print("99", "12"), time(1));

    assert_eq!(
        fills(&events),
        [fill("first", "1", "99"), fill("second", "1", "99")]
    );
}

#[test]
fn an_earlier_order_is_given_a_small_print_before_a_later_one() {
    let mut venue = displayed();
    rest(&mut venue, "first", Side::Buy, "1", "99");
    rest(&mut venue, "second", Side::Buy, "1", "99");

    let events = observe(&mut venue, print("99", "10.5"), time(1));
    assert_eq!(fills(&events), [fill("first", "0.5", "99")]);
    assert_eq!(ahead(&venue, "second"), some("0"));

    let events = observe(&mut venue, print("99", "0.2"), time(2));
    assert_eq!(fills(&events), [fill("first", "0.2", "99")]);
}

#[test]
fn orders_at_different_prices_each_read_their_own_queue() {
    let mut venue = displayed();
    rest(&mut venue, "better", Side::Buy, "1", "100");
    rest(&mut venue, "touch", Side::Buy, "1", "99");

    // At the better order's price, and short of the other's.
    let events = observe(&mut venue, print("100", "0.4"), time(1));
    assert_eq!(fills(&events), [fill("better", "0.4", "100")]);
    assert_eq!(ahead(&venue, "touch"), some("10"));

    // Through the better order's price, and at the other's.
    let events = observe(&mut venue, print("99", "4"), time(2));
    assert_eq!(fills(&events), [fill("better", "0.6", "100")]);
    assert_eq!(
        ahead(&venue, "touch"),
        some("6.6"),
        "the print's size is spent by the order it reached first, and 3.4 of it is left for the queue"
    );
}

// --- With a cap -----------------------------------------------------------------------------------

#[test]
fn a_cap_and_a_queue_combine_a_print_gives_what_the_queue_leaves_and_a_through_print_its_size() {
    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "buy", Side::Buy, "5", "99");

    let events = observe(&mut venue, print("99", "12"), time(1));
    assert_eq!(fills(&events), [fill("buy", "2", "99")]);
    assert_eq!(open_filled(&events), d("2"));

    // Through the price, a cap gives the print's size alone.
    let events = observe(&mut venue, print("98", "1.5"), time(2));
    assert_eq!(fills(&events), [fill("buy", "1.5", "99")]);
    assert_eq!(open_filled(&events), d("3.5"));
}

#[test]
fn an_unlimited_through_print_fills_whole_and_spends_its_size_on_the_orders_it_reaches() {
    let mut venue = displayed();
    rest(&mut venue, "better", Side::Buy, "5", "100");
    rest(&mut venue, "touch", Side::Buy, "1", "99");

    // A print of 2 at 99.5: through the better order's price, which fills whole whatever the print
    // holds; and short of the 99 order's, which is then no one's but the queue's.
    let events = observe(&mut venue, print("98", "2"), time(1));

    assert_eq!(
        fills(&events),
        [fill("better", "5", "100"), fill("touch", "1", "99")]
    );
}

#[test]
fn a_print_through_the_price_empties_the_queue_even_when_the_pool_is_spent() {
    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "better", Side::Buy, "5", "100");
    rest(&mut venue, "touch", Side::Buy, "1", "99");

    // The print is spent on the better order, and nothing is left for the other, whose queue the
    // print took all the same.
    let events = observe(&mut venue, print("98", "2"), time(1));

    assert_eq!(fills(&events), [fill("better", "2", "100")]);
    assert_eq!(ahead(&venue, "touch"), some("0"));
    assert_eq!(ahead(&venue, "better"), some("0"));
}

#[test]
fn a_part_that_does_not_fill_a_whole_lot_still_spends_the_queue() {
    let config = spot_config("10", "10000", FeeModelConfig::default()).with_order_rules(
        instrument_name(),
        OrderRules::new(
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("1")),
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("0")),
        ),
    );
    let mut venue = venue_with(
        config,
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "buy", Side::Buy, "5", "99");

    // 10 ahead, then 0.7 beyond it: less than a lot, so nothing fills, and the queue is spent.
    let events = observe(&mut venue, print("99", "10.7"), time(1));
    assert!(events.is_empty());
    assert_eq!(ahead(&venue, "buy"), some("0"));

    // 2.7 beyond: two lots.
    let events = observe(&mut venue, print("99", "2.7"), time(2));
    assert_eq!(fills(&events), [fill("buy", "2", "99")]);
}

#[test]
fn a_print_at_the_price_spends_the_queue_on_a_one_sided_book_under_the_touch_rule() {
    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::Touch,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    // No offer is shown, and the last price is the print's own, which `Touch` would fill an order
    // with no queue on: a known queue is spent by it instead.
    let one_sided = MarketObservation::new(MarketSnapshot {
        best_bid: Some(d("99")),
        best_ask: None,
        last_price: Some(d("99")),
    })
    .with_depth(MarketDepth::new(Some(d("10")), None))
    .with_trade(Some(MarketTrade::new(d("99")).with_size(Some(d("4")))));
    assert!(observe(&mut venue, one_sided, time(1)).is_empty());

    assert_eq!(ahead(&venue, "buy"), some("6"));
}

#[test]
fn an_order_that_part_fills_on_arrival_rests_with_nothing_ahead_of_it() {
    let mut venue = displayed();

    // The offer shows 10 at 101: 10 of the 12 trade, and the other 2 rest at 101, above the bid.
    let outcome = venue.open_order(limit_request("big", Side::Buy, "12", "101", gtc()));
    assert_eq!(rested_open(&outcome).filled_quantity, d("10"));
    assert_eq!(ahead(&venue, "big"), some("0"));

    let events = observe(
        &mut venue,
        print_in("99", "102", "101", Some("0.5")),
        time(1),
    );
    assert_eq!(fills(&events), [fill("big", "0.5", "101")]);
}

#[test]
fn this_accounts_buy_and_sell_at_one_price_share_a_print_in_the_order_they_joined() {
    for (first, second) in [("buy", "sell"), ("sell", "buy")] {
        let mut venue = displayed();
        for (round, cid) in [first, second].into_iter().enumerate() {
            advance(&mut venue, time(round as i64));
            let side = if cid == "buy" { Side::Buy } else { Side::Sell };
            rest(&mut venue, cid, side, "1", "100");
            assert_eq!(ahead(&venue, cid), some("0"), "better than either touch");
        }

        // One print, at the price of both: it is the first one's.
        let events = observe(&mut venue, print("100", "1"), time(2));

        assert_eq!(
            fills(&events),
            [fill(first, "1", "100")],
            "{first} joined first"
        );
    }
}

#[test]
fn a_known_queue_judges_a_print_at_its_limit_the_same_under_either_fill_rule() {
    for rule in [RestingFill::TradeThrough, RestingFill::Touch] {
        let mut venue = venue_under(QueueModel::Displayed, rule, RestingLiquidity::Unlimited);
        rest(&mut venue, "buy", Side::Buy, "1", "99");

        assert!(
            observe(&mut venue, print("99", "4"), time(1)).is_empty(),
            "{rule:?}"
        );
        assert_eq!(ahead(&venue, "buy"), some("6"), "{rule:?}");
        let events = observe(&mut venue, print("99", "7"), time(2));
        assert_eq!(fills(&events), [fill("buy", "1", "99")], "{rule:?}");
    }
}

/// An order resting at the touch of a venue that started with `seeded` in its initial state, which
/// has no queue, followed by one with a known queue at the same price.
fn seeded_then_known(rule: RestingFill) -> SimulatedVenue {
    let config = spot_config_holding(
        "10",
        "10000",
        seeded_gtd("seeded", "99", time(0), time(1000)),
    )
    .with_resting_fill(rule)
    .with_resting_queue(QueueModel::Displayed);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    assert!(observe(&mut venue, standard(), time(0)).is_empty());
    assert_eq!(ahead(&venue, "seeded"), None);
    rest(&mut venue, "known", Side::Buy, "1", "99");
    assert_eq!(ahead(&venue, "known"), some("10"));
    venue
}

#[test]
fn an_order_with_no_known_queue_does_not_hide_a_later_one_at_its_price_whose_queue_is_known() {
    // Under trade-through a print at the seeded order's price does not fill it, and the walk goes
    // on to the order queued after it, whose queue the print spends.
    let mut venue = seeded_then_known(RestingFill::TradeThrough);

    assert!(observe(&mut venue, print("99", "4"), time(1)).is_empty());
    assert_eq!(ahead(&venue, "known"), some("6"));

    let events = observe(&mut venue, print("99", "6.5"), time(2));
    assert_eq!(fills(&events), [fill("known", "0.5", "99")]);
}

#[test]
fn an_order_with_no_known_queue_that_a_print_fills_does_not_hide_a_later_one_either() {
    // Under touch the seeded order is filled by the print at its price, with the 0.01 it has left,
    // and the order queued after it spends what is left of the print. The walk goes on here even
    // without the pass-over, so this pins how the pool is shared, not the walk.
    let mut venue = seeded_then_known(RestingFill::Touch);

    let events = observe(&mut venue, print("99", "4"), time(1));

    assert_eq!(fills(&events), [fill("seeded", "0.01", "99")]);
    assert_eq!(ahead(&venue, "known"), some("6.01"));
}

#[test]
fn a_held_last_price_beside_a_one_sided_book_fills_no_order_whatever_the_queue_model() {
    for queue in [QueueModel::Ignored, QueueModel::Displayed] {
        for rule in [RestingFill::Touch, RestingFill::TradeThrough] {
            let mut venue = venue_under(queue, rule, RestingLiquidity::Unlimited);
            rest(&mut venue, "buy", Side::Buy, "1", "99");

            // No offer is shown, and the last price is through the limit: a price held from
            // before, and no print. The book says no one is selling.
            let held = MarketObservation::new(MarketSnapshot {
                best_bid: Some(d("99")),
                best_ask: None,
                last_price: Some(d("98")),
            })
            .with_depth(MarketDepth::new(Some(d("10")), None));
            let events = observe(&mut venue, held, time(1));

            assert!(fills(&events).is_empty(), "{queue:?} {rule:?}");
        }
    }
}

#[test]
fn a_held_last_price_on_a_feed_with_no_book_still_fills_an_order_with_no_queue() {
    let mut venue = venue_under(
        QueueModel::Ignored,
        RestingFill::Touch,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "buy", Side::Buy, "1", "99");

    // No book at all: the last price is all the venue knows of the market, as on trades alone.
    let events = observe(&mut venue, MarketObservation::new(traded("99")), time(1));

    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
}

// --- Corporate actions ---------------------------------------------------------------------------

#[test]
fn a_split_that_adjusts_an_order_with_a_known_queue_leaves_it_judged_by_the_fill_rule() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_split(SplitConfig::ADJUST_FORWARD)
        .with_resting_fill(RestingFill::Touch)
        .with_resting_queue(QueueModel::Displayed);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    assert!(observe(&mut venue, standard(), time(0)).is_empty());
    rest(&mut venue, "buy", Side::Buy, "1", "99");
    assert_eq!(ahead(&venue, "buy"), some("10"));

    advance(&mut venue, time(5));
    let split = CorporateActionKind::StockSplit {
        ratio: SplitRatio::new(d("2")).unwrap(),
    };
    let outcome = apply_action(
        &mut venue,
        "split-1",
        &instrument_name(),
        &split,
        SplitRoundingPolicy::Fractional,
        time(5),
    );
    assert_eq!(outcome.response, CorporateActionResponse::Applied);
    assert_eq!(resting(&venue, "buy").order.price, Some(d("49.5")));
    assert_eq!(
        ahead(&venue, "buy"),
        None,
        "the size recorded was in the units before the split"
    );

    // At its new limit, under `Touch`, a print fills it whole: no queue is read for it.
    let events = observe(
        &mut venue,
        print_in("49", "51", "49.5", Some("0.001")),
        time(6),
    );
    assert_eq!(fills(&events), [fill("buy", "2", "49.5")]);
}

// --- Amends that trade ----------------------------------------------------------------------------

#[test]
fn a_repriced_amend_that_part_fills_on_arrival_rests_the_remainder_with_nothing_ahead() {
    let mut venue = displayed();
    rest(&mut venue, "buy", Side::Buy, "12", "98");
    assert_eq!(ahead(&venue, "buy"), None, "behind the touch");

    // At 101 it takes the 10 offered there, and rests the other 2 above the bid.
    let outcome = amend(
        &mut venue,
        "buy",
        AmendPatch::default().with_price(d("101")),
    );
    amended(&outcome);
    assert_eq!(trades_in(&outcome.events).len(), 1, "{:?}", outcome.events);
    assert_eq!(resting(&venue, "buy").order.state.filled_quantity, d("10"));
    assert_eq!(ahead(&venue, "buy"), some("0"));

    let events = observe(
        &mut venue,
        print_in("99", "102", "101", Some("0.5")),
        time(1),
    );
    assert_eq!(fills(&events), [fill("buy", "0.5", "101")]);
}

// --- Bars ----------------------------------------------------------------------------------------

#[test]
fn a_bar_is_judged_as_it_always_was_whatever_stands_ahead() {
    for (rule, low, fills_whole) in [
        (RestingFill::TradeThrough, "99", false),
        (RestingFill::TradeThrough, "98", true),
        (RestingFill::Touch, "99", true),
        (RestingFill::Touch, "99.5", false),
    ] {
        let mut venue = venue_under(QueueModel::Displayed, rule, RestingLiquidity::Unlimited);
        rest(&mut venue, "buy", Side::Buy, "1", "99");

        let events = observe(&mut venue, bar("100", "101", low, "100", "50"), time(120));

        let expected = if fills_whole {
            vec![fill("buy", "1", "99")]
        } else {
            vec![]
        };
        assert_eq!(fills(&events), expected, "{rule:?}, low {low}");
    }
}

#[test]
fn a_part_filled_by_a_bar_leaves_nothing_ahead_of_the_order() {
    let mut venue = venue_under(
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "buy", Side::Buy, "5", "99");
    assert_eq!(ahead(&venue, "buy"), some("10"));

    // A tenth of 20 is 2, filled in part.
    let events = observe(&mut venue, bar("100", "101", "98", "100", "20"), time(120));
    assert_eq!(fills(&events), [fill("buy", "2", "99")]);
    assert_eq!(
        ahead(&venue, "buy"),
        some("0"),
        "what it filled behind, so nothing is left in front"
    );

    let events = observe(&mut venue, print("99", "1"), time(121));
    assert_eq!(fills(&events), [fill("buy", "1", "99")]);
}

#[test]
fn a_print_at_the_price_does_not_hide_a_worse_order_a_bar_reaches() {
    let mut venue = displayed();
    rest(&mut venue, "worse", Side::Buy, "1", "98");
    // Joined after the bar below began, so the bar says nothing of this order.
    advance(&mut venue, time(100));
    rest(&mut venue, "touch", Side::Buy, "1", "99");

    // Not what a feed does (an observation is a bar or a print), but a venue is handed what a
    // driver builds: the print at 99 spends the queue of the order that joined after the bar began,
    // and the bar reaches the one before it.
    let both = bar("100", "101", "97", "100", "50")
        .with_trade(Some(MarketTrade::new(d("99")).with_size(Some(d("1")))));
    let events = observe(&mut venue, both, time(120));

    assert_eq!(fills(&events), [fill("worse", "1", "98")]);
    assert_eq!(ahead(&venue, "touch"), some("9"));
}

// --- Amends -----------------------------------------------------------------------------------------

#[test]
fn an_amend_that_keeps_the_place_keeps_the_queue_and_one_that_loses_it_joins_the_back() {
    let mut venue = displayed();
    rest(&mut venue, "kept", Side::Buy, "4", "99");
    rest(&mut venue, "raised", Side::Buy, "2", "99");
    rest(&mut venue, "better", Side::Buy, "2", "99");
    rest(&mut venue, "behind", Side::Buy, "2", "99");
    // More has joined the bid since: what a book shows at the touch now is 20, which is where an
    // order joining the back of the queue stands.
    assert!(
        observe(
            &mut venue,
            levels("99", Some("20"), "101", Some("10")),
            time(1)
        )
        .is_empty()
    );
    for cid in ["kept", "raised", "better", "behind"] {
        assert_eq!(ahead(&venue, cid), some("10"), "{cid}");
    }

    for (cid, patch) in [
        ("kept", AmendPatch::default().with_quantity(d("3"))),
        ("raised", AmendPatch::default().with_quantity(d("5"))),
        ("better", AmendPatch::default().with_price(d("100"))),
        ("behind", AmendPatch::default().with_price(d("98"))),
    ] {
        amended(&amend(&mut venue, cid, patch));
    }

    assert_eq!(ahead(&venue, "kept"), some("10"), "lowered: its place");
    assert_eq!(
        ahead(&venue, "raised"),
        some("20"),
        "raised: the back of what is displayed now"
    );
    assert_eq!(
        ahead(&venue, "better"),
        some("0"),
        "repriced above the touch: first at a price the book does not show"
    );
    assert_eq!(
        ahead(&venue, "behind"),
        None,
        "repriced behind the touch: not known"
    );
}

#[test]
fn an_amend_never_leaves_the_queue_of_an_order_on_a_venue_that_does_not_model_it() {
    let mut venue = venue_under(
        QueueModel::Ignored,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "buy", Side::Buy, "2", "99");
    let outcome = amend(
        &mut venue,
        "buy",
        AmendPatch::default().with_quantity(d("3")),
    );
    amended(&outcome);
    assert_eq!(ahead(&venue, "buy"), None);
}

// --- Book and trades against a book alone ----------------------------------------------------------

#[test]
fn on_a_feed_with_only_a_book_the_queue_changes_no_fill() {
    let run = |queue: QueueModel| {
        let mut venue = venue_under(
            queue,
            RestingFill::TradeThrough,
            RestingLiquidity::Unlimited,
        );
        for (cid, side, limit) in [
            ("touch", Side::Buy, "99"),
            ("better", Side::Buy, "100"),
            ("behind", Side::Buy, "98"),
            ("offer", Side::Sell, "101"),
            ("better-offer", Side::Sell, "100.5"),
            ("behind-offer", Side::Sell, "102"),
        ] {
            rest(&mut venue, cid, side, "1", limit);
        }
        let mut events = Vec::new();
        for (round, observation) in [
            levels("99", Some("4"), "101", Some("6")),
            levels("99", Some("30"), "101", Some("30")),
            levels("99.5", Some("5"), "100.8", Some("5")),
            levels("98", Some("5"), "102.5", Some("5")),
            levels("99", None, "101", None),
            levels("100", Some("2"), "100.5", Some("2")),
            levels("100.5", Some("2"), "101", Some("2")),
            levels("98.5", Some("2"), "99.5", Some("2")),
            levels("97", Some("2"), "98", Some("2")),
        ]
        .into_iter()
        .enumerate()
        {
            events.push(observe(&mut venue, observation, time(round as i64 + 1)));
        }
        events
    };

    let ignored = run(QueueModel::Ignored);
    assert_eq!(run(QueueModel::Displayed), ignored);
    assert!(
        ignored
            .iter()
            .map(|events| fills(events).len())
            .sum::<usize>()
            > 3,
        "the script fills orders: {ignored:?}"
    );
}

#[test]
fn on_a_feed_with_a_book_and_trades_the_queue_adds_the_fills_prints_give() {
    let script = [
        print("99", "4"),
        print("99", "7"),
        print("98.5", "0.001"),
        print("101", "11"),
    ];
    let run = |queue: QueueModel| {
        let mut venue = venue_under(
            queue,
            RestingFill::TradeThrough,
            RestingLiquidity::Unlimited,
        );
        rest(&mut venue, "buy", Side::Buy, "1", "99");
        rest(&mut venue, "sell", Side::Sell, "1", "101");
        script
            .into_iter()
            .enumerate()
            .map(|(round, observation)| {
                fills(&observe(&mut venue, observation, time(round as i64 + 1)))
            })
            .collect::<Vec<_>>()
    };

    assert_eq!(
        run(QueueModel::Ignored),
        vec![vec![]; 4],
        "a print is no evidence beside a book"
    );
    assert_eq!(
        run(QueueModel::Displayed),
        vec![
            vec![],
            vec![fill("buy", "1", "99")],
            vec![],
            vec![fill("sell", "1", "101")],
        ],
        "the second print spends the last of the queue and fills; the 4 and 7 make 11 beyond 10"
    );
}

#[test]
fn a_feed_with_no_book_judges_every_order_by_the_fill_rule_as_before() {
    for (queue, rule, price, fills_whole) in [
        (
            QueueModel::Displayed,
            RestingFill::TradeThrough,
            "99",
            false,
        ),
        (QueueModel::Displayed, RestingFill::TradeThrough, "98", true),
        (QueueModel::Displayed, RestingFill::Touch, "99", true),
        (QueueModel::Ignored, RestingFill::TradeThrough, "98", true),
    ] {
        let mut venue = venue_under(queue, rule, RestingLiquidity::Unlimited);
        // No book has been seen since the venue began, so the order has no known queue.
        let _ = observe(&mut venue, MarketObservation::new(traded("100")), time(1));
        rest(&mut venue, "buy", Side::Buy, "1", "99");
        assert_eq!(ahead(&venue, "buy"), None);

        let events = observe(&mut venue, bookless_print(price, "1"), time(2));

        assert_eq!(
            fills(&events).len(),
            usize::from(fills_whole),
            "{rule:?} {price}"
        );
    }
}

// --- Snapshot and restore -------------------------------------------------------------------------

fn through_json(snapshot: &SimulatedVenueSnapshot) -> SimulatedVenueSnapshot {
    serde_json::from_str(&serde_json::to_string(snapshot).unwrap()).unwrap()
}

fn displayed_config() -> MockExecutionConfig {
    spot_config("10", "10000", FeeModelConfig::default()).with_resting_queue(QueueModel::Displayed)
}

/// Every object in `json` with its `key` removed, as a snapshot written before the key existed.
pub(super) fn without_key(json: &mut serde_json::Value, key: &str) -> usize {
    match json {
        serde_json::Value::Object(map) => {
            let own = usize::from(map.remove(key).is_some());
            own + map
                .values_mut()
                .map(|value| without_key(value, key))
                .sum::<usize>()
        }
        serde_json::Value::Array(items) => items
            .iter_mut()
            .map(|value| without_key(value, key))
            .sum::<usize>(),
        _ => 0,
    }
}

#[test]
fn a_known_queue_survives_a_snapshot_and_an_unknown_one_is_left_out_of_it() {
    let mut venue = displayed();
    rest(&mut venue, "touch", Side::Buy, "1", "99");
    rest(&mut venue, "behind", Side::Buy, "1", "98");
    assert!(observe(&mut venue, print("99", "4"), time(1)).is_empty());

    let snapshot = through_json(&venue.snapshot());
    let mut json = serde_json::to_value(&snapshot).unwrap();
    assert_eq!(
        serde_json::to_string(&json)
            .unwrap()
            .matches("queue_ahead")
            .count(),
        1,
        "only the order whose queue is known writes one"
    );

    let mut restored =
        SimulatedVenue::from_snapshot(&displayed_config(), spot_instruments(), snapshot)
            .expect("a venue's own snapshot restores");
    assert_eq!(ahead(&restored, "touch"), some("6"));
    assert_eq!(ahead(&restored, "behind"), None);
    // Carrying on from the restore: a print at its price spends what was left.
    assert!(observe(&mut restored, print("99", "6"), time(2)).is_empty());
    assert_eq!(ahead(&restored, "touch"), some("0"));

    // A snapshot written before the field existed restores with no queue known.
    assert_eq!(without_key(&mut json, "queue_ahead"), 1);
    let old = serde_json::from_value::<SimulatedVenueSnapshot>(json).unwrap();
    let restored = SimulatedVenue::from_snapshot(&displayed_config(), spot_instruments(), old)
        .expect("an older snapshot restores");
    assert_eq!(ahead(&restored, "touch"), None);
}

/// Every object in `json` with its `key` set to `value`, where it has the key.
fn set_key(json: &mut serde_json::Value, key: &str, value: &serde_json::Value) -> usize {
    match json {
        serde_json::Value::Object(map) => {
            let own = match map.get_mut(key) {
                Some(slot) => {
                    *slot = value.clone();
                    1
                }
                None => 0,
            };
            own + map
                .values_mut()
                .map(|inner| set_key(inner, key, value))
                .sum::<usize>()
        }
        serde_json::Value::Array(items) => items
            .iter_mut()
            .map(|inner| set_key(inner, key, value))
            .sum::<usize>(),
        _ => 0,
    }
}

#[test]
fn a_snapshot_edited_to_a_negative_queue_restores_as_a_queue_of_nothing() {
    let mut venue = displayed();
    rest(&mut venue, "touch", Side::Buy, "1", "99");
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    assert_eq!(
        set_key(&mut json, "queue_ahead", &serde_json::json!("-1")),
        1
    );
    let edited = serde_json::from_value::<SimulatedVenueSnapshot>(json).unwrap();
    let mut restored =
        SimulatedVenue::from_snapshot(&displayed_config(), spot_instruments(), edited)
            .expect("an edited snapshot restores");
    assert_eq!(ahead(&restored, "touch"), some("-1"), "kept as written");

    // A book at the touch leaves it as written, and a print at the price fills from the first unit.
    assert!(observe(&mut restored, standard(), time(1)).is_empty());
    let events = observe(&mut restored, print("99", "0.4"), time(2));
    assert_eq!(fills(&events), [fill("touch", "0.4", "99")]);
    assert_eq!(ahead(&restored, "touch"), some("0"));
}

#[test]
fn a_print_that_outlasts_the_queue_fills_a_restored_remainder_off_the_lot_grid_whole() {
    // Rested where no lot rule applied, then restored under one: the restored order is not checked
    // against the rules, so it keeps a quantity off their grid, and its known queue with it.
    let mut venue = displayed();
    rest(&mut venue, "touch", Side::Buy, "0.015", "99");
    let config = displayed_config().with_order_rules(
        instrument_name(),
        OrderRules::new(
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("0.01")),
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("0")),
        ),
    );
    let mut restored = SimulatedVenue::from_snapshot(&config, spot_instruments(), venue.snapshot())
        .expect("a venue's own snapshot restores");
    assert_eq!(ahead(&restored, "touch"), some("10"));

    // 10 ahead, then 1 beyond it: more than the order has left, so it fills whole, as a print
    // through the price would. Only a part smaller than the remainder is cut to the grid.
    let events = observe(&mut restored, print("99", "11"), time(1));
    assert_eq!(fills(&events), [fill("touch", "0.015", "99")]);
}

#[test]
fn a_venue_that_does_not_model_the_queue_writes_none_and_ignores_one_it_restores() {
    let ignored = venue_under(
        QueueModel::Ignored,
        RestingFill::Touch,
        RestingLiquidity::Unlimited,
    );
    let mut ignored = ignored;
    rest(&mut ignored, "touch", Side::Buy, "1", "99");
    assert!(
        !serde_json::to_string(&ignored.snapshot())
            .unwrap()
            .contains("queue_ahead")
    );

    // A snapshot whose order carries a queue, restored into a venue that ignores it.
    let mut modelled = displayed();
    rest(&mut modelled, "touch", Side::Buy, "1", "99");
    let snapshot = through_json(&modelled.snapshot());
    let config =
        spot_config("10", "10000", FeeModelConfig::default()).with_resting_fill(RestingFill::Touch);
    let mut restored = SimulatedVenue::from_snapshot(&config, spot_instruments(), snapshot)
        .expect("a venue's own snapshot restores");
    assert_eq!(ahead(&restored, "touch"), some("10"), "kept as written");

    // A print at its price on a feed with no book fills it whole under `Touch`: the 10 recorded
    // ahead of it are not read.
    let events = observe(&mut restored, bookless_print("99", "0.001"), time(1));
    assert_eq!(fills(&events), [fill("touch", "1", "99")]);
}

// --- Every kind of settlement ---------------------------------------------------------------------
//
// A part is one ledger move whatever the order holds, so the parts a queue lets through add up to
// what the whole fill does.

#[test]
fn the_parts_a_queue_lets_through_on_spot_end_where_a_whole_fill_does() {
    let run = |parts: bool| {
        let mut venue = match parts {
            true => displayed(),
            false => venue_under(
                QueueModel::Ignored,
                RestingFill::TradeThrough,
                RestingLiquidity::Unlimited,
            ),
        };
        rest(&mut venue, "buy", Side::Buy, "1", "99");
        assert_eq!(
            (total(&venue, quote()), free(&venue, quote())),
            (d("10000"), d("9901")),
            "99 held"
        );
        if parts {
            // 10 ahead, then 0.4: the order is given 0.4 and holds the rest.
            let events = observe(&mut venue, print("99", "10.4"), time(1));
            assert_eq!(fills(&events), [fill("buy", "0.4", "99")]);
            assert_eq!(
                (total(&venue, quote()), free(&venue, quote())),
                (d("9960.4"), d("9901")),
                "0.4 paid for, and 0.6 held at 99 for the rest"
            );
            let events = observe(&mut venue, print("99", "5"), time(2));
            assert_eq!(fills(&events), [fill("buy", "0.6", "99")]);
        } else {
            let events = observe(
                &mut venue,
                levels("98", Some("10"), "99", Some("10")),
                time(1),
            );
            assert_eq!(fills(&events), [fill("buy", "1", "99")]);
        }
        (
            total(&venue, quote()),
            free(&venue, quote()),
            total(&venue, base()),
        )
    };

    assert_eq!(run(true), run(false));
    assert_eq!(run(true), (d("9901"), d("9901"), d("11")));
}

/// A maker sell that borrows base to rest holds the loan against what is left of it: a part
/// delivers what it sold, and a cancel repays only the loan the remainder still holds.
#[test]
fn a_part_a_queue_lets_through_of_a_margin_sell_holds_the_loan_against_the_remainder() {
    let mut venue = venue_with(
        margin_config("0", "100000", "3"),
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "sell", Side::Sell, "1", "101");
    assert_eq!(ahead(&venue, "sell"), some("10"));
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(d("1"), Decimal::ZERO, d("1"), Decimal::ZERO),
        "all of it borrowed and held"
    );

    let events = observe(&mut venue, print("101", "10.4"), time(1));

    assert_eq!(fills(&events), [fill("sell", "0.4", "101")]);
    assert_eq!(open_filled(&events), d("0.4"));
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(d("0.6"), Decimal::ZERO, d("1"), Decimal::ZERO),
        "0.4 delivered, 0.6 held against the rest, the whole loan still owed"
    );
    assert_eq!(total(&venue, quote()), d("100040.4"));

    let key = limit_request("sell", Side::Sell, "1", "101", gtc()).key;
    let cancelled = venue.cancel_order(OrderRequestCancel {
        key,
        state: RequestCancel { id: None },
    });
    assert!(cancelled.response.state.is_ok());
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(Decimal::ZERO, Decimal::ZERO, d("0.4"), Decimal::ZERO),
        "the cancel repays the 0.6 the remainder held, and the 0.4 sold stays owed"
    );
}

#[test]
fn the_parts_a_queue_lets_through_of_a_margin_sell_keep_the_whole_loan_when_the_last_fills() {
    let mut venue = venue_with(
        margin_config("0", "100000", "3"),
        QueueModel::Displayed,
        RestingFill::TradeThrough,
        RestingLiquidity::Unlimited,
    );
    rest(&mut venue, "sell", Side::Sell, "1", "101");
    let _ = observe(&mut venue, print("101", "10.4"), time(1));

    let events = observe(&mut venue, print("101", "5"), time(2));

    assert_eq!(fills(&events), [fill("sell", "0.6", "101")]);
    assert_eq!(filled_state(&events).filled_quantity, d("1"));
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(Decimal::ZERO, Decimal::ZERO, d("1"), Decimal::ZERO)
    );
    assert_eq!(total(&venue, quote()), d("100101"));
}

/// A CFD sale that closes a long and opens a short fills in parts, each closing what it can and
/// opening the rest, and ends where the same sale filled whole does.
#[test]
fn the_parts_a_queue_lets_through_of_a_cfd_sale_that_closes_a_long_and_opens_a_short_add_up() {
    let cfd_feed = |bid: &str, ask: &str, last: &str, trade: Option<&str>| {
        let observation = MarketObservation::new(MarketSnapshot {
            best_bid: Some(d(bid)),
            best_ask: Some(d(ask)),
            last_price: Some(d(last)),
        })
        .with_depth(MarketDepth::new(Some(d("10")), Some(d("10"))));
        match trade {
            Some(size) => {
                observation.with_trade(Some(MarketTrade::new(d(last)).with_size(Some(d(size)))))
            }
            None => observation,
        }
    };
    let cfd = |queue: QueueModel| {
        let config =
            config_from_balances(vec![funded(usd(), d("300000"))], FeeModelConfig::default())
                .with_resting_queue(queue);
        let mut venue =
            SimulatedVenue::new_market_driven(&config, instruments_of(cfd_instrument()));
        advance(&mut venue, time(1));
        let _ = venue.apply_market(
            &cfd_instrument_name(),
            cfd_feed("4990", "5000", "5000", None),
            time(1),
        );
        cfd_market_fill(&mut venue, Side::Buy, "1");
        // The market fill took one off the offer; the next observation restates what is shown.
        let _ = venue.apply_market(
            &cfd_instrument_name(),
            cfd_feed("4990", "5000", "5000", None),
            time(1),
        );
        // Closes the long and opens a short of one, at the touch of the offer.
        let rested = venue.open_order(cfd_limit("sale", Side::Sell, "2", "5000"));
        assert!(rested_open(&rested).filled_quantity.is_zero());
        venue
    };
    let print_of = |size: &str, at: i64, venue: &mut SimulatedVenue| {
        advance(venue, time(at));
        venue.apply_market(
            &cfd_instrument_name(),
            cfd_feed("4990", "5000", "5000", Some(size)),
            time(at),
        )
    };

    // Whole: the bid reaches the limit.
    let mut whole = cfd(QueueModel::Ignored);
    advance(&mut whole, time(2));
    let events = whole.apply_market(
        &cfd_instrument_name(),
        cfd_feed("5000", "5001", "5000", None),
        time(2),
    );
    assert_eq!(fills(&events), [fill("sale", "2", "5000")]);

    let mut parts = cfd(QueueModel::Displayed);
    assert_eq!(
        resting(&parts, "sale").queue_ahead,
        some("10"),
        "the offer's size after the venue's own buy is restated"
    );
    // 10 ahead, then 0.75: closes 0.75 of the long's 1.
    let events = print_of("10.75", 2, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.75", "5000")]);
    assert_eq!(
        cfd_position(&parts).map(|(quantity, _)| quantity),
        Some(d("0.25"))
    );
    // Closes the last 0.25, and opens a short of 0.5.
    let events = print_of("0.75", 3, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.75", "5000")]);
    assert_eq!(
        cfd_position(&parts).map(|(quantity, _)| quantity),
        Some(d("-0.5"))
    );
    // The rest.
    let events = print_of("5", 4, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.5", "5000")]);
    assert_eq!(filled_state(&events).filled_quantity, d("2"));

    assert_eq!(cfd_position(&parts), cfd_position(&whole));
    assert_eq!(total_usd(&parts), total_usd(&whole));
    assert_eq!(free_usd(&parts), free_usd(&whole));
}

/// A resting sale that opens a short holds its collateral, and a part of it posts the collateral
/// of the short it has opened while the rest stays held: the parts end where the sale filled whole
/// does.
#[test]
fn the_parts_a_queue_lets_through_of_a_sale_to_open_post_their_collateral_and_hold_the_rest() {
    let option_book = |bid: &str, ask: &str, last: &str, trade: Option<&str>| {
        let observation = MarketObservation::new(MarketSnapshot {
            best_bid: Some(d(bid)),
            best_ask: Some(d(ask)),
            last_price: Some(d(last)),
        })
        .with_depth(MarketDepth::new(Some(d("10")), Some(d("10"))));
        match trade {
            Some(size) => {
                observation.with_trade(Some(MarketTrade::new(d(last)).with_size(Some(d(size)))))
            }
            None => observation,
        }
    };
    let driven = |queue: QueueModel| {
        let mut venue = driven_venue(
            OptionKind::Put,
            OptionSettlement::Physical,
            |config: &mut MockExecutionConfig| {
                funds("30000", "0")(config);
                config.resting_queue = queue;
            },
        );
        feed(&mut venue, "100", "2.2", time(2));
        let _ = venue.apply_market(
            &option_name(),
            option_book("2", "2.5", "2.2", None),
            time(2),
        );
        let rested = venue.open_order(option_limit(option_name(), Side::Sell, "2.5", "2", "ask"));
        assert!(
            rested.response.state.is_accepted(),
            "{:?}",
            rested.response.state
        );
        venue
    };
    let print_of = |venue: &mut SimulatedVenue, size: &str, at: i64| {
        venue.apply_market(
            &option_name(),
            option_book("2", "2.5", "2.5", Some(size)),
            time(at),
        )
    };

    let mut whole = driven(QueueModel::Ignored);
    let _ = whole.apply_market(
        &option_name(),
        option_book("2.5", "2.6", "2.5", None),
        time(3),
    );
    assert_eq!(option_position(&whole), Some(d("-2")));

    let mut parts = driven(QueueModel::Displayed);
    assert_eq!(ahead(&parts, "ask"), some("10"));
    // 10 ahead, then 1: one of the two contracts, whose short posts its collateral while the
    // other is still held.
    let events = print_of(&mut parts, "11", 3);
    assert_eq!(fills(&events).len(), 1, "{events:?}");
    assert_eq!(option_position(&parts), Some(d("-1")));
    let events = print_of(&mut parts, "5", 4);
    assert_eq!(fills(&events).len(), 1, "{events:?}");

    assert_eq!(option_position(&parts), option_position(&whole));
    assert_eq!(totals(&parts, usd()), totals(&whole, usd()));
    assert_eq!(
        parts.collateral_held(&option_name()),
        whole.collateral_held(&option_name())
    );
}

// --- The arithmetic ----------------------------------------------------------------------------------

mod arithmetic {
    use super::*;
    use crate::exchange::mock::venue::queue::{
        Meets, Spend, Standing, at_or_better_than_touch, capped_by_book, displayed_at, meets,
        spend, touch,
    };

    #[test]
    fn spending_a_print_leaves_the_order_what_is_beyond_the_queue() {
        for (ahead, traded, remaining, granted, left) in [
            ("3", "5", "10", "2", "0"),
            ("3", "2", "10", "0", "1"),
            ("3", "3", "10", "0", "0"),
            ("3", "13", "10", "10", "0"),
            ("3", "14", "10", "10", "0"),
            ("0", "4", "10", "4", "0"),
            ("0", "0", "10", "0", "0"),
            ("3", "-5", "10", "0", "3"),
        ] {
            assert_eq!(
                spend(d(ahead), d(traded), d(remaining)),
                Spend {
                    granted: d(granted),
                    ahead: d(left)
                },
                "{ahead} ahead, {traded} traded, {remaining} left"
            );
        }
    }

    #[test]
    #[should_panic(expected = "below zero")]
    fn spending_with_a_negative_queue_panics() {
        let _ = spend(d("-1"), d("5"), d("1"));
    }

    #[test]
    #[should_panic(expected = "is not one the venue holds")]
    fn spending_for_an_order_with_nothing_left_panics() {
        let _ = spend(d("1"), d("5"), d("0"));
    }

    #[test]
    fn a_print_meets_a_limit_through_at_or_short_of_it_for_each_side() {
        for (side, price, expected) in [
            (Side::Buy, "99", Meets::Through),
            (Side::Buy, "100", Meets::At),
            (Side::Buy, "101", Meets::Short),
            (Side::Sell, "101", Meets::Through),
            (Side::Sell, "100", Meets::At),
            (Side::Sell, "99", Meets::Short),
        ] {
            assert_eq!(
                meets(side, d("100"), d(price)),
                expected,
                "{side:?} {price}"
            );
        }
    }

    fn snapshot(bid: Option<&str>, ask: Option<&str>) -> MarketSnapshot {
        MarketSnapshot {
            best_bid: bid.map(d),
            best_ask: ask.map(d),
            last_price: None,
        }
    }

    #[test]
    fn the_size_displayed_ahead_of_a_price_is_read_off_the_touch_of_the_orders_own_side() {
        let book = snapshot(Some("99"), Some("101"));
        let depth = MarketDepth::new(Some(d("10")), Some(d("8")));
        for (side, price, expected) in [
            (Side::Buy, "99", some("10")),
            (Side::Buy, "99.5", some("0")),
            (Side::Buy, "98", None),
            (Side::Sell, "101", some("8")),
            (Side::Sell, "100.5", some("0")),
            (Side::Sell, "102", None),
        ] {
            assert_eq!(
                displayed_at(side, d(price), &book, &depth),
                expected,
                "{side:?} {price}"
            );
        }
        // Another side's absence is none of this one's.
        let no_ask = snapshot(Some("99"), None);
        assert_eq!(
            displayed_at(Side::Buy, d("99"), &no_ask, &depth),
            some("10")
        );
        assert_eq!(displayed_at(Side::Sell, d("101"), &no_ask, &depth), None);
        let no_bid = snapshot(None, Some("101"));
        assert_eq!(displayed_at(Side::Buy, d("99"), &no_bid, &depth), None);
        assert_eq!(
            displayed_at(Side::Sell, d("101"), &no_bid, &depth),
            some("8")
        );
    }

    #[test]
    fn a_size_below_zero_is_read_as_none_ahead_and_never_lifts_a_queue() {
        let book = snapshot(Some("99"), Some("101"));
        let depth = MarketDepth::new(Some(d("-1")), Some(d("-1")));
        assert_eq!(displayed_at(Side::Buy, d("99"), &book, &depth), some("0"));
        assert_eq!(displayed_at(Side::Sell, d("101"), &book, &depth), some("0"));
        assert_eq!(capped_by_book(d("5"), Some(d("-1"))), d("0"));
    }

    #[test]
    fn the_book_caps_a_queue_and_never_raises_it() {
        assert_eq!(capped_by_book(d("5"), Some(d("3"))), d("3"));
        assert_eq!(capped_by_book(d("5"), Some(d("5"))), d("5"));
        assert_eq!(capped_by_book(d("5"), Some(d("9"))), d("5"));
        assert_eq!(capped_by_book(d("5"), None), d("5"));
        assert_eq!(capped_by_book(d("0"), Some(d("0"))), d("0"));
    }

    #[test]
    fn a_price_is_at_or_better_than_the_touch_of_its_own_side() {
        let book = snapshot(Some("99"), Some("101"));
        for (side, price, expected) in [
            (Side::Buy, "100", true),
            (Side::Buy, "99", true),
            (Side::Buy, "98.99", false),
            (Side::Sell, "100", true),
            (Side::Sell, "101", true),
            (Side::Sell, "101.01", false),
        ] {
            assert_eq!(
                at_or_better_than_touch(side, d(price), &book),
                expected,
                "{side:?} {price}"
            );
        }
        assert!(!at_or_better_than_touch(
            Side::Buy,
            d("99"),
            &snapshot(None, Some("101"))
        ));
        assert_eq!(touch(Side::Buy, &book), Some(d("99")));
        assert_eq!(touch(Side::Sell, &book), Some(d("101")));
    }

    #[test]
    fn a_standing_is_unmodelled_unknown_or_ahead() {
        let ahead = Some(d("4"));
        assert_eq!(
            Standing::of(QueueModel::Ignored, ahead),
            Standing::Unmodelled
        );
        assert_eq!(
            Standing::of(QueueModel::Ignored, None),
            Standing::Unmodelled
        );
        assert_eq!(Standing::of(QueueModel::Displayed, None), Standing::Unknown);
        assert_eq!(
            Standing::of(QueueModel::Displayed, ahead),
            Standing::Ahead(d("4"))
        );
        assert_eq!(Standing::Ahead(d("4")).ahead(), ahead);
        assert_eq!(
            Standing::of(QueueModel::Displayed, Some(d("-1"))),
            Standing::Ahead(d("0")),
            "below zero is read as zero"
        );
        assert_eq!(Standing::Unknown.ahead(), None);
        assert_eq!(Standing::Unmodelled.ahead(), None);
    }
}

// --- What the book keeps ---------------------------------------------------------------------------

fn seeded_order(cid: &str) -> RestingOrder {
    let order = as_open(seeded_gtd(cid, "95", time(0), time(10))).expect("an open order");
    RestingOrder::new(order, None)
}

#[test]
#[should_panic(expected = "below zero")]
fn an_order_is_refused_a_queue_below_zero() {
    let _ = seeded_order("a").with_queue_ahead(Some(d("-0.1")));
}

#[test]
#[should_panic(expected = "below zero")]
fn the_book_refuses_to_set_a_queue_below_zero() {
    let mut orders = OpenOrders::default();
    orders
        .insert(seeded_order("a"))
        .expect("nothing rests under it");
    orders.set_queue_ahead(&ClientOrderId::new("a"), Some(d("-1")));
}

#[test]
#[should_panic(expected = "rests nowhere")]
fn the_book_refuses_to_set_the_queue_of_an_order_it_does_not_hold() {
    OpenOrders::default().set_queue_ahead(&ClientOrderId::new("a"), Some(d("1")));
}

#[test]
fn the_book_keeps_a_queue_it_is_given_and_a_part_fill_zeroes_a_known_one_only() {
    let mut orders = OpenOrders::default();
    orders
        .insert(seeded_order("known").with_queue_ahead(some("3")))
        .expect("nothing rests under it");
    orders
        .insert(seeded_order("unknown"))
        .expect("nothing rests under it");
    for cid in ["known", "unknown"] {
        let state = part_filled(cid, "0.001");
        orders.record_partial_fill(&ClientOrderId::new(cid), state, None);
    }

    let queue = |cid: &str| {
        orders
            .resting_order(&ClientOrderId::new(cid))
            .unwrap()
            .queue_ahead
    };
    assert_eq!(queue("known"), some("0"));
    assert_eq!(queue("unknown"), None);
}

/// The open state of a seeded order that has filled `filled`.
fn part_filled(cid: &str, filled: &str) -> Open {
    Open::new(
        VenueOrderId::Assigned(OrderId::new(cid)),
        time(5),
        d(filled),
    )
}

#[test]
fn the_book_keeps_a_queue_through_an_amend_that_keeps_the_place_and_resets_it_on_one_that_does_not()
{
    use crate::exchange::mock::orders::Rank;

    for (rank, expected) in [(Rank::Kept, some("3")), (Rank::Lost, None)] {
        let mut orders = OpenOrders::default();
        orders
            .insert(seeded_order("a").with_queue_ahead(some("3")))
            .expect("nothing rests under it");
        let mut amended = orders.get(&ClientOrderId::new("a")).unwrap().clone();
        amended.quantity = d("0.005");

        orders
            .amend(amended, None, rank)
            .expect("the order is queued");

        assert_eq!(
            orders
                .resting_order(&ClientOrderId::new("a"))
                .unwrap()
                .queue_ahead,
            expected,
            "{rank:?}"
        );
    }
}
