//! What a taker pays for its share of recent volume under [`MarketImpactConfig`], and the most of
//! it that fills, on data that shows no size on offer.

use super::{
    amend::{amend, price},
    *,
};
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig},
    error::AmendRefusal,
    fill::{NextBarPrice, StaleMarketPolicy},
    impact::MarketImpactConfig,
    margin::SpotMarginLiquidation,
    market::{MarketTrade, VenuePriceBand},
    rules::ValueRule,
    slippage::SlippageConfig,
};
use rustrade_instrument::{
    calendar::DailySession,
    corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy},
    test_utils::logs,
};
use std::time::Duration;

const MINUTE: Duration = Duration::from_secs(60);

/// Three minutes of trading time, of which an order may take a tenth, at the default cost.
fn impact() -> MarketImpactConfig {
    MarketImpactConfig::new(d("0.1"))
        .and_then(|config| config.with_window(MINUTE * 3))
        .unwrap()
}

/// 10,000 BTC and 10,000,000 USDT, under [`impact`].
fn config() -> MockExecutionConfig {
    spot_config("10000", "10000000", FeeModelConfig::default()).with_market_impact(impact())
}

fn venue_of(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(0));
    venue
}

/// A bar of a minute from `open` to `close` in which `volume` traded.
fn bar(open: &str, close: &str, volume: &str) -> MarketObservation {
    let (open, close) = (d(open), d(close));
    let bar = MarketBar::new(open, open.max(close), open.min(close), close)
        .with_period(MINUTE)
        .with_volume(Some(d(volume)));
    MarketObservation::new(MarketSnapshot::from_last_price(Some(close))).with_bar(Some(bar))
}

fn print(price: &str, size: &str) -> MarketObservation {
    MarketObservation::new(traded(price))
        .with_trade(Some(MarketTrade::new(d(price)).with_size(Some(d(size)))))
}

fn observe(
    venue: &mut SimulatedVenue,
    observation: MarketObservation,
    seconds: i64,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(&instrument_name(), observation, time(seconds))
}

/// Feeds `bars`, a minute each, the first ending a minute after `from`.
fn feed(venue: &mut SimulatedVenue, from: i64, bars: &[(&str, &str, &str)]) {
    for (nth, (open, close, volume)) in (1..).zip(bars) {
        let events = observe(venue, bar(open, close, volume), from + nth * 60);
        assert!(events.is_empty(), "{events:?}");
    }
}

/// Three minutes in which 1,000 traded and the price moved once, by 2%, to 102.
const FULL: [(&str, &str, &str); 3] = [
    ("100", "100", "400"),
    ("100", "102", "300"),
    ("102", "102", "300"),
];

/// A venue under `config` whose window holds [`FULL`], at `time(180)`.
fn full(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = venue_of(config);
    feed(&mut venue, 0, &FULL);
    venue
}

fn buy(venue: &mut SimulatedVenue, quantity: &str) -> OpenOutcome {
    venue.open_order(buy_request(quantity, None))
}

/// A market order that may wait for a market to fill it.
fn waiting_buy(quantity: &str) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut request = buy_request(quantity, None);
    request.state.time_in_force = gtc();
    request
}

fn sell(venue: &mut SimulatedVenue, quantity: &str) -> OpenOutcome {
    venue.open_order(sell_request(quantity, None))
}

/// The quantity and price of the one trade in `outcome`.
fn fill(outcome: &OpenOutcome) -> (Decimal, Decimal) {
    let trade = filled_trade(outcome);
    (trade.quantity, trade.price)
}

/// Why an open was refused, having moved nothing.
fn refusal(outcome: &OpenOutcome) -> String {
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    refused_state(&outcome.response.state)
}

fn refused_state(state: &UnindexedOrderState) -> String {
    match state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OrderRejected(reason),
        ))) => reason.clone(),
        other => panic!("expected a rejection, got: {other:?}"),
    }
}

/// `snapshot` as JSON, and the market impact windows in it.
fn windows(snapshot: &SimulatedVenueSnapshot) -> (serde_json::Value, Vec<serde_json::Value>) {
    let json = serde_json::to_value(snapshot).unwrap();
    let windows = json
        .get("impact_windows")
        .map_or_else(Vec::new, |windows| windows.as_array().unwrap().clone());
    (json, windows)
}

/// What the `nth` window in `venue`'s snapshot says was bought and sold.
fn taken(venue: &SimulatedVenue, nth: usize) -> (Decimal, Decimal) {
    let steps = windows(&venue.snapshot()).1[nth][1]["steps"].clone();
    let sum = |side: &str| -> Decimal {
        let steps = steps.as_array().unwrap().iter();
        steps
            .map(|step| d(step["taken"][side].as_str().unwrap()))
            .sum()
    };
    (sum("bought"), sum("sold"))
}

/// The state of the last order snapshot in `events`.
fn last_order(events: &[UnindexedAccountEvent]) -> &UnindexedOrderState {
    let order = events.iter().rev().find_map(|event| match &event.kind {
        AccountEventKind::OrderSnapshot(report) => Some(&report.0.order),
        _ => None,
    });
    &order.expect("an order snapshot").state
}

fn assert_near(left: Decimal, right: &str) {
    let off = (left - d(right)).abs();
    assert!(off < d("0.000001"), "{left} is not about {right}");
}

/// The example the rustdoc gives: of 1,000,000 traded at a volatility of 2%, 10,000 pays 0.067%
/// and 100 pays 0.0067%.
#[test]
fn a_taker_pays_two_thirds_of_the_square_root_of_its_share() {
    let bars = [
        ("100", "100", "400000"),
        ("100", "102", "300000"),
        ("102", "102", "300000"),
    ];
    for (quantity, rate) in [("10000", "0.000666666667"), ("100", "0.000066666667")] {
        let mut venue = venue_of(&config());
        feed(&mut venue, 0, &bars);
        let bought = fill(&buy(&mut venue, quantity));
        assert_eq!(
            bought,
            (d(quantity), d("102") * (Decimal::ONE + d(rate))),
            "{quantity}"
        );
    }

    let mut venue = venue_of(&config());
    feed(&mut venue, 0, &bars);
    let (_, sold) = fill(&sell(&mut venue, "10000"));
    assert_near(sold, "101.932045");
}

#[test]
fn without_the_configuration_any_size_fills_whole_at_one_price() {
    let mut config = config();
    config.market_impact = None;
    let mut venue = full(&config);
    assert_eq!(fill(&buy(&mut venue, "50000")), (d("50000"), d("102")));
}

/// Four buys of 10 pay what one of 40 does, each dearer than the last, and a sell starts a curve
/// of its own.
#[test]
fn splitting_an_order_costs_what_the_whole_does() {
    let mut whole = full(&config());
    let (_, at_once) = fill(&buy(&mut whole, "40"));
    assert_near(at_once, "102.136");

    let mut split = full(&config());
    let parts: Vec<_> = (0..4).map(|_| fill(&buy(&mut split, "10")).1).collect();
    assert!(parts.is_sorted_by(|a, b| a < b), "{parts:?}");
    assert_near(
        parts.iter().copied().sum::<Decimal>() / d("4"),
        &at_once.to_string(),
    );

    let (_, sold) = fill(&sell(&mut split, "10"));
    assert_eq!(sold, fill(&sell(&mut full(&config()), "10")).1);
}

#[test]
fn the_exponent_and_the_coefficient_set_the_cost() {
    let priced = |coefficient: &str, exponent: &str| {
        let impact = impact()
            .with_coefficient(d(coefficient))
            .and_then(|impact| impact.with_exponent(d(exponent)))
            .unwrap();
        fill(&buy(&mut full(&config().with_market_impact(impact)), "40")).1
    };
    // 2% of volatility, by half of the 4% share: 0.04%.
    assert_eq!(priced("1", "1"), d("102") * d("1.0004"));
    assert_eq!(priced("2", "1"), d("102") * d("1.0008"));
    assert_eq!(priced("0", "0.5"), d("102"));
    // 2% by 0.04^0.6 / 1.6.
    assert_near(priced("1", "0.6"), "102.184819");
}

/// A tenth of 1,000 is there for each side. A market order ends with what it got, and the next
/// gets nothing.
#[test]
fn a_taker_fills_no_more_than_the_largest_share() {
    let mut venue = full(&config());

    // Priced on the 100 it takes, not the 1,000 it asked for.
    let bought = buy(&mut venue, "1000");
    assert_eq!(fill(&bought).0, d("100"));
    assert_near(fill(&bought).1, "102.215035");
    match &bought.response.state {
        OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
            assert_eq!(cancelled.filled_quantity, Some(d("100")));
        }
        other => panic!("{other:?}"),
    }

    let again = buy(&mut venue, "1");
    assert!(again.events.is_empty(), "{:?}", again.events);
    assert!(matches!(
        again.response.state,
        OrderState::Inactive(InactiveOrderState::Cancelled(_))
    ));
    assert_eq!(fill(&sell(&mut venue, "1000")).0, d("100"));
}

#[test]
fn a_fill_or_kill_order_beyond_the_largest_share_trades_nothing() {
    let mut venue = full(&config());
    let order =
        |cid, quantity| limit_request(cid, Side::Buy, quantity, "110", TimeInForce::FillOrKill);
    let killed = venue.open_order(order("killed", "101"));
    assert!(killed.events.is_empty(), "{:?}", killed.events);
    let filled = venue.open_order(order("filled", "100"));
    assert_eq!(fill(&filled).0, d("100"));
}

/// A limit order takes its share at no worse than its limit, and rests what is left.
#[test]
fn a_marketable_limit_rests_what_it_may_not_take_and_never_pays_beyond_its_limit() {
    let mut venue = full(&config());
    let outcome = venue.open_order(limit_request("limit", Side::Buy, "150", "102.01", gtc()));
    assert_eq!(fill(&outcome), (d("100"), d("102.01")));
    assert_eq!(rested_open(&outcome).filled_quantity, d("100"));
}

#[test]
fn the_most_a_taker_fills_is_rounded_down_to_the_quantity_step() {
    let rules = OrderRules {
        quantity: ValueRule::new(Decimal::ZERO, Decimal::ZERO, d("30")),
        ..OrderRules::default()
    };
    let config = config().with_order_rules(instrument_name(), rules);
    let mut venue = full(&config);
    assert_eq!(fill(&buy(&mut venue, "120")).0, d("90"));
}

/// What was taken leaves the count with the bar it followed, three bars later, and so does that
/// bar's move.
#[test]
fn what_was_taken_counts_until_its_data_leaves_the_window() {
    for trade in [buy, sell] {
        let quiet = ("102", "102", "1000");
        let mut venue = full(&config());
        assert_eq!(fill(&trade(&mut venue, "100")).0, d("100"));

        feed(&mut venue, 180, &[quiet, quiet]);
        // 2,300 traded in the window, so 230 less the 100.
        assert_eq!(fill(&trade(&mut venue, "1000")).0, d("130"));
        feed(&mut venue, 300, &[quiet]);
        assert_eq!(fill(&trade(&mut venue, "1000")), (d("170"), d("102")));
    }
}

#[test]
fn an_order_that_takes_is_rejected_until_the_window_is_full() {
    let mut venue = venue_of(&config());
    feed(&mut venue, 0, &FULL[..2]);

    let reason = refusal(&buy(&mut venue, "1"));
    assert!(
        reason.contains("needs 180s") && reason.contains("has 120s in 2"),
        "{reason}"
    );
    refusal(&venue.open_order(limit_request("takes", Side::Buy, "1", "103", gtc())));
    rested_open(&venue.open_order(limit_request("rests", Side::Buy, "1", "90", gtc())));

    feed(&mut venue, 120, &FULL[2..]);
    assert_eq!(fill(&buy(&mut venue, "1")).0, d("1"));
}

#[test]
fn an_order_is_rejected_where_a_full_window_holds_no_volume() {
    let mut venue = venue_of(&config());
    feed(&mut venue, 0, &[("100", "100", "0"); 3]);
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("nothing traded"), "{reason}");

    feed(&mut venue, 180, &[("100", "100", "10")]);
    assert_eq!(fill(&buy(&mut venue, "5")), (d("1"), d("100")));
}

/// One long bar covers the window, and one move says nothing of how moves vary.
#[test]
fn a_bar_longer_than_the_window_fills_it_only_with_another() {
    let daily = |seconds: i64| {
        let day = Duration::from_secs(86_400);
        let bar = MarketBar::new(d("100"), d("102"), d("100"), d("102"))
            .with_period(day)
            .with_volume(Some(d("500")));
        (
            MarketObservation::new(traded("102")).with_bar(Some(bar)),
            seconds,
        )
    };
    let mut venue = venue_of(&config());
    let (first, at) = daily(86_400);
    assert!(observe(&mut venue, first, at).is_empty());
    refusal(&buy(&mut venue, "1"));
    let (second, at) = daily(2 * 86_400);
    assert!(observe(&mut venue, second, at).is_empty());
    assert_eq!(fill(&buy(&mut venue, "1000")).0, d("100"));
}

#[test]
fn a_rejection_names_what_the_data_lacks() {
    let lacking = |observation: MarketObservation| {
        let mut venue = venue_of(&config());
        for nth in 1..=5 {
            assert!(observe(&mut venue, observation, nth * 60).is_empty());
        }
        refusal(&buy(&mut venue, "1"))
    };
    let prices = MarketBar::new(d("100"), d("100"), d("100"), d("100"));
    let with = |bar: MarketBar| MarketObservation::new(traded("100")).with_bar(Some(bar));

    let reason = lacking(with(prices.with_volume(Some(d("10")))));
    assert!(reason.contains("states no period"), "{reason}");
    for volume in [None, Some(d("-1"))] {
        let reason = lacking(with(prices.with_period(MINUTE).with_volume(volume)));
        assert!(reason.contains("states no volume"), "{reason}");
    }
    for size in [None, Some(Decimal::ZERO)] {
        let trade = MarketTrade::new(d("100")).with_size(size);
        let reason = lacking(MarketObservation::new(traded("100")).with_trade(Some(trade)));
        assert!(reason.contains("states no size"), "{reason}");
    }
    let reason = lacking(MarketObservation::new(traded("100")));
    assert!(reason.ends_with("has 0ns in 0"), "{reason}");
}

/// Ten times the window's volume trades in the bar the order waits for, which counts only for the
/// order after it.
#[test]
fn an_order_held_for_the_next_bar_is_priced_on_the_window_before_it() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let mut venue = full(&config().with_market_order_timing(timing));
    rested_open(&buy(&mut venue, "40"));

    let events = observe(&mut venue, bar("102", "90", "10000"), 240);
    let trades = trades_in(&events);
    assert_eq!((trades.len(), trades[0].quantity), (1, d("40")));
    assert_near(trades[0].price, "102.136");

    rested_open(&buy(&mut venue, "5000"));
    let events = observe(&mut venue, bar("90", "90", "10"), 300);
    // 300 + 300 + 10,000 traded, and 40 were taken.
    let trades = trades_in(&events);
    assert_eq!(trades[0].quantity, d("1020"));
    assert_near(trades[0].price, "91.167883");
}

/// As the market order below it, for a limit order that waits for a fresh bar and takes at its
/// open.
#[test]
fn a_limit_order_held_for_the_next_bar_is_not_priced_on_the_trades_within_it() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let max_age = Duration::from_secs(90);
    let config = config()
        .with_market_order_timing(timing)
        .with_stale_market(StaleMarketPolicy::Wait { max_age });
    let mut venue = full(&config);
    advance(&mut venue, time(600));
    rested_open(&venue.open_order(limit_request("held", Side::Buy, "5000", "150", gtc())));
    for nth in 0..5 {
        // Traded, but of no fresh market, so the order waits on.
        let trade = print("102", "10000").with_fresh(false);
        assert!(observe(&mut venue, trade, 610 + nth).is_empty());
    }
    let events = observe(&mut venue, bar("102", "102", "10"), 660);
    let trades = trades_in(&events);
    assert_eq!(trades[0].quantity, d("100"));
    assert_near(trades[0].price, "102.215035");
}

/// A bar may open before every trade told since the last one, so none of them prices an order held
/// for it, whether the venue was restored in between or not.
#[test]
fn an_order_held_for_the_next_bar_is_not_priced_on_the_trades_within_it() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let config = config().with_market_order_timing(timing);
    let mut venue = full(&config);
    rested_open(&buy(&mut venue, "5000"));
    // Each in a step of its own, of 750 ms, and the price swings.
    for (nth, price) in (0..).zip(["102", "130", "102", "130", "102"]) {
        assert!(observe(&mut venue, print(price, "10000"), 190 + nth).is_empty());
    }
    let json = serde_json::to_string(&venue.snapshot()).unwrap();
    let read = serde_json::from_str(&json).unwrap();
    let mut restored = SimulatedVenue::from_snapshot(&config, spot_instruments(), read).unwrap();
    for venue in [&mut venue, &mut restored] {
        let events = observe(venue, bar("102", "102", "10"), 240);
        let trades = trades_in(&events);
        // A tenth of the 1,000 before, at 2% of volatility.
        assert_eq!(trades[0].quantity, d("100"));
        assert_near(trades[0].price, "102.215035");

        // The trades are counted for the order after it.
        rested_open(&buy(venue, "5000"));
        let events = observe(venue, bar("102", "102", "10"), 300);
        assert!(trades_in(&events)[0].quantity > d("1000"));
    }
}

/// The trades fill the window, and the one bar before them came when it held nothing.
#[test]
fn an_order_for_the_next_bar_is_rejected_where_only_trades_since_the_last_fill_the_window() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let mut venue = venue_of(&config().with_market_order_timing(timing));
    let unsized_bar = bar("100", "100", "4").bar.unwrap().with_volume(None);
    let unsized_bar = MarketObservation::new(traded("100")).with_bar(Some(unsized_bar));
    assert!(observe(&mut venue, unsized_bar, 60).is_empty());
    for nth in 1..=241 {
        assert!(observe(&mut venue, print("100", "4"), 60 + nth).is_empty());
    }
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(
        reason.contains("had, when the last bar before it ended, 0ns in 0"),
        "{reason}"
    );
    assert!(observe(&mut venue, bar("100", "100", "4"), 310).is_empty());
    rested_open(&buy(&mut venue, "1"));
}

/// A split cancels what is held for the next bar, and an order after it needs a bar first. Once it
/// is undone, one meets the window as it stood at the last bar, on the scale of before the split.
#[test]
fn an_undone_split_leaves_the_window_an_order_for_the_next_bar_meets() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let config = config().with_market_order_timing(timing);
    let ratio = SplitRatio::new(d("4")).unwrap();
    let act = |venue: &mut SimulatedVenue, id: &str, kind, seconds| {
        let policy = SplitRoundingPolicy::Floor;
        let outcome = apply_action(venue, id, &instrument_name(), &kind, policy, time(seconds));
        assert_eq!(outcome.response, CorporateActionResponse::Applied);
    };
    // With no bar after the split, a tenth of the 1,000 before it. With one of 400, of a scale of
    // its own, a tenth of 300, 300 and 400.
    for bar_between in [false, true] {
        let mut venue = full(&config);
        act(
            &mut venue,
            "split",
            CorporateActionKind::StockSplit { ratio },
            190,
        );
        if bar_between {
            assert!(observe(&mut venue, bar("25.5", "25.5", "400"), 240).is_empty());
        }
        let undo = CorporateActionKind::UndoStockSplit { id: "split".into() };
        act(&mut venue, "undo", undo, 250);
        let price = MarketObservation::new(traded("102"));
        assert!(observe(&mut venue, price, 255).is_empty());
        rested_open(&buy(&mut venue, "50000"));
        let events = observe(&mut venue, bar("102", "102", "10"), 300);
        assert_eq!(trades_in(&events)[0].quantity, d("100"), "{bar_between}");
    }
}

/// It had the price before impact when it arrived, and the bar's open is the same.
#[test]
fn a_held_order_affordable_only_without_the_impact_is_cancelled() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let config = spot_config("0", "4080", FeeModelConfig::default())
        .with_market_impact(impact())
        .with_market_order_timing(timing);
    let mut venue = full(&config);
    rested_open(&buy(&mut venue, "40"));
    let events = observe(&mut venue, bar("102", "102", "300"), 240);
    assert!(trades_in(&events).is_empty(), "{events:?}");
    assert!(
        matches!(
            last_order(&events),
            OrderState::Inactive(InactiveOrderState::Cancelled(cancelled))
                if cancelled.reason == Some(EndReason::InsufficientFunds)
        ),
        "{events:?}"
    );
    assert_eq!(taken(&venue, 0).0, Decimal::ZERO);
}

/// The cost would take the price beyond the venue's band.
#[test]
fn a_price_band_bounds_the_price_after_the_impact() {
    let mut venue = full(&config());
    let banded = MarketObservation::new(traded("102"))
        .with_band(Some(VenuePriceBand::new(Some(d("102.1")), Some(d("90")))));
    assert!(observe(&mut venue, banded, 181).is_empty());
    assert_eq!(fill(&buy(&mut venue, "100")), (d("100"), d("102.1")));
}

#[test]
fn a_venue_with_no_market_feed_rejects_every_order() {
    let mut venue = SimulatedVenue::new(&config(), spot_instruments());
    for mut request in [buy_request("1", None), sell_request("1", None)] {
        request.state.market = Some(traded("100"));
        let reason = refusal(&venue.open_order(request));
        assert!(reason.contains("has 0ns in 0"), "{reason}");
    }
}

/// A day is two daily bars of a market that never closes, and four sessions of six and a half
/// hours.
#[test]
fn a_daily_bar_covers_only_its_session_where_the_venue_has_one() {
    let calendar = SessionCalendarConfig::Daily(
        DailySession::new(
            jiff::civil::time(9, 30, 0, 0),
            jiff::civil::time(16, 0, 0, 0),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    );
    let day = Duration::from_secs(86_400);
    let config = config().with_market_impact(MarketImpactConfig::new(d("0.1")).unwrap());
    let needed = |config: &MockExecutionConfig| {
        // The close on Monday 2023-11-13, and those after it.
        let monday = "2023-11-13T21:00:00Z".parse::<Timestamp>().unwrap();
        let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
        let daily = bar("100", "100", "1000").bar.unwrap().with_period(day);
        (1..=5).find(|nth| {
            let daily = MarketObservation::new(traded("100")).with_bar(Some(daily));
            let at = monday + day * (nth - 1);
            let _ = venue.apply_market(&instrument_name(), daily, at);
            let measured = venue.taker_room(&instrument_name(), Side::Buy, VolumeAsOf::Now);
            measured.is_ok()
        })
    };
    assert_eq!(needed(&config), Some(2));
    assert_eq!(needed(&config.clone().with_sessions(calendar)), Some(4));
}

#[test]
fn an_order_for_the_next_bar_is_rejected_on_arrival_until_the_window_is_full() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let mut venue = venue_of(&config().with_market_order_timing(timing));
    feed(&mut venue, 0, &FULL[..2]);
    refusal(&buy(&mut venue, "1"));
}

/// The venue holds both orders, as the market is stale, and can say what their size costs only
/// once it releases them.
#[test]
fn a_held_order_is_rejected_when_it_is_released_to_a_window_not_full() {
    let max_age = Duration::from_secs(90);
    let config = config().with_stale_market(StaleMarketPolicy::Wait { max_age });
    for held in [
        waiting_buy("1"),
        limit_request("limit", Side::Buy, "1", "110", gtc()),
    ] {
        let mut venue = venue_of(&config);
        feed(&mut venue, 0, &FULL[..1]);
        advance(&mut venue, time(600));
        rested_open(&venue.open_order(held.clone()));
        let free = balance_now(&venue, quote()).free;

        let events = observe(&mut venue, bar("100", "100", "10"), 660);

        assert!(trades_in(&events).is_empty(), "{events:?}");
        assert!(refused_state(last_order(&events)).contains("market_impact"));
        let released = balance_now(&venue, quote());
        assert!(released.free > free && released.free == released.total);
        assert!(venue.account.orders().is_empty());
    }
}

/// Only an order that takes needs the window: one released to a market it does not cross rests, as
/// does one amended within it.
#[test]
fn a_held_or_amended_limit_that_only_rests_needs_no_full_window() {
    let max_age = Duration::from_secs(90);
    let config = config().with_stale_market(StaleMarketPolicy::Wait { max_age });
    let mut venue = venue_of(&config);
    feed(&mut venue, 0, &FULL[..1]);
    advance(&mut venue, time(600));
    rested_open(&venue.open_order(limit_request("rests", Side::Buy, "1", "90", gtc())));

    let events = observe(&mut venue, bar("100", "100", "10"), 660);
    assert!(
        matches!(
            last_order(&events),
            OrderState::Active(ActiveOrderState::Open(_))
        ),
        "{events:?}"
    );
    let amended = amend(&mut venue, "rests", price("91"));
    assert!(amended.response.state.is_ok(), "{:?}", amended.response);
}

/// The observation that releases an order waiting for a fresh market has traded before it.
#[test]
fn an_order_waiting_for_a_fresh_market_is_priced_on_the_window_with_it() {
    let max_age = Duration::from_secs(90);
    let config = config().with_stale_market(StaleMarketPolicy::Wait { max_age });
    let mut venue = full(&config);
    advance(&mut venue, time(600));
    rested_open(&venue.open_order(waiting_buy("5000")));
    let events = observe(&mut venue, bar("102", "102", "10000"), 660);
    assert_eq!(trades_in(&events)[0].quantity, d("1060"));
}

#[test]
fn an_amend_that_would_take_is_refused_until_the_window_is_full_and_then_pays() {
    let mut venue = venue_of(&config());
    feed(&mut venue, 0, &FULL[..2]);
    rested_open(&venue.open_order(limit_request("rests", Side::Buy, "150", "90", gtc())));

    let refused = amend(&mut venue, "rests", price("110"));
    match &refused.response.state {
        Err(OrderError::AmendRefused(AmendRefusal::Venue(reason))) => {
            assert!(reason.contains("market_impact"), "{reason}");
        }
        other => panic!("{other:?}"),
    }

    feed(&mut venue, 120, &FULL[2..]);
    let made = amend(&mut venue, "rests", price("110"));
    let trades = trades_in(&made.events);
    assert_eq!(trades[0].quantity, d("100"));
    assert_near(trades[0].price, "102.215035");
    assert_eq!(taken(&venue, 0), (d("100"), Decimal::ZERO));
}

/// A quoted size is what an order meets, so it decides the fill, and needs no window.
#[test]
fn where_the_feed_gives_a_size_it_decides_the_fill() {
    let sized = MarketObservation::new(book("99", "101"))
        .with_depth(MarketDepth::new(Some(d("7")), Some(d("5"))));
    for mut venue in [venue_of(&config()), full(&config())] {
        assert!(observe(&mut venue, sized, 200).is_empty());
        let limit = venue.open_order(limit_request("limit", Side::Buy, "6", "110", gtc()));
        assert_eq!(fill(&limit), (d("5"), d("101")));
    }
}

/// The cost is added to the spread and the slippage, and a resting order pays none.
#[test]
fn the_cost_comes_on_top_of_the_slippage_and_not_on_a_resting_fill() {
    let slippage = SlippageConfig::fixed(d("0.01")).unwrap();
    let mut venue = full(&config().with_slippage(slippage));
    let (_, bought) = fill(&buy(&mut venue, "10"));
    assert_eq!(bought, d("102") * d("1.01") * d("1.000666666667"));

    rested_open(&venue.open_order(limit_request("rests", Side::Buy, "500", "95", gtc())));
    let events = observe(&mut venue, bar("102", "94", "300"), 240);
    let trades = trades_in(&events);
    assert_eq!((trades[0].quantity, trades[0].price), (d("500"), d("95")));
}

/// It has the price before impact, and not the cost, so it is refused and takes none of the share.
#[test]
fn an_order_affordable_only_without_the_impact_is_refused_and_takes_nothing() {
    let config = spot_config("0", "4080", FeeModelConfig::default()).with_market_impact(impact());
    let mut venue = full(&config);
    let refused = buy(&mut venue, "40");
    assert!(matches!(
        refused.response.state,
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::BalanceInsufficient(..)
        )))
    ));
    assert_near(fill(&buy(&mut venue, "10")).1, "102.068");
}

/// An hourly bar over the three minutes counted repeats them, whichever timeframe comes first.
#[test]
fn trading_counts_once_however_many_bars_report_it() {
    let hourly = MarketObservation::new(traded("102")).with_bar(Some(
        MarketBar::new(d("100"), d("102"), d("100"), d("102"))
            .with_period(MINUTE * 60)
            .with_volume(Some(d("1000"))),
    ));
    let last = bar("102", "102", "300").with_as_of(Some(time(180)));
    for (repeat, seconds) in [(hourly, 180), (hourly, 200), (last, 200)] {
        let mut venue = full(&config());
        assert!(observe(&mut venue, repeat, seconds).is_empty());
        // More trading, so that whatever the repeat left under way would be counted with it.
        assert!(observe(&mut venue, bar("102", "102", "400"), 260).is_empty());
        assert_eq!(fill(&buy(&mut venue, "1000")).0, d("100"), "{repeat:?}");
    }
}

/// Each step of three quarters of a second with a trade is trading time, and the rest is not.
#[test]
fn a_feed_of_trades_alone_fills_the_window_with_the_steps_that_hold_one() {
    let mut venue = venue_of(&config());
    // A trade a minute, each in a step of its own. The last step is still under way.
    for nth in 0..240 {
        assert!(observe(&mut venue, print("100", "4"), nth * 60).is_empty());
    }
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 179.25s in 239"), "{reason}");
    assert!(observe(&mut venue, print("100", "4"), 240 * 60).is_empty());
    assert_eq!(fill(&buy(&mut venue, "1000")), (d("96"), d("100")));
}

#[test]
fn data_from_a_closed_session_is_left_out() {
    let calendar = SessionCalendarConfig::Daily(
        DailySession::new(
            jiff::civil::time(9, 30, 0, 0),
            jiff::civil::time(16, 0, 0, 0),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    );
    let has = |policy| {
        let sessions = SessionConfig::new(calendar.clone()).with_when_closed(policy);
        let mut venue = SimulatedVenue::new_market_driven(
            &config().with_sessions(sessions),
            spot_instruments(),
        );
        // 2023-11-14, from 18:00 in New York.
        let evening = "2023-11-14T23:00:00Z".parse::<Timestamp>().unwrap();
        for nth in 1..=3 {
            let at = evening + MINUTE * nth;
            let _ = venue.apply_market(&instrument_name(), bar("100", "100", "10"), at);
        }
        windows(&venue.snapshot()).1.len()
    };
    assert_eq!(has(ClosedSessionPolicy::Off), 1);
    assert_eq!(has(ClosedSessionPolicy::Hold), 0);
}

#[test]
fn a_full_window_of_few_steps_warns_once_for_the_instrument() {
    let (_, logged) = logs::capture(|| {
        let mut venue = venue_of(&config());
        feed(&mut venue, 0, &[("100", "100", "10"); 2]);
        feed(&mut venue, 120, &[("100", "100", "10"); 3]);
    });
    let warned = logged
        .iter()
        .filter(|line| line.message().contains("too few for a good volatility"))
        .count();
    assert_eq!(warned, 1, "{logged:?}");

    let (_, logged) = logs::capture(|| {
        let config = config().with_market_impact(impact().with_window(MINUTE * 20).unwrap());
        feed(&mut venue_of(&config), 0, &[("100", "100", "10"); 25]);
    });
    assert!(logged.is_empty(), "{logged:?}");
}

/// A venue restored mid-window takes up what was measured and what was taken of it.
#[test]
fn a_restored_venue_prices_as_the_original_would() {
    let mut original = full(&config());
    assert_eq!(fill(&buy(&mut original, "30")).0, d("30"));
    assert!(observe(&mut original, print("103", "20"), 181).is_empty());
    let snapshot = original.snapshot();
    let json = serde_json::to_string(&snapshot).unwrap();
    let read: SimulatedVenueSnapshot = serde_json::from_str(&json).unwrap();
    assert_eq!(read, snapshot);

    let mut restored =
        SimulatedVenue::from_snapshot(&config(), spot_instruments(), read.clone()).unwrap();
    let mut outcomes = Vec::new();
    for venue in [&mut original, &mut restored] {
        let _ = observe(venue, print("103", "20"), 190);
        outcomes.push((fill(&buy(venue, "1000")), fill(&sell(venue, "5"))));
    }
    assert_eq!(outcomes[0], outcomes[1]);
    assert_eq!(original.snapshot(), restored.snapshot());

    let mut without = config();
    without.market_impact = None;
    let (dropped, logged) = logs::capture(|| {
        SimulatedVenue::from_snapshot(&without, spot_instruments(), read.clone()).unwrap()
    });
    assert!(windows(&dropped.snapshot()).1.is_empty());
    assert!(
        logged
            .iter()
            .any(|line| line.message().contains("drops the market impact windows"))
    );
    // Nothing to say where there is none to drop.
    let (_, logged) = logs::capture(|| {
        SimulatedVenue::from_snapshot(&without, spot_instruments(), dropped.snapshot()).unwrap()
    });
    assert!(logged.is_empty(), "{logged:?}");
}

/// Of bars shorter than a step, those joined so far are counted with the ones after a restore.
#[test]
fn a_restored_venue_goes_on_with_the_step_under_way() {
    let window = MINUTE * 480;
    let config = config().with_market_impact(impact().with_window(window).unwrap());
    let mut venue = venue_of(&config);
    feed(&mut venue, 0, &[("100", "100", "1")]);
    let json = serde_json::to_string(&venue.snapshot()).unwrap();
    let read = serde_json::from_str(&json).unwrap();
    let mut venue = SimulatedVenue::from_snapshot(&config, spot_instruments(), read).unwrap();
    feed(&mut venue, 60, &[("100", "100", "1")]);
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 120s in 1"), "{reason}");
}

/// A bar that lacked its volume is counted once it is corrected. One that began only now, as the
/// second of two stamped ahead of the venue's clock does, covers nothing and is left out.
#[test]
fn a_bar_after_one_with_no_volume_counts_where_it_covers_any_time() {
    let counted = |first: i64, second: i64| {
        let mut venue = venue_of(&config());
        let unsized_bar = bar("100", "100", "4").bar.unwrap().with_volume(None);
        let unsized_bar = MarketObservation::new(traded("100")).with_bar(Some(unsized_bar));
        for (observation, stamp) in [(unsized_bar, first), (bar("100", "100", "4"), second)] {
            let observation = observation.with_as_of(Some(time(stamp)));
            assert!(observe(&mut venue, observation, 60).is_empty());
        }
        windows(&venue.snapshot()).1.len()
    };
    assert_eq!(counted(60, 60), 1);
    assert_eq!(counted(100, 110), 0);
}

#[test]
fn a_snapshot_naming_a_window_twice_or_of_an_unknown_instrument_is_refused() {
    let (json, listed) = windows(&full(&config()).snapshot());
    let refused = |windows: Vec<serde_json::Value>| {
        let mut json = json.clone();
        json["impact_windows"] = windows.into();
        let snapshot = serde_json::from_value(json).unwrap();
        SimulatedVenue::from_snapshot(&config(), spot_instruments(), snapshot).unwrap_err()
    };

    assert_eq!(
        refused([listed.clone(), listed.clone()].concat()),
        VenueRestoreError::DuplicateInstrument(instrument_name())
    );
    let mut stray = listed;
    stray[0][0] = "OTHER".into();
    assert_eq!(
        refused(stray),
        VenueRestoreError::UnknownInstrument(InstrumentNameExchange::new("OTHER"))
    );
}

/// Four shares for one make four times the volume, and what was taken of it. Undone, both are as
/// they were.
#[test]
fn a_split_restates_the_window_and_its_undo_puts_it_back() {
    let split = |venue: &mut SimulatedVenue, id: &str, kind: CorporateActionKind, seconds| {
        let policy = SplitRoundingPolicy::Floor;
        let outcome = apply_action(venue, id, &instrument_name(), &kind, policy, time(seconds));
        assert_eq!(outcome.response, CorporateActionResponse::Applied);
    };
    let ratio = SplitRatio::new(d("4")).unwrap();

    let mut venue = full(&config());
    assert_eq!(fill(&buy(&mut venue, "20")).0, d("20"));
    split(
        &mut venue,
        "split",
        CorporateActionKind::StockSplit { ratio },
        190,
    );
    let snapshot = serde_json::from_value(windows(&venue.snapshot()).0).unwrap();
    let mut undone =
        SimulatedVenue::from_snapshot(&config(), spot_instruments(), snapshot).unwrap();

    // The price a quarter, which is no move. 2,800 and 400 traded, and 80 were taken.
    feed(&mut venue, 180, &[("25.5", "25.5", "400")]);
    let (quantity, price) = fill(&buy(&mut venue, "10000"));
    assert_eq!(quantity, d("200"));
    // 2% of volatility, from a share of 80 in 2,800 to one of 280.
    assert_near(price, "25.563768");

    feed(&mut undone, 180, &[("102", "102", "100")]);
    let undo = CorporateActionKind::UndoStockSplit { id: "split".into() };
    split(&mut undone, "undo", undo, 250);
    feed(&mut undone, 240, &[("102", "102", "100")]);
    // 300, 100 and 100 traded, and the 20 were taken after the first of them.
    assert_eq!(fill(&buy(&mut undone, "10000")).0, d("30"));
}

/// A night with no bars is not trading time, but the price's jump across it is a move like any
/// other, as is one from a bar to the next.
#[test]
fn the_move_across_a_gap_counts_and_its_time_does_not() {
    let flat = |price| [(price, price, "300")];
    for gap in [0, 36_000] {
        let mut venue = venue_of(&config());
        feed(&mut venue, 0, &flat("100").repeat(2));
        let reason = refusal(&buy(&mut venue, "90"));
        assert!(reason.contains("has 120s in 2"), "{reason}");
        feed(&mut venue, 120 + gap, &flat("200"));
        // A move of 100% by two thirds of the root of a tenth, halved.
        assert_near(fill(&buy(&mut venue, "90")).1, "221.081851");
    }
}

/// Where each step that traded holds one trade, the moves between the steps are all there are.
#[test]
fn data_with_empty_steps_costs_what_data_without_them_does() {
    let prices = ["100", "200", "100", "200", "100"];
    let trades = |apart: i64| {
        let window = MINUTE * 240;
        let config = config().with_market_impact(impact().with_window(window).unwrap());
        let mut venue = venue_of(&config);
        for nth in 0..=245 {
            let price = prices[usize::try_from(nth).unwrap() % 2];
            assert!(observe(&mut venue, print(price, "4"), nth * 60 * apart).is_empty());
        }
        fill(&buy(&mut venue, "10"))
    };
    assert!(trades(1).1 > d("201"));
    assert_eq!(trades(1), trades(2));

    let bars = |apart: i64| {
        let mut venue = venue_of(&config());
        for (nth, price) in (0..).zip(prices) {
            feed(&mut venue, nth * 60 * apart, &[(price, price, "300")]);
        }
        fill(&buy(&mut venue, "90"))
    };
    assert!(bars(1).1 > d("101"));
    assert_eq!(bars(1), bars(2));
}

/// An hourly bar cut short by a session is still labelled an hour long, and so overlaps the last.
/// Only its own half hour is counted.
#[test]
fn a_bar_overlapping_one_of_its_timeframe_only_by_its_label_counts() {
    let hour = Duration::from_secs(3_600);
    let hourly = MarketObservation::new(traded("100")).with_bar(Some(
        MarketBar::new(d("100"), d("100"), d("100"), d("100"))
            .with_period(hour)
            .with_volume(Some(d("100"))),
    ));
    let two_hours = MarketImpactConfig::new(d("0.1"))
        .and_then(|config| config.with_window(hour * 2))
        .unwrap();
    let mut venue = venue_of(&config().with_market_impact(two_hours));
    assert!(observe(&mut venue, hourly, 3_600).is_empty());
    // One of another timeframe between them, which repeats the first, changes nothing.
    let longer = hourly.bar.unwrap().with_period(hour * 2);
    let longer = MarketObservation::new(traded("100")).with_bar(Some(longer));
    assert!(observe(&mut venue, longer, 4_000).is_empty());
    assert!(observe(&mut venue, hourly, 5_400).is_empty());
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 5400s in 2"), "{reason}");
    assert!(observe(&mut venue, hourly, 9_000).is_empty());
    assert_eq!(fill(&buy(&mut venue, "1000")).0, d("30"));
}

/// A bar that began by the last trade holds it. One that began after is trading of its own, as is
/// a trade at the instant a bar ended.
#[test]
fn a_bar_counts_beside_trades_only_where_it_holds_none_of_them() {
    let window = MINUTE * 240;
    let config = config().with_market_impact(impact().with_window(window).unwrap());
    // Steps of a minute, counted from the epoch: `time(40)` begins one.
    let has = |feed: &[(MarketObservation, i64)]| {
        let mut venue = venue_of(&config);
        for (observation, seconds) in feed {
            // Told at one instant, each dated by its own.
            let observation = observation.with_as_of(Some(time(*seconds)));
            assert!(observe(&mut venue, observation, 200).is_empty());
        }
        let reason = refusal(&buy(&mut venue, "1"));
        reason.split(" and has ").last().unwrap().to_owned()
    };
    let (trade, bar) = (print("100", "1"), bar("100", "100", "1"));

    assert_eq!(has(&[(trade, 50), (bar, 100)]), "0ns in 0");
    assert_eq!(has(&[(trade, 50), (bar, 110)]), "0ns in 0");
    // From the step's start to the bar's, and the bar.
    assert_eq!(has(&[(trade, 50), (bar, 111)]), "71s in 1");
    assert_eq!(has(&[(trade, 50), (bar, 161)]), "120s in 2");
    // Inside the bar counted, then at its end, in a step that began there.
    assert_eq!(has(&[(bar, 100), (trade, 99), (trade, 160)]), "60s in 1");
    assert_eq!(has(&[(bar, 100), (trade, 100), (trade, 160)]), "120s in 2");
    // A trade in the step the bar ended in covers only the rest of it, which is not a step yet.
    assert_eq!(has(&[(bar, 130), (trade, 140), (trade, 160)]), "60s in 1");
    // Five trades of one step, one of them late.
    let step = [
        (trade, 41),
        (trade, 60),
        (trade, 50),
        (trade, 99),
        (trade, 100),
    ];
    assert_eq!(has(&step), "60s in 1");
}

/// The price at the end of a step is that of its latest trade, whichever was told last.
#[test]
fn a_step_of_trades_moves_from_its_first_to_its_latest() {
    let window = MINUTE * 240;
    let config = config().with_market_impact(impact().with_window(window).unwrap());
    let mut venue = venue_of(&config);
    let late = print("150", "1").with_as_of(Some(time(60)));
    for (trade, seconds) in [(print("100", "1"), 41), (print("200", "1"), 90), (late, 95)] {
        assert!(observe(&mut venue, trade, seconds).is_empty());
    }
    for nth in 0..240 {
        assert!(observe(&mut venue, print("100", "1"), 100 + nth * 60).is_empty());
    }
    // From 100 to 200 in a step of three trades, then back by the next, so moves of 100% and 50%.
    assert_near(fill(&buy(&mut venue, "1")).1, "102.395665");
}

/// Bars shorter than a step are joined into one, which moves from its first bar to its last.
#[test]
fn bars_shorter_than_a_step_are_joined() {
    let window = MINUTE * 480;
    let config = config().with_market_impact(impact().with_window(window).unwrap());
    let mut venue = venue_of(&config);
    feed(&mut venue, 0, &[("100", "100", "1"); 3]);
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 120s in 1"), "{reason}");

    // There and back within a step is no move, and over two it is.
    let there_and_back = [("100", "200", "1"), ("200", "100", "1")];
    let quiet = [("100", "100", "1")];
    let price = |lead: usize| {
        let mut venue = venue_of(&config);
        let mut bars = quiet.repeat(lead);
        bars.extend(there_and_back);
        bars.extend(quiet.repeat(480 - bars.len()));
        feed(&mut venue, 0, &bars);
        fill(&buy(&mut venue, "1")).1
    };
    assert_eq!(price(2), d("100"));
    assert!(price(1) > d("100"));
}

/// The bars of a minute after 300 shares of stock were bought at 100 for 10,000 and a loan, and
/// what the venue then sells of them to end a margin call.
fn sold_on_margin(bars: &[(&str, &str, &str)]) -> (Decimal, Decimal) {
    use super::{
        options::{option_name, spy_name, trades},
        us_equity::{config_with, finra, instruments},
    };
    use crate::stock_margin::MarginEnforcement;

    let enforcement = MarginEnforcement::Liquidate {
        cutoff_before_close: None,
    };
    let config =
        config_with("10000", finra().with_enforcement(enforcement)).with_market_impact(impact());
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    advance(&mut venue, time(0));
    let _ = venue.apply_market(&option_name(), MarketObservation::new(traded("5")), time(0));
    for nth in 1..=3 {
        let quiet = bar("100", "100", "1600");
        assert!(
            venue
                .apply_market(&spy_name(), quiet, time(nth * 60))
                .is_empty()
        );
    }
    let bought = venue.open_order(request(spy_name(), Side::Buy, "300", None));
    assert_eq!(filled_trade(&bought).price, d("100"));

    let mut sold = None;
    for (nth, (open, close, volume)) in (4..).zip(bars) {
        assert_eq!(sold, None);
        let events = venue.apply_market(&spy_name(), bar(open, close, volume), time(nth * 60));
        if let Some(trade) = trades(&events).first() {
            assert_eq!(trade.origin, TradeOrigin::Liquidation);
            assert_eq!(taken(&venue, 0).1, trade.quantity);
            sold = Some((trade.quantity, trade.price));
        }
    }
    sold.unwrap()
}

/// A stock account that falls short is sold out of as a taker of the size it must sell.
#[test]
fn a_margin_call_pays_the_impact() {
    let (quantity, price) = sold_on_margin(&[("100", "80", "1600")]);
    // 2,000 short, and a share frees 20. At a volatility of 20% in 4,800 traded, 104 shares would
    // cost more than the 80 to spare, though not at the price of the 100 that free the 2,000. So
    // 105 are sold, and priced as 105.
    assert_eq!(quantity, d("105"));
    assert_near(price, "79.218891");
}

/// So little trades that selling half of the position would lose more than it frees, and yet a few
/// shares end a shortfall of 87.5. One no quantity ends takes all of it.
#[test]
fn a_margin_call_sells_what_ends_it_however_much_more_would_cost() {
    let swings = [("100", "200", "30"), ("200", "100", "30")];
    let sold = |last| sold_on_margin(&[swings[0], swings[1], last]);
    assert_eq!(sold(("100", "88.5", "30")).0, d("7"));
    assert_eq!(sold(("100", "70", "30")).0, d("300"));
}

#[test]
fn an_option_sold_before_expiry_pays_the_impact() {
    use super::options::{buy as buy_option, driven_venue, option_name, spy_name, trades};
    use crate::expiry::{ExpiryAnchor, ExpirySellOut};
    use rustrade_instrument::instrument::kind::option::{OptionKind, OptionSettlement};

    let window = Duration::from_secs(6);
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        let anchor = ExpiryAnchor::BeforeExpiry(Duration::from_secs(10));
        config.expiry_sell_out = Some(ExpirySellOut::new(anchor));
        config.market_impact = Some(impact().with_window(window).unwrap());
    });
    let second = |open: &str, close: &str| {
        let (open, close) = (d(open), d(close));
        let bar = MarketBar::new(open, close, open, close)
            .with_period(Duration::from_secs(2))
            .with_volume(Some(d("10")));
        MarketObservation::new(MarketSnapshot::from_last_price(Some(close))).with_bar(Some(bar))
    };
    let stock = MarketObservation::new(traded("120"));
    let _ = venue.apply_market(&spy_name(), stock, time(2));
    for (seconds, open, close) in [(4, "18", "18"), (6, "18", "20"), (8, "20", "20")] {
        let _ = venue.apply_market(&option_name(), second(open, close), time(seconds));
    }
    buy_option(&mut venue, "1");

    let events = venue.advance_time(time(90));
    let sold = trades(&events);
    assert_eq!((sold.len(), sold[0].origin), (1, TradeOrigin::Liquidation));
    // A ninth of volatility, by half of two thirds of the root of a thirtieth.
    assert_near(sold[0].price, "19.865668");
    assert_eq!(taken(&venue, 0), (d("1"), d("1")));
}

/// The trading under way at a split is from before it, so it is restated too.
#[test]
fn a_split_restates_the_trades_of_the_step_under_way() {
    let ratio = SplitRatio::new(d("4")).unwrap();
    let split = CorporateActionKind::StockSplit { ratio };
    let policy = SplitRoundingPolicy::Floor;
    let mut venue = full(&config());
    assert!(observe(&mut venue, print("102", "50"), 181).is_empty());
    let outcome = apply_action(
        &mut venue,
        "split",
        &instrument_name(),
        &split,
        policy,
        time(185),
    );
    assert_eq!(outcome.response, CorporateActionResponse::Applied);

    feed(&mut venue, 190, &[("25.5", "25.5", "400")]);
    // 1,200, 1,200 and 200 from before, and the 400.
    assert_eq!(fill(&buy(&mut venue, "10000")).0, d("300"));
}

/// A split of the stock multiplies the contracts of its options, and so their volume.
#[test]
fn a_split_restates_the_windows_of_the_options_it_adjusts() {
    use super::options::{driven_venue, option_name, spy_name};
    use rustrade_instrument::instrument::kind::option::{OptionKind, OptionSettlement};

    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_impact = Some(impact());
    });
    for nth in 1..=2 {
        let _ = venue.apply_market(&option_name(), bar("5", "5", "10"), time(nth * 60));
    }
    let volumes = |venue: &SimulatedVenue| {
        let steps = windows(&venue.snapshot()).1[0][1]["steps"].clone();
        let volume = |step: &serde_json::Value| d(step["volume"].as_str().unwrap());
        steps
            .as_array()
            .unwrap()
            .iter()
            .map(volume)
            .collect::<Vec<_>>()
    };
    let mut act = |id: &str, kind: CorporateActionKind, seconds| {
        let policy = SplitRoundingPolicy::Floor;
        let outcome = apply_action(&mut venue, id, &spy_name(), &kind, policy, time(seconds));
        assert_eq!(outcome.response, CorporateActionResponse::Applied);
        volumes(&venue)
    };
    let ratio = SplitRatio::new(d("2")).unwrap();
    let split = CorporateActionKind::StockSplit { ratio };
    assert_eq!(act("split", split, 130), [d("20"), d("20")]);
    let undo = CorporateActionKind::UndoStockSplit { id: "split".into() };
    assert_eq!(act("undo", undo, 140), [d("10"), d("10")]);
}

/// A venue that must close a position pays for its size, however large, and is not held to the
/// largest share.
#[test]
fn a_liquidation_pays_the_impact_and_is_not_held_to_the_largest_share() {
    let liquidation = SpotMarginLiquidation::new(d("1.1"), Decimal::ZERO).unwrap();
    let margin = SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow)
        .and_then(|margin| margin.with_liquidation(liquidation))
        .unwrap();
    let config = spot_config("0", "10000", FeeModelConfig::default())
        .with_spot_margin(margin)
        .with_market_impact(impact());
    let short = |volume| {
        let mut venue = venue_of(&config);
        feed(&mut venue, 0, &[("100", "100", volume); 3]);
        assert_eq!(fill(&sell(&mut venue, "90")).0, d("90"));
        venue
    };

    // 300 traded in each minute, so 90 is all a taker may sell. To buy it back of the 900 in the
    // window, whose one move is of 100%, would take 19,897 of the 19,000 held. What those buy pays
    // for its own size, and not for that of the 90.
    let mut venue = short("300");
    let events = observe(&mut venue, bar("200", "200", "300"), 240);
    let trades = trades_in(&events);
    assert_eq!(trades[0].origin, TradeOrigin::Liquidation);
    assert_near(trades[0].quantity, "85.941021");
    assert_near(trades[0].price, "220.600973");
    assert_eq!(taken(&venue, 0), (trades[0].quantity.round_dp(12), d("90")));
    // Charged at that price too, so the rest of the 19,000 is left for the next pass.
    let paid = trades[0].quantity * trades[0].price;
    assert_near(balance_now(&venue, quote()).total + paid, "19000");
    // And sold into nothing like its size: 90 against 30, where a taker may have 3.
    let mut venue = short("300");
    feed(&mut venue, 180, &[("100", "100", "10"); 2]);
    let events = observe(&mut venue, bar("200", "200", "10"), 360);
    let trades = trades_in(&events);
    assert!(trades[0].quantity > d("3"), "{trades:?}");
}

/// A venue restored with no window has nothing to measure a liquidation's size by.
#[test]
fn a_liquidation_with_no_full_window_pays_no_impact_and_warns() {
    let liquidation = SpotMarginLiquidation::new(d("1.1"), Decimal::ZERO).unwrap();
    let margin = SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow)
        .and_then(|margin| margin.with_liquidation(liquidation))
        .unwrap();
    let config = spot_config("0", "10000", FeeModelConfig::default()).with_spot_margin(margin);
    let mut before = venue_of(&config);
    assert!(observe(&mut before, MarketObservation::new(traded("100")), 1).is_empty());
    assert_eq!(fill(&sell(&mut before, "90")).0, d("90"));

    let mut venue = SimulatedVenue::from_snapshot(
        &config.with_market_impact(impact()),
        spot_instruments(),
        before.snapshot(),
    )
    .unwrap();
    let (events, logged) =
        logs::capture(|| observe(&mut venue, MarketObservation::new(traded("200")), 2));
    assert_eq!(trades_in(&events)[0].price, d("200"));
    assert!(
        logged
            .iter()
            .any(|line| line.message().contains("with no market impact"))
    );
}

/// `venue`, given `history` of its one instrument, for a session that starts much later.
fn given(
    venue: SimulatedVenue,
    history: impl IntoIterator<Item = (i64, MarketObservation)>,
) -> Result<SimulatedVenue, MarketHistoryError> {
    let name = instrument_name();
    let history = history.into_iter();
    venue.with_market_history(
        Timestamp::MAX,
        history.map(|(seconds, observation)| (&name, time(seconds), observation)),
    )
}

/// `bars`, a minute each, as [`feed`] feeds them.
fn minutes(from: i64, bars: &[(&str, &str, &str)]) -> Vec<(i64, MarketObservation)> {
    let bars = (1..).zip(bars);
    bars.map(|(nth, (open, close, volume))| (from + nth * 60, bar(open, close, volume)))
        .collect()
}

/// Bars, trades, and trades followed by a bar are each counted as the venue counts them from its
/// market, which the history leaves the venue without.
#[test]
fn history_fills_the_window_as_the_market_does_and_sets_no_price() {
    let trades = (0..=240).map(|nth| (nth * 60, print("100", "4")));
    let mut mixed = vec![(0, print("100", "4")), (1, print("101", "5"))];
    mixed.extend(minutes(60, &FULL));
    for history in [minutes(0, &FULL), trades.collect(), mixed] {
        let mut observed = venue_of(&config());
        for (seconds, observation) in &history {
            assert!(observe(&mut observed, *observation, *seconds).is_empty());
        }
        let (at, _) = *history.last().unwrap();

        let mut venue = given(venue_of(&config()), history).unwrap();
        assert_eq!(
            windows(&venue.snapshot()).1,
            windows(&observed.snapshot()).1
        );
        assert_eq!(venue.time_exchange(), time(0));
        let reason = refusal(&buy(&mut venue, "1"));
        assert!(!reason.contains("market_impact"), "{reason}");

        // A quote with no size is a price, and nothing that traded.
        for venue in [&mut venue, &mut observed] {
            let quoted = MarketObservation::new(traded("102"));
            assert!(observe(venue, quoted, at + 1).is_empty());
        }
        assert_eq!(
            fill(&buy(&mut venue, "1000")),
            fill(&buy(&mut observed, "1000"))
        );
    }
}

/// The bar still under way when the history was read is in both, as are the trades within it.
#[test]
fn trading_in_both_the_history_and_the_market_counts_once() {
    let mut venue = given(venue_of(&config()), minutes(0, &FULL)).unwrap();
    for (seconds, observation) in minutes(60, &FULL[1..]) {
        assert!(observe(&mut venue, observation, seconds).is_empty());
    }
    let within = print("102", "50").with_as_of(Some(time(170)));
    assert!(observe(&mut venue, within, 181).is_empty());
    assert_eq!(
        windows(&venue.snapshot()).1,
        windows(&full(&config()).snapshot()).1
    );
}

/// A bar told again says nothing new, and lacks nothing either.
#[test]
fn a_bar_told_again_is_not_reported_as_left_out() {
    let mut venue = given(venue_of(&config()), minutes(0, &FULL[..2])).unwrap();
    assert!(observe(&mut venue, bar("100", "102", "300"), 120).is_empty());
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 120s in 2"), "{reason}");
    assert!(!reason.contains("left out"), "{reason}");
}

#[test]
fn too_short_a_history_leaves_the_rest_to_the_market() {
    let mut venue = given(venue_of(&config()), minutes(0, &FULL[..2])).unwrap();
    assert!(observe(&mut venue, MarketObservation::new(traded("102")), 121).is_empty());
    let reason = refusal(&buy(&mut venue, "1"));
    assert!(reason.contains("has 120s in 2"), "{reason}");
    feed(&mut venue, 120, &FULL[2..]);
    assert_near(fill(&buy(&mut venue, "40")).1, "102.136");
}

/// An order a restored venue already holds for the next bar is priced on all that traded before
/// that bar, while the venue was down too.
#[test]
fn an_order_held_over_a_restore_is_priced_on_the_history_since() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let config = config().with_market_order_timing(timing);
    let mut original = full(&config);
    rested_open(&buy(&mut original, "40"));
    let restored =
        SimulatedVenue::from_snapshot(&config, spot_instruments(), original.snapshot()).unwrap();

    let missed = minutes(180, &[("102", "102", "1000")]);
    let mut restored = given(restored, missed).unwrap();
    let events = observe(&mut restored, bar("102", "90", "10000"), 300);
    let trades = trades_in(&events);
    assert_eq!((trades.len(), trades[0].quantity), (1, d("40")));
    // Of the 300, 300 and 1,000 that traded in the three minutes before the bar.
    assert_near(trades[0].price, "102.107517");
}

/// A daily bar of history covers its session, and a bar from outside one is left out, as from the
/// market.
#[test]
fn history_is_counted_by_the_session_it_traded_in() {
    let calendar = SessionCalendarConfig::Daily(
        DailySession::new(
            jiff::civil::time(9, 30, 0, 0),
            jiff::civil::time(16, 0, 0, 0),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    );
    let sessions = SessionConfig::new(calendar).with_when_closed(ClosedSessionPolicy::Hold);
    let venue =
        SimulatedVenue::new_market_driven(&config().with_sessions(sessions), spot_instruments());
    let name = instrument_name();
    let daily = bar("100", "100", "1000").bar.unwrap();
    let daily = daily.with_period(Duration::from_secs(86_400));
    let daily = MarketObservation::new(traded("100")).with_bar(Some(daily));
    let close = "2023-11-13T21:00:00Z".parse::<Timestamp>().unwrap();
    let history = [
        (&name, close, daily),
        (&name, close + MINUTE * 120, bar("100", "100", "10")),
    ];
    let venue = venue.with_market_history(Timestamp::MAX, history).unwrap();
    let steps = windows(&venue.snapshot()).1[0][1]["steps"].clone();
    let steps = steps.as_array().unwrap().iter();
    let covered: Vec<_> = steps.map(|step| step["covered"]["secs"].clone()).collect();
    assert_eq!(covered, [6 * 3600 + 1800]);
}

/// What traded while a venue was down follows what its window held, and the account's own takes
/// stay counted.
#[test]
fn history_given_to_a_restored_venue_adds_what_it_missed() {
    let mut original = full(&config());
    assert_eq!(fill(&buy(&mut original, "30")).0, d("30"));
    let snapshot = original.snapshot();
    let restored = SimulatedVenue::from_snapshot(&config(), spot_instruments(), snapshot).unwrap();

    let missed = [("102", "104", "500")];
    let history = minutes(0, &FULL).into_iter().chain(minutes(180, &missed));
    let restored = given(restored, history).unwrap();
    feed(&mut original, 180, &missed);
    assert_eq!(
        windows(&restored.snapshot()).1,
        windows(&original.snapshot()).1
    );
    assert_eq!(taken(&restored, 0).0, d("30"));
}

#[test]
fn history_a_venue_cannot_use_is_refused() {
    let mut without = config();
    without.market_impact = None;
    assert_eq!(
        given(venue_of(&without), []).unwrap_err(),
        MarketHistoryError::NoMarketImpact
    );
    assert_eq!(
        given(SimulatedVenue::new(&config(), spot_instruments()), []).unwrap_err(),
        MarketHistoryError::NoMarketFeed
    );

    let other = InstrumentNameExchange::new("other");
    let history = [(&other, time(60), bar("1", "1", "1"))];
    assert_eq!(
        venue_of(&config())
            .with_market_history(Timestamp::MAX, history)
            .unwrap_err(),
        MarketHistoryError::UnknownInstrument(other)
    );

    let bar = || bar("100", "100", "1");
    assert_eq!(
        given(
            venue_of(&config()),
            [(60, bar()), (120, bar()), (119, bar())]
        )
        .unwrap_err(),
        MarketHistoryError::NotAscending {
            instrument: instrument_name(),
            time: time(119),
            previous: time(120),
        }
    );
    assert!(given(venue_of(&config()), [(60, bar()), (60, bar())]).is_ok());
}

/// A bar may end at the session's start, and a trade may not happen at it: a bar that begins there
/// holds it.
#[test]
fn history_must_end_before_the_session_starts() {
    let checked = |history: &[(i64, MarketObservation)]| {
        let name = instrument_name();
        let history = history.iter();
        let history = history.map(|(seconds, observation)| (&name, time(*seconds), *observation));
        let venue = venue_of(&config());
        venue.with_market_history(time(120), history).map(drop)
    };
    let into = |seconds| {
        Err(MarketHistoryError::IntoSession {
            instrument: instrument_name(),
            time: time(seconds),
            start: time(120),
        })
    };
    let bar = || bar("100", "100", "1");
    let trade = || print("100", "1");
    assert_eq!(checked(&[]), Ok(()));
    assert_eq!(checked(&[(119, trade()), (120, bar())]), Ok(()));
    assert_eq!(checked(&[(60, bar()), (121, bar())]), into(121));
    assert_eq!(checked(&[(120, bar()), (120, trade())]), into(120));
    // What a feed says beside a bar is part of it.
    let both = bar().with_trade(trade().trade);
    assert_eq!(checked(&[(120, both)]), Ok(()));
    // A quote is no history, so it says nothing of when that ends.
    assert_eq!(
        checked(&[(130, MarketObservation::new(traded("1")))]),
        Ok(())
    );
}

/// A trade the step under way holds already is counted once: from the market after the history,
/// from the history after a restore, and from the history given twice. Several at one instant are
/// each their own.
#[test]
fn a_trade_in_both_the_history_and_the_market_counts_once() {
    // Of four hours, so that the steps are a minute long and one holds every trade here.
    let long = MarketImpactConfig::new(d("0.1"))
        .and_then(|config| config.with_window(MINUTE * 240))
        .unwrap();
    let config = config().with_market_impact(long);
    let trades = [(41, "4"), (42, "5"), (42, "6")].map(|(at, size)| (at, print("100", size)));
    let counted = |venue: &SimulatedVenue| {
        let volume = &windows(&venue.snapshot()).1[0][1]["trades"]["volume"];
        d(volume.as_str().unwrap())
    };
    let observed = |mut venue: SimulatedVenue| {
        for (seconds, observation) in trades {
            assert!(observe(&mut venue, observation, seconds).is_empty());
        }
        venue
    };

    let once = || given(venue_of(&config), trades).unwrap();
    assert_eq!(counted(&once()), d("15"));
    let twice = given(once(), trades).unwrap();
    assert_eq!(counted(&twice), d("15"));
    let shorter = given(given(venue_of(&config), trades).unwrap(), [trades[0]]).unwrap();
    assert_eq!(counted(&observed(shorter)), d("15"));
    let mut handed_over = observed(once());
    assert_eq!(counted(&handed_over), d("15"));
    assert!(observe(&mut handed_over, print("100", "7"), 43).is_empty());
    assert_eq!(counted(&handed_over), d("22"));

    let snapshot = observed(venue_of(&config)).snapshot();
    let restored = SimulatedVenue::from_snapshot(&config, spot_instruments(), snapshot).unwrap();
    let missed = trades.into_iter().chain([(43, print("100", "7"))]);
    let restored = given(restored, missed).unwrap();
    assert_eq!(counted(&restored), d("22"));
}

/// Each instrument's history is its own: in order of its own time, and holding its own trades.
#[test]
fn each_instruments_history_is_its_own() {
    let (name, other) = (instrument_name(), InstrumentNameExchange::new("other"));
    let mut instruments = spot_instruments();
    instruments.insert(other.clone(), instruments[&name].clone());
    let venue = SimulatedVenue::new_market_driven(&config(), instruments);
    let history = [
        (&name, time(100), print("100", "4")),
        (&other, time(60), print("100", "5")),
    ];
    let venue = venue.with_market_history(Timestamp::MAX, history);
    let mut venue = venue.unwrap();
    // After its own history, and before the end of the first's.
    let events = venue.apply_market(&other, print("100", "7"), time(61));
    assert!(events.is_empty());
    assert!(observe(&mut venue, print("100", "4"), 100).is_empty());

    let (_, windows) = windows(&venue.snapshot());
    let traded = |instrument: &InstrumentNameExchange| {
        let mut windows = windows.iter();
        let window = windows.find(|window| window[0] == instrument.name().as_str());
        let window = &window.unwrap()[1];
        let steps = window["steps"].as_array().unwrap().iter();
        let building = window.get("building");
        let trades = window.get("trades");
        let parts = steps.chain(building).chain(trades);
        parts
            .map(|part| d(part["volume"].as_str().unwrap()))
            .sum::<Decimal>()
    };
    assert_eq!((traded(&name), traded(&other)), (d("4"), d("12")));
}

/// A daily bar that an early close cut short covers the session it ended in, and not the night
/// before: as the second of the market's bars, of a history's, and as the market's first after a
/// history.
#[test]
fn a_daily_bar_cut_short_covers_its_session_after_a_history() {
    let calendar = DailySession::new(
        jiff::civil::time(9, 30, 0, 0),
        jiff::civil::time(16, 0, 0, 0),
        rustrade_instrument::zone::new_york().clone(),
    )
    .unwrap();
    let sessions = SessionConfig::new(SessionCalendarConfig::Daily(calendar))
        .with_when_closed(ClosedSessionPolicy::Hold);
    let config = config().with_sessions(sessions);
    let daily = bar("100", "100", "1000");
    let day = daily.bar.unwrap().with_period(Duration::from_secs(86_400));
    let daily = daily.with_bar(Some(day));
    // Monday's close, and 13:00 on Tuesday.
    let days = ["2023-11-13T21:00:00Z", "2023-11-14T18:00:00Z"]
        .map(|ended| ended.parse::<Timestamp>().unwrap());
    let name = instrument_name();
    for in_history in 0..=2 {
        let (history, market) = days.split_at(in_history);
        let history = history.iter().map(|ended| (&name, *ended, daily));
        let venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        let mut venue = venue.with_market_history(days[1], history).unwrap();
        for ended in market {
            assert!(venue.apply_market(&name, daily, *ended).is_empty());
        }
        let steps = windows(&venue.snapshot()).1[0][1]["steps"].clone();
        let steps = steps.as_array().unwrap().iter();
        let covered: Vec<_> = steps.map(|step| step["covered"]["secs"].clone()).collect();
        assert_eq!(covered, [23_400, 12_600], "{in_history} in the history");
    }
}

/// On a feed of bars and trades, an order held for the next bar is priced on what was counted at
/// the last one. A history with nothing new for the window leaves that as it was.
#[test]
fn a_history_that_adds_nothing_leaves_what_a_held_order_is_priced_on() {
    let timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    let config = config().with_market_order_timing(timing);
    let mut original = full(&config);
    // Each closes the step of the one before it, so the window moves on from the last bar.
    for seconds in [181, 182, 183] {
        assert!(observe(&mut original, print("102", "50"), seconds).is_empty());
    }
    let restored = || {
        let snapshot = original.snapshot();
        SimulatedVenue::from_snapshot(&config, spot_instruments(), snapshot).unwrap()
    };
    let at_bar = |venue: &SimulatedVenue| windows(&venue.snapshot()).1[0][1]["at_bar"].clone();
    let before = at_bar(&restored());

    let known = minutes(0, &FULL);
    let known = known.into_iter().chain([(183, print("102", "50"))]);
    let venue = given(restored(), known).unwrap();
    assert_eq!(at_bar(&venue), before);
    let venue = given(restored(), [(184, print("102", "50"))]).unwrap();
    assert_ne!(at_bar(&venue), before);
}
