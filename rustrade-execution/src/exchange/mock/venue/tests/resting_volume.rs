//! How much of a resting limit order fills under [`RestingLiquidity`]: the whole remainder by
//! default, and under a cap what traded in the print or the bar that reached it, shared by the
//! account's orders and spent once per observation, the rest left resting in its place.

use super::*;
use crate::{
    fee::{CompositeFeeModel, FeeBasis, FeeComponent},
    fill::{BarShare, BarShareError, QueueModel, RestingFill, RestingLiquidity},
    market::MarketTrade,
    market::VenuePriceBand,
    order::state::Filled,
    order::{amend::AmendPatch, request::RequestCancel},
    rules::{OrderRules, ValueRule},
};
use std::time::Duration;

const MINUTE: Duration = Duration::from_secs(60);

fn capped(share: &str) -> RestingLiquidity {
    RestingLiquidity::Capped {
        bar_share: BarShare::new(d(share)).expect("a share in range"),
    }
}

/// A venue holding 10 BTC and 10,000 USDT under `liquidity` and `rule`, whose BTCUSDT last traded
/// at 100 at `time(0)`.
fn venue_with(
    config: MockExecutionConfig,
    rule: RestingFill,
    liquidity: RestingLiquidity,
) -> SimulatedVenue {
    let config = config
        .with_resting_fill(rule)
        .with_resting_liquidity(liquidity);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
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

fn venue_under(rule: RestingFill, liquidity: RestingLiquidity) -> SimulatedVenue {
    venue_with(
        spot_config("10", "10000", FeeModelConfig::default()),
        rule,
        liquidity,
    )
}

/// A capped venue under the default trade-through rule.
fn capped_venue() -> SimulatedVenue {
    venue_under(RestingFill::TradeThrough, capped("0.1"))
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

/// A print of `size` at `price`, as a trades-only feed supplies it.
fn print(price: &str, size: &str) -> MarketObservation {
    MarketObservation::new(traded(price))
        .with_trade(Some(MarketTrade::new(d(price)).with_size(Some(d(size)))))
}

/// A print of `price` that says no size.
fn unsized_print(price: &str) -> MarketObservation {
    MarketObservation::new(traded(price)).with_trade(Some(MarketTrade::new(d(price))))
}

/// A bar of a minute ending at the observation, trading `volume`, with its close as the last
/// trade.
fn bar(open: &str, high: &str, low: &str, close: &str, volume: Option<&str>) -> MarketObservation {
    MarketObservation::new(traded(close)).with_bar(Some(
        MarketBar::new(d(open), d(high), d(low), d(close))
            .with_period(MINUTE)
            .with_volume(volume.map(d)),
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

fn balance_restatements(events: &[UnindexedAccountEvent], asset: &AssetNameExchange) -> usize {
    events
        .iter()
        .filter(|event| match &event.kind {
            AccountEventKind::BalanceSnapshot(balance) => balance.0.asset == *asset,
            _ => false,
        })
        .count()
}

fn free(venue: &SimulatedVenue, asset: AssetNameExchange) -> Decimal {
    venue.balances(&[asset])[0].balance.free
}

fn total(venue: &SimulatedVenue, asset: AssetNameExchange) -> Decimal {
    venue.balances(&[asset])[0].balance.total
}

// --- The setting -------------------------------------------------------------------------------

#[test]
fn unlimited_is_the_default_and_fills_the_whole_remainder_on_a_small_print() {
    assert_eq!(RestingLiquidity::default(), RestingLiquidity::Unlimited);
    assert_eq!(
        spot_config("10", "10000", FeeModelConfig::default()).resting_liquidity,
        RestingLiquidity::Unlimited
    );

    let mut venue = venue_under(RestingFill::TradeThrough, RestingLiquidity::Unlimited);
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let events = observe(&mut venue, print("94", "0.001"), time(1));

    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
    assert_eq!(filled_state(&events).filled_quantity, d("5"));
}

#[test]
fn a_bar_share_is_above_zero_and_at_most_one() {
    for share in ["0", "-0.1", "1.0000001", "2"] {
        assert_eq!(
            BarShare::new(d(share)),
            Err(BarShareError::OutOfRange(d(share))),
            "{share}"
        );
    }
    for share in ["0.0001", "0.5", "1"] {
        assert_eq!(BarShare::new(d(share)).unwrap().get(), d(share), "{share}");
    }
}

#[test]
fn a_bar_share_is_validated_when_deserialised_and_serialises_as_a_string() {
    let read = |json: &str| serde_json::from_str::<BarShare>(json);

    assert!(read("\"0\"").is_err());
    assert!(read("\"1.5\"").is_err());
    assert!(read("\"-1\"").is_err());
    let share = read("\"0.25\"").unwrap();
    assert_eq!(share.get(), d("0.25"));
    assert_eq!(serde_json::to_string(&share).unwrap(), "\"0.25\"");
}

#[test]
fn the_setting_defaults_when_a_stored_config_lacks_it_and_round_trips() {
    let config = spot_config("10", "10000", FeeModelConfig::default());
    let mut json = serde_json::to_value(&config).unwrap();
    json.as_object_mut().unwrap().remove("resting_liquidity");
    let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
    assert_eq!(read.resting_liquidity, RestingLiquidity::Unlimited);

    let config = config.with_resting_liquidity(capped("0.1"));
    let json = serde_json::to_value(&config).unwrap();
    assert_eq!(
        json["resting_liquidity"],
        serde_json::json!({"Capped": {"bar_share": "0.1"}})
    );
    let read: MockExecutionConfig = serde_json::from_value(json).unwrap();
    assert_eq!(read.resting_liquidity, capped("0.1"));

    let mut refused = serde_json::to_value(&config).unwrap();
    refused["resting_liquidity"] = serde_json::json!({"Capped": {"bar_share": "0"}});
    assert!(serde_json::from_value::<MockExecutionConfig>(refused).is_err());
}

// --- Trade prints ------------------------------------------------------------------------------

#[test]
fn a_print_smaller_than_the_remainder_fills_that_much_and_the_order_keeps_resting() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    // Held for the whole order: 5 * 95.
    assert_eq!(free(&venue, quote()), d("9525"));

    let events = observe(&mut venue, print("94", "2"), time(1));

    assert_eq!(fills(&events), [fill("buy", "2", "95")]);
    assert_eq!(trades_in(&events)[0].order_filled_quantity, Some(d("2")));
    assert_eq!(open_filled(&events), d("2"));
    // One restatement of each asset the fill moved, then the trade, then the order.
    assert_eq!(balance_restatements(&events, &quote()), 1);
    assert_eq!(balance_restatements(&events, &base()), 1);
    assert_eq!(events.len(), 4, "{events:?}");
    assert!(matches!(events[2].kind, AccountEventKind::Trade(_)));
    // What it holds is the remainder alone, so what is free does not move.
    assert_eq!(free(&venue, quote()), d("9525"));
    assert_eq!(total(&venue, quote()), d("9810"));
    assert_eq!(total(&venue, base()), d("12"));
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);
}

#[test]
fn a_later_print_fills_the_rest_and_a_fill_of_exactly_the_remainder_ends_the_order() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    observe(&mut venue, print("94", "2"), time(1));

    // More than is left: only what is left fills.
    let events = observe(&mut venue, print("94", "30"), time(2));

    assert_eq!(fills(&events), [fill("buy", "3", "95")]);
    assert_eq!(trades_in(&events)[0].order_filled_quantity, Some(d("5")));
    let filled = filled_state(&events);
    assert_eq!(filled.filled_quantity, d("5"));
    assert_eq!(
        filled.avg_price, None,
        "two fills, and an `Open` carries no price to average them with"
    );
    assert!(resting_on(&venue, Side::Buy).is_empty());
    assert_eq!(free(&venue, quote()), d("9525"));
    assert_eq!(total(&venue, quote()), d("9525"));
    assert_eq!(total(&venue, base()), d("15"));
}

#[test]
fn a_print_of_exactly_the_remainder_fills_the_order_whole() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "2", "95");

    let events = observe(&mut venue, print("94", "2"), time(1));

    assert_eq!(fills(&events), [fill("buy", "2", "95")]);
    assert_eq!(filled_state(&events).avg_price, Some(d("95")));
    assert!(resting_on(&venue, Side::Buy).is_empty());
}

#[test]
fn a_part_filled_order_keeps_its_place_in_its_queue() {
    let mut venue = capped_venue();
    rest(&mut venue, "first", Side::Buy, "5", "95");
    advance(&mut venue, time(1));
    rest(&mut venue, "second", Side::Buy, "5", "95");

    let events = observe(&mut venue, print("94", "2"), time(2));
    assert_eq!(fills(&events), [fill("first", "2", "95")]);

    // Stamped later than `second` joined, `first` is still ahead of it.
    let events = observe(&mut venue, print("94", "1"), time(3));
    assert_eq!(fills(&events), [fill("first", "1", "95")]);

    let events = observe(&mut venue, print("94", "4"), time(4));
    assert_eq!(
        fills(&events),
        [fill("first", "2", "95"), fill("second", "2", "95")]
    );
}

#[test]
fn two_orders_share_one_prints_size_in_priority_order() {
    let mut venue = capped_venue();
    rest(&mut venue, "worse", Side::Buy, "3", "95");
    rest(&mut venue, "better", Side::Buy, "3", "96");

    let events = observe(&mut venue, print("94", "4"), time(1));

    assert_eq!(
        fills(&events),
        [fill("better", "3", "96"), fill("worse", "1", "95")],
        "the better price takes its three, and what is left of the four goes to the other"
    );
    assert_eq!(open_filled(&events), d("1"));
}

#[test]
fn what_one_print_gave_is_not_given_again_by_the_next_observation() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    observe(&mut venue, print("94", "2"), time(1));

    // The venue still holds 94 as the last price. A quote-less status says nothing traded.
    let events = observe(&mut venue, MarketObservation::new(traded("94")), time(2));

    assert!(events.is_empty(), "{events:?}");
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);
}

#[test]
fn a_last_price_alone_fills_nothing_under_the_cap_and_everything_without_it() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    assert!(observe(&mut venue, MarketObservation::new(traded("94")), time(1)).is_empty());
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);

    let mut venue = venue_under(RestingFill::TradeThrough, RestingLiquidity::Unlimited);
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    let events = observe(&mut venue, MarketObservation::new(traded("94")), time(1));
    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
}

/// An order reached by the last price alone is passed by, not stopped at: a worse one behind it,
/// which the bar counts for, still fills.
#[test]
fn an_order_only_the_last_price_reaches_does_not_hide_a_worse_one_the_bar_counts_for() {
    let mut venue = capped_venue();
    rest(&mut venue, "worse", Side::Buy, "5", "95");
    advance(&mut venue, time(30));
    rest(&mut venue, "better", Side::Buy, "5", "96");

    // The minute began with `worse` on the book and before `better` joined, and closed above both
    // limits, with a last price the observation carries below both.
    let observation = MarketObservation::new(traded("94")).with_bar(Some(
        MarketBar::new(d("98"), d("99"), d("94"), d("98"))
            .with_period(MINUTE)
            .with_volume(Some(d("100"))),
    ));
    let events = observe(&mut venue, observation, time(60));

    assert_eq!(fills(&events), [fill("worse", "5", "95")]);
    assert_eq!(
        resting_on(&venue, Side::Buy).len(),
        1,
        "`better` still rests"
    );
}

#[test]
fn a_print_at_the_limit_fills_under_touch_and_not_under_trade_through() {
    let mut venue = venue_under(RestingFill::TradeThrough, capped("0.1"));
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    assert!(observe(&mut venue, print("95", "2"), time(1)).is_empty());
    assert_eq!(
        fills(&observe(&mut venue, print("94.99", "2"), time(2))),
        [fill("buy", "2", "95")]
    );

    let mut venue = venue_under(RestingFill::Touch, capped("0.1"));
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    assert_eq!(
        fills(&observe(&mut venue, print("95", "2"), time(1))),
        [fill("buy", "2", "95")]
    );
}

#[test]
fn a_print_that_reaches_a_sell_gives_it_the_size_too() {
    let mut venue = capped_venue();
    rest(&mut venue, "sell", Side::Sell, "5", "105");

    let events = observe(&mut venue, print("106", "1.5"), time(1));

    assert_eq!(fills(&events), [fill("sell", "1.5", "105")]);
    assert_eq!(open_filled(&events), d("1.5"));
    assert_eq!(total(&venue, base()), d("8.5"));
}

#[test]
fn a_part_fill_reprices_what_the_remainder_holds_under_a_fee_charged_on_the_fill() {
    let mut venue = venue_with(
        spot_config("10", "10000", maker_taker_fee()),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    // 5 * 95 and its 2bp maker fee.
    assert_eq!(free(&venue, quote()), d("9524.905"));

    let events = observe(&mut venue, print("94", "2"), time(1));

    assert_eq!(trades_in(&events)[0].fees.fees, d("0.038"));
    assert_eq!(free(&venue, quote()), d("9524.905"));

    let events = observe(&mut venue, print("94", "3"), time(2));
    assert_eq!(trades_in(&events)[0].fees.fees, d("0.057"));
    assert_eq!(total(&venue, quote()), d("9524.905"));
    assert_eq!(free(&venue, quote()), d("9524.905"));
}

/// A fee capped per order is charged on the parts until the cap is reached, and the remainder
/// holds only what is left of the cap: free cash stays at what the order held when it rested, part
/// after part.
#[test]
fn a_remainder_holds_only_what_is_left_of_a_fee_capped_per_order() {
    let capped_fee = FeeModelConfig::Composite(
        CompositeFeeModel::new(vec![
            FeeComponent::new(FeeBasis::PerContract(d("1"))).with_max_per_order(d("4")),
        ])
        .unwrap(),
    );
    let mut venue = venue_with(
        spot_config("10", "10000", capped_fee),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    // 5 * 95, and the fee of 5 capped at 4.
    assert_eq!(free(&venue, quote()), d("9521"));

    let events = observe(&mut venue, print("94", "2"), time(1));
    assert_eq!(trades_in(&events)[0].fees.fees, d("2"));
    // 2 * 95 and 2 paid; the 3 left hold 3 * 95 and the 2 left of the cap.
    assert_eq!(total(&venue, quote()), d("9808"));
    assert_eq!(free(&venue, quote()), d("9521"));

    let events = observe(&mut venue, print("94", "1"), time(2));
    assert_eq!(trades_in(&events)[0].fees.fees, d("1"));
    // The 2 left hold 2 * 95 and the 1 left of the cap.
    assert_eq!(total(&venue, quote()), d("9712"));
    assert_eq!(free(&venue, quote()), d("9521"));
}

/// A part the account can no longer afford, its fee having risen since the order rested, cancels
/// the order, as a whole fill that cannot be afforded does, and fills nothing.
#[test]
fn a_part_the_account_cannot_afford_after_a_fee_rise_cancels_the_order() {
    let mut venue = venue_with(
        spot_config("0", "2.5", fee_change_at_2("1", "2")),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    // 1 and the fee of 1 in effect now.
    rest(&mut venue, "buy", Side::Buy, "1", "1");

    // Half of it would cost 0.5 and a fee of 1, and the half left would hold 0.5 and 1: 3 in all.
    let events = observe(&mut venue, print("0.9", "0.5"), time(3));

    assert!(fills(&events).is_empty(), "{events:?}");
    match last_order(&events) {
        OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
            assert_eq!(cancelled.reason, Some(EndReason::InsufficientFunds));
        }
        other => panic!("expected the order cancelled, got: {other:?}"),
    }
    assert_eq!(free(&venue, quote()), d("2.5"));
    assert!(resting_on(&venue, Side::Buy).is_empty());
}

/// An order cancelled because it can no longer pay for its part spends nothing of the print, so
/// the order behind it still gets the size.
#[test]
fn a_part_cancelled_for_want_of_funds_leaves_the_print_to_the_next_order() {
    let mut venue = venue_with(
        spot_config("0", "3.5", fee_change_at_2("0", "1")),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    // Both rest at no fee: 2 and 1 held, 0.5 free.
    rest(&mut venue, "first", Side::Buy, "2", "1");
    rest(&mut venue, "second", Side::Buy, "1", "1");

    // First's part of 1 would cost 1 and a fee of 1, and the 1 left would hold 1 and 1: 4, more
    // than its 2 and the 0.5 free. Cancelled, it leaves the print's 1 to the second, which costs 2.
    let events = observe(&mut venue, print("0.9", "1"), time(3));

    assert_eq!(fills(&events), [fill("second", "1", "1")]);
    assert!(resting_on(&venue, Side::Buy).is_empty());
}

/// A print is the evidence only if it reaches the order itself: a print above a resting buy says
/// nothing traded at its limit, whatever last price the observation carries.
#[test]
fn a_print_that_does_not_reach_the_order_fills_nothing_under_the_cap() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let observation = MarketObservation::new(traded("94"))
        .with_trade(Some(MarketTrade::new(d("96")).with_size(Some(d("10")))));
    let events = observe(&mut venue, observation, time(1));

    assert!(events.is_empty(), "{events:?}");
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);
}

// --- Bars --------------------------------------------------------------------------------------

#[test]
fn a_bar_gives_a_share_of_its_volume_and_the_rest_is_tested_on_later_bars() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "25", "95");

    let events = observe(
        &mut venue,
        bar("100", "101", "94", "100", Some("100")),
        time(60),
    );
    assert_eq!(fills(&events), [fill("buy", "10", "95")], "a tenth of 100");
    assert_eq!(open_filled(&events), d("10"));

    let events = observe(
        &mut venue,
        bar("100", "101", "94", "100", Some("100")),
        time(120),
    );
    assert_eq!(fills(&events), [fill("buy", "10", "95")]);
    assert_eq!(open_filled(&events), d("20"));

    let events = observe(
        &mut venue,
        bar("100", "101", "94", "100", Some("100")),
        time(180),
    );
    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
    assert_eq!(filled_state(&events).filled_quantity, d("25"));
}

#[test]
fn one_pool_covers_both_sides_of_a_bar_spent_by_the_earlier_arrival() {
    // The buy joined first, so it takes its eight, and the sell what is left of the ten.
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "8", "95");
    rest(&mut venue, "sell", Side::Sell, "8", "105");
    let events = observe(
        &mut venue,
        bar("100", "106", "94", "100", Some("100")),
        time(60),
    );
    assert_eq!(
        fills(&events),
        [fill("buy", "8", "95"), fill("sell", "2", "105")]
    );

    // The sell joined first, and is first in the events, though a side's own order is the book's.
    let mut venue = capped_venue();
    rest(&mut venue, "sell", Side::Sell, "8", "105");
    advance(&mut venue, time(1));
    rest(&mut venue, "buy", Side::Buy, "8", "95");
    let events = observe(
        &mut venue,
        bar("100", "106", "94", "100", Some("100")),
        time(61),
    );
    assert_eq!(
        fills(&events),
        [fill("sell", "8", "105"), fill("buy", "2", "95")]
    );
}

#[test]
fn within_a_side_a_bars_share_goes_to_the_better_price_first() {
    let mut venue = capped_venue();
    rest(&mut venue, "worse", Side::Buy, "8", "95");
    rest(&mut venue, "better", Side::Buy, "8", "96");

    let events = observe(
        &mut venue,
        bar("100", "101", "94", "100", Some("100")),
        time(60),
    );

    assert_eq!(
        fills(&events),
        [fill("better", "8", "96"), fill("worse", "2", "95")]
    );
}

#[test]
fn a_bar_with_nothing_traded_fills_nothing() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let events = observe(
        &mut venue,
        bar("100", "101", "94", "100", Some("0")),
        time(60),
    );

    assert!(events.is_empty(), "{events:?}");
}

#[test]
fn an_order_the_bar_does_not_count_for_is_given_the_bars_share_on_its_close() {
    let mut venue = capped_venue();
    advance(&mut venue, time(30));
    rest(&mut venue, "buy", Side::Buy, "25", "95");

    // The low may have traded before the order joined, but the close, below the limit, did not.
    let events = observe(
        &mut venue,
        bar("100", "101", "93", "94", Some("100")),
        time(60),
    );

    assert_eq!(fills(&events), [fill("buy", "10", "95")]);
}

/// An order the bar does not count for is reached by the bar's close or not at all: a last price
/// the bar's close did not reach is not evidence that anything traded at its limit.
#[test]
fn an_order_the_bar_does_not_count_for_fills_nothing_on_a_last_price_its_close_did_not_reach() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    // The minute began before the order joined, its close is above the limit, and the last price
    // the observation carries is below it.
    let observation = MarketObservation::new(traded("94")).with_bar(Some(
        MarketBar::new(d("96"), d("97"), d("93"), d("96"))
            .with_period(MINUTE)
            .with_volume(Some(d("100"))),
    ));
    let events = observe(&mut venue, observation, time(30));

    assert!(events.is_empty(), "{events:?}");
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);
}

// --- Book --------------------------------------------------------------------------------------

#[test]
fn a_book_is_never_capped() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let events = observe(
        &mut venue,
        MarketObservation::new(book("94", "95")),
        time(1),
    );

    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
}

// --- No size -----------------------------------------------------------------------------------

#[test]
fn a_print_with_no_size_fills_uncapped_and_warns() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let (events, logged) = warnings(|| observe(&mut venue, unsized_print("94"), time(1)));

    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].contains("trade print"), "{logged:?}");
    assert!(logged[0].contains("no size"), "{logged:?}");
}

#[test]
fn a_bar_with_no_volume_fills_uncapped_and_warns() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let (events, logged) =
        warnings(|| observe(&mut venue, bar("100", "101", "94", "100", None), time(60)));

    assert_eq!(fills(&events), [fill("buy", "5", "95")]);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].contains("bar"), "{logged:?}");
}

#[test]
fn the_warning_for_unsized_fills_is_rate_limited() {
    let mut venue = capped_venue();
    let mut logged = Vec::new();
    for round in 1..=4_i64 {
        // Each limit is below the last price the one before left, so it rests.
        let limit = 95 - 2 * round;
        let cid = format!("buy-{round}");
        rest(&mut venue, &cid, Side::Buy, "1", &limit.to_string());
        let (events, warned) = warnings(|| {
            observe(
                &mut venue,
                unsized_print(&(limit - 1).to_string()),
                time(round),
            )
        });
        assert_eq!(fills(&events).len(), 1);
        logged.push(warned.len());
    }
    // The 1st, 2nd and 4th fill warn: the count's powers of two.
    assert_eq!(logged, [1, 1, 0, 1]);
}

#[test]
fn a_sized_print_warns_of_nothing() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let (_, logged) = warnings(|| observe(&mut venue, print("94", "2"), time(1)));

    assert!(logged.is_empty(), "{logged:?}");
}

// --- The quantity step -------------------------------------------------------------------------

fn lots_of_one() -> MockExecutionConfig {
    spot_config("10", "10000", FeeModelConfig::default()).with_order_rules(
        instrument_name(),
        OrderRules::new(
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("1")),
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("0")),
        ),
    )
}

#[test]
fn a_part_fill_is_rounded_down_to_the_quantity_step_and_less_than_a_step_fills_nothing() {
    let mut venue = venue_with(lots_of_one(), RestingFill::TradeThrough, capped("0.1"));
    rest(&mut venue, "buy", Side::Buy, "5", "95");

    let events = observe(&mut venue, print("94", "2.7"), time(1));
    assert_eq!(fills(&events), [fill("buy", "2", "95")]);
    assert_eq!(open_filled(&events), d("2"));
    let held = free(&venue, quote());

    let events = observe(&mut venue, print("94", "0.4"), time(2));
    assert!(events.is_empty(), "no event for a zero grant: {events:?}");
    assert_eq!(free(&venue, quote()), held);
    assert_eq!(resting_on(&venue, Side::Buy).len(), 1);

    // What is left is a whole number of lots, and a print of it fills the order whole.
    let events = observe(&mut venue, print("94", "3"), time(3));
    assert_eq!(fills(&events), [fill("buy", "3", "95")]);
    assert_eq!(filled_state(&events).filled_quantity, d("5"));
}

/// A print of at least what is left fills it whole, though what is left is off the quantity step:
/// only a part is rounded down to the grid.
#[test]
fn a_print_of_at_least_the_remainder_fills_it_whole_off_the_quantity_step() {
    // 0.01, below a step of 1, seeded from a live account.
    let config = spot_config_holding(
        "10",
        "10000",
        seeded_gtd("seeded", "95", time(0), time(1000)),
    )
    .with_order_rules(
        instrument_name(),
        OrderRules::new(
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("1")),
            ValueRule::new(d("0"), d("0"), d("0")),
            ValueRule::new(d("0"), d("0"), d("0")),
        ),
    )
    .with_resting_fill(RestingFill::TradeThrough)
    .with_resting_liquidity(capped("0.1"));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(0));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(traded("100")),
        time(0),
    );

    let events = observe(&mut venue, print("94", "0.015"), time(1));

    assert_eq!(fills(&events), [fill("seeded", "0.01", "95")]);
    assert_eq!(filled_state(&events).filled_quantity, d("0.01"));
}

// --- How an order ends -------------------------------------------------------------------------

#[test]
fn a_cancel_of_a_part_filled_order_carries_its_filled_quantity_and_releases_the_remainders_hold() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "5", "95");
    observe(&mut venue, print("94", "2"), time(1));

    let outcome = venue.cancel_order(OrderEvent {
        key: OrderKey {
            exchange: EXCHANGE,
            instrument: instrument_name(),
            strategy: StrategyId::new("test"),
            cid: ClientOrderId::new("buy"),
        },
        state: RequestCancel { id: None },
    });

    let cancelled = outcome.response.state.expect("the cancel is accepted");
    assert_eq!(cancelled.filled_quantity, Some(d("2")));
    assert_eq!(
        free(&venue, quote()),
        d("9810"),
        "the whole of what is left"
    );
    assert_eq!(total(&venue, quote()), d("9810"));
}

#[test]
fn an_expiry_of_a_part_filled_order_carries_its_filled_quantity() {
    let mut venue = capped_venue();
    advance(&mut venue, time(1));
    let outcome = venue.open_order(limit_request(
        "buy",
        Side::Buy,
        "5",
        "95",
        TimeInForce::GoodTillDate { expiry: time(100) },
    ));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    observe(&mut venue, print("94", "2"), time(2));

    let events = venue.advance_time(time(100));

    match last_order(&events) {
        OrderState::Inactive(InactiveOrderState::Expired(expired)) => {
            assert_eq!(expired.filled_quantity, Some(d("2")));
        }
        other => panic!("expected an expired order, got: {other:?}"),
    }
    assert_eq!(free(&venue, quote()), d("9810"));
}

// --- An order the venue did not book -----------------------------------------------------------

#[test]
fn a_seeded_order_part_fills_and_its_remainder_stays_unheld() {
    let config = spot_config_holding(
        "10",
        "10000",
        seeded_gtd("seeded", "95", time(0), time(1000)),
    )
    .with_resting_fill(RestingFill::TradeThrough)
    .with_resting_liquidity(capped("0.1"));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(0));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(traded("100")),
        time(0),
    );

    let events = observe(&mut venue, print("94", "0.004"), time(1));
    assert_eq!(fills(&events), [fill("seeded", "0.004", "95")]);
    assert_eq!(open_filled(&events), d("0.004"));
    // It held nothing, so the fill debits now and nothing is held for the rest.
    assert_eq!(free(&venue, quote()), d("9999.62"));
    assert_eq!(total(&venue, quote()), d("9999.62"));

    let events = observe(&mut venue, print("94", "1"), time(2));
    assert_eq!(fills(&events), [fill("seeded", "0.006", "95")]);
    assert_eq!(total(&venue, quote()), d("9999.05"));
    assert_eq!(filled_state(&events).avg_price, None);
}

/// A seeded spot order held nothing, so a part it cannot pay for is a fixture that misstates the
/// account, as for a whole fill of one.
#[test]
#[should_panic(expected = "seeded by `initial_state`")]
fn a_part_of_a_seeded_order_the_account_cannot_pay_for_panics() {
    let config = spot_config_holding("10", "0.1", seeded_gtd("seeded", "95", time(0), time(1000)))
        .with_resting_fill(RestingFill::TradeThrough)
        .with_resting_liquidity(capped("0.1"));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(0));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(traded("100")),
        time(0),
    );

    // 0.004 at 95 is 0.38, more than the 0.1 the account has.
    let _ = observe(&mut venue, print("94", "0.004"), time(1));
}

// --- Every kind of settlement -------------------------------------------------------------------
//
// A part is one ledger move whatever the order holds, so the parts of an order add up to what
// the whole fill does.

/// A maker sell that borrows base to rest holds the loan against what is left of it: a part
/// delivers what it sold, and a cancel repays only the loan the remainder still holds.
#[test]
fn a_part_of_a_margin_sell_holds_the_loan_against_the_remainder() {
    let mut venue = venue_with(
        margin_config("0", "100000", "3"),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "sell", Side::Sell, "1", "105");
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(d("1"), Decimal::ZERO, d("1"), Decimal::ZERO),
        "all of it borrowed and held"
    );

    let events = observe(&mut venue, print("106", "0.4"), time(1));

    assert_eq!(fills(&events), [fill("sell", "0.4", "105")]);
    assert_eq!(open_filled(&events), d("0.4"));
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(d("0.6"), Decimal::ZERO, d("1"), Decimal::ZERO),
        "0.4 delivered, 0.6 held against the rest, the whole loan still owed"
    );
    assert_eq!(total(&venue, quote()), d("100042"));

    let key = limit_request("sell", Side::Sell, "1", "105", gtc()).key;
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
fn the_parts_of_a_margin_sell_keep_the_whole_loan_when_the_last_fills() {
    let mut venue = venue_with(
        margin_config("0", "100000", "3"),
        RestingFill::TradeThrough,
        capped("0.1"),
    );
    rest(&mut venue, "sell", Side::Sell, "1", "105");
    let _ = observe(&mut venue, print("106", "0.4"), time(1));

    let events = observe(&mut venue, print("106", "5"), time(2));

    assert_eq!(fills(&events), [fill("sell", "0.6", "105")]);
    assert_eq!(filled_state(&events).filled_quantity, d("1"));
    assert_eq!(
        balance_now(&venue, base()),
        Balance::new_margin(Decimal::ZERO, Decimal::ZERO, d("1"), Decimal::ZERO)
    );
    assert_eq!(total(&venue, quote()), d("100105"));
}

/// A CFD sale that closes a long and opens a short fills in parts, each closing what it can and
/// opening the rest, and ends where the same sale filled whole does.
#[test]
fn the_parts_of_a_cfd_sale_that_closes_a_long_and_opens_a_short_add_up_to_the_whole() {
    let cfd = |liquidity: RestingLiquidity| {
        let config =
            config_from_balances(vec![funded(usd(), d("300000"))], FeeModelConfig::default())
                .with_resting_fill(RestingFill::TradeThrough)
                .with_resting_liquidity(liquidity);
        let mut venue =
            SimulatedVenue::new_market_driven(&config, instruments_of(cfd_instrument()));
        advance(&mut venue, time(1));
        assert!(cfd_market(&mut venue, "4990", "5000", "5000").is_empty());
        cfd_market_fill(&mut venue, Side::Buy, "1");
        // Closes the long and opens a short of one, whose margin its hold covers.
        let rested = venue.open_order(cfd_limit("sale", Side::Sell, "2", "5200"));
        assert!(rested_open(&rested).filled_quantity.is_zero());
        venue
    };
    let print_of = |size: &str, at: i64, venue: &mut SimulatedVenue| {
        advance(venue, time(at));
        venue.apply_market(
            &cfd_instrument_name(),
            MarketObservation::new(MarketSnapshot {
                best_bid: None,
                best_ask: None,
                last_price: Some(d("5201")),
            })
            .with_trade(Some(MarketTrade::new(d("5201")).with_size(Some(d(size))))),
            time(at),
        )
    };

    let mut whole = cfd(RestingLiquidity::Unlimited);
    let events = print_of("0.1", 2, &mut whole);
    assert_eq!(fills(&events), [fill("sale", "2", "5200")]);

    let mut parts = cfd(capped("0.1"));
    assert_eq!(
        (total_usd(&parts), free_usd(&parts)),
        (d("175000"), d("175000")),
        "the sale holds nothing: closing the long pays for opening the short"
    );
    // Closes 0.75 of the long's 1: nothing opens yet.
    let events = print_of("0.75", 2, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.75", "5200")]);
    assert_eq!(open_filled(&events), d("0.75"));
    assert_eq!(
        cfd_position(&parts).map(|(quantity, _)| quantity),
        Some(d("0.25"))
    );
    assert_eq!(
        (total_usd(&parts), free_usd(&parts)),
        (d("272500"), d("175000")),
        "the 93,750 margin and 3,750 profit of the 0.75 closed go to hold the rest, which opens \
         a short of 1 against the 0.25 it closes: 130,000 less 32,500"
    );
    // Closes the last 0.25, and opens a short of 0.5.
    let events = print_of("0.75", 3, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.75", "5200")]);
    assert_eq!(
        cfd_position(&parts).map(|(quantity, _)| quantity),
        Some(d("-0.5"))
    );
    // The rest.
    let events = print_of("5", 4, &mut parts);
    assert_eq!(fills(&events), [fill("sale", "0.5", "5200")]);
    assert_eq!(filled_state(&events).filled_quantity, d("2"));

    assert_eq!(cfd_position(&parts), cfd_position(&whole));
    assert_eq!(total_usd(&parts), total_usd(&whole));
    assert_eq!(free_usd(&parts), free_usd(&whole));
}

/// A buy that rests at its limit and fills at a better price the venue's band allows fills its
/// parts at that price, and its remainder, held at the limit, is costed afresh at the last.
#[test]
fn the_parts_of_a_buy_at_a_band_improved_price_fill_at_it_while_the_remainder_stays_held_at_the_limit()
 {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "10", "95");
    assert_eq!(free(&venue, quote()), d("9050"), "950 held at the limit");
    let band = MarketObservation::new(traded("100"))
        .with_fresh(false)
        .with_band(Some(VenuePriceBand::new(Some(d("93")), None)));
    assert!(observe(&mut venue, band, time(1)).is_empty());

    let events = observe(&mut venue, print("92", "4"), time(2));
    assert_eq!(fills(&events), [fill("buy", "4", "93")]);
    assert_eq!(
        (total(&venue, quote()), free(&venue, quote())),
        (d("9628"), d("9058")),
        "372 paid, and the remaining 6 held at the limit of 95: 570"
    );

    let events = observe(&mut venue, print("92", "6"), time(3));
    assert_eq!(fills(&events), [fill("buy", "6", "93")]);
    assert_eq!(filled_state(&events).filled_quantity, d("10"));
    assert_eq!(
        (total(&venue, quote()), free(&venue, quote())),
        (d("9070"), d("9070")),
        "the 570 held is released and the remaining 558 paid"
    );
    assert_eq!(total(&venue, base()), d("20"));
}

/// An amend that keeps an order's place, of one that has part-filled, applies to what is left of
/// it: the hold is re-costed for the remainder alone, and the parts after it add up to the new
/// quantity.
#[test]
fn an_amend_of_a_part_filled_order_applies_to_what_is_left_of_it() {
    let mut venue = capped_venue();
    rest(&mut venue, "buy", Side::Buy, "10", "95");
    let events = observe(&mut venue, print("94", "4"), time(1));
    assert_eq!(open_filled(&events), d("4"));
    assert_eq!(free(&venue, quote()), d("9050"), "570 held for the 6 left");
    // The market is back above the limit, so the amend does not cross it.
    assert!(observe(&mut venue, MarketObservation::new(traded("100")), time(2)).is_empty());

    let outcome = super::amend::amend(
        &mut venue,
        "buy",
        AmendPatch::default().with_quantity(d("8")),
    );
    super::amend::amended(&outcome);
    assert_eq!(
        (total(&venue, quote()), free(&venue, quote())),
        (d("9620"), d("9240")),
        "4 bought for 380, and the 4 left held at 95"
    );

    let events = observe(&mut venue, print("94", "1"), time(3));
    assert_eq!(fills(&events), [fill("buy", "1", "95")]);
    assert_eq!(open_filled(&events), d("5"));

    let events = observe(&mut venue, print("94", "10"), time(4));
    assert_eq!(fills(&events), [fill("buy", "3", "95")]);
    assert_eq!(filled_state(&events).filled_quantity, d("8"));
    assert_eq!(
        (total(&venue, quote()), free(&venue, quote())),
        (d("9240"), d("9240"))
    );
    assert_eq!(total(&venue, base()), d("18"));
}

/// A bar like [`bar`], of `seconds`.
fn bar_of(seconds: u64, low: &str, volume: &str) -> MarketObservation {
    MarketObservation::new(traded("100")).with_bar(Some(
        MarketBar::new(d("100"), d("100"), d(low), d("100"))
            .with_period(Duration::from_secs(seconds))
            .with_volume(Some(d(volume))),
    ))
}

/// A venue whose resting orders may take the whole of a bar's volume, with a buy of 50 at 98
/// resting since `time(0)`.
fn whole_volume_venue() -> SimulatedVenue {
    let mut venue = venue_under(RestingFill::TradeThrough, capped("1"));
    let _ = rest(&mut venue, "buy", Side::Buy, "50", "98");
    venue
}

#[test]
fn a_bar_that_repeats_prints_already_matched_fills_nothing() {
    let mut venue = whole_volume_venue();
    let prints = observe(&mut venue, print("97", "3"), time(10));
    assert_eq!(fills(&prints), [fill("buy", "3", "98")]);

    let repeat = observe(&mut venue, bar_of(60, "97", "3"), time(60));
    assert_eq!(fills(&repeat), [], "the bar holds the print's own 3");

    // The next bar with no print in it is the only record of its minute.
    let alone = observe(&mut venue, bar_of(60, "97", "4"), time(120));
    assert_eq!(fills(&alone), [fill("buy", "4", "98")]);
}

#[test]
fn an_order_is_not_filled_by_a_bar_low_that_printed_before_it_arrived() {
    for liquidity in [RestingLiquidity::Unlimited, capped("1")] {
        let mut venue = venue_under(RestingFill::TradeThrough, liquidity);
        let _ = observe(&mut venue, print("95", "3"), time(10));
        let _ = observe(&mut venue, print("100", "1"), time(15));
        advance(&mut venue, time(20));
        let _ = rest(&mut venue, "late", Side::Buy, "1", "98");
        let _ = observe(&mut venue, print("100", "1"), time(59));

        let events = observe(&mut venue, bar_of(60, "95", "5"), time(60));
        assert_eq!(fills(&events), []);
    }
}

/// Whichever of the two closes is delivered first, the second's own trading is matched, once.
#[test]
fn a_coarse_bar_repeats_the_finer_bars_before_it_in_either_order_at_one_instant() {
    for coarse_first in [false, true] {
        let mut venue = whole_volume_venue();
        let first = observe(&mut venue, bar_of(30, "97", "2"), time(30));
        assert_eq!(fills(&first), [fill("buy", "2", "98")]);

        let mut pair = [bar_of(30, "97", "5"), bar_of(60, "97", "7")];
        if coarse_first {
            pair.reverse();
        }
        let events = pair
            .into_iter()
            .flat_map(|bar| observe(&mut venue, bar, time(60)))
            .collect::<Vec<_>>();
        assert_eq!(
            fills(&events),
            [fill("buy", "5", "98")],
            "coarse first: {coarse_first}"
        );
    }
}

/// A coarse bar stands in for finer ones that are missing, and the finer ones after it count again.
#[test]
fn a_coarse_bar_is_matched_where_the_finer_data_has_a_hole() {
    let mut venue = whole_volume_venue();
    let _ = observe(&mut venue, bar_of(1, "99", "1"), time(60));
    let hole = observe(&mut venue, bar_of(60, "97", "2"), time(120));
    assert_eq!(fills(&hole), [fill("buy", "2", "98")]);

    let resumed = observe(&mut venue, bar_of(1, "97", "4"), time(121));
    assert_eq!(fills(&resumed), [fill("buy", "4", "98")]);
}

/// A bar cut short by its session keeps its nominal period, so the next one begins inside it.
#[test]
fn bars_of_one_period_that_overlap_by_label_are_all_matched() {
    let mut venue = whole_volume_venue();
    let _ = observe(&mut venue, bar_of(60, "97", "2"), time(60));
    let next = observe(&mut venue, bar_of(60, "97", "3"), time(90));
    assert_eq!(fills(&next), [fill("buy", "3", "98")]);

    // An order placed as one bar closes is tested against the low of the next, though the next is
    // labelled as beginning before it was placed.
    let _ = rest(&mut venue, "at-close", Side::Buy, "1", "99");
    let after = observe(&mut venue, bar_of(60, "98.5", "9"), time(120));
    assert_eq!(fills(&after), [fill("at-close", "1", "99")]);
}

/// A bar of `days`, as [`bar_of`].
fn bar_of_days(days: u64, low: &str, volume: &str) -> MarketObservation {
    bar_of(days * 86_400, low, volume)
}

/// Months, quarters and years vary in length, so bars of one such feed are not told apart by it.
/// Labelled from its first trade, each begins inside the one before.
#[test]
fn calendar_bars_of_one_feed_that_overlap_by_label_are_all_matched() {
    const DAY: i64 = 86_400;
    for (first, second) in [(31, 28), (28, 31), (92, 90), (366, 365)] {
        let mut venue = whole_volume_venue();
        let _ = observe(&mut venue, bar_of_days(first, "97", "2"), time(400 * DAY));
        let closes = time((400 + i64::try_from(second).unwrap() - 1) * DAY);
        let next = observe(&mut venue, bar_of_days(second, "97", "3"), closes);
        assert_eq!(
            fills(&next),
            [fill("buy", "3", "98")],
            "{first} then {second} days"
        );

        // An order placed as the first closed counts the second's low.
        let mut venue = venue_under(RestingFill::TradeThrough, capped("1"));
        let _ = observe(&mut venue, bar_of_days(first, "99", "2"), time(400 * DAY));
        let _ = rest(&mut venue, "at-close", Side::Buy, "1", "98");
        let next = observe(&mut venue, bar_of_days(second, "97", "3"), closes);
        assert_eq!(fills(&next), [fill("at-close", "1", "98")]);
    }
}

#[test]
fn periods_are_of_one_timeframe_if_equal_or_as_far_apart_as_months_are() {
    let days = |days: u64| Duration::from_secs(days * 86_400);
    let same = |a, b| {
        assert_eq!(same_timeframe(a, b), same_timeframe(b, a), "{a:?}, {b:?}");
        same_timeframe(a, b)
    };
    assert!(same(MINUTE, MINUTE));
    assert!(!same(MINUTE, Duration::from_secs(59)));
    assert!(same(days(28), days(31)));
    assert!(!same(days(27), days(28)), "no month is so short");
    assert!(!same(days(28), days(32)), "no two months differ so much");
    assert!(!same(days(31), days(90)));
}

/// A bar holds its opening instant, so the print stamped there is one of its own, while the bar
/// that ended there is not.
#[test]
fn a_print_at_a_bars_opening_instant_is_in_that_bar() {
    let mut venue = whole_volume_venue();
    let prints = observe(&mut venue, print("97", "3"), time(60));
    assert_eq!(fills(&prints), [fill("buy", "3", "98")]);
    let repeat = observe(&mut venue, bar_of(60, "97", "3"), time(120));
    assert_eq!(fills(&repeat), []);
}

/// A bar delivered again is known by its instant as its caller gave it, whatever instant the
/// venue has reached since.
#[test]
fn a_bar_delivered_twice_is_matched_once() {
    let mut venue = whole_volume_venue();
    let _ = observe(&mut venue, bar_of(1, "99", "1"), time(59));
    let _ = observe(&mut venue, bar_of(60, "97", "7"), time(60));
    let first = observe(&mut venue, bar_of(1, "97", "3"), time(60));
    assert_eq!(fills(&first), [fill("buy", "3", "98")]);
    let again = observe(&mut venue, bar_of(1, "97", "3"), time(60));
    assert_eq!(fills(&again), []);
}

#[test]
fn a_bar_delivered_again_after_the_venue_moved_on_is_matched_once() {
    let mut venue = whole_volume_venue();
    let first = observe(&mut venue, bar_of(60, "97", "3"), time(60));
    assert_eq!(fills(&first), [fill("buy", "3", "98")]);
    advance(&mut venue, time(61));
    let again = observe(&mut venue, bar_of(60, "97", "3"), time(60));
    assert_eq!(fills(&again), []);

    // The next bar trades just the same, and is not the last one again.
    let next = observe(&mut venue, bar_of(60, "97", "3"), time(120));
    assert_eq!(fills(&next), [fill("buy", "3", "98")]);
}

/// Bars that arrive after the venue has moved past them are all taken at the instant it reached,
/// which does not make the second a repeat of the first.
#[test]
fn late_bars_taken_at_one_instant_are_all_matched() {
    // By their own instants, then by what they hold, as a stopped clock would stamp them.
    for closes in [[60, 120], [120, 120]] {
        let mut venue = whole_volume_venue();
        advance(&mut venue, time(200));
        let _ = observe(&mut venue, bar_of(60, "99", "1"), time(closes[0]));
        let second = observe(&mut venue, bar_of(60, "97", "3"), time(closes[1]));
        assert_eq!(fills(&second), [fill("buy", "3", "98")], "{closes:?}");
    }
}

/// The close of a bar left out is still the last price traded, which an order at rest is judged
/// against on a feed with no book, unless a cap needs to know how much traded there.
#[test]
fn a_bar_left_out_still_fills_an_order_its_close_reached() {
    let left_out = |close: &str| {
        MarketObservation::new(traded(close)).with_bar(Some(
            MarketBar::new(d("100"), d("100"), d("95"), d(close)).with_period(MINUTE),
        ))
    };
    for (liquidity, close, expected) in [
        (
            RestingLiquidity::Unlimited,
            "95",
            vec![fill("buy", "1", "98")],
        ),
        (RestingLiquidity::Unlimited, "100", vec![]),
        (capped("1"), "95", vec![]),
    ] {
        let mut venue = venue_under(RestingFill::TradeThrough, liquidity);
        let _ = rest(&mut venue, "buy", Side::Buy, "1", "98");
        let _ = observe(&mut venue, print("100", "1"), time(10));
        let events = observe(&mut venue, left_out(close), time(60));
        assert_eq!(fills(&events), expected, "{liquidity:?}, close {close}");
    }
}

/// With no period there is no telling what the bar repeats, so it is matched as before.
#[test]
fn a_bar_with_no_period_is_matched_beside_prints() {
    let mut venue = whole_volume_venue();
    let unsaid = |low| {
        MarketObservation::new(traded("100")).with_bar(Some(
            MarketBar::new(d("100"), d("100"), d(low), d("100")).with_volume(Some(d("3"))),
        ))
    };
    // It began where the last one ended, which has to be since the order.
    assert!(fills(&observe(&mut venue, unsaid("100"), time(5))).is_empty());
    let _ = observe(&mut venue, print("97", "3"), time(10));
    assert_eq!(
        fills(&observe(&mut venue, unsaid("97"), time(60))),
        [fill("buy", "3", "98")]
    );
}

/// Beside a book a print reaches no order unless the queue is modelled, so there a bar repeats
/// nothing that was matched.
#[test]
fn a_print_beside_a_book_is_matched_trading_only_where_the_queue_is_modelled() {
    let beside_a_book = |observation: MarketObservation| MarketObservation {
        snapshot: MarketSnapshot {
            best_bid: Some(d("99")),
            best_ask: Some(d("101")),
            last_price: Some(d("100")),
        },
        ..observation
    };
    for (queue, expected) in [
        (QueueModel::Ignored, vec![fill("buy", "3", "98")]),
        (QueueModel::Displayed, vec![]),
    ] {
        let mut venue = venue_with(
            spot_config("10", "10000", FeeModelConfig::default()).with_resting_queue(queue),
            RestingFill::TradeThrough,
            capped("1"),
        );
        let _ = rest(&mut venue, "buy", Side::Buy, "50", "98");
        let _ = observe(&mut venue, beside_a_book(print("97", "3")), time(10));
        let events = observe(&mut venue, beside_a_book(bar_of(60, "97", "3")), time(60));
        assert_eq!(fills(&events), expected, "{queue:?}");
    }
}
