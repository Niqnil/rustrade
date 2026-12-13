//! An instrument's order rules: what the venue refuses on arrival, at a held order's release and
//! on an amend, with the typed error a live client loading the same rules returns, and the rules
//! it refuses to be built with.

use super::{
    amend::{amend, amended, price},
    resting_queue::without_key,
    *,
};
use crate::{
    client::mock::AmendConfig,
    error::{Bound, BoundsViolation, OrderField, PrecisionLimit, PrecisionViolation},
    order::amend::AmendPatch,
    order::request::ReduceOnly,
    rules::{AmendRule, MinNotionalScope, OrderRules, OrderRulesField, ValueRule},
    slippage::SlippageConfig,
};

/// Tick 0.01; lot 0.001 in 0.001..=100; market lot up to 10; notional at least 5, a market order's
/// too.
fn rules() -> OrderRules {
    OrderRules::new(
        ValueRule::new(d("0"), d("0"), d("0.01")),
        ValueRule::new(d("0.001"), d("100"), d("0.001")),
        ValueRule::new(d("0"), d("10"), d("0")),
        ValueRule::new(d("5"), d("0"), d("0")),
    )
    .with_market_notional(ValueRule::new(d("5"), d("0"), d("0")))
}

/// A spot config holding 10 BTC and 100,000 USDT, with no fees and `rules` on BTCUSDT.
fn ruled_config(rules: OrderRules) -> MockExecutionConfig {
    spot_config("10", "100000", FeeModelConfig::default())
        .with_order_rules(instrument_name(), rules)
}

/// A market-driven venue under `config` whose BTCUSDT last traded at `last` at `time(1)`.
fn venue_at(config: &MockExecutionConfig, last: &str) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(traded(last)),
                time(1)
            )
            .is_empty()
    );
    venue
}

/// The error an open was refused with on arrival, having moved nothing.
fn refusal(venue: &SimulatedVenue, outcome: &OpenOutcome) -> UnindexedOrderError {
    assert!(
        outcome.events.is_empty(),
        "a refused open reports nothing: {:?}",
        outcome.events
    );
    assert!(venue.orders_open(&[]).unwrap().is_empty(), "nothing rests");
    assert!(venue.trades(time(0)).is_empty(), "nothing trades");
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(error)) => error.clone(),
        other => panic!("expected the open to be refused, got: {other:?}"),
    }
}

fn off_grid(field: OrderField, value: &str, step: &str) -> UnindexedOrderError {
    OrderError::InvalidPrecision(PrecisionViolation::new(
        field,
        d(value),
        PrecisionLimit::NotOnGrid { step: d(step) },
    ))
}

fn out_of_bounds(field: OrderField, bound: Bound, limit: &str, value: &str) -> UnindexedOrderError {
    OrderError::OutOfBounds(BoundsViolation::new(field, bound, d(limit), d(value)))
}

fn market_buy(cid: &str, quantity: &str) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut request = request(instrument_name(), Side::Buy, quantity, None);
    request.key.cid = ClientOrderId::new(cid);
    request
}

fn is_filled(outcome: &OpenOutcome) -> bool {
    matches!(
        outcome.response.state,
        OrderState::Inactive(InactiveOrderState::FullyFilled(_))
    )
}

// --- On arrival ------------------------------------------------------------------------------

#[test]
fn a_limit_price_off_the_tick_is_refused() {
    let mut venue = venue_at(&ruled_config(rules()), "100");

    let outcome = venue.open_order(limit_request("off", Side::Buy, "1", "90.005", gtc()));

    assert_eq!(
        refusal(&venue, &outcome),
        off_grid(OrderField::Price, "90.005", "0.01")
    );
    assert_eq!(free_quote(&venue), d("100000"), "nothing held");
}

#[test]
fn a_quantity_off_the_step_or_out_of_range_is_refused() {
    for (quantity, error) in [
        ("1.0005", off_grid(OrderField::Quantity, "1.0005", "0.001")),
        (
            "101",
            out_of_bounds(OrderField::Quantity, Bound::Max, "100", "101"),
        ),
    ] {
        let mut venue = venue_at(&ruled_config(rules()), "100");

        let outcome = venue.open_order(limit_request("off", Side::Buy, quantity, "90", gtc()));

        assert_eq!(refusal(&venue, &outcome), error, "{quantity}");
    }
}

#[test]
fn a_limit_notional_below_the_minimum_is_refused() {
    let mut venue = venue_at(&ruled_config(rules()), "100");

    let outcome = venue.open_order(limit_request("small", Side::Buy, "0.05", "90", gtc()));

    assert_eq!(
        refusal(&venue, &outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.5")
    );
}

#[test]
fn a_market_quantity_above_the_market_maximum_is_refused() {
    let mut venue = venue_at(&ruled_config(rules()), "100");

    let outcome = venue.open_order(market_buy("big", "11"));

    assert_eq!(
        refusal(&venue, &outcome),
        out_of_bounds(OrderField::Quantity, Bound::Max, "10", "11")
    );
}

#[test]
fn a_market_order_below_the_market_notional_is_refused_at_the_price_before_slippage() {
    // 0.05 at 99.5 is 4.975, under the minimum of 5. Slipped 1% to 100.495 it would be 5.02475.
    let config = ruled_config(rules()).with_slippage(SlippageConfig::fixed(d("0.01")).unwrap());
    let mut venue = venue_at(&config, "99.5");

    let outcome = venue.open_order(market_buy("small", "0.05"));

    assert_eq!(
        refusal(&venue, &outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.975"),
        "measured at the price before slippage, on the quantity asked for"
    );
}

#[test]
fn a_market_order_at_the_market_notional_minimum_fills() {
    let mut venue = venue_at(&ruled_config(rules()), "100");

    let outcome = venue.open_order(market_buy("enough", "0.05"));

    assert!(is_filled(&outcome), "{:?}", outcome.response.state);
}

#[test]
fn the_market_notional_rule_does_not_apply_to_a_limit_order() {
    // A marketable limit order is under the notional rule alone, which a limit of 100 for 0.06
    // meets; the market notional's minimum of 10 does not apply to it.
    let config =
        ruled_config(rules().with_market_notional(ValueRule::new(d("10"), d("0"), d("0"))));
    let mut venue = venue_at(&config, "100");

    let outcome = venue.open_order(limit_request("limit", Side::Buy, "0.06", "100", gtc()));

    assert!(is_filled(&outcome), "{:?}", outcome.response.state);

    let mut fresh = venue_at(&config, "100");
    let outcome = fresh.open_order(market_buy("market", "0.06"));
    assert_eq!(
        refusal(&fresh, &outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "10", "6"),
        "a market order of the same size is refused"
    );
}

#[test]
fn a_market_order_with_no_price_is_still_refused_as_unpriceable() {
    let mut venue = SimulatedVenue::new_market_driven(&ruled_config(rules()), spot_instruments());
    advance(&mut venue, time(1));

    let outcome = venue.open_order(market_buy("blind", "1"));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::OrderRejected(reason)
            ))) if reason.contains("cannot price")
        ),
        "{:?}",
        outcome.response.state
    );
}

#[test]
fn an_instrument_without_rules_is_not_checked() {
    let config = spot_config("10", "100000", FeeModelConfig::default());
    let mut venue = venue_at(&config, "100");

    let outcome = venue.open_order(limit_request("off", Side::Buy, "1.0005", "90.005", gtc()));

    assert!(rested_open(&outcome).filled_quantity.is_zero());
    assert_eq!(venue.order_rules(&instrument_name()), None);
}

#[test]
fn the_venue_reports_the_rules_it_checks() {
    let venue = venue_at(&ruled_config(rules()), "100");

    assert_eq!(venue.order_rules(&instrument_name()), Some(&rules()));
    assert_eq!(
        venue.order_rules(&InstrumentNameExchange::new("ETHUSDT")),
        None
    );
}

#[test]
fn rules_built_from_a_map_are_the_same_as_rules_given_one_by_one() {
    let by_map = spot_config("10", "100000", FeeModelConfig::default()).with_order_rules_from(
        std::collections::HashMap::from([(instrument_name(), rules())]),
    );

    assert_eq!(by_map.order_rules, ruled_config(rules()).order_rules);
}

// --- A held market order, at its release -------------------------------------------------------

/// A venue holding market orders for the next bar, under `rules`, fed one bar that closed at 100.
fn holding_under(rules: OrderRules) -> SimulatedVenue {
    let config = ruled_config(rules)
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(feed_bar(&mut venue, 1, ohlc("95", "105", "90", "100")).is_empty());
    venue
}

/// A market notional of at least 150.
fn notional_at_least_150() -> OrderRules {
    OrderRules::default().with_market_notional(ValueRule::new(d("150"), d("0"), d("0")))
}

#[test]
fn a_held_market_order_is_checked_at_release_not_on_the_price_it_arrived_at() {
    let mut venue = holding_under(notional_at_least_150());

    // 100 at the close it arrives on, under the minimum: held all the same.
    let outcome = venue.open_order(ioc_buy("held", "1"));
    assert!(rested_open(&outcome).filled_quantity.is_zero());

    let events = feed_bar(&mut venue, 2, ohlc("160", "170", "150", "165"));

    assert_eq!(events.len(), 4, "filled at the open of 160: {events:?}");
    assert_eq!(trade_of(&events[2]).price, d("160"));
}

#[test]
fn a_held_market_order_breaking_the_market_notional_at_release_ends_refused() {
    let mut venue = holding_under(notional_at_least_150());
    let held = venue.open_order(ioc_buy("held", "1"));
    assert!(rested_open(&held).filled_quantity.is_zero());
    assert_eq!(free_quote(&venue), d("99900"));

    let events = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));

    let [released, ended] = events.as_slice() else {
        panic!("the released hold, then the order: {events:?}");
    };
    assert_eq!(balance_of(released).balance.free, d("100000"));
    let refused = out_of_bounds(OrderField::Notional, Bound::Min, "150", "140");
    let state = OrderState::Inactive(InactiveOrderState::OpenFailed(refused.clone()));
    assert_eq!(order_of(ended).state, state, "the arrival's typed refusal");
    assert_eq!(order_of(ended).key.cid, ClientOrderId::new("held"));
    assert!(venue.trades(time(0)).is_empty());
    assert!(venue.orders_open(&[]).unwrap().is_empty());
    assert_eq!(
        venue
            .orders_ended(std::slice::from_ref(&held.response.key))
            .into_iter()
            .map(|order| order.state)
            .collect::<Vec<_>>(),
        [InactiveOrderState::OpenFailed(refused)],
        "a lookup reports it as the stream did"
    );
}

#[test]
fn a_refused_held_order_survives_a_snapshot() {
    let config = ruled_config(notional_at_least_150())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = holding_under(notional_at_least_150());
    let held = venue.open_order(ioc_buy("held", "1"));
    let _ = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));
    let snapshot = venue.snapshot();

    let restored = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap(),
    )
    .unwrap();

    assert_eq!(restored.snapshot(), snapshot);
    let cid = &held.response.key.cid;
    assert!(venue.account.order_ended(cid).is_some());
    assert_eq!(
        restored.account.order_ended(cid),
        venue.account.order_ended(cid)
    );
    assert_eq!(
        restored.order_rules(&instrument_name()),
        Some(&notional_at_least_150())
    );
}

/// A new order under a refused order's client order id forgets the refusal, as it forgets how any
/// earlier order under the id ended: a snapshot lists the id once, as open.
#[test]
fn a_new_order_under_a_refused_orders_id_forgets_the_refusal() {
    let mut venue = holding_under(notional_at_least_150());
    let _ = venue.open_order(ioc_buy("held", "1"));
    let _ = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));
    let refused = serde_json::to_value(venue.snapshot()).unwrap();
    assert_eq!(
        refused["account"]["orders_refused"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let outcome = venue.open_order(limit_request("held", Side::Buy, "1", "100", gtc()));
    assert!(rested_open(&outcome).filled_quantity.is_zero());

    let json = serde_json::to_value(venue.snapshot()).unwrap();
    assert!(
        json["account"].get("orders_refused").is_none(),
        "{}",
        json["account"]
    );
}

/// A restore refuses a snapshot whose refused order names an instrument the venue does not trade,
/// as it does for an order in any other state.
#[test]
fn a_snapshot_whose_refused_order_names_an_unknown_instrument_is_refused() {
    let config = ruled_config(notional_at_least_150())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = holding_under(notional_at_least_150());
    let _ = venue.open_order(ioc_buy("held", "1"));
    let _ = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    json["account"]["orders_refused"][0]["key"]["instrument"] = serde_json::json!("ETHUSDT");

    let refused = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_value(json).unwrap(),
    );

    assert_eq!(
        refused.unwrap_err(),
        VenueRestoreError::UnknownInstrument(InstrumentNameExchange::new("ETHUSDT"))
    );
}

/// A cancel for a refused order is refused as one for an order the venue does not hold: the
/// venue has no typed "already refused" answer, as it has for a filled, cancelled or expired one.
#[test]
fn a_cancel_for_a_refused_order_is_refused_as_for_one_not_held() {
    let mut venue = holding_under(notional_at_least_150());
    let held = venue.open_order(ioc_buy("held", "1"));
    let _ = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));

    let outcome = venue.cancel_order(OrderRequestCancel {
        key: held.response.key.clone(),
        state: RequestCancel { id: None },
    });

    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert_eq!(
        outcome.response.state,
        Err(UnindexedOrderError::Rejected(ApiError::OrderRejected(
            "SimulatedVenue is not holding an open order with held".to_owned()
        )))
    );
}

/// A market order held on a stale market under [`StaleMarketPolicy::Wait`] is checked when the
/// next fresh observation releases it, as one held for the next bar is.
#[test]
fn a_market_order_waiting_out_a_stale_market_is_refused_at_its_release() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_stale_market(StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        })
        .with_order_rules(instrument_name(), notional_at_least_150());
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(observe(&mut venue, 1, traded("100")).is_empty());
    advance(&mut venue, time(12));
    let held = venue.open_order(gtc_buy("waiting", "1"));
    assert!(rested_open(&held).filled_quantity.is_zero());
    assert_eq!(free_quote(&venue), d("9900"));

    let events = observe(&mut venue, 20, traded("140"));

    let [released, ended] = events.as_slice() else {
        panic!("the released hold, then the order: {events:?}");
    };
    assert_eq!(balance_of(released).balance.free, d("10000"));
    assert_eq!(
        order_of(ended).state,
        OrderState::Inactive(InactiveOrderState::OpenFailed(out_of_bounds(
            OrderField::Notional,
            Bound::Min,
            "150",
            "140"
        )))
    );
    assert!(venue.trades(time(0)).is_empty());
}

/// Of two orders one bar releases, the one that breaks the rule is refused and the other fills,
/// each reported in full in the order they arrived.
#[test]
fn a_refused_held_order_leaves_the_next_in_its_batch_to_fill() {
    let mut venue = holding_under(notional_at_least_150());
    let _ = venue.open_order(ioc_buy("small", "1"));
    let _ = venue.open_order(ioc_buy("large", "2"));
    assert_eq!(free_quote(&venue), d("99700"));

    let events = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));

    assert_eq!(events.len(), 6, "{events:?}");
    assert_eq!(balance_of(&events[0]).balance.free, d("99800"));
    assert_eq!(order_of(&events[1]).key.cid, ClientOrderId::new("small"));
    assert!(matches!(
        order_of(&events[1]).state,
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::OutOfBounds(_)))
    ));
    assert_eq!(trade_of(&events[4]).price, d("140"));
    assert_eq!(trade_of(&events[4]).quantity, d("2"));
    assert_eq!(order_of(&events[5]).key.cid, ClientOrderId::new("large"));
    assert!(matches!(
        order_of(&events[5]).state,
        OrderState::Inactive(InactiveOrderState::FullyFilled(_))
    ));
}

/// A held margin order refused at its release reports the interest its loan was charged, as a
/// held order cancelled unfilled does: the released hold, the charge, then the order.
#[test]
fn a_refused_held_margin_order_reports_its_interest_before_its_refusal() {
    let config = margin_config("0", "100", "2")
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open))
        .with_order_rules(
            instrument_name(),
            OrderRules::default().with_market_notional(ValueRule::new(d("200"), d("0"), d("0"))),
        );
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
        .with_margin_interest(Arc::new(hourly_interest(quote())));
    advance(&mut venue, time(1));
    assert!(feed_bar(&mut venue, 1, ohlc("95", "105", "90", "100")).is_empty());
    // 150 at the close of 100: 50 borrowed, charged 0.005, held for the next bar.
    let outcome = venue.open_order(market_order(
        "held",
        Side::Buy,
        "1.5",
        TimeInForce::ImmediateOrCancel,
    ));
    assert_eq!(sans_debt(&outcome.events).len(), 1, "{:?}", outcome.events);
    let held_id = rested_id(&outcome);

    let events = feed_bar(&mut venue, 2, ohlc("100", "100", "100", "100"));
    let events = sans_debt(&events);

    assert_eq!(events.len(), 3, "{events:?}");
    assert_eq!(
        *cash_flow_of(events[1]),
        lent(
            interest_flow(
                quote(),
                "50",
                "0.005",
                time(2),
                InterestTiming::OnBorrow,
                "0"
            ),
            time(1),
            &held_id,
            "held"
        )
    );
    assert_eq!(
        order_of(events[2]).state,
        OrderState::Inactive(InactiveOrderState::OpenFailed(out_of_bounds(
            OrderField::Notional,
            Bound::Min,
            "200",
            "150"
        )))
    );
}

// --- Amends ------------------------------------------------------------------------------------

/// A venue under `rules()` resting a buy of 1 at 90 under `resting`, the market last at 100.
fn resting_under_rules() -> SimulatedVenue {
    let mut venue = venue_at(&ruled_config(rules()), "100");
    let outcome = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(rested_open(&outcome).filled_quantity.is_zero());
    advance(&mut venue, time(2));
    venue
}

fn amend_refusal(outcome: &AmendOutcome) -> UnindexedOrderError {
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    match &outcome.response.state {
        Err(error) => error.clone(),
        Ok(amended) => panic!("expected the amend to be refused, got: {amended:?}"),
    }
}

#[test]
fn an_amend_to_a_price_off_the_tick_is_refused_with_nothing_moved() {
    let mut venue = resting_under_rules();
    let before = venue
        .account
        .orders()
        .get(&ClientOrderId::new("resting"))
        .cloned();

    let outcome = amend(&mut venue, "resting", price("89.995"));

    assert_eq!(
        amend_refusal(&outcome),
        off_grid(OrderField::Price, "89.995", "0.01")
    );
    assert_eq!(
        venue
            .account
            .orders()
            .get(&ClientOrderId::new("resting"))
            .cloned(),
        before
    );
}

#[test]
fn an_amend_is_checked_on_the_whole_order_as_amended() {
    // A quantity of 0.05 at the unchanged price of 90 is a notional of 4.5.
    let mut venue = resting_under_rules();

    let outcome = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("0.05")),
    );

    assert_eq!(
        amend_refusal(&outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.5")
    );
}

#[test]
fn an_amend_the_rules_allow_is_made() {
    let mut venue = resting_under_rules();

    let outcome = amend(&mut venue, "resting", price("89.99"));

    assert_eq!(amended(&outcome).price, Some(d("89.99")));
}

#[test]
fn an_external_amend_is_checked_too() {
    let mut venue = resting_under_rules();

    let refused = venue.modify_externally(
        &ClientOrderId::new("resting"),
        AmendPatch::default().with_quantity(d("1.0005")),
    );

    assert_eq!(
        refused,
        Err(off_grid(OrderField::Quantity, "1.0005", "0.001"))
    );
}

/// On a venue that cancels before it places the amended order, an amend refused for the new
/// order's bounds ends the order, while one refused for a value off the grid, which a live client
/// refuses before it sends, leaves it as it was.
#[test]
fn a_venue_that_cancels_first_ends_the_order_on_a_bounds_refusal_only() {
    let config = ruled_config(rules()).with_amend(AmendConfig::FULL.with_cancels_first(true));
    let mut venue = venue_at(&config, "100");
    let outcome = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(rested_open(&outcome).filled_quantity.is_zero());
    advance(&mut venue, time(2));
    let held = |venue: &SimulatedVenue| {
        venue
            .account
            .orders()
            .get(&ClientOrderId::new("resting"))
            .cloned()
    };
    let before = held(&venue);

    let outcome = amend(&mut venue, "resting", price("89.995"));
    assert_eq!(
        amend_refusal(&outcome),
        off_grid(OrderField::Price, "89.995", "0.01")
    );
    assert_eq!(held(&venue), before);

    // A quantity of 0.05 at 90 is a notional of 4.5.
    let outcome = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("0.05")),
    );
    assert_eq!(
        outcome.response.state,
        Err(OrderError::AmendEndedOrder(AmendRefusal::Venue(
            out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.50").to_string()
        )))
    );
    assert_eq!(held(&venue), None);
}

// --- Reduce-only orders and the minimum notional ------------------------------------------------

/// `rules()` with a reduce-only order exempt from the minimum notionals.
fn exempting_reduce_only() -> OrderRules {
    rules().with_min_notional_scope(MinNotionalScope::ExceptReduceOnly)
}

/// `request` with `reduce_only` as its flag.
fn flagged(
    mut request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
    reduce_only: ReduceOnly,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    request.state.reduce_only = reduce_only;
    request
}

/// A sell of 0.04 at 110, a notional of 4.4 under the minimum of 5, resting above the market.
fn small_sell(
    cid: &str,
    reduce_only: ReduceOnly,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    flagged(
        limit_request(cid, Side::Sell, "0.04", "110", gtc()),
        reduce_only,
    )
}

#[test]
fn a_reduce_only_limit_below_the_minimum_rests_only_where_the_rules_exempt_it() {
    for reduce_only in [ReduceOnly::Position, ReduceOnly::PositionAndFreeBase] {
        let mut exempt = venue_at(&ruled_config(exempting_reduce_only()), "100");
        let outcome = exempt.open_order(small_sell("small", reduce_only));
        assert!(
            rested_open(&outcome).filled_quantity.is_zero(),
            "{reduce_only:?} rests"
        );

        let mut strict = venue_at(&ruled_config(rules()), "100");
        let outcome = strict.open_order(small_sell("small", reduce_only));
        assert_eq!(
            refusal(&strict, &outcome),
            out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.4"),
            "{reduce_only:?} under the default scope"
        );
    }
}

#[test]
fn an_order_that_is_not_reduce_only_is_still_held_to_the_minimum() {
    let mut venue = venue_at(&ruled_config(exempting_reduce_only()), "100");

    let outcome = venue.open_order(small_sell("small", ReduceOnly::No));

    assert_eq!(
        refusal(&venue, &outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.4")
    );
}

#[test]
fn a_reduce_only_market_order_below_the_market_minimum_fills_where_exempt() {
    let sell = |cid| {
        let mut request = request(instrument_name(), Side::Sell, "0.04", None);
        request.key.cid = ClientOrderId::new(cid);
        request
    };
    let mut venue = venue_at(&ruled_config(exempting_reduce_only()), "100");

    let outcome = venue.open_order(flagged(sell("closing"), ReduceOnly::Position));
    assert!(is_filled(&outcome), "{:?}", outcome.response.state);

    let outcome = venue.open_order(sell("opening"));
    assert_eq!(
        refusal_after_fill(&outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.0"),
        "one that is not reduce-only is refused"
    );
}

/// The error an open was refused with, on a venue that has traded before it.
fn refusal_after_fill(outcome: &OpenOutcome) -> UnindexedOrderError {
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(error)) => error.clone(),
        other => panic!("expected the open to be refused, got: {other:?}"),
    }
}

#[test]
fn a_held_reduce_only_market_order_keeps_its_exemption_at_release() {
    let rules = notional_at_least_150().with_min_notional_scope(MinNotionalScope::ExceptReduceOnly);
    let mut venue = holding_under(rules);
    let held = venue.open_order(flagged(ioc_buy("held", "1"), ReduceOnly::Position));
    assert!(rested_open(&held).filled_quantity.is_zero());

    // 140 at the open, under the minimum of 150, which the order is exempt from.
    let events = feed_bar(&mut venue, 2, ohlc("140", "145", "135", "142"));

    assert_eq!(events.len(), 4, "filled at the open of 140: {events:?}");
    assert_eq!(trade_of(&events[2]).price, d("140"));
}

/// A venue under `config` resting a reduce-only sell of 1 at 110 under `resting`, the market last
/// at 100.
fn resting_reduce_only(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = venue_at(config, "100");
    let request = flagged(
        limit_request("resting", Side::Sell, "1", "110", gtc()),
        ReduceOnly::Position,
    );
    assert!(
        rested_open(&venue.open_order(request))
            .filled_quantity
            .is_zero()
    );
    advance(&mut venue, time(2));
    venue
}

#[test]
fn a_reduce_only_order_amended_below_the_minimum_is_made_where_exempt() {
    // 0.04 at 110 is a notional of 4.4. A venue that cancels first places it as a new order.
    for config_amend in [
        AmendConfig::FULL,
        AmendConfig::FULL.with_cancels_first(true),
    ] {
        let config = ruled_config(exempting_reduce_only()).with_amend(config_amend);
        let mut venue = resting_reduce_only(&config);

        let outcome = amend(
            &mut venue,
            "resting",
            AmendPatch::default().with_quantity(d("0.04")),
        );

        assert_eq!(amended(&outcome).quantity, d("0.04"), "{config_amend:?}");
    }
}

#[test]
fn a_reduce_only_order_amended_below_the_minimum_is_refused_under_the_default_scope() {
    let mut venue = resting_reduce_only(&ruled_config(rules()));

    let outcome = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("0.04")),
    );

    assert_eq!(
        amend_refusal(&outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.4")
    );
}

#[test]
fn a_resting_order_keeps_its_reduce_only_flag_through_an_amend_and_a_snapshot() {
    let config = ruled_config(exempting_reduce_only());
    let mut venue = resting_reduce_only(&config);
    // An amend the rules allow, which keeps the flag for the next one.
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("111"))).price,
        Some(d("111"))
    );

    let snapshot = venue.snapshot();
    let mut restored = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap(),
    )
    .unwrap();

    assert_eq!(restored.snapshot(), snapshot);
    let outcome = amend(
        &mut restored,
        "resting",
        AmendPatch::default().with_quantity(d("0.04")),
    );
    assert_eq!(amended(&outcome).quantity, d("0.04"));
}

/// Only a reduce-only order writes its flag to a snapshot, so the snapshot of a venue whose orders
/// are not reduce-only is as it was, and one written before the flag existed restores every order
/// as not reduce-only.
#[test]
fn only_a_reduce_only_order_writes_its_flag_and_an_older_snapshot_reads_none() {
    let config = ruled_config(exempting_reduce_only());
    let mut venue = resting_reduce_only(&config);
    let plain = venue.open_order(limit_request("plain", Side::Sell, "1", "111", gtc()));
    assert!(rested_open(&plain).filled_quantity.is_zero());

    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    assert_eq!(
        serde_json::to_string(&json)
            .unwrap()
            .matches("reduce_only")
            .count(),
        1,
        "only the reduce-only order writes one"
    );

    // The key written is the reduce-only order's: restored with it, the order is still exempt.
    let mut kept = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_value(json.clone()).unwrap(),
    )
    .unwrap();
    let outcome = amend(
        &mut kept,
        "resting",
        AmendPatch::default().with_quantity(d("0.04")),
    );
    assert_eq!(amended(&outcome).quantity, d("0.04"));

    assert_eq!(without_key(&mut json, "reduce_only"), 1);
    let mut old = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_value(json).unwrap(),
    )
    .expect("an older snapshot restores");
    let outcome = amend(
        &mut old,
        "resting",
        AmendPatch::default().with_quantity(d("0.04")),
    );
    assert_eq!(
        amend_refusal(&outcome),
        out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.4"),
        "restored as not reduce-only, so held to the minimum"
    );
}

/// A change made from outside any client reads the flag the order arrived with, as a client's
/// amend does.
#[test]
fn a_reduce_only_order_modified_externally_below_the_minimum_is_made_only_where_exempt() {
    let cid = ClientOrderId::new("resting");
    let smaller = || AmendPatch::default().with_quantity(d("0.04"));

    let mut exempt = resting_reduce_only(&ruled_config(exempting_reduce_only()));
    assert!(exempt.modify_externally(&cid, smaller()).is_ok());
    assert_eq!(
        exempt
            .account
            .orders()
            .get(&cid)
            .map(|order| order.quantity),
        Some(d("0.04"))
    );

    let mut strict = resting_reduce_only(&ruled_config(rules()));
    assert_eq!(
        strict.modify_externally(&cid, smaller()),
        Err(out_of_bounds(OrderField::Notional, Bound::Min, "5", "4.4"))
    );
    assert_eq!(
        strict
            .account
            .orders()
            .get(&cid)
            .map(|order| order.quantity),
        Some(d("1")),
        "the refused change left the order as it was"
    );
}

/// A venue under `rules` filling at the touch, the bid of 99 showing 0.97, that has rested what
/// that bid left of a reduce-only sell of 1 at 99: 0.03 under `resting`.
fn part_filled_reduce_only(rules: OrderRules) -> SimulatedVenue {
    let config = spot_config_with_fill(
        "10",
        "100000",
        FeeModelConfig::default(),
        SimFillConfig::BidAsk(BidAskFillModel),
    )
    .with_order_rules(instrument_name(), rules)
    .with_amend(AmendConfig::FULL.with_cancels_first(true));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    let book = MarketObservation::new(book("99", "101"))
        .with_depth(MarketDepth::new(Some(d("0.97")), Some(d("10"))));
    assert!(
        venue
            .apply_market(&instrument_name(), book, time(1))
            .is_empty()
    );
    let request = flagged(
        limit_request("resting", Side::Sell, "1", "99", gtc()),
        ReduceOnly::Position,
    );
    assert_eq!(
        rested_open(&venue.open_order(request)).filled_quantity,
        d("0.97")
    );
    advance(&mut venue, time(2));
    venue
}

/// What rests of a part-filled reduce-only order is still reduce-only. A venue that cancels first
/// places only the 0.03 left as the new order: at 100, a notional of 3.
#[test]
fn the_rest_of_a_part_filled_reduce_only_order_keeps_its_exemption() {
    let mut exempt = part_filled_reduce_only(exempting_reduce_only());
    assert_eq!(
        amended(&amend(&mut exempt, "resting", price("100"))).price,
        Some(d("100"))
    );

    let mut strict = part_filled_reduce_only(rules());
    assert_eq!(
        amend(&mut strict, "resting", price("100")).response.state,
        Err(OrderError::AmendEndedOrder(AmendRefusal::Venue(
            out_of_bounds(OrderField::Notional, Bound::Min, "5", "3.00").to_string()
        ))),
        "under the default scope"
    );
}

/// A reduce-only limit order held for a fresh market and then rested by its release is still
/// reduce-only once it rests.
#[test]
fn a_reduce_only_limit_held_for_a_fresh_market_keeps_its_exemption_once_rested() {
    let config = ruled_config(exempting_reduce_only()).with_stale_market(StaleMarketPolicy::Wait {
        max_age: Duration::from_secs(10),
    });
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(observe(&mut venue, 1, traded("100")).is_empty());
    advance(&mut venue, time(12));
    let request = flagged(
        limit_request("resting", Side::Sell, "1", "110", gtc()),
        ReduceOnly::Position,
    );
    assert!(
        rested_open(&venue.open_order(request))
            .filled_quantity
            .is_zero()
    );
    assert!(venue.account.orders().holds(&instrument_name()), "held");

    // The release finds 110 above the market, so the order rests.
    let released = observe(&mut venue, 20, traded("100"));
    assert!(trades_in(&released).is_empty(), "{released:?}");
    assert!(
        !venue.account.orders().holds(&instrument_name()),
        "released"
    );

    // 0.04 at 110 is a notional of 4.4.
    let outcome = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("0.04")),
    );
    assert_eq!(amended(&outcome).quantity, d("0.04"));
}

// --- The amend rule ----------------------------------------------------------------------------

/// [`ruled_config`] under `rules()` with `amend` as its amend rule and `config_amend` as its amend
/// config.
fn amend_rule_config(amend: AmendRule, config_amend: AmendConfig) -> MockExecutionConfig {
    ruled_config(rules().with_amend(amend)).with_amend(config_amend)
}

/// A venue under [`amend_rule_config`], resting a buy of 1 at 90 under `resting`, the market last
/// at 100.
fn resting_with_amend_rule(amend: AmendRule, config_amend: AmendConfig) -> SimulatedVenue {
    let config = amend_rule_config(amend, config_amend);
    let mut venue = venue_at(&config, "100");
    let outcome = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(rested_open(&outcome).filled_quantity.is_zero());
    advance(&mut venue, time(2));
    venue
}

fn at_most(max: u32) -> AmendRule {
    AmendRule::AtMost(std::num::NonZeroU32::new(max).unwrap())
}

fn resting_price(venue: &SimulatedVenue) -> Option<Decimal> {
    venue
        .account
        .orders()
        .get(&ClientOrderId::new("resting"))
        .and_then(|order| order.price)
}

/// The refusal past the limit: the venue's, as a live venue's refusal is answered.
fn past_the_limit(outcome: &AmendOutcome) {
    assert!(
        matches!(
            amend_refusal(outcome),
            OrderError::Rejected(ApiError::OrderRejected(reason)) if reason.contains("amends BTCUSDT allows")
        ),
        "{:?}",
        outcome.response.state
    );
}

#[test]
fn an_instrument_that_takes_no_amend_refuses_every_amend_with_nothing_moved() {
    let mut venue = resting_with_amend_rule(AmendRule::Refused, AmendConfig::FULL);

    let outcome = amend(&mut venue, "resting", price("89.99"));

    assert!(
        matches!(
            amend_refusal(&outcome),
            OrderError::AmendRefused(AmendRefusal::Venue(reason)) if reason.contains("takes no amend")
        ),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(resting_price(&venue), Some(d("90")));
}

/// A live client refuses an amend on an instrument that takes none before it checks the amend's
/// values, so that refusal answers an amend that also breaks a value rule.
#[test]
fn an_instrument_that_takes_no_amend_refuses_before_the_value_rules() {
    let mut venue = resting_with_amend_rule(AmendRule::Refused, AmendConfig::FULL);

    let off_tick = amend(&mut venue, "resting", price("89.995"));

    assert!(
        matches!(
            amend_refusal(&off_tick),
            OrderError::AmendRefused(AmendRefusal::Venue(reason)) if reason.contains("takes no amend")
        ),
        "{:?}",
        off_tick.response.state
    );
}

#[test]
fn an_order_takes_at_most_its_limit_of_amends() {
    let mut venue = resting_with_amend_rule(at_most(2), AmendConfig::FULL);

    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.99"))).price,
        Some(d("89.99"))
    );
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.98"))).price,
        Some(d("89.98"))
    );
    let third = amend(&mut venue, "resting", price("89.97"));

    past_the_limit(&third);
    assert_eq!(
        resting_price(&venue),
        Some(d("89.98")),
        "the refusal changed nothing"
    );
}

/// The venue counts only the amends it made, as Binance does: a refused one takes none of the
/// limit.
#[test]
fn a_refused_amend_takes_none_of_the_limit() {
    let mut venue = resting_with_amend_rule(at_most(1), AmendConfig::FULL);

    let off_tick = amend(&mut venue, "resting", price("89.995"));
    assert_eq!(
        amend_refusal(&off_tick),
        off_grid(OrderField::Price, "89.995", "0.01")
    );
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.99"))).price,
        Some(d("89.99"))
    );

    past_the_limit(&amend(&mut venue, "resting", price("89.98")));
}

/// An amend that changes nothing is refused before the venue makes anything, so it takes none of
/// the limit either.
#[test]
fn an_amend_that_changes_nothing_takes_none_of_the_limit() {
    let mut venue = resting_with_amend_rule(at_most(1), AmendConfig::FULL);

    let unchanged = amend(&mut venue, "resting", price("90"));
    assert_eq!(
        amend_refusal(&unchanged),
        OrderError::AmendRefused(AmendRefusal::NoChange)
    );
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.99"))).price,
        Some(d("89.99"))
    );

    past_the_limit(&amend(&mut venue, "resting", price("89.98")));
}

/// A live client checks an amend's values before sending it, so an amend that breaks a value rule
/// is answered with that refusal even once the order has taken its limit, which the venue checks.
#[test]
fn the_value_rules_answer_before_the_limit() {
    let mut venue = resting_with_amend_rule(at_most(1), AmendConfig::FULL);
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.99"))).price,
        Some(d("89.99"))
    );

    let off_tick = amend(&mut venue, "resting", price("89.995"));

    assert_eq!(
        amend_refusal(&off_tick),
        off_grid(OrderField::Price, "89.995", "0.01")
    );
    past_the_limit(&amend(&mut venue, "resting", price("89.98")));
}

/// A change made from outside any client is not a client's amend: it takes none of the limit,
/// and an instrument that takes no amend does not stop it.
#[test]
fn a_change_from_outside_any_client_is_not_counted_or_refused() {
    let cid = ClientOrderId::new("resting");
    let mut limited = resting_with_amend_rule(at_most(1), AmendConfig::FULL);
    assert!(limited.modify_externally(&cid, price("89.99")).is_ok());
    assert_eq!(
        amended(&amend(&mut limited, "resting", price("89.98"))).price,
        Some(d("89.98"))
    );
    past_the_limit(&amend(&mut limited, "resting", price("89.97")));

    let mut refusing = resting_with_amend_rule(AmendRule::Refused, AmendConfig::FULL);
    assert!(refusing.modify_externally(&cid, price("89.99")).is_ok());
    assert_eq!(resting_price(&refusing), Some(d("89.99")));
}

/// An amend that gives the order a new venue order id leaves it the same order, so its count
/// goes on.
#[test]
fn the_count_follows_the_order_under_a_new_venue_order_id() {
    let mut venue = resting_with_amend_rule(at_most(1), AmendConfig::FULL.with_reassign_id(true));

    let first = amend(&mut venue, "resting", price("89.99"));
    assert!(
        amended(&first).previous_id.is_some(),
        "the amend reassigned the id"
    );

    past_the_limit(&amend(&mut venue, "resting", price("89.98")));
}

/// The count is part of the order's state, so a venue restored from a snapshot goes on counting
/// where the snapshot's venue stopped.
#[test]
fn the_count_survives_a_snapshot() {
    let config = amend_rule_config(at_most(1), AmendConfig::FULL);
    let mut venue = resting_with_amend_rule(at_most(1), AmendConfig::FULL);
    assert_eq!(
        amended(&amend(&mut venue, "resting", price("89.99"))).price,
        Some(d("89.99"))
    );
    let snapshot = venue.snapshot();
    let json = serde_json::to_value(&snapshot).unwrap();

    let mut restored = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_value(json).unwrap(),
    )
    .unwrap();

    assert_eq!(restored.snapshot(), snapshot);
    past_the_limit(&amend(&mut restored, "resting", price("89.98")));
}

/// Rules that predate the amend rule read as allowing any amend.
#[test]
fn rules_without_an_amend_rule_allow_any() {
    let mut json = serde_json::to_value(rules().with_amend(AmendRule::Refused)).unwrap();
    assert_eq!(json["amend"], "refused");
    json.as_object_mut().unwrap().remove("amend");
    let read: OrderRules = serde_json::from_value(json).unwrap();
    assert_eq!(read, rules());
    assert!(!OrderRules::default().with_amend(at_most(3)).is_off());
    assert!(OrderRules::default().is_off());
}

/// Each rule round-trips through its snake-case form, and a limit of zero amends, which would
/// mean `Refused`, does not read.
#[test]
fn an_amend_rule_reads_and_writes_its_snake_case_form() {
    for (rule, json) in [
        (AmendRule::Any, serde_json::json!("any")),
        (at_most(10), serde_json::json!({ "at_most": 10 })),
        (AmendRule::Refused, serde_json::json!("refused")),
    ] {
        assert_eq!(serde_json::to_value(rule).unwrap(), json);
        assert_eq!(serde_json::from_value::<AmendRule>(json).unwrap(), rule);
    }
    assert!(serde_json::from_value::<AmendRule>(serde_json::json!({ "at_most": 0 })).is_err());
}

// --- Construction ------------------------------------------------------------------------------

#[test]
fn rules_for_an_instrument_the_venue_does_not_trade_are_refused() {
    let config =
        ruled_config(rules()).with_order_rules(InstrumentNameExchange::new("BTCUSD"), rules());

    for refused in [
        SimulatedVenue::try_new(&config, spot_instruments()).err(),
        SimulatedVenue::try_new_market_driven(&config, spot_instruments()).err(),
    ] {
        assert_eq!(
            refused,
            Some(VenueConfigError::OrderRules(
                InvalidOrderRules::UnknownInstrument(InstrumentNameExchange::new("BTCUSD"))
            ))
        );
    }
}

#[test]
fn a_rule_with_its_minimum_above_its_maximum_is_refused_naming_it() {
    let inverted = rules().with_trailing_offsets(
        ValueRule::default(),
        ValueRule::new(d("50"), d("10"), d("0")),
    );

    let refused = SimulatedVenue::try_new(&ruled_config(inverted), spot_instruments()).err();

    let error = InvalidOrderRules::MinAboveMax {
        instrument: instrument_name(),
        rule: OrderRulesField::TrailingOffsetBelow,
        min: d("50"),
        max: d("10"),
    };
    assert_eq!(
        error.to_string(),
        "the trailing_offset_below rule of BTCUSDT has a minimum 50 above its maximum 10"
    );
    assert_eq!(refused, Some(VenueConfigError::OrderRules(error)));
}

#[test]
fn a_rule_with_equal_minimum_and_maximum_is_accepted() {
    let pinned = rules().with_market_notional(ValueRule::new(d("10"), d("10"), d("0")));

    assert!(SimulatedVenue::try_new(&ruled_config(pinned), spot_instruments()).is_ok());
}

#[test]
fn a_restore_refuses_rules_it_cannot_enforce() {
    let venue = venue_at(&ruled_config(rules()), "100");
    let config =
        ruled_config(rules()).with_order_rules(InstrumentNameExchange::new("BTCUSD"), rules());

    let refused = SimulatedVenue::from_snapshot(&config, spot_instruments(), venue.snapshot());

    assert_eq!(
        refused.err(),
        Some(VenueRestoreError::OrderRules(
            InvalidOrderRules::UnknownInstrument(InstrumentNameExchange::new("BTCUSD"))
        ))
    );
}

#[test]
fn a_config_keeps_its_rules_through_serde_and_reads_none_when_they_are_left_out() {
    let config = ruled_config(rules());

    let json = serde_json::to_string(&config).unwrap();
    assert_eq!(
        serde_json::from_str::<MockExecutionConfig>(&json).unwrap(),
        config
    );

    let plain =
        serde_json::to_value(spot_config("10", "100000", FeeModelConfig::default())).unwrap();
    assert!(plain.get("order_rules").is_none(), "left out when empty");
    let read = serde_json::from_value::<MockExecutionConfig>(plain).unwrap();
    assert!(read.order_rules.is_empty());
}
