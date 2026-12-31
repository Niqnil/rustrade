//! An instrument whose order rules hold a reference band: the venue works out its reference from
//! the trades it observes or the reference the feed reports, refuses orders priced outside the
//! entry band, and expires takers that would trade outside the execution range.

use super::{
    amend::{amend, price},
    *,
};
use crate::{
    error::{Bound, BoundsViolation, OrderField},
    market::VenueReferencePrice,
    rules::{Multipliers, OrderRules, ReferenceBand, ReferenceSource, SideMultipliers},
};

/// Binance's common configuration: an entry band of 0.5 to 1.2 for a buy and 0.8 to 2 for a sell,
/// an execution range of 0.85 to 1.15 on both sides, and the reference the mean of the trades over
/// 300 seconds.
fn binance_like() -> ReferenceBand {
    let sides = |down: &str, up: &str| Multipliers::new(Some(d(down)), Some(d(up)));
    ReferenceBand::new(
        SideMultipliers::new(sides("0.5", "1.2"), sides("0.8", "2")),
        SideMultipliers::new(sides("0.85", "1.15"), sides("0.85", "1.15")),
    )
    .with_reference(ReferenceSource::TradeMean {
        window: Duration::from_secs(300),
    })
}

fn banded_config(band: ReferenceBand) -> MockExecutionConfig {
    spot_config("10", "10000", FeeModelConfig::default()).with_order_rules(
        instrument_name(),
        OrderRules::default().with_reference_band(band),
    )
}

/// A venue under `config`, quoting BTCUSDT 99/101 at `time(1)`, having seen no trade.
fn venue_configured(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(quoted(&mut venue, 1, "99", "101").is_empty());
    venue
}

/// [`venue_configured`] under [`binance_like`], with one trade at 100 at `time(2)`: a reference of
/// 100, so an entry band of 50 to 120 for a buy and 80 to 200 for a sell, and an execution range
/// of 85 to 115.
fn referenced() -> SimulatedVenue {
    let mut venue = venue_configured(&banded_config(binance_like()));
    assert!(traded_at(&mut venue, 2, "100").is_empty());
    venue
}

fn quoted(
    venue: &mut SimulatedVenue,
    seconds: i64,
    bid: &str,
    ask: &str,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book(bid, ask)),
        time(seconds),
    )
}

/// Feeds one trade at `price` at `time(seconds)`, the book the venue holds carried along.
fn traded_at(venue: &mut SimulatedVenue, seconds: i64, price: &str) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(held_snapshot(venue)).with_trade(Some(MarketTrade::new(d(price)))),
        time(seconds),
    )
}

/// Feeds the venue's report of the reference at `time(seconds)`, nothing fresh.
fn reported(
    venue: &mut SimulatedVenue,
    seconds: i64,
    reference: VenueReferencePrice,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(held_snapshot(venue))
            .with_fresh(false)
            .with_reference(Some(reference)),
        time(seconds),
    )
}

fn held_snapshot(venue: &SimulatedVenue) -> MarketSnapshot {
    venue
        .market(&instrument_name())
        .map(|market| market.snapshot)
        .unwrap_or_default()
}

fn buy(
    cid: &str,
    quantity: &str,
    price: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    limit_request(cid, Side::Buy, quantity, price, gtc())
}

fn sell(
    cid: &str,
    quantity: &str,
    price: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    limit_request(cid, Side::Sell, quantity, price, gtc())
}

fn market(
    cid: &str,
    side: Side,
    quantity: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut request = request(instrument_name(), side, quantity, None);
    request.key.cid = ClientOrderId::new(cid);
    request.state.time_in_force = TimeInForce::ImmediateOrCancel;
    request
}

fn trade_prices(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::Trade(trade) => Some(trade.price),
            _ => None,
        })
        .collect()
}

fn resting_price(venue: &SimulatedVenue, cid: &str) -> Option<Decimal> {
    venue
        .account
        .orders()
        .get(&ClientOrderId::new(cid))
        .and_then(|order| order.price)
}

fn free_quote(venue: &SimulatedVenue) -> Decimal {
    venue.balances(&[crate::exchange::mock::fixtures::quote()])[0]
        .balance
        .free
}

/// The band refusal an open was answered with, having moved nothing.
fn band_refusal(outcome: &OpenOutcome) -> BoundsViolation {
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OutsidePriceBand(violation),
        ))) => *violation,
        other => panic!("expected OutsidePriceBand, got: {other:?}"),
    }
}

/// Asserts the open expired on arrival, unfilled and resting nowhere.
fn expired_unfilled(venue: &SimulatedVenue, outcome: &OpenOutcome, cid: &str) {
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::Expired(expired)) => {
            assert_eq!(expired.filled_quantity, Some(Decimal::ZERO));
            assert_eq!(expired.reason, Some(EndReason::OutsideExecutionRange));
        }
        other => panic!("expected Expired, got: {other:?}"),
    }
    assert!(trade_prices(&outcome.events).is_empty(), "nothing trades");
    assert_eq!(resting_price(venue, cid), None, "nothing rests");
}

fn violation(bound: Bound, limit: &str, value: &str) -> BoundsViolation {
    BoundsViolation::new(OrderField::Price, bound, d(limit), d(value))
}

// --- The reference ------------------------------------------------------------------------------

#[test]
fn with_no_trade_seen_there_is_no_reference_and_no_band() {
    let mut venue = venue_configured(&banded_config(binance_like()));

    let outcome = venue.open_order(buy("far", "1", "10"));

    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert_eq!(resting_price(&venue, "far"), Some(d("10")));
}

#[test]
fn a_trade_older_than_the_window_no_longer_makes_a_reference() {
    let mut venue = referenced();
    advance(&mut venue, time(302));

    let outcome = venue.open_order(buy("far", "1", "10"));

    assert_eq!(resting_price(&venue, "far"), Some(d("10")), "{outcome:?}");
}

#[test]
fn the_reference_is_the_mean_of_the_trades_not_the_quotes() {
    let mut venue = referenced();
    assert!(traded_at(&mut venue, 3, "110").is_empty());
    // Quotes far away move nothing: the reference is (100 + 110) / 2 = 105.
    assert!(quoted(&mut venue, 4, "500", "501").is_empty());

    let refused = venue.open_order(buy("low", "1", "52"));

    assert_eq!(band_refusal(&refused), violation(Bound::Min, "52.5", "52"));
}

#[test]
fn a_reported_reference_wins_over_the_mean_until_reported_unavailable() {
    let mut venue = referenced();
    assert!(reported(&mut venue, 3, VenueReferencePrice::Price(d("200"))).is_empty());

    let refused = venue.open_order(buy("low", "1", "90"));
    assert_eq!(band_refusal(&refused), violation(Bound::Min, "100", "90"));

    assert!(reported(&mut venue, 4, VenueReferencePrice::Unavailable).is_empty());
    let taken = venue.open_order(buy("now", "1", "90"));
    assert_eq!(resting_price(&venue, "now"), Some(d("90")), "{taken:?}");
}

#[test]
fn a_reported_only_reference_ignores_the_trades() {
    let band = binance_like().with_reference(ReferenceSource::Reported);
    let mut venue = venue_configured(&banded_config(band));
    assert!(traded_at(&mut venue, 2, "100").is_empty());

    let outcome = venue.open_order(buy("far", "1", "10"));

    assert_eq!(resting_price(&venue, "far"), Some(d("10")), "{outcome:?}");
}

/// The reference the feed reported before the split comes back, and one it reported since stays.
#[test]
fn undoing_a_split_takes_a_reported_reference_back() {
    use rustrade_instrument::corporate_action::{
        CorporateActionKind, SplitRatio, SplitRoundingPolicy,
    };
    let ratio = SplitRatio::new(d("7")).unwrap();
    for (since, expected) in [(None, "100"), (Some("60"), "60")] {
        let band = binance_like().with_reference(ReferenceSource::Reported);
        let mut venue = venue_configured(&banded_config(band));
        let report = |price: &str| VenueReferencePrice::Price(d(price));
        assert!(reported(&mut venue, 2, report("100")).is_empty());
        let act = |venue: &mut SimulatedVenue, id: &str, kind, seconds| {
            let policy = SplitRoundingPolicy::Fractional;
            let _ =
                venue.apply_corporate_action(id, &instrument_name(), &kind, policy, time(seconds));
            venue.reference_inputs[&instrument_name()].reported()
        };

        let split = act(
            &mut venue,
            "s",
            CorporateActionKind::StockSplit { ratio },
            3,
        );
        assert_eq!(split, Some(VenueReferencePrice::Price(d("100") / d("7"))));
        if let Some(price) = since {
            assert!(reported(&mut venue, 4, report(price)).is_empty());
        }
        let undo = CorporateActionKind::UndoStockSplit { id: "s".into() };
        assert_eq!(act(&mut venue, "undo", undo, 5), Some(report(expected)));
    }
}

#[test]
fn a_split_restates_the_reference() {
    let mut venue = referenced();
    let _ = venue.apply_corporate_action(
        "split-1",
        &instrument_name(),
        &rustrade_instrument::corporate_action::CorporateActionKind::StockSplit {
            ratio: rustrade_instrument::corporate_action::SplitRatio::new(d("2")).unwrap(),
        },
        rustrade_instrument::corporate_action::SplitRoundingPolicy::Fractional,
        time(3),
    );
    assert!(quoted(&mut venue, 4, "49.5", "50.5").is_empty());

    // A reference of 50: a buy below 25 is refused.
    let refused = venue.open_order(buy("low", "1", "24"));

    assert_eq!(band_refusal(&refused), violation(Bound::Min, "25", "24"));
}

// --- The entry band -----------------------------------------------------------------------------

#[test]
fn an_order_priced_outside_the_entry_band_is_refused_on_either_side() {
    let mut venue = referenced();

    let low_buy = venue.open_order(buy("low-buy", "1", "49.99"));
    assert_eq!(band_refusal(&low_buy), violation(Bound::Min, "50", "49.99"));

    let high_sell = venue.open_order(sell("high-sell", "1", "200.01"));
    assert_eq!(
        band_refusal(&high_sell),
        violation(Bound::Max, "200", "200.01")
    );

    let low_sell = venue.open_order(sell("low-sell", "1", "79"));
    assert_eq!(band_refusal(&low_sell), violation(Bound::Min, "80", "79"));
}

#[test]
fn an_order_at_the_entry_band_s_edge_is_taken() {
    let mut venue = referenced();

    let _ = venue.open_order(buy("edge-buy", "1", "50"));
    let _ = venue.open_order(sell("edge-sell", "1", "200"));

    assert_eq!(resting_price(&venue, "edge-buy"), Some(d("50")));
    assert_eq!(resting_price(&venue, "edge-sell"), Some(d("200")));
}

#[test]
fn a_market_order_has_no_price_for_the_entry_band() {
    let mut venue = referenced();

    let outcome = venue.open_order(market("taker", Side::Buy, "1"));

    assert_eq!(trade_prices(&outcome.events), [d("101")]);
}

#[test]
fn an_amend_repricing_outside_the_entry_band_is_refused() {
    let mut venue = referenced();
    let _ = venue.open_order(buy("resting", "1", "95"));

    let repriced = amend(&mut venue, "resting", price("40"));

    assert!(repriced.events.is_empty());
    assert!(
        matches!(
            &repriced.response.state,
            Err(OrderError::Rejected(ApiError::OutsidePriceBand(found)))
                if *found == violation(Bound::Min, "50", "40")
        ),
        "{:?}",
        repriced.response.state
    );
    assert_eq!(resting_price(&venue, "resting"), Some(d("95")));
}

// --- The execution range ------------------------------------------------------------------------

#[test]
fn a_taker_within_the_execution_range_trades() {
    let mut venue = referenced();
    assert!(quoted(&mut venue, 3, "114", "115").is_empty());

    let outcome = venue.open_order(market("taker", Side::Buy, "1"));

    assert_eq!(
        trade_prices(&outcome.events),
        [d("115")],
        "the edge is inside"
    );
}

#[test]
fn a_market_order_that_would_trade_outside_the_execution_range_expires_unfilled() {
    let mut venue = referenced();
    assert!(quoted(&mut venue, 3, "116", "117").is_empty());
    let free = free_quote(&venue);

    let outcome = venue.open_order(market("taker", Side::Buy, "1"));

    expired_unfilled(&venue, &outcome, "taker");
    assert_eq!(free_quote(&venue), free, "nothing was spent or held");
}

#[test]
fn a_marketable_limit_order_that_would_trade_outside_the_execution_range_expires_rather_than_rests()
{
    let mut venue = referenced();
    assert!(quoted(&mut venue, 3, "116", "117").is_empty());

    // Inside the entry band (up to 120), but the offer it would take is above 115.
    let outcome = venue.open_order(buy("taker", "1", "118"));

    expired_unfilled(&venue, &outcome, "taker");
}

#[test]
fn a_sell_that_would_trade_below_the_execution_range_expires() {
    let mut venue = referenced();
    assert!(quoted(&mut venue, 3, "84", "85").is_empty());

    let outcome = venue.open_order(market("taker", Side::Sell, "1"));

    expired_unfilled(&venue, &outcome, "taker");
}

#[test]
fn a_resting_order_filled_later_is_not_bounded_by_the_execution_range() {
    let mut venue = referenced();
    // Within the entry band, below the execution range's 85.
    let _ = venue.open_order(buy("maker", "1", "80"));

    // The market falls through it: a maker's fill is not a taker's trade.
    let events = quoted(&mut venue, 3, "70", "70.5");

    assert_eq!(trade_prices(&events), [d("80")]);
}

#[test]
fn a_held_market_order_released_outside_the_execution_range_expires() {
    let config = banded_config(binance_like())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    let bar = |open: &str| {
        MarketObservation::new(MarketSnapshot::from_last_price(Some(d(open))))
            .with_bar(Some(MarketBar::new(d(open), d(open), d(open), d(open))))
    };
    assert!(
        venue
            .apply_market(&instrument_name(), bar("100"), time(1))
            .is_empty()
    );
    assert!(traded_at(&mut venue, 2, "100").is_empty());
    let free = free_quote(&venue);
    let held = venue.open_order(market("held", Side::Buy, "1"));
    assert!(
        trade_prices(&held.events).is_empty(),
        "held for the next bar"
    );

    let events = venue.apply_market(&instrument_name(), bar("120"), time(3));

    assert!(trade_prices(&events).is_empty(), "the bar opened above 115");
    assert_released_expired(&venue, &events, free);
}

/// Asserts `events` end with an order expired and the balance its hold was released to before
/// it, the account's free quote back to `free`, and nothing held.
fn assert_released_expired(
    venue: &SimulatedVenue,
    events: &[UnindexedAccountEvent],
    free: Decimal,
) {
    let [.., balance, order] = events else {
        panic!("expected [.., balance, order], got: {events:?}");
    };
    assert!(
        matches!(balance.kind, AccountEventKind::BalanceSnapshot(_)),
        "{balance:?}"
    );
    assert!(
        matches!(
            &order.kind,
            AccountEventKind::OrderSnapshot(report)
                if matches!(
                    &report.0.order.state,
                    OrderState::Inactive(InactiveOrderState::Expired(expired))
                        if expired.reason == Some(EndReason::OutsideExecutionRange)
                )
        ),
        "{order:?}"
    );
    assert_eq!(free_quote(venue), free, "the hold is released");
    assert!(!venue.account.orders().holds(&instrument_name()));
}

/// A limit order held on a stale market, released into a market that crosses it outside the
/// execution range, expires as an arriving one would, its hold released.
#[test]
fn a_held_limit_order_released_outside_the_execution_range_expires() {
    let config = banded_config(binance_like()).with_stale_market(StaleMarketPolicy::Wait {
        max_age: Duration::from_secs(10),
    });
    let mut venue = venue_configured(&config);
    assert!(traded_at(&mut venue, 2, "100").is_empty());
    advance(&mut venue, time(13));
    let free = free_quote(&venue);
    let held = venue.open_order(buy("held", "1", "118"));
    assert!(
        trade_prices(&held.events).is_empty(),
        "held on the stale market"
    );
    assert!(free_quote(&venue) < free, "{held:?}");

    // Fresh again, offering at 117: above the range's 115, so the order takes nothing.
    let events = quoted(&mut venue, 14, "116", "117");

    assert!(trade_prices(&events).is_empty(), "{events:?}");
    assert_released_expired(&venue, &events, free);
    assert_eq!(resting_price(&venue, "held"), None, "nothing rests");
}

#[test]
fn an_amend_that_would_take_liquidity_outside_the_execution_range_is_refused() {
    let mut venue = referenced();
    let _ = venue.open_order(buy("resting", "1", "95"));
    assert!(quoted(&mut venue, 3, "116", "117").is_empty());

    // Within the entry band, but crossing an offer above the range's 115.
    let repriced = amend(&mut venue, "resting", price("118"));

    assert!(repriced.events.is_empty(), "{:?}", repriced.events);
    assert!(
        matches!(
            &repriced.response.state,
            Err(OrderError::Rejected(ApiError::OutsidePriceBand(found)))
                if *found == violation(Bound::Max, "115", "117")
        ),
        "{:?}",
        repriced.response.state
    );
    assert_eq!(resting_price(&venue, "resting"), Some(d("95")));
}

// --- Configuration ------------------------------------------------------------------------------

#[test]
fn a_reference_band_that_cannot_be_enforced_is_refused_naming_why() {
    let inverted = ReferenceBand::new(
        SideMultipliers::new(
            Multipliers::new(Some(d("1.2")), Some(d("0.5"))),
            Multipliers::OFF,
        ),
        SideMultipliers::default(),
    );

    let refused = SimulatedVenue::try_new(&banded_config(inverted), spot_instruments()).err();

    let error = InvalidOrderRules::ReferenceBand {
        instrument: instrument_name(),
        reason: "a side's down multiplier is above its up multiplier",
    };
    assert_eq!(
        error.to_string(),
        "the reference band of BTCUSDT cannot be enforced: a side's down multiplier is above its \
         up multiplier"
    );
    assert_eq!(refused, Some(VenueConfigError::OrderRules(error)));
}

#[test]
fn a_band_bounding_nothing_records_no_trades() {
    let mut venue = venue_configured(&banded_config(ReferenceBand::default().with_reference(
        ReferenceSource::TradeMean {
            window: Duration::from_secs(300),
        },
    )));
    assert!(traded_at(&mut venue, 2, "100").is_empty());

    assert!(venue.reference_inputs.is_empty());
}
