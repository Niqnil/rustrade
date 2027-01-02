//! Options: premium paid in cash, a long position, the orders refused, and the venue's own
//! settlement at expiry.

use super::*;
use crate::{
    client::mock::TimeInForceRules,
    expiry::LongOptionExpiry,
    fee::PerContractFeeModel,
    fill::{BarShare, LastPriceFillModel, MidpointFillModel, RestingLiquidity},
    market::{MarketDepth, MarketTrade},
    order::{
        TimeInForceKind,
        request::{RequestCancel, RequestOpen},
    },
    short_option::{Collateral, ShortPutCollateral},
};
use rustrade_instrument::instrument::{
    kind::{
        InstrumentKindDiscriminant,
        option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
    },
    name::InstrumentNameInternal,
    quote::InstrumentQuoteAsset,
};

pub(super) const STRIKE: &str = "100";

pub(super) fn usd() -> AssetNameExchange {
    AssetNameExchange::new("usd")
}

pub(super) fn spy() -> AssetNameExchange {
    AssetNameExchange::new("spy")
}

pub(super) fn spy_name() -> InstrumentNameExchange {
    InstrumentNameExchange::new("SPY")
}

pub(super) fn option_name() -> InstrumentNameExchange {
    InstrumentNameExchange::new("SPY_C100")
}

/// The instant every option here expires.
pub(super) fn expiry() -> Timestamp {
    time(100)
}

pub(super) fn spy_instrument() -> Instrument<ExchangeId, AssetNameExchange> {
    Instrument {
        exchange: EXCHANGE,
        name_internal: InstrumentNameInternal::new("spy"),
        name_exchange: spy_name(),
        underlying: Underlying {
            base: spy(),
            quote: usd(),
        },
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: InstrumentKind::Spot,
        spec: None,
        data_venue: None,
    }
}

/// A 100-share option on SPY struck at [`STRIKE`], expiring at [`expiry`].
pub(super) fn option_instrument(
    kind: OptionKind,
    settlement: OptionSettlement,
) -> Instrument<ExchangeId, AssetNameExchange> {
    Instrument {
        exchange: EXCHANGE,
        name_internal: InstrumentNameInternal::new("spy_c100"),
        name_exchange: option_name(),
        underlying: Underlying {
            base: spy(),
            quote: usd(),
        },
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: InstrumentKind::Option(OptionContract {
            contract_size: d("100"),
            settlement_asset: usd(),
            kind,
            exercise: OptionExercise::American,
            settlement,
            expiry: expiry(),
            strike: d(STRIKE),
        }),
        spec: None,
        data_venue: None,
    }
}

pub(super) fn config(usd_balance: &str, fee_model: FeeModelConfig) -> MockExecutionConfig {
    config_from_balances(
        vec![funded(usd(), d(usd_balance)), funded(spy(), Decimal::ZERO)],
        fee_model,
    )
}

/// A request-priced venue listing the call alone. It lapses its longs: one that exercised could
/// never price the underlying, so it takes no option buy.
fn priced_venue(usd_balance: &str, fee_model: FeeModelConfig) -> SimulatedVenue {
    let mut config = config(usd_balance, fee_model);
    config.long_option_expiry = LongOptionExpiry::Lapse;
    let mut venue = SimulatedVenue::new(
        &config,
        instruments_of(option_instrument(
            OptionKind::Call,
            OptionSettlement::Physical,
        )),
    );
    advance(&mut venue, time(1));
    venue
}

/// A market-driven venue listing SPY and the option, with `configure` applied to its config.
pub(super) fn driven_venue(
    kind: OptionKind,
    settlement: OptionSettlement,
    configure: impl FnOnce(&mut MockExecutionConfig),
) -> SimulatedVenue {
    let mut config = config("10000", FeeModelConfig::default());
    configure(&mut config);
    let mut venue =
        SimulatedVenue::new_market_driven(&config, driven_instruments(kind, settlement));
    advance(&mut venue, time(1));
    venue
}

/// SPY and the option, as [`driven_venue`] lists them.
pub(super) fn driven_instruments(
    kind: OptionKind,
    settlement: OptionSettlement,
) -> FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>> {
    let mut instruments = instruments_of(spy_instrument());
    let option = option_instrument(kind, settlement);
    instruments.insert(option.name_exchange.clone(), option);
    instruments
}

/// `venue` restored from its snapshot, written to JSON and read back, with [`driven_venue`]'s
/// default config and instruments.
fn restored(
    venue: &SimulatedVenue,
    kind: OptionKind,
    settlement: OptionSettlement,
) -> SimulatedVenue {
    let snapshot =
        serde_json::from_str(&serde_json::to_string(&venue.snapshot()).unwrap()).unwrap();
    SimulatedVenue::from_snapshot(
        &config("10000", FeeModelConfig::default()),
        driven_instruments(kind, settlement),
        snapshot,
    )
    .expect("a venue's own snapshot restores")
}

pub(super) fn option_request(
    side: Side,
    quantity: &str,
    market: Option<MarketSnapshot>,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    request(option_name(), side, quantity, market)
}

pub(super) fn balance(venue: &SimulatedVenue, asset: AssetNameExchange) -> Balance {
    venue.balances(&[asset]).remove(0).balance
}

/// The option position the venue reports, `None` while flat.
pub(super) fn option_position(venue: &SimulatedVenue) -> Option<Decimal> {
    let snapshot = venue.account_snapshot(&[], &[]).unwrap();
    let instrument = snapshot
        .instruments
        .iter()
        .find(|instrument| instrument.instrument == option_name())
        .expect("an option is always in the snapshot, flat or not");
    match &instrument.position {
        PositionReport::Open(position) => Some(position.quantity),
        PositionReport::Flat => None,
        PositionReport::Unreported => panic!("an option position is reported, not Unreported"),
    }
}

/// Feeds SPY at `price` at `at`, and the option at `option` (for its fills).
pub(super) fn feed(venue: &mut SimulatedVenue, spy_price: &str, option: &str, at: Timestamp) {
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded(spy_price)), at);
    let _ = venue.apply_market(&option_name(), MarketObservation::new(traded(option)), at);
}

/// Buys `quantity` of the option on a market-driven venue at `price`.
pub(super) fn buy(venue: &mut SimulatedVenue, quantity: &str) {
    let outcome = venue.open_order(option_request(Side::Buy, quantity, None));
    assert!(
        outcome.response.state.is_accepted(),
        "the buy should fill: {:?}",
        outcome.response.state
    );
}

pub(super) fn trades(
    events: &[UnindexedAccountEvent],
) -> Vec<&Trade<AssetNameExchange, InstrumentNameExchange>> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::Trade(trade) => Some(trade),
            _ => None,
        })
        .collect()
}

#[test]
fn a_buy_pays_the_premium_times_the_contract_size_and_a_per_contract_fee() {
    let fee = FeeModelConfig::PerContract(PerContractFeeModel {
        commission_per_contract: d("0.65"),
    });
    let mut venue = priced_venue("1000", fee);

    let outcome = venue.open_order(option_request(Side::Buy, "2", market_prices("1.5")));

    assert!(
        outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    // 2 contracts × 1.50 × 100 = 300 of premium, and 2 × 0.65 of fee.
    let paid = filled_balance(&outcome);
    assert_eq!(paid.asset, usd());
    assert_eq!(paid.balance.total, d("1000") - d("300") - d("1.30"));
    assert_eq!(paid.balance.free, paid.balance.total);
    assert_eq!(filled_trade(&outcome).fees.fees, d("1.30"));
    assert_eq!(option_position(&venue), Some(d("2")));
}

#[test]
fn a_venue_ruled_to_take_only_day_and_gtc_options_refuses_an_option_ioc_and_takes_a_spot_one() {
    let mut config = config("100000", FeeModelConfig::default());
    config.long_option_expiry = LongOptionExpiry::Lapse;
    config.time_in_force = TimeInForceRules::new().with_accepted(
        InstrumentKindDiscriminant::Option,
        &[
            TimeInForceKind::GoodUntilEndOfDay,
            TimeInForceKind::GoodUntilCancelled,
        ],
    );
    let mut instruments = instruments_of(spy_instrument());
    let option = option_instrument(OptionKind::Call, OptionSettlement::Physical);
    instruments.insert(option.name_exchange.clone(), option);
    let mut venue = SimulatedVenue::new(&config, instruments);
    advance(&mut venue, time(1));
    let with = |mut request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
                time_in_force| {
        request.state.time_in_force = time_in_force;
        request
    };

    let refused = venue.open_order(with(
        option_request(Side::Buy, "1", market_prices("1.5")),
        TimeInForce::ImmediateOrCancel,
    ));
    assert!(refused.events.is_empty(), "{:?}", refused.events);
    match &refused.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(
            OrderError::UnsupportedTimeInForce {
                time_in_force: TimeInForce::ImmediateOrCancel,
                reason,
                ..
            },
        )) => assert!(
            reason.contains("GoodUntilCancelled, GoodUntilEndOfDay for option orders"),
            "{reason}"
        ),
        other => panic!("expected UnsupportedTimeInForce, got: {other:?}"),
    }
    assert_eq!(option_position(&venue), None);

    let day = venue.open_order(with(
        option_request(Side::Buy, "1", market_prices("1.5")),
        TimeInForce::GoodUntilEndOfDay,
    ));
    assert!(day.response.state.is_accepted(), "{:?}", day.response.state);
    let spot = venue.open_order(with(
        request(spy_name(), Side::Buy, "1", market_prices("400")),
        TimeInForce::ImmediateOrCancel,
    ));
    assert!(
        spot.response.state.is_accepted(),
        "{:?}",
        spot.response.state
    );
}

#[test]
fn a_buy_the_free_cash_cannot_pay_for_is_refused() {
    let mut venue = priced_venue("299", FeeModelConfig::default());

    let outcome = venue.open_order(option_request(Side::Buy, "2", market_prices("1.5")));

    assert!(
        !outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(balance(&venue, usd()).free, d("299"));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn a_sale_closes_the_long_and_receives_the_premium() {
    let mut venue = priced_venue("1000", FeeModelConfig::default());
    let _ = venue.open_order(option_request(Side::Buy, "2", market_prices("1.5")));

    let outcome = venue.open_order(option_request(Side::Sell, "2", market_prices("2.5")));

    assert!(
        outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    // Paid 300, received 2 × 2.50 × 100 = 500.
    assert_eq!(balance(&venue, usd()).total, d("1200"));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn a_sale_beyond_the_long_held_is_refused() {
    let mut venue = priced_venue("1000", FeeModelConfig::default());

    let flat = venue.open_order(option_request(Side::Sell, "1", market_prices("1.5")));
    assert!(
        !flat.response.state.is_accepted(),
        "selling short must be refused"
    );

    let _ = venue.open_order(option_request(Side::Buy, "2", market_prices("1.5")));
    let beyond = venue.open_order(option_request(Side::Sell, "3", market_prices("1.5")));
    assert!(
        !beyond.response.state.is_accepted(),
        "selling 3 of 2 must be refused"
    );
    assert_eq!(option_position(&venue), Some(d("2")));
}

#[test]
fn resting_sales_count_against_what_may_still_be_sold() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "2");

    let first = venue.open_order(OrderRequestOpen {
        key: OrderKey {
            cid: ClientOrderId::new("first"),
            ..option_request(Side::Sell, "2", None).key
        },
        state: RequestOpen::new(Side::Sell, Some(d("5")), d("2"), OrderKind::Limit, gtc()),
    });
    assert!(
        first.response.state.is_accepted(),
        "{:?}",
        first.response.state
    );

    let second = venue.open_order(OrderRequestOpen {
        key: OrderKey {
            cid: ClientOrderId::new("second"),
            ..option_request(Side::Sell, "1", None).key
        },
        state: RequestOpen::new(Side::Sell, Some(d("5")), d("1"), OrderKind::Limit, gtc()),
    });
    assert!(
        !second.response.state.is_accepted(),
        "both sales filling would sell 3 of 2: {:?}",
        second.response.state
    );
}

#[test]
fn an_order_at_or_after_expiry_is_refused() {
    let mut venue = priced_venue("1000", FeeModelConfig::default());
    let _ = venue.advance_time(expiry());

    let outcome = venue.open_order(option_request(Side::Buy, "1", market_prices("1.5")));

    assert!(
        !outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
}

#[test]
fn a_zero_price_never_fills_an_option() {
    let mut venue = priced_venue("1000", FeeModelConfig::default());

    let outcome = venue.open_order(option_request(Side::Buy, "1", market_prices("0")));

    assert!(
        !outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(balance(&venue, usd()).total, d("1000"));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn a_zero_option_quote_is_no_price() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    let _ = venue.apply_market(&option_name(), MarketObservation::new(traded("0")), time(3));

    // A zero says nothing traded: the option has no price now, rather than the stale 1.50.
    assert_eq!(
        venue.market(&option_name()).unwrap().snapshot.last_price,
        None
    );
}

/// A zero trade print says nothing traded, so it is left out of an option's reference mean.
#[test]
fn a_zero_option_trade_is_no_trade_for_the_reference() {
    use crate::rules::{Multipliers, OrderRules, ReferenceBand, ReferenceSource, SideMultipliers};

    let band = ReferenceBand::new(
        SideMultipliers::new(
            Multipliers::new(Some(d("0.5")), Some(d("1.2"))),
            Multipliers::OFF,
        ),
        SideMultipliers::default(),
    )
    .with_reference(ReferenceSource::TradeMean {
        window: std::time::Duration::from_secs(300),
    });
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        *config = config.clone().with_order_rules(
            option_name(),
            OrderRules::default().with_reference_band(band),
        );
    });
    let trade = |price: &str| {
        MarketObservation::new(MarketSnapshot::default())
            .with_trade(Some(MarketTrade::new(d(price))))
    };
    let _ = venue.apply_market(&option_name(), trade("0"), time(2));
    let _ = venue.apply_market(&option_name(), trade("2"), time(3));

    let band = venue.reference_band(&option_name()).unwrap();
    assert_eq!(
        venue.reference_price(&option_name(), &band, time(3)),
        Some(d("2"))
    );
}

#[test]
fn the_next_deadline_includes_a_listed_option_expiry() {
    let venue = priced_venue("1000", FeeModelConfig::default());

    assert_eq!(venue.next_deadline(), Some(expiry()));
}

#[test]
fn an_out_of_the_money_option_expires_at_zero() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "2");
    feed(&mut venue, "99", "0.5", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    let trade = trades[0];
    assert_eq!(trade.instrument, option_name());
    assert_eq!(trade.origin, TradeOrigin::Expiry);
    assert_eq!(
        (trade.side, trade.price, trade.quantity),
        (Side::Sell, d("0"), d("2"))
    );
    assert_eq!(trade.time_exchange, expiry());
    assert_eq!(trade.fees.fees, Decimal::ZERO);
    assert_eq!(option_position(&venue), None);
    assert_eq!(balance(&venue, usd()).total, d("10000") - d("300"));
}

#[test]
fn a_lapsing_long_expires_at_zero_in_the_money() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.long_option_expiry = LongOptionExpiry::Lapse;
    });
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price),
        (TradeOrigin::Expiry, d("0"))
    );
    assert_eq!(
        balance(&venue, spy()).total,
        Decimal::ZERO,
        "nothing is delivered"
    );
}

#[test]
fn an_exercised_call_buys_the_underlying_at_the_strike() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 2, "{events:?}");
    let (option, spot) = (trades[0], trades[1]);
    assert_eq!(option.instrument, option_name());
    assert_eq!(
        (option.origin, option.price, option.quantity),
        (TradeOrigin::Exercise, d("0"), d("1"))
    );
    assert_eq!(spot.instrument, spy_name());
    assert_eq!(
        (spot.origin, spot.side, spot.price, spot.quantity),
        (TradeOrigin::Exercise, Side::Buy, d(STRIKE), d("100"))
    );
    // 10,000 less 150 of premium, less 100 shares at 100.
    assert_eq!(
        balance(&venue, usd()).total,
        d("10000") - d("150") - d("10000")
    );
    assert_eq!(balance(&venue, spy()).total, d("100"));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn an_exercised_put_without_the_shares_takes_the_underlying_below_zero() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let events = venue.advance_time(expiry());

    let spot = trades(&events)[1];
    assert_eq!(
        (spot.side, spot.price, spot.quantity),
        (Side::Sell, d(STRIKE), d("100"))
    );
    assert_eq!(
        balance(&venue, usd()).total,
        d("10000") - d("150") + d("10000")
    );
    let shares = balance(&venue, spy());
    assert_eq!((shares.total, shares.free), (d("-100"), d("-100")));
}

/// On a venue that lends, the shortfall of a put exercised without the shares is lent, as a
/// broker's margin loan: the base is borrowed, so its free balance stays at zero, the loan is owed
/// and counted as debt, and it accrues interest from then on like any other.
#[test]
fn an_exercised_put_without_the_shares_on_a_margin_venue_borrows_them() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        config.spot_margin = Some(
            SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow)
                .unwrap()
                .into(),
        );
    });
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let events = venue.advance_time(expiry());

    assert_eq!(trades(&events).len(), 2, "{events:?}");
    let shares = balance(&venue, spy());
    assert_eq!((shares.total, shares.free), (Decimal::ZERO, Decimal::ZERO));
    assert_eq!(venue.account.owed(&spy()), d("100"));
    assert_eq!(
        venue.account.loans().collect::<Vec<_>>(),
        vec![(&spy(), d("100"))]
    );
    assert_eq!(
        balance(&venue, usd()).total,
        d("10000") - d("150") + d("10000")
    );
}

/// A delivery cannot be refused, so it borrows shares the lender says nobody can short.
#[test]
fn an_exercised_put_borrows_shares_that_are_not_shortable() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        config.spot_margin = Some(
            SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow)
                .unwrap()
                .into(),
        );
    })
    .with_shortability(Arc::new(ShortabilityTable::new(
        Shortability::new().with_shortable(false),
    )));
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let events = venue.advance_time(expiry());

    assert_eq!(trades(&events).len(), 2, "{events:?}");
    assert_eq!(venue.account.borrowed(&spy()), d("100"));
}

#[test]
fn a_cash_settled_option_pays_its_intrinsic_value() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Cash, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price, trades[0].quantity),
        (TradeOrigin::Exercise, d("20"), d("1"))
    );
    // 10,000 less 150 of premium, plus 20 × 100 of intrinsic value.
    assert_eq!(
        balance(&venue, usd()).total,
        d("10000") - d("150") + d("2000")
    );
    assert_eq!(balance(&venue, spy()).total, Decimal::ZERO);
}

#[test]
fn settlement_values_the_underlying_as_it_stood_before_the_jump() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Cash, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    // The tick that carries the clock past expiry is after it, so it does not price it.
    let events = venue.apply_market(
        &spy_name(),
        MarketObservation::new(traded("150")),
        time(200),
    );

    let trades = trades(&events);
    assert_eq!(
        trades[0].price,
        d("20"),
        "settled at 120, not 150: {events:?}"
    );
    assert_eq!(trades[0].time_exchange, expiry());
}

#[test]
fn an_expiry_without_an_underlying_price_waits_for_one() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Cash, |_| {});
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(2),
    );
    buy(&mut venue, "1");

    let at_expiry = venue.advance_time(expiry());
    assert!(
        trades(&at_expiry).is_empty(),
        "no price, so nothing settles: {at_expiry:?}"
    );
    assert_eq!(option_position(&venue), Some(d("1")));

    let priced = venue.apply_market(
        &spy_name(),
        MarketObservation::new(traded("110")),
        time(150),
    );

    let trades = trades(&priced);
    assert_eq!(trades.len(), 1, "{priced:?}");
    assert_eq!(
        (trades[0].price, trades[0].time_exchange),
        (d("10"), time(150))
    );
    assert_eq!(option_position(&venue), None);
}

#[test]
fn expiry_retires_the_orders_still_working_on_the_option() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    let rested = venue.open_order(OrderRequestOpen {
        key: OrderKey {
            cid: ClientOrderId::new("resting"),
            ..option_request(Side::Buy, "1", None).key
        },
        state: RequestOpen::new(Side::Buy, Some(d("1")), d("1"), OrderKind::Limit, gtc()),
    });
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(balance(&venue, usd()).free, d("10000") - d("100"));

    let events = venue.advance_time(expiry());

    let retired = events
        .iter()
        .find_map(|event| match &event.kind {
            AccountEventKind::OrderSnapshot(order) => Some(&order.0),
            _ => None,
        })
        .expect("the resting order is retired");
    assert!(
        matches!(
            &retired.order.state,
            UnindexedOrderState::Inactive(InactiveOrderState::Expired(expired))
                if expired.reason == Some(EndReason::InstrumentExpired)
        ),
        "{:?}",
        retired.order.state
    );
    assert_eq!(
        balance(&venue, usd()).free,
        d("10000"),
        "its hold is released"
    );
}

#[test]
fn an_option_position_is_never_charged_a_holding_cost() {
    #[derive(Debug)]
    struct EverySecond;
    impl HoldingCostModel for EverySecond {
        fn next_boundary(&self, _: &InstrumentNameExchange, after: Timestamp) -> Option<Timestamp> {
            Some(Timestamp::from_second(after.as_second() + 1).unwrap())
        }
        fn charge(
            &self,
            _: &HeldPosition<'_>,
            _: Timestamp,
        ) -> Option<crate::holding_cost::HoldingCharge> {
            Some(crate::holding_cost::HoldingCharge::new(
                CashFlowKind::Funding {
                    rate: None,
                    position_quantity: None,
                },
                d("-1"),
            ))
        }
    }

    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {})
        .with_holding_costs(vec![Arc::new(EverySecond)]);
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let events = venue.advance_time(time(20));

    assert!(
        !events
            .iter()
            .any(|event| matches!(event.kind, AccountEventKind::CashFlow(_))),
        "{events:?}"
    );
}

#[test]
fn a_restored_venue_settles_a_held_option_at_its_expiry() {
    let (kind, settlement) = (OptionKind::Call, OptionSettlement::Cash);
    let mut original = driven_venue(kind, settlement, |_| {});
    feed(&mut original, "100", "1.5", time(2));
    buy(&mut original, "1");

    let mut restored = restored(&original, kind, settlement);
    assert_eq!(restored.next_deadline(), original.next_deadline());
    assert_eq!(restored.next_deadline(), Some(expiry()));

    // The market is not restored, so both are fed the same underlying price before expiry.
    for venue in [&mut original, &mut restored] {
        let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("110")), time(50));
    }
    let settled = original.advance_time(expiry());
    assert_eq!(trades(&settled).len(), 1, "{settled:?}");
    assert_eq!(restored.advance_time(expiry()), settled);
    assert_eq!(option_position(&restored), None);
}

#[test]
fn a_restored_venue_still_waits_to_settle_an_expiry_it_had_no_price_for() {
    let (kind, settlement) = (OptionKind::Call, OptionSettlement::Cash);
    let mut original = driven_venue(kind, settlement, |_| {});
    let _ = original.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(2),
    );
    buy(&mut original, "1");
    assert!(trades(&original.advance_time(expiry())).is_empty());

    let mut restored = restored(&original, kind, settlement);
    assert_eq!(option_position(&restored), Some(d("1")));

    let price = |venue: &mut SimulatedVenue| {
        venue.apply_market(
            &spy_name(),
            MarketObservation::new(traded("110")),
            time(150),
        )
    };
    let settled = price(&mut original);
    assert_eq!(trades(&settled).len(), 1, "{settled:?}");
    assert_eq!(price(&mut restored), settled);
    assert_eq!(option_position(&restored), None);
}

/// One option contract held long since `initial_state`, bought at 1.50.
pub(super) fn held_option()
-> InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange> {
    InstrumentAccountSnapshot {
        instrument: option_name(),
        orders: Vec::new(),
        orders_complete: false,
        position: PositionReport::Open(Position::new(
            d("1"),
            Some(d("1.5")),
            None,
            None,
            None,
            None,
            None,
            time(0),
        )),
        isolated: None,
    }
}

/// A good-till-cancelled limit order on `instrument`, identified by `cid`.
pub(super) fn limit(
    instrument: InstrumentNameExchange,
    side: Side,
    price: &str,
    quantity: &str,
    cid: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    OrderRequestOpen {
        key: OrderKey {
            cid: ClientOrderId::new(cid),
            ..request(instrument, side, quantity, None).key
        },
        state: RequestOpen::new(side, Some(d(price)), d(quantity), OrderKind::Limit, gtc()),
    }
}

#[test]
fn a_resting_buy_does_not_count_against_what_may_be_sold() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    let rested = venue.open_order(limit(option_name(), Side::Buy, "0.5", "1", "bid"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );

    let sale = venue.open_order(limit(option_name(), Side::Sell, "5", "1", "ask"));

    assert!(
        sale.response.state.is_accepted(),
        "a resting buy closes nothing: {:?}",
        sale.response.state
    );
}

#[test]
fn a_cash_settled_put_pays_its_intrinsic_value_on_every_contract() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Cash, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "2");
    feed(&mut venue, "90", "10", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price, trades[0].quantity),
        (TradeOrigin::Exercise, d("10"), d("2"))
    );
    // 10,000 less 2 × 1.50 × 100 of premium, plus 10 × 2 × 100 of intrinsic value.
    assert_eq!(
        balance(&venue, usd()).total,
        d("10000") - d("300") + d("2000")
    );
}

#[test]
fn an_option_exactly_at_the_money_expires_at_zero() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price),
        (TradeOrigin::Expiry, Decimal::ZERO)
    );
    assert_eq!(
        balance(&venue, spy()).total,
        Decimal::ZERO,
        "nothing delivered"
    );
}

#[test]
fn a_zero_underlying_price_is_no_price_to_settle_at() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Cash, |_| {});
    feed(&mut venue, "0", "1.5", time(2));
    buy(&mut venue, "1");

    let events = venue.advance_time(expiry());

    assert!(trades(&events).is_empty(), "{events:?}");
    assert_eq!(option_position(&venue), Some(d("1")));
}

/// An option held from `initial_state` that has already expired when the clock first moves
/// settles at the first price for its underlying, and only its own orders are retired: an order
/// resting on the underlying is left working.
#[test]
fn an_option_expired_before_the_clock_first_moves_settles_at_the_first_price() {
    let mut config = config("10000", FeeModelConfig::default());
    config.initial_state.instruments.push(held_option());
    let mut venue = SimulatedVenue::new_market_driven(
        &config,
        driven_instruments(OptionKind::Call, OptionSettlement::Cash),
    );

    assert!(trades(&venue.advance_time(time(150))).is_empty());
    let rested = venue.open_order(limit(spy_name(), Side::Buy, "1", "1", "spy-bid"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );

    let priced = venue.apply_market(
        &spy_name(),
        MarketObservation::new(traded("110")),
        time(160),
    );

    let trades = trades(&priced);
    assert_eq!(trades.len(), 1, "{priced:?}");
    assert_eq!(
        (trades[0].price, trades[0].time_exchange),
        (d("10"), time(160))
    );
    assert_eq!(option_position(&venue), None);
    assert_eq!(
        venue
            .account
            .orders_open()
            .map(|order| order.key.cid.clone())
            .collect::<Vec<_>>(),
        [ClientOrderId::new("spy-bid")],
        "the order on the underlying is still working"
    );
}

/// Dropping an option's untradeable prices keeps the trading state the observation reports, so a
/// status with no price still halts the option.
#[test]
fn an_option_observation_keeps_the_trading_state_it_reports() {
    let observation = MarketObservation::new(MarketSnapshot::default())
        .with_fresh(false)
        .with_trading(Some(VenueTradingState::Halted));

    assert_eq!(
        priced_only(observation).trading,
        Some(VenueTradingState::Halted)
    );
}

#[test]
fn an_option_observation_keeps_only_the_prices_it_can_trade_at() {
    let bar = |low: &str| Some(MarketBar::new(d("2"), d("3"), d(low), d("2.5")));
    let observed = |snapshot: MarketSnapshot, bar: Option<MarketBar>, fresh: bool| {
        let mut observation = MarketObservation::new(snapshot).with_bar(bar);
        observation.fresh = fresh;
        priced_only(observation)
    };
    let none = MarketSnapshot::default();

    assert_eq!(
        observed(none, bar("1"), true).bar,
        bar("1"),
        "a positive bar is kept"
    );
    assert_eq!(
        observed(none, bar("0"), true).bar,
        None,
        "a bar touching zero is dropped"
    );
    assert_eq!(observed(none, bar("-1"), true).bar, None);

    // Each price source alone keeps an observation fresh; none at all does not.
    let quoted = |bid: Option<&str>, ask: Option<&str>, last: Option<&str>| MarketSnapshot {
        best_bid: bid.map(d),
        best_ask: ask.map(d),
        last_price: last.map(d),
    };
    assert!(observed(none, bar("1"), true).fresh, "a bar alone");
    assert!(
        observed(quoted(Some("1"), None, None), None, true).fresh,
        "a bid alone"
    );
    assert!(
        observed(quoted(None, Some("1"), None), None, true).fresh,
        "an ask alone"
    );
    assert!(
        observed(quoted(None, None, Some("1")), None, true).fresh,
        "a last price alone"
    );
    assert!(!observed(quoted(Some("0"), Some("0"), Some("0")), bar("0"), true).fresh);
    assert!(
        !observed(quoted(Some("1"), Some("1"), Some("1")), bar("1"), false).fresh,
        "a stale observation stays stale"
    );
}

#[test]
fn an_option_without_a_spot_instrument_for_its_underlying_settles_only_by_lapsing() {
    // A market-driven venue listing the call alone, so nothing prices its underlying.
    let mut exercising = SimulatedVenue::new_market_driven(
        &config("1000", FeeModelConfig::default()),
        instruments_of(option_instrument(
            OptionKind::Call,
            OptionSettlement::Physical,
        )),
    );
    advance(&mut exercising, time(1));
    let _ = exercising.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(2),
    );
    buy(&mut exercising, "1");
    assert!(trades(&exercising.advance_time(time(200))).is_empty());
    assert_eq!(option_position(&exercising), Some(d("1")));

    // `priced_venue` lists the call alone too, and lapses.
    let mut lapsing = priced_venue("1000", FeeModelConfig::default());
    let _ = lapsing.open_order(option_request(Side::Buy, "1", market_prices("1.5")));
    let events = lapsing.advance_time(time(200));
    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price, trades[0].time_exchange),
        (TradeOrigin::Expiry, Decimal::ZERO, expiry())
    );
}

/// A long held since `initial_state` on an account listing no quote balance is paid its
/// settlement into a quote balance opened at zero.
#[test]
fn a_seeded_long_without_a_quote_balance_is_paid_into_a_new_one() {
    let mut config = config_from_balances(vec![], FeeModelConfig::default());
    config.initial_state.instruments.push(held_option());
    let mut venue = SimulatedVenue::new_market_driven(
        &config,
        driven_instruments(OptionKind::Call, OptionSettlement::Cash),
    );
    advance(&mut venue, time(1));
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("110")), time(50));

    let events = venue.advance_time(expiry());

    assert_eq!(trades(&events).len(), 1, "{events:?}");
    assert_eq!(balance(&venue, usd()).total, d("1000"), "10 × 1 × 100");
}

#[test]
fn a_snapshot_holding_a_cash_settled_call_short_is_refused() {
    let (kind, settlement) = (OptionKind::Call, OptionSettlement::Cash);
    let mut venue = driven_venue(kind, settlement, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    json["positions"][0][1]["quantity"] = serde_json::json!("-1");
    let refused = SimulatedVenue::from_snapshot(
        &config("10000", FeeModelConfig::default()),
        driven_instruments(kind, settlement),
        serde_json::from_value(json).unwrap(),
    );

    assert_eq!(
        refused.unwrap_err(),
        VenueRestoreError::OptionShortUnsecurable(option_name())
    );
}

/// The short check refuses only a negative quantity: a flat option position is not a short.
#[test]
fn a_snapshot_holding_a_flat_option_position_is_not_refused_as_a_short() {
    let (kind, settlement) = (OptionKind::Call, OptionSettlement::Cash);
    let mut venue = driven_venue(kind, settlement, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    json["positions"][0][1]["quantity"] = serde_json::json!("0");
    let restored = SimulatedVenue::from_snapshot(
        &config("10000", FeeModelConfig::default()),
        driven_instruments(kind, settlement),
        serde_json::from_value(json).unwrap(),
    );

    assert!(restored.is_ok(), "{:?}", restored.err());
}

/// A market input can carry the clock past an expiry before the driver's next `advance_time`, and
/// an order placed then is refused all the same.
#[test]
fn an_order_after_a_market_input_crossed_the_expiry_is_refused() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(2),
    );
    buy(&mut venue, "1");
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(150),
    );

    let outcome = venue.open_order(option_request(Side::Buy, "1", None));

    assert!(
        matches!(
            outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::InstrumentInvalid(..)
            )))
        ),
        "{:?}",
        outcome.response.state
    );
}

/// A request-priced venue has no market feed, so under `Exercise` it refuses an option buy it could
/// never settle, but still sells a long it was seeded with.
#[test]
fn a_request_priced_venue_that_exercises_refuses_an_option_buy() {
    let mut config = config("1000", FeeModelConfig::default());
    config.initial_state.instruments.push(held_option());
    let mut venue = SimulatedVenue::new(
        &config,
        instruments_of(option_instrument(
            OptionKind::Call,
            OptionSettlement::Physical,
        )),
    );
    advance(&mut venue, time(1));

    let bought = venue.open_order(option_request(Side::Buy, "1", market_prices("1.5")));
    match &bought.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OrderRejected(reason),
        ))) => {
            assert!(reason.contains("LongOptionExpiry::Lapse"), "{reason}");
        }
        other => panic!("the buy must be refused: {other:?}"),
    }
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(balance(&venue, usd()).total, d("1000"));

    let sold = venue.open_order(option_request(Side::Sell, "1", market_prices("2")));
    assert!(
        sold.response.state.is_accepted(),
        "{:?}",
        sold.response.state
    );
    assert_eq!(option_position(&venue), None);
}

/// A lapsing long already expired when the clock first moves needs no price: it lapses at zero
/// in that very move, though nothing ever prices its underlying.
#[test]
fn a_lapsing_option_expired_before_the_clock_first_moves_lapses_without_a_price() {
    let mut config = config("10000", FeeModelConfig::default());
    config.long_option_expiry = LongOptionExpiry::Lapse;
    config.initial_state.instruments.push(held_option());
    let mut venue = SimulatedVenue::new_market_driven(
        &config,
        driven_instruments(OptionKind::Call, OptionSettlement::Cash),
    );

    let events = venue.advance_time(time(150));

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].origin, trades[0].price, trades[0].time_exchange),
        (TradeOrigin::Expiry, Decimal::ZERO, time(150))
    );
    assert_eq!(option_position(&venue), None);
}

// -------------------------------------------------------------------------------------------
// Secured shorts: collateral held while a short is open, released on buyback, spent or released
// at expiry.
// -------------------------------------------------------------------------------------------

/// A bar's spread is measured at its close, so around the open, which prices a held order, it can
/// put the bid at or below zero. For an option that is no bid, so a held sell has no one to sell to
/// and is cancelled, whichever model prices it, rather than filled below zero or at the bare open.
#[test]
fn a_held_option_sell_is_cancelled_where_the_bars_spread_leaves_no_positive_bid() {
    let models = [
        SimFillConfig::BidAsk(BidAskFillModel),
        SimFillConfig::LastPrice(LastPriceFillModel),
        SimFillConfig::Midpoint(MidpointFillModel),
    ];
    for model in models {
        for spread in ["0.40", "0.10"] {
            let (mut venue, bar) = venue_long_an_option(model, Some(spread));
            let outcome = venue.open_order(option_request(Side::Sell, "1", None));
            assert!(venue.account.orders().holds(&option_name()), "{outcome:?}");
            let before = totals(&venue, usd());

            let events = venue.apply_market(&option_name(), bar, time(4));

            let case = format!("{model:?} with spread {spread}");
            assert!(trades(&events).is_empty(), "{case}: {events:?}");
            match &order_of(events.last().unwrap()).state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    assert_eq!(cancelled.reason, Some(EndReason::Unpriceable), "{case}");
                }
                other => panic!("{case}: expected a cancel, got: {other:?}"),
            }
            assert_eq!(totals(&venue, usd()), before, "{case}");
            assert_eq!(option_position(&venue), Some(d("1")), "{case}");
        }
    }
}

/// What a held option order still trades at beside the case above: a bid above zero, the open where
/// the bar has no spread, and for a buy where there is no bid, the ask, or the open under the model
/// that reads the last price.
#[test]
fn a_held_option_order_fills_where_the_bar_gives_its_side_a_price() {
    let bid_ask = SimFillConfig::BidAsk(BidAskFillModel);
    let midpoint = SimFillConfig::Midpoint(MidpointFillModel);
    let last_price = SimFillConfig::LastPrice(LastPriceFillModel);
    for (model, side, spread, expected) in [
        (bid_ask, Side::Sell, Some("0.08"), "0.01"),
        (bid_ask, Side::Sell, None, "0.05"),
        (bid_ask, Side::Buy, Some("0.40"), "0.25"),
        (midpoint, Side::Buy, Some("0.40"), "0.25"),
        (midpoint, Side::Buy, Some("0.08"), "0.05"),
        (last_price, Side::Buy, Some("0.40"), "0.05"),
    ] {
        let (mut venue, bar) = venue_long_an_option(model, spread);
        let _ = venue.open_order(option_request(side, "1", None));

        let events = venue.apply_market(&option_name(), bar, time(4));

        let trades = trades(&events);
        assert_eq!(
            trades.len(),
            1,
            "a {side:?} under {model:?} with spread {spread:?}: {events:?}"
        );
        assert_eq!(
            trades[0].price,
            d(expected),
            "a {side:?} under {model:?} with spread {spread:?}"
        );
    }
}

/// A limit order held on a stale market meets the same market: with no bid there is no midpoint, so
/// a buy fills at the ask.
#[test]
fn a_held_option_limit_buy_fills_at_the_ask_where_the_bars_spread_leaves_no_positive_bid() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
        config.fill_model = SimFillConfig::Midpoint(MidpointFillModel);
        config.stale_market = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        };
    });
    let bar = MarketBar::new(d("0.05"), d("0.25"), d("0.05"), d("0.20"))
        .with_period(Duration::from_secs(1));
    let plain = MarketObservation::new(traded("0.20")).with_bar(Some(bar));
    let _ = venue.apply_market(&option_name(), plain, time(2));
    advance(&mut venue, time(13));
    let _ = venue.open_order(limit(option_name(), Side::Buy, "0.30", "1", "waiting"));
    assert!(venue.account.orders().holds(&option_name()));

    let spread = Some(d("0.40"));
    let fresh = MarketObservation::new(MarketSnapshot::from_price_and_spread(d("0.20"), spread))
        .with_bar(Some(bar.with_spread(spread)));
    let events = venue.apply_market(&option_name(), fresh, time(14));

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(trades[0].price, d("0.25"));
}

/// An option's bar dropped for its prices was still the last bar. One of another timeframe does not
/// move where the next bar began, so an order that arrived partway through that trades at its close.
#[test]
fn a_bar_dropped_for_its_prices_does_not_move_where_the_next_bar_of_another_timeframe_began() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    });
    let bar = |seconds, open, low, close| {
        let bar = MarketBar::new(d(open), d("5"), d(low), d(close))
            .with_period(Duration::from_secs(seconds));
        MarketObservation::new(traded(close)).with_bar(Some(bar))
    };
    let _ = venue.apply_market(&option_name(), bar(10, "2", "2", "2"), time(10));
    advance(&mut venue, time(14));
    let mut held = option_request(Side::Buy, "1", None);
    held.state.time_in_force = gtc();
    assert!(venue.open_order(held).response.state.is_accepted());
    // It trades at no price of zero, so this bar releases nothing.
    let dropped = venue.apply_market(&option_name(), bar(1, "2", "0", "2"), time(15));
    assert!(trades(&dropped).is_empty());

    let events = venue.apply_market(&option_name(), bar(10, "3", "2", "4"), time(20));
    assert_eq!(trades(&events)[0].price, d("4"));
}

/// A venue that holds market orders for the next bar and is long one option at `time(3)`, and the
/// next bar to feed it: open 0.05, close 0.20, with `spread` at its close.
fn venue_long_an_option(
    model: SimFillConfig,
    spread: Option<&str>,
) -> (SimulatedVenue, MarketObservation) {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
        config.fill_model = model;
    });
    let bar = MarketBar::new(d("0.05"), d("0.25"), d("0.05"), d("0.20"));
    let plain = MarketObservation::new(traded("0.20")).with_bar(Some(bar));
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(2));
    let _ = venue.apply_market(&option_name(), plain, time(2));
    buy(&mut venue, "1");
    let _ = venue.apply_market(&option_name(), plain, time(3));
    assert_eq!(option_position(&venue), Some(d("1")));

    // The snapshot a driver sends beside the bar: the close, with the spread around it.
    let spread = spread.map(d);
    let next = MarketObservation::new(MarketSnapshot::from_price_and_spread(d("0.20"), spread))
        .with_bar(Some(bar.with_spread(spread)));
    (venue, next)
}

/// Sets the account's opening balances to `usd` and `spy`.
pub(super) fn funds(usd_balance: &str, spy_balance: &str) -> impl FnOnce(&mut MockExecutionConfig) {
    let balances = vec![funded(usd(), d(usd_balance)), funded(spy(), d(spy_balance))];
    move |config| config.initial_state.balances = balances
}

/// Sells `quantity` of the option on a market-driven venue, asserting it fills.
pub(super) fn sell(venue: &mut SimulatedVenue, quantity: &str) -> Vec<UnindexedAccountEvent> {
    let outcome = venue.open_order(option_request(Side::Sell, quantity, None));
    assert!(
        outcome.response.state.is_accepted(),
        "the sale should fill: {:?}",
        outcome.response.state
    );
    outcome.events
}

/// What [`SimulatedVenue::collateral_held`] reports for a short holding `amount` of `asset`.
pub(super) fn collateral(asset: AssetNameExchange, amount: &str) -> Option<Collateral> {
    Some(Collateral {
        asset,
        amount: d(amount),
    })
}

pub(super) fn totals(venue: &SimulatedVenue, asset: AssetNameExchange) -> (Decimal, Decimal) {
    let balance = balance(venue, asset);
    (balance.total, balance.free)
}

fn snapshots_of(events: &[UnindexedAccountEvent], asset: &AssetNameExchange) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(
                &event.kind,
                AccountEventKind::BalanceSnapshot(balance) if balance.0.asset == *asset
            )
        })
        .count()
}

#[test]
fn a_short_put_receives_its_premium_and_holds_its_strike() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));

    sell(&mut venue, "1");

    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(
        totals(&venue, usd()),
        (d("10150"), d("150")),
        "1.5 × 100 received, 100 × 100 held"
    );
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(usd(), "10000")
    );
}

#[test]
fn a_short_put_pays_its_fee_out_of_the_premium() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("20000", "0")(config);
        config.fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("0.65"),
        });
    });
    feed(&mut venue, "100", "1.5", time(2));

    sell(&mut venue, "2");

    assert_eq!(
        totals(&venue, usd()),
        (d("20000") + d("300") - d("1.3"), d("300") - d("1.3")),
        "2 × 1.5 × 100 less 2 × 0.65 received, 20000 held"
    );
}

#[test]
fn a_short_put_the_free_cash_does_not_cover_is_refused_under_the_strike_rule() {
    let mut venue = driven_venue(
        OptionKind::Put,
        OptionSettlement::Physical,
        funds("9999", "0"),
    );
    feed(&mut venue, "100", "1.5", time(2));

    let outcome = venue.open_order(option_request(Side::Sell, "1", None));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::BalanceInsufficient(Some(asset), _)
            ))) if *asset == usd()
        ),
        "the premium does not count towards the strike: {:?}",
        outcome.response.state
    );
    assert_eq!(totals(&venue, usd()), (d("9999"), d("9999")));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn under_strike_less_premium_the_premium_counts_towards_the_strike() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("9850", "0")(config);
        config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
    });
    feed(&mut venue, "100", "1.5", time(2));

    sell(&mut venue, "1");

    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(usd(), "10000")
    );

    let short = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("9849", "0")(config);
        config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
    });
    let mut short = short;
    feed(&mut short, "100", "1.5", time(2));
    let refused = short.open_order(option_request(Side::Sell, "1", None));
    assert!(
        !refused.response.state.is_accepted(),
        "9849 and the 150 premium are short of 10000"
    );
}

#[test]
fn a_covered_call_holds_the_shares_it_would_deliver() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("0", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));

    let events = sell(&mut venue, "1");

    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
    assert_eq!(totals(&venue, usd()), (d("150"), d("150")));
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(spy(), "100")
    );
    assert_eq!(snapshots_of(&events, &spy()), 1, "{events:?}");
    assert_eq!(snapshots_of(&events, &usd()), 1, "{events:?}");

    let spot_sale = venue.open_order(request(spy_name(), Side::Sell, "1", market_prices("100")));
    assert!(
        !spot_sale.response.state.is_accepted(),
        "the shares covering the call are held"
    );
}

#[test]
fn a_short_call_without_the_shares_is_refused() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("100000", "99"),
    );
    feed(&mut venue, "100", "1.5", time(2));

    let outcome = venue.open_order(option_request(Side::Sell, "1", None));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::BalanceInsufficient(Some(asset), _)
            ))) if *asset == spy()
        ),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(option_position(&venue), None);
}

#[test]
fn a_short_cash_settled_call_is_refused() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Cash, funds("0", "1000"));
    feed(&mut venue, "100", "1.5", time(2));

    let outcome = venue.open_order(option_request(Side::Sell, "1", None));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::OrderRejected(reason)
            ))) if reason.contains("cash-settled call")
        ),
        "{:?}",
        outcome.response.state
    );
}

#[test]
fn a_short_on_a_request_priced_venue_is_refused() {
    let mut venue = priced_venue("1000000", FeeModelConfig::default());

    let outcome = venue.open_order(option_request(Side::Sell, "1", market_prices("1.5")));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::OrderRejected(reason)
            ))) if reason.contains("RequestPriced")
        ),
        "{:?}",
        outcome.response.state
    );
}

#[test]
fn buying_a_short_put_back_releases_its_strike() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "105", "1", time(3));

    buy(&mut venue, "1");

    assert_eq!(option_position(&venue), None);
    assert_eq!(
        totals(&venue, usd()),
        (d("10050"), d("10050")),
        "150 received, 100 paid back, the strike released"
    );
    assert_eq!(venue.collateral_held(&option_name()), None);
}

#[test]
fn buying_part_of_a_short_back_releases_its_share() {
    let mut venue = driven_venue(
        OptionKind::Put,
        OptionSettlement::Physical,
        funds("20000", "0"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "2");
    feed(&mut venue, "105", "1", time(3));

    buy(&mut venue, "1");

    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(usd(), "10000")
    );
    assert_eq!(totals(&venue, usd()), (d("20200"), d("10200")));
}

#[test]
fn buying_a_covered_call_back_releases_the_shares_and_restates_them() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("1000", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "105", "6", time(3));

    let outcome = venue.open_order(option_request(Side::Buy, "1", None));

    assert!(outcome.response.state.is_accepted());
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(totals(&venue, usd()), (d("550"), d("550")));
    assert_eq!(
        snapshots_of(&outcome.events, &spy()),
        1,
        "{:?}",
        outcome.events
    );
}

#[test]
fn a_buyback_the_account_cannot_pay_for_keeps_the_collateral_held() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("0", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "130", "31", time(3));

    let outcome = venue.open_order(option_request(Side::Buy, "1", None));

    assert!(
        !outcome.response.state.is_accepted(),
        "3100 to pay, 150 free"
    );
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
    assert_eq!(option_position(&venue), Some(d("-1")));
}

/// As above, but with `free` charged below zero while the short is open, as a holding cost the
/// account cannot cover leaves it. Holding the collateral again after the refused buyback must not
/// be refused for the shortfall: the buyback is refused and the collateral stays held.
#[test]
fn a_refused_buyback_with_free_below_zero_keeps_the_collateral_held() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    assert_eq!(totals(&venue, usd()), (d("10150"), d("150")));

    let _ = venue.account.charge(&usd(), d("-10100"), Timestamp::MIN);
    assert_eq!(
        totals(&venue, usd()),
        (d("50"), d("-9950")),
        "the charge overdraws free"
    );
    feed(&mut venue, "100", "1", time(3));

    let outcome = venue.open_order(option_request(Side::Buy, "1", None));

    assert!(
        matches!(
            &outcome.response.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::BalanceInsufficient(Some(asset), _)
            ))) if *asset == usd()
        ),
        "100 to pay, 50 in the account: {:?}",
        outcome.response.state
    );
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert_eq!(
        totals(&venue, usd()),
        (d("50"), d("-9950")),
        "the collateral is held again on top of the overdrawn free"
    );
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(usd(), "10000")
    );
    assert_eq!(option_position(&venue), Some(d("-1")));
}

#[test]
fn a_resting_sale_to_open_reserves_its_collateral_until_it_fills() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));

    let rested = venue.open_order(limit(option_name(), Side::Sell, "2", "1", "ask"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));
    assert_eq!(option_position(&venue), None);

    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("2.5")),
        time(3),
    );

    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(
        totals(&venue, usd()),
        (d("10200"), d("200")),
        "filled at its limit of 2"
    );
}

/// A resting sale that opens a short holds its collateral, and a capped part of it posts the
/// collateral of the short it has opened while the rest stays held: the parts end where the sale
/// filled whole does.
#[test]
fn the_parts_of_a_resting_sale_to_open_post_their_collateral_and_hold_the_rest() {
    let driven = |liquidity: RestingLiquidity| {
        let mut venue = driven_venue(
            OptionKind::Put,
            OptionSettlement::Physical,
            |config: &mut MockExecutionConfig| {
                funds("30000", "0")(config);
                config.resting_liquidity = liquidity;
            },
        );
        feed(&mut venue, "100", "1.5", time(2));
        let rested = venue.open_order(limit(option_name(), Side::Sell, "2", "3", "ask"));
        assert!(
            rested.response.state.is_accepted(),
            "{:?}",
            rested.response.state
        );
        assert_eq!(totals(&venue, usd()), (d("30000"), Decimal::ZERO));
        venue
    };
    let print = |venue: &mut SimulatedVenue, size: &str, at: i64| {
        let trade = MarketTrade::new(d("2.5")).with_size(Some(d(size)));
        venue.apply_market(
            &option_name(),
            MarketObservation::new(traded("2.5")).with_trade(Some(trade)),
            time(at),
        )
    };

    let mut whole = driven(RestingLiquidity::Unlimited);
    let _ = print(&mut whole, "0.1", 3);
    assert_eq!(option_position(&whole), Some(d("-3")));

    let mut parts = driven(RestingLiquidity::Capped {
        bar_share: BarShare::new(d("0.1")).unwrap(),
    });
    let events = print(&mut parts, "1", 3);
    assert_eq!(trades(&events).len(), 1);
    assert_eq!(option_position(&parts), Some(d("-1")));
    assert_eq!(
        totals(&parts, usd()),
        (d("30200"), d("200")),
        "the premium of one at its limit of 2, the collateral of the short it opened posted, and \
         the collateral of the 2 still to sell held"
    );

    let events = print(&mut parts, "5", 4);
    assert_eq!(trades(&events).len(), 1);
    assert_eq!(option_position(&parts), option_position(&whole));
    assert_eq!(totals(&parts, usd()), totals(&whole, usd()));
    assert_eq!(
        parts.collateral_held(&option_name()),
        whole.collateral_held(&option_name())
    );
}

#[test]
fn cancelling_a_resting_sale_to_open_releases_its_collateral() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("0", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    let rested = venue.open_order(limit(option_name(), Side::Sell, "2", "1", "ask"));
    assert!(rested.response.state.is_accepted());
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));

    let cancelled = venue.cancel_order(OrderRequestCancel {
        key: limit(option_name(), Side::Sell, "2", "1", "ask").key,
        state: RequestCancel { id: None },
    });
    assert!(cancelled.response.state.is_ok());

    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
}

#[test]
fn under_strike_less_premium_a_resting_sale_holds_the_strike_less_its_premium_at_the_limit() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("9850", "0")(config);
        config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
    });
    feed(&mut venue, "100", "1", time(2));

    let rested = venue.open_order(limit(option_name(), Side::Sell, "1.5", "1", "ask"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(totals(&venue, usd()), (d("9850"), Decimal::ZERO));

    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.6")),
        time(3),
    );

    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));
}

#[test]
fn a_resting_buyback_of_a_short_put_holds_nothing_its_release_pays_for() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");

    let rested = venue.open_order(limit(option_name(), Side::Buy, "1", "1", "bid"));

    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(
        totals(&venue, usd()),
        (d("10150"), d("150")),
        "the strike it will release pays its 100"
    );
}

#[test]
fn a_sale_beyond_the_long_closes_it_and_opens_a_short() {
    let mut venue = driven_venue(
        OptionKind::Put,
        OptionSettlement::Physical,
        funds("30000", "0"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    sell(&mut venue, "3");

    assert_eq!(option_position(&venue), Some(d("-2")));
    assert_eq!(
        totals(&venue, usd()),
        (d("30000") - d("150") + d("450"), d("30300") - d("20000"))
    );
}

#[test]
fn a_call_sale_filled_in_part_that_closes_a_long_and_rests_a_short_holds_the_shares() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("1000", "100")(config);
        config.fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("0.65"),
        });
    });
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(book("1.5", "1.6"))
            .with_depth(MarketDepth::new(Some(d("1")), Some(d("1")))),
        time(3),
    );

    let outcome = venue.open_order(limit(option_name(), Side::Sell, "1.5", "2", "ask"));

    assert!(
        outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(option_position(&venue), None, "the fill closed the long");
    assert_eq!(
        totals(&venue, spy()),
        (d("100"), Decimal::ZERO),
        "the remainder would open a short, so it holds the shares, and the fill's fee is not \
         charged in them"
    );
    assert_eq!(
        totals(&venue, usd()),
        (d("998.70"), d("998.70")),
        "150 + 0.65 paid for the long, 150 − 0.65 received for closing it"
    );
}

#[test]
fn a_covered_call_receives_its_premium_less_the_fee() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("0", "100")(config);
        config.fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("0.65"),
        });
    });
    feed(&mut venue, "100", "1.5", time(2));

    sell(&mut venue, "1");

    assert_eq!(totals(&venue, usd()), (d("149.35"), d("149.35")));
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
}

#[test]
fn a_sale_closing_a_long_call_moves_no_shares() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("1000", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let events = sell(&mut venue, "1");

    assert_eq!(snapshots_of(&events, &spy()), 0, "{events:?}");
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(venue.collateral_held(&option_name()), None);
}

#[test]
fn a_put_sale_filled_in_part_holds_the_strike_for_both_the_fill_and_the_remainder() {
    let mut venue = driven_venue(
        OptionKind::Put,
        OptionSettlement::Physical,
        funds("30000", "0"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(book("1.5", "1.6"))
            .with_depth(MarketDepth::new(Some(d("1")), Some(d("1")))),
        time(3),
    );

    let outcome = venue.open_order(limit(option_name(), Side::Sell, "1.5", "2", "ask"));

    assert!(
        outcome.response.state.is_accepted(),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(
        totals(&venue, usd()),
        (d("30150"), d("10150")),
        "150 received; 10000 held by the short, 10000 by the resting sale"
    );
}

#[test]
fn a_resting_sale_behind_one_that_closes_the_long_holds_the_shares_of_the_short_it_opens() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("1000", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");

    let closing = venue.open_order(limit(option_name(), Side::Sell, "2", "1", "ask"));
    assert!(
        closing.response.state.is_accepted(),
        "{:?}",
        closing.response.state
    );
    assert_eq!(
        totals(&venue, spy()),
        (d("100"), d("100")),
        "it only closes the long"
    );

    let opening = venue.open_order(limit(option_name(), Side::Sell, "2", "1", "ask2"));
    assert!(
        opening.response.state.is_accepted(),
        "{:?}",
        opening.response.state
    );
    assert_eq!(
        totals(&venue, spy()),
        (d("100"), Decimal::ZERO),
        "once the first fills, this one opens a short, so it holds the shares from now"
    );

    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("2.1")),
        time(3),
    );

    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
    assert_eq!(
        venue.collateral_held(&option_name()),
        collateral(spy(), "100")
    );
}

#[test]
fn a_resting_buy_behind_one_that_buys_the_short_back_holds_the_premium_of_the_long_it_opens() {
    let mut venue = driven_venue(
        OptionKind::Put,
        OptionSettlement::Physical,
        funds("10200", "0"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    assert_eq!(totals(&venue, usd()), (d("10350"), d("350")));

    let buyback = venue.open_order(limit(option_name(), Side::Buy, "1", "1", "bid"));
    assert!(
        buyback.response.state.is_accepted(),
        "{:?}",
        buyback.response.state
    );
    assert_eq!(
        totals(&venue, usd()),
        (d("10350"), d("350")),
        "the strike it releases pays for it"
    );

    let opening = venue.open_order(limit(option_name(), Side::Buy, "1", "1", "bid2"));
    assert!(
        opening.response.state.is_accepted(),
        "{:?}",
        opening.response.state
    );
    assert_eq!(
        totals(&venue, usd()),
        (d("10350"), d("250")),
        "once the first fills, this one opens a long, so it holds its 100 premium"
    );
}

#[test]
fn a_resting_covered_call_whose_fee_exceeds_its_premium_is_cancelled_at_its_fill_without_the_quote()
{
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("0", "100")(config);
        config.fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("2"),
        });
    });
    feed(&mut venue, "100", "0.005", time(2));

    let rested = venue.open_order(limit(option_name(), Side::Sell, "0.01", "1", "ask"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(
        totals(&venue, spy()),
        (d("100"), Decimal::ZERO),
        "it holds the shares, and not the 1 of quote its fee exceeds its premium by"
    );

    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("0.02")),
        time(3),
    );

    assert!(venue.orders_open(&[]).unwrap().is_empty());
    assert_eq!(option_position(&venue), None);
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(totals(&venue, usd()), (Decimal::ZERO, Decimal::ZERO));
}

#[test]
fn an_out_of_the_money_short_put_expires_and_releases_its_strike() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "120", "0.01", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].side, trades[0].price, trades[0].origin),
        (Side::Buy, Decimal::ZERO, TradeOrigin::Expiry)
    );
    assert_eq!(totals(&venue, usd()), (d("10150"), d("10150")));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn an_assigned_short_put_buys_the_shares_with_the_strike_it_held() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 2, "{events:?}");
    assert_eq!(
        (trades[0].side, trades[0].price, trades[0].origin),
        (Side::Buy, Decimal::ZERO, TradeOrigin::Assignment)
    );
    assert_eq!(
        (
            trades[1].instrument.clone(),
            trades[1].side,
            trades[1].price,
            trades[1].quantity,
            trades[1].origin
        ),
        (
            spy_name(),
            Side::Buy,
            d(STRIKE),
            d("100"),
            TradeOrigin::Assignment
        )
    );
    assert_eq!(totals(&venue, usd()), (d("150"), d("150")));
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(option_position(&venue), None);
}

#[test]
fn an_assigned_covered_call_delivers_the_shares_it_held() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("0", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(
        (trades[1].side, trades[1].price, trades[1].quantity),
        (Side::Sell, d(STRIKE), d("100"))
    );
    assert_eq!(totals(&venue, spy()), (Decimal::ZERO, Decimal::ZERO));
    assert_eq!(totals(&venue, usd()), (d("10150"), d("10150")));
}

#[test]
fn an_out_of_the_money_covered_call_expires_and_releases_the_shares() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("0", "100"),
    );
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "90", "0.01", time(50));

    let _ = venue.advance_time(expiry());

    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
}

#[test]
fn an_assigned_cash_settled_put_pays_its_intrinsic_value_out_of_the_strike_it_held() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Cash, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let events = venue.advance_time(expiry());

    let trades = trades(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(
        (trades[0].side, trades[0].price, trades[0].origin),
        (Side::Buy, d("20"), TradeOrigin::Assignment)
    );
    assert_eq!(totals(&venue, usd()), (d("8150"), d("8150")));
}

#[test]
fn a_short_is_assigned_even_when_longs_lapse() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        config.long_option_expiry = LongOptionExpiry::Lapse;
    });
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    feed(&mut venue, "80", "20", time(50));

    let _ = venue.advance_time(expiry());

    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
}

#[test]
fn a_short_without_an_underlying_price_waits_for_one_holding_its_collateral() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        config.long_option_expiry = LongOptionExpiry::Lapse;
    });
    let _ = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1.5")),
        time(2),
    );
    sell(&mut venue, "1");

    let events = venue.advance_time(expiry());

    assert!(trades(&events).is_empty(), "{events:?}");
    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(totals(&venue, usd()), (d("10150"), d("150")));

    let events = venue.apply_market(&spy_name(), MarketObservation::new(traded("80")), time(101));

    assert_eq!(trades(&events).len(), 2, "{events:?}");
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
}

/// One option contract held short since `initial_state`, sold at 1.50.
fn held_short() -> InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange>
{
    let mut held = held_option();
    held.position = PositionReport::Open(Position::new(
        d("-1"),
        Some(d("1.5")),
        None,
        None,
        None,
        None,
        None,
        time(0),
    ));
    held
}

#[test]
fn a_seeded_short_holds_its_collateral_out_of_the_seeded_balance() {
    let mut config = config("10500", FeeModelConfig::default());
    config.initial_state.instruments.push(held_short());

    let venue = SimulatedVenue::new_market_driven(
        &config,
        driven_instruments(OptionKind::Put, OptionSettlement::Physical),
    );

    assert_eq!(totals(&venue, usd()), (d("10500"), d("500")));
    assert_eq!(option_position(&venue), Some(d("-1")));
}

#[test]
fn a_seeded_short_the_seeded_balance_does_not_cover_is_refused() {
    let mut config = config("9999", FeeModelConfig::default());
    config.initial_state.instruments.push(held_short());

    let refused = SimulatedVenue::try_new_market_driven(
        &config,
        driven_instruments(OptionKind::Put, OptionSettlement::Physical),
    );

    assert_eq!(
        refused.err(),
        Some(VenueConfigError::OptionCollateralNotCovered {
            instrument: option_name(),
            quantity: d("-1"),
            asset: usd(),
            amount: d("10000"),
            free: d("9999"),
        })
    );
}

#[test]
fn a_seeded_short_cash_settled_call_is_refused() {
    let mut config = config("1000000", FeeModelConfig::default());
    config.initial_state.instruments.push(held_short());

    let refused = SimulatedVenue::try_new_market_driven(
        &config,
        driven_instruments(OptionKind::Call, OptionSettlement::Cash),
    );

    assert_eq!(
        refused.err(),
        Some(VenueConfigError::OptionShortUnsecurable(option_name()))
    );
}

/// Only a cash-settled call is unsecurable: a physically settled call is secured by the
/// underlying, and a cash-settled put by cash.
#[test]
fn a_seeded_short_call_or_cash_settled_put_is_secured() {
    for (kind, settlement) in [
        (OptionKind::Call, OptionSettlement::Physical),
        (OptionKind::Put, OptionSettlement::Cash),
    ] {
        let mut config = config_from_balances(
            vec![funded(usd(), d("1000000")), funded(spy(), d("100"))],
            FeeModelConfig::default(),
        );
        config.initial_state.instruments.push(held_short());

        let built =
            SimulatedVenue::try_new_market_driven(&config, driven_instruments(kind, settlement));

        assert!(built.is_ok(), "{kind:?} {settlement:?}: {:?}", built.err());
    }
}

#[test]
fn a_seeded_short_without_a_balance_of_its_collateral_asset_is_refused() {
    let mut config = config_from_balances(vec![funded(spy(), d("100"))], FeeModelConfig::default());
    config.initial_state.instruments.push(held_short());

    let refused = SimulatedVenue::try_new_market_driven(
        &config,
        driven_instruments(OptionKind::Put, OptionSettlement::Physical),
    );

    assert_eq!(
        refused.err(),
        Some(VenueConfigError::OptionCollateralNotHeld {
            instrument: option_name(),
            quantity: d("-1"),
            asset: usd(),
            amount: d("10000"),
        })
    );
}

/// A buy is measured as if the buys already resting filled first, so one that closes only what
/// they would not is refused on a request-priced venue that exercises, as opening a long. Such a
/// venue rests no order of its own; this one is seeded.
#[test]
fn a_request_priced_venue_that_exercises_counts_resting_buys_against_the_short() {
    let mut config = config("10000", FeeModelConfig::default());
    config.initial_state.instruments.push(held_short());
    let mut venue = SimulatedVenue::new(
        &config,
        instruments_of(option_instrument(
            OptionKind::Put,
            OptionSettlement::Physical,
        )),
    );
    venue.account = AccountState::new(
        venue
            .account
            .balances()
            .cloned()
            .map(|balance| (balance.asset.clone(), balance))
            .collect(),
        {
            let mut book = OpenOrders::default();
            book.insert(RestingOrder::new(
                Order {
                    key: OrderKey {
                        exchange: EXCHANGE,
                        instrument: option_name(),
                        strategy: StrategyId::new("test"),
                        cid: ClientOrderId::new("resting"),
                    },
                    side: Side::Buy,
                    price: Some(d("0.5")),
                    quantity: d("1"),
                    kind: OrderKind::Limit,
                    time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                    state: Open {
                        id: VenueOrderId::Assigned(OrderId::new("resting")),
                        time_exchange: time(0),
                        filled_quantity: Decimal::ZERO,
                    },
                },
                None,
            ))
            .unwrap();
            book
        },
        Default::default(),
        Vec::new(),
    );
    advance(&mut venue, time(1));

    let bought = venue.open_order(option_request(Side::Buy, "1", market_prices("1.5")));

    match &bought.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OrderRejected(reason),
        ))) => {
            assert!(reason.contains("LongOptionExpiry::Lapse"), "{reason}");
        }
        other => panic!("the resting buy already buys the short back: {other:?}"),
    }
    assert_eq!(option_position(&venue), Some(d("-1")));
}

#[test]
fn a_restored_short_keeps_its_collateral_and_is_assigned_at_expiry() {
    let (kind, settlement) = (OptionKind::Put, OptionSettlement::Physical);
    let mut venue = driven_venue(kind, settlement, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");

    let mut restored = restored(&venue, kind, settlement);

    assert_eq!(totals(&restored, usd()), (d("10150"), d("150")));
    feed(&mut restored, "80", "20", time(50));
    let _ = restored.advance_time(expiry());
    assert_eq!(totals(&restored, spy()), (d("100"), d("100")));
    assert_eq!(totals(&restored, usd()), (d("150"), d("150")));
}

#[test]
fn a_snapshot_whose_balance_does_not_hold_the_collateral_is_refused() {
    let (kind, settlement) = (OptionKind::Put, OptionSettlement::Physical);
    let mut venue = driven_venue(kind, settlement, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");

    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    for balance in json["account"]["balances"].as_array_mut().unwrap() {
        if balance["asset"] == "usd" {
            balance["balance"]["free"] = balance["balance"]["total"].clone();
        }
    }
    let refused = SimulatedVenue::from_snapshot(
        &config("10000", FeeModelConfig::default()),
        driven_instruments(kind, settlement),
        serde_json::from_value(json).unwrap(),
    );

    assert_eq!(
        refused.unwrap_err(),
        VenueRestoreError::OptionCollateralNotHeld {
            asset: usd(),
            required: d("10000"),
            held: Decimal::ZERO,
        }
    );
}

#[test]
fn a_snapshot_whose_balance_holds_the_collateral_only_with_an_orders_reservation_is_refused() {
    let (kind, settlement) = (OptionKind::Put, OptionSettlement::Physical);
    let mut venue = driven_venue(kind, settlement, funds("20000", "0"));
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    let rested = venue.open_order(limit(spy_name(), Side::Buy, "90", "1", "bid"));
    assert!(
        rested.response.state.is_accepted(),
        "{:?}",
        rested.response.state
    );
    assert_eq!(totals(&venue, usd()), (d("20150"), d("10060")));

    // One unit more free: total − free covers the collateral only by counting the 90 the
    // resting buy reserves.
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    for balance in json["account"]["balances"].as_array_mut().unwrap() {
        if balance["asset"] == "usd" {
            balance["balance"]["free"] = serde_json::to_value(d("10061")).unwrap();
        }
    }
    let refused = SimulatedVenue::from_snapshot(
        &config("20000", FeeModelConfig::default()),
        driven_instruments(kind, settlement),
        serde_json::from_value(json).unwrap(),
    );

    assert_eq!(
        refused.unwrap_err(),
        VenueRestoreError::OptionCollateralNotHeld {
            asset: usd(),
            required: d("10000"),
            held: d("9999"),
        }
    );
}

#[test]
fn an_exercised_call_without_the_cash_on_a_margin_venue_borrows_it_and_charges_interest() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("150", "0")(config);
        config.spot_margin = Some(
            SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow)
                .unwrap()
                .with_max_borrow(usd(), d("1"))
                .unwrap()
                .into(),
        );
    })
    .with_margin_interest(Arc::new(super::FlatAtBorrow));
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    feed(&mut venue, "120", "20", time(50));

    let events = venue.advance_time(expiry());

    assert_eq!(
        venue.account.loans().collect::<Vec<_>>(),
        vec![(&usd(), d("10000"))],
        "the whole shortfall, past the cap of 1: a delivery cannot be refused"
    );
    let flows: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::CashFlow(flow) => Some(flow),
            _ => None,
        })
        .collect();
    assert_eq!(flows.len(), 1, "{events:?}");
    assert_eq!(flows[0].instrument, Some(spy_name()));
    assert!(
        matches!(
            events.last().map(|event| &event.kind),
            Some(AccountEventKind::CashFlow(_))
        ),
        "the interest follows the delivery's trade: {events:?}"
    );
}

// -------------------------------------------------------------------------------------------
// Amends: refused for an option order.
// -------------------------------------------------------------------------------------------

#[test]
fn an_option_orders_amend_is_refused_and_changes_nothing() {
    use crate::order::{
        amend::{AmendPatch, AmendTarget, RequestAmend},
        request::OrderRequestAmend,
    };

    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    let rested = venue.open_order(limit(option_name(), Side::Buy, "1", "1", "bid"));
    assert!(rested.response.state.is_accepted());
    let usd_before = totals(&venue, usd());
    let order = venue
        .account
        .orders()
        .get(&ClientOrderId::new("bid"))
        .cloned()
        .unwrap();

    let outcome = venue.amend_order(OrderRequestAmend {
        key: order.key.clone(),
        state: RequestAmend::new(
            order.state.id.clone(),
            AmendPatch::default().with_price(d("1.2")),
            AmendTarget {
                side: order.side,
                price: order.price,
                quantity: order.quantity,
                kind: order.kind,
                time_in_force: order.time_in_force,
                reduce_only: None,
            },
            Decimal::ZERO,
        ),
    });

    assert!(outcome.events.is_empty());
    assert!(
        matches!(
            outcome.response.state,
            Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
        ),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(totals(&venue, usd()), usd_before);
    assert_eq!(
        venue.account.orders().get(&ClientOrderId::new("bid")),
        Some(&order)
    );
}

/// What a resting sell closes is measured behind the sells that arrived before it, leaving out
/// itself and those that arrived after it.
#[test]
fn a_resting_sell_is_measured_behind_those_that_arrived_before_it() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "2");
    // The later one is the better priced, so its place on the book is not what counts.
    for (price, cid) in [("5", "first"), ("4", "second")] {
        let rested = venue.open_order(limit(option_name(), Side::Sell, price, "1", cid));
        assert!(rested.response.state.is_accepted());
    }
    let terms = venue.instrument_terms(&option_name()).unwrap();
    let position = venue.net_position(&terms, &option_name());
    assert_eq!(position.quantity, d("2"));
    let behind = |before: Option<&str>| {
        let before = before.map(|cid| {
            let orders = venue.account.orders();
            &orders
                .resting_order(&ClientOrderId::new(cid))
                .unwrap()
                .order
        });
        venue
            .behind_resting(&terms, &option_name(), Side::Sell, position, before)
            .quantity
    };

    assert_eq!(behind(Some("first")), d("2"), "nothing arrived before it");
    assert_eq!(behind(Some("second")), d("1"), "the first counts");
    assert_eq!(behind(None), Decimal::ZERO, "both count");
}

/// What is left of a part-filled sale is costed without counting itself: it closes the rest of the
/// long, so it holds no shares as the short it would otherwise seem to open does.
#[test]
fn the_rest_of_a_part_filled_sale_that_closes_the_long_holds_no_shares() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("1000", "100")(config);
        config.resting_liquidity = RestingLiquidity::Capped {
            bar_share: BarShare::new(d("0.1")).unwrap(),
        };
    });
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "2");
    let rested = venue.open_order(limit(option_name(), Side::Sell, "2", "2", "ask"));
    assert!(rested.response.state.is_accepted());
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));

    let trade = MarketTrade::new(d("2.1")).with_size(Some(d("1")));
    let print = MarketObservation::new(traded("2.1")).with_trade(Some(trade));
    let _ = venue.apply_market(&option_name(), print, time(3));

    assert_eq!(option_position(&venue), Some(d("1")), "one of the two sold");
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
}

/// A held sale that rests at its release is costed behind the sales already resting: one closes the
/// long, so this one opens a short and keeps holding the shares.
#[test]
fn a_held_sale_released_to_rest_behind_one_that_closes_the_long_holds_the_shares() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("1000", "100")(config);
        config.stale_market = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        };
    });
    feed(&mut venue, "100", "1.5", time(2));
    buy(&mut venue, "1");
    let closing = venue.open_order(limit(option_name(), Side::Sell, "5", "1", "ask"));
    assert!(closing.response.state.is_accepted());
    assert!(!venue.account.orders().holds(&option_name()));
    advance(&mut venue, time(13));
    let opening = venue.open_order(limit(option_name(), Side::Sell, "5", "1", "waiting"));
    assert!(opening.response.state.is_accepted());
    assert!(venue.account.orders().holds(&option_name()));

    feed(&mut venue, "100", "1.6", time(14));

    assert!(!venue.account.orders().holds(&option_name()), "released");
    assert_eq!(venue.account.orders_open().count(), 2, "and both rest");
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
}

/// Holds an order placed on a market older than 10 seconds until the next observation.
fn waits(config: &mut MockExecutionConfig) {
    config.stale_market = StaleMarketPolicy::Wait {
        max_age: Duration::from_secs(10),
    };
}

/// Places a limit order on the option, asserting it is accepted and held.
fn hold(venue: &mut SimulatedVenue, side: Side, price: &str, quantity: &str, cid: &str) {
    let held = venue.open_order(limit(option_name(), side, price, quantity, cid));
    assert!(
        held.response.state.is_accepted(),
        "{:?}",
        held.response.state
    );
    assert!(venue.account.orders().holds(&option_name()));
}

/// Two held sales released by one observation are costed in turn: the first closes the long and
/// holds nothing, and the second, behind it, keeps holding the strike.
#[test]
fn of_two_held_sales_released_to_rest_the_first_still_closes_the_long() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("10200", "0")(config);
        waits(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "1");
    advance(&mut venue, time(13));
    hold(&mut venue, Side::Sell, "6", "1", "closing");
    hold(&mut venue, Side::Sell, "6", "1", "opening");
    assert_eq!(
        totals(&venue, usd()),
        (d("10100"), d("100")),
        "the second holds the strike"
    );

    feed(&mut venue, "100", "1", time(14));

    assert!(!venue.account.orders().holds(&option_name()), "released");
    assert_eq!(venue.account.orders_open().count(), 2, "and both rest");
    assert_eq!(totals(&venue, usd()), (d("10100"), d("100")));
}

/// As for two sales against a long: the first of two held buys closes the short, paying out of the
/// strike it releases, and the second pays for the long it would open.
#[test]
fn of_two_held_buys_released_to_rest_the_first_still_closes_the_short() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, waits);
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    advance(&mut venue, time(13));
    hold(&mut venue, Side::Buy, "1", "1", "closing");
    hold(&mut venue, Side::Buy, "1", "1", "opening");
    assert_eq!(
        totals(&venue, usd()),
        (d("10150"), d("50")),
        "only the second pays its 100"
    );

    feed(&mut venue, "100", "1.5", time(14));

    assert!(!venue.account.orders().holds(&option_name()), "released");
    assert_eq!(venue.account.orders_open().count(), 2, "and both rest");
    assert_eq!(totals(&venue, usd()), (d("10150"), d("50")));
}

/// The rest of a held sale that trades in part at its release still closes what is left of the
/// long, ahead of the sale released after it.
#[test]
fn the_rest_of_a_held_sale_part_filled_at_its_release_still_closes_the_long() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("10200", "0")(config);
        waits(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "2");
    advance(&mut venue, time(13));
    hold(&mut venue, Side::Sell, "6", "2", "closing");
    hold(&mut venue, Side::Sell, "6", "1", "opening");
    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));

    let observation = MarketObservation::new(book("7", "7.1"))
        .with_depth(MarketDepth::new(Some(d("1")), Some(d("1"))));
    let events = venue.apply_market(&option_name(), observation, time(14));

    assert_eq!(trades(&events).len(), 1, "{events:?}");
    assert_eq!(option_position(&venue), Some(d("1")), "one of the two sold");
    assert_eq!(venue.account.orders_open().count(), 2, "and both rest");
    assert_eq!(
        totals(&venue, usd()),
        (d("10700"), d("700")),
        "only the second holds the strike"
    );
}

/// Two held sales that both trade at their release: the first closes the long, and the second
/// opens a short that posts the strike.
#[test]
fn of_two_held_sales_that_trade_at_their_release_the_second_opens_the_short() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("10200", "0")(config);
        waits(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "1");
    advance(&mut venue, time(13));
    hold(&mut venue, Side::Sell, "6", "1", "closing");
    hold(&mut venue, Side::Sell, "6", "1", "opening");

    feed(&mut venue, "100", "7", time(14));

    assert_eq!(venue.account.orders_open().count(), 0, "both traded");
    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(totals(&venue, usd()), (d("11500"), d("1500")));
}

/// The first of two held sales is cancelled at its release, so the second closes the long and lets
/// go of the strike it held as the one that opens a short.
#[test]
fn a_held_sale_behind_one_cancelled_at_its_release_closes_the_long() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("10200", "0")(config);
        waits(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "1");
    advance(&mut venue, time(13));
    let mut post_only = limit(option_name(), Side::Sell, "6", "1", "post-only");
    post_only.state.time_in_force = TimeInForce::GoodUntilCancelled { post_only: true };
    assert!(venue.open_order(post_only).response.state.is_accepted());
    hold(&mut venue, Side::Sell, "8", "1", "second");
    assert_eq!(totals(&venue, usd()), (d("10100"), d("100")));

    feed(&mut venue, "100", "7", time(14));

    let resting: Vec<_> = venue
        .account
        .orders_open()
        .map(|order| order.key.cid.clone())
        .collect();
    assert_eq!(resting, [ClientOrderId::new("second")]);
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(totals(&venue, usd()), (d("10100"), d("10100")));
}

/// A venue with `usd` and no shares, long 1 put struck at 100 bought at 1, so 100 less in cash.
fn long_a_put(
    usd_balance: &str,
    configure: impl FnOnce(&mut MockExecutionConfig),
) -> SimulatedVenue {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds(usd_balance, "0")(config);
        configure(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "1");
    venue
}

fn place(venue: &mut SimulatedVenue, side: Side, price: &str, cid: &str) -> OpenOutcome {
    venue.open_order(limit(option_name(), side, price, "1", cid))
}

fn rest(venue: &mut SimulatedVenue, side: Side, price: &str, cid: &str) {
    let placed = place(venue, side, price, cid);
    assert!(placed.response.state.is_accepted(), "{cid}");
    assert!(trades(&placed.events).is_empty(), "{cid} rests");
}

fn cancel(venue: &mut SimulatedVenue, cid: &str) -> Vec<UnindexedAccountEvent> {
    let outcome = venue.cancel_order(OrderRequestCancel {
        key: limit(option_name(), Side::Sell, "1", "1", cid).key,
        state: RequestCancel { id: None },
    });
    assert!(outcome.response.state.is_ok(), "{cid}");
    outcome.events
}

/// The free balance each restatement in `events` reports, in order.
fn frees(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::BalanceSnapshot(Snapshot(balance)) => Some(balance.balance.free),
            _ => None,
        })
        .collect()
}

/// The reasons the orders `events` reports cancelled ended for.
fn cancelled(events: &[UnindexedAccountEvent]) -> Vec<(&str, Option<&EndReason>)> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::OrderSnapshot(Snapshot(order)) => match &order.order.state {
                OrderState::Inactive(InactiveOrderState::Cancelled(ended)) => {
                    Some((order.order.key.cid.0.as_str(), ended.reason.as_ref()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// A sale that trades past one resting to close the long leaves that one to open a short, so it
/// holds the strike from then on, whether the sale arrived to a fresh market or was held for one.
#[test]
fn a_sale_trading_past_one_that_rests_leaves_it_holding_the_strike() {
    for held in [true, false] {
        let mut venue = long_a_put("20200", waits);
        advance(&mut venue, time(13));
        if !held {
            feed(&mut venue, "100", "7", time(14));
        }
        let mut events = Vec::new();
        for (price, cid) in [("8", "rests"), ("6", "trades")] {
            let placed = place(&mut venue, Side::Sell, price, cid);
            assert!(placed.response.state.is_accepted(), "held: {held}, {cid}");
            events = placed.events;
        }
        if held {
            feed(&mut venue, "100", "7", time(14));
        } else {
            assert_eq!(
                frees(&events),
                [d("20800"), d("10800")],
                "the sale, then the hold"
            );
        }

        assert_eq!(venue.account.orders_open().count(), 1, "held: {held}");
        assert_eq!(option_position(&venue), None, "held: {held}");
        assert_eq!(
            totals(&venue, usd()),
            (d("20800"), d("10800")),
            "held: {held}"
        );
    }
}

/// The order that arrived first keeps its place: a sale that would leave it uncovered is refused,
/// and moves nothing. The strike must be free before the sale is paid, or, where premiums count,
/// the resting sale's strike less its 800 is covered by what is free and the 700 the sale is paid.
#[test]
fn a_sale_that_would_leave_one_resting_uncovered_is_refused() {
    use ShortPutCollateral::{Strike, StrikeLessPremium};
    for (collateral, cash, left) in [
        (Strike, "10100", Some(("10700", "700"))),
        (Strike, "10099.99", None),
        (StrikeLessPremium, "8600", Some(("9200", "0"))),
        (StrikeLessPremium, "8599.99", None),
    ] {
        let mut venue = long_a_put(cash, |config| config.short_put_collateral = collateral);
        rest(&mut venue, Side::Sell, "8", "rests");
        feed(&mut venue, "100", "7", time(3));
        let before = totals(&venue, usd());

        let outcome = place(&mut venue, Side::Sell, "6", "trades");

        assert_eq!(
            outcome.response.state.is_accepted(),
            left.is_some(),
            "{cash}"
        );
        assert_eq!(venue.account.orders_open().count(), 1, "{cash}");
        if let Some((total, free)) = left {
            assert_eq!(totals(&venue, usd()), (d(total), d(free)), "{cash}");
        } else {
            assert!(
                matches!(
                    &outcome.response.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(
                        UnindexedOrderError::Rejected(ApiError::BalanceInsufficient(..))
                    ))
                ),
                "{:?}",
                outcome.response.state
            );
            assert!(outcome.events.is_empty());
            assert_eq!(totals(&venue, usd()), before);
            assert_eq!(option_position(&venue), Some(d("1")));
        }
    }
}

/// Once the resting sale is cancelled, the same sale closes the long and needs no strike.
#[test]
fn a_sale_refused_for_one_resting_trades_once_that_one_is_cancelled() {
    let mut venue = long_a_put("1000", |_| {});
    rest(&mut venue, Side::Sell, "8", "rests");
    feed(&mut venue, "100", "7", time(3));
    let market = option_request(Side::Sell, "1", None);
    assert!(
        !venue
            .open_order(market.clone())
            .response
            .state
            .is_accepted()
    );

    let _ = cancel(&mut venue, "rests");

    assert!(venue.open_order(market).response.state.is_accepted());
    assert_eq!(totals(&venue, usd()), (d("1600"), d("1600")));
}

/// A sale already accepted, and held, cannot be refused, so its release cancels it: a market order
/// and a limit order alike. What it held and the 700 it is paid count towards the strike the
/// resting one then needs, so it trades until a charge takes more than those cover.
#[test]
fn a_held_sale_that_would_leave_one_resting_uncovered_is_cancelled_at_its_release() {
    for kind in [OrderKind::Market, OrderKind::Limit] {
        for (charged, trades) in [("-700", true), ("-700.01", false)] {
            let case = format!("{kind:?}, {charged}");
            // The held sale is costed behind the resting one, so it holds the strike until the
            // account is charged what it held it with.
            let mut venue = long_a_put("10100", waits);
            rest(&mut venue, Side::Sell, "8", "rests");
            advance(&mut venue, time(13));
            let mut request = limit(option_name(), Side::Sell, "6", "1", "held");
            request.state.kind = kind;
            assert!(venue.open_order(request).response.state.is_accepted());
            assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO), "{case}");
            let _ = venue.account.charge(&usd(), d(charged), time(13));

            let _ =
                venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(14));
            let events = venue.apply_market(
                &option_name(),
                MarketObservation::new(traded("7")),
                time(14),
            );

            assert_eq!(venue.account.orders_open().count(), 1, "{case}");
            if trades {
                assert!(cancelled(&events).is_empty(), "{case}");
                assert_eq!(option_position(&venue), None, "{case}");
                assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO), "{case}");
            } else {
                assert_eq!(
                    cancelled(&events),
                    [("held", Some(&EndReason::InsufficientFunds))],
                    "{case}"
                );
                assert_eq!(option_position(&venue), Some(d("1")), "{case}");
                assert_eq!(
                    totals(&venue, usd()),
                    (d("9299.99"), d("9299.99")),
                    "{case}"
                );
            }
        }
    }
}

/// A resting sale that already holds for part of its quantity needs only the difference: 8400 held
/// for the one it opens, 18400 for two, and the 700 the later sale is paid helps.
#[test]
fn a_sale_is_refused_only_for_what_the_resting_one_does_not_hold_yet() {
    for (cash, left) in [("17800", Some("0")), ("17799.99", None)] {
        let mut venue = long_a_put(cash, |config| {
            config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
        });
        let rests = venue.open_order(limit(option_name(), Side::Sell, "8", "2", "rests"));
        assert!(rests.response.state.is_accepted());
        let (total, free) = totals(&venue, usd());
        assert_eq!(total - free, d("8400"));
        feed(&mut venue, "100", "7", time(3));

        let outcome = place(&mut venue, Side::Sell, "6", "trades");

        assert_eq!(
            outcome.response.state.is_accepted(),
            left.is_some(),
            "{cash}"
        );
        if let Some(free) = left {
            assert_eq!(totals(&venue, usd()), (d("18400"), d(free)));
        }
    }
}

/// A sale that trades in part and rests the remainder must leave cover for both that remainder,
/// 9400, and the resting one it displaces, 9200, out of what is free and the 700 it is paid.
#[test]
fn a_sale_filled_in_part_is_refused_unless_its_remainder_and_the_resting_one_are_covered() {
    for (cash, accepted) in [("18000", true), ("17999.99", false)] {
        let mut venue = long_a_put(cash, |config| {
            config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
        });
        rest(&mut venue, Side::Sell, "8", "rests");
        let _ = venue.apply_market(
            &option_name(),
            MarketObservation::new(book("7", "7.1"))
                .with_depth(MarketDepth::new(Some(d("1")), Some(d("1")))),
            time(3),
        );

        let outcome = venue.open_order(limit(option_name(), Side::Sell, "6", "2", "trades"));

        assert_eq!(outcome.response.state.is_accepted(), accepted, "{cash}");
        if accepted {
            assert_eq!(option_position(&venue), None);
            assert_eq!(venue.account.orders_open().count(), 2);
            assert_eq!(totals(&venue, usd()), (d("18600"), Decimal::ZERO));
        } else {
            assert_eq!(option_position(&venue), Some(d("1")));
            assert_eq!(venue.account.orders_open().count(), 1);
        }
    }
}

/// The better priced of two resting sales fills first, though it arrived second and held the
/// strike. What it held passes to the one still resting, which now opens the short.
#[test]
fn a_resting_sale_filled_past_another_leaves_it_holding_the_strike() {
    let mut venue = long_a_put("10100", |_| {});
    rest(&mut venue, Side::Sell, "8", "first");
    rest(&mut venue, Side::Sell, "6", "second");
    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));

    feed(&mut venue, "100", "7", time(3));
    assert_eq!(option_position(&venue), None);
    assert_eq!(totals(&venue, usd()), (d("10600"), d("600")));

    feed(&mut venue, "100", "9", time(4));
    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(totals(&venue, usd()), (d("11400"), d("1400")));
}

/// Cancelled or expired, a sale that was to close the long leaves the one behind it to, which gives
/// the strike back.
#[test]
fn a_sale_left_to_close_the_long_gives_back_the_strike() {
    for expires in [false, true] {
        let mut venue = long_a_put("10100", |_| {});
        let mut first = limit(option_name(), Side::Sell, "8", "1", "first");
        first.state.time_in_force = TimeInForce::GoodTillDate { expiry: time(5) };
        assert!(venue.open_order(first).response.state.is_accepted());
        rest(&mut venue, Side::Sell, "6", "second");
        assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));

        let events = match expires {
            true => venue.advance_time(time(5)),
            false => cancel(&mut venue, "first"),
        };

        assert_eq!(
            frees(&events).last(),
            Some(&d("10000")),
            "expires: {expires}"
        );
        assert_eq!(venue.account.orders_open().count(), 1);
        assert_eq!(totals(&venue, usd()), (d("10000"), d("10000")));
    }
}

/// A covered call sale holds shares, not cash, and is refused for want of them.
#[test]
fn a_call_sale_trading_past_one_that_rests_leaves_it_holding_the_shares() {
    for (shares, accepted) in [("100", true), ("99", false)] {
        let mut venue = driven_venue(
            OptionKind::Call,
            OptionSettlement::Physical,
            funds("1000", shares),
        );
        feed(&mut venue, "100", "1", time(2));
        buy(&mut venue, "1");
        rest(&mut venue, Side::Sell, "8", "rests");
        feed(&mut venue, "100", "7", time(3));

        let outcome = place(&mut venue, Side::Sell, "6", "trades");

        assert_eq!(outcome.response.state.is_accepted(), accepted, "{shares}");
        if accepted {
            assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));
            assert_eq!(totals(&venue, usd()), (d("1600"), d("1600")));
        } else {
            assert_eq!(totals(&venue, spy()), (d("99"), d("99")));
            assert_eq!(option_position(&venue), Some(d("1")));
        }
    }
}

/// A buy resting to buy a short back pays its own premium once a later buy has bought it back, and
/// the strike that buy releases helps pay for it.
#[test]
fn a_buy_trading_past_one_that_rests_leaves_it_holding_its_premium() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "7", time(2));
    sell(&mut venue, "1");
    assert_eq!(totals(&venue, usd()), (d("10700"), d("700")));
    rest(&mut venue, Side::Buy, "5", "rests");
    assert_eq!(
        totals(&venue, usd()),
        (d("10700"), d("700")),
        "the strike pays"
    );

    let outcome = place(&mut venue, Side::Buy, "8", "trades");

    assert!(outcome.response.state.is_accepted());
    assert_eq!(option_position(&venue), None);
    assert_eq!(totals(&venue, usd()), (d("10000"), d("9500")));
}

/// The strike a buy releases pays its own premium first, 6000, and must leave the 5000 the buy
/// resting behind it then needs.
#[test]
fn a_buy_that_would_leave_one_resting_uncovered_is_refused() {
    for (cash, accepted) in [("5000", true), ("4999.99", false)] {
        let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
            funds(cash, "0")(config);
            config.short_put_collateral = ShortPutCollateral::StrikeLessPremium;
        });
        feed(&mut venue, "40", "60", time(2));
        sell(&mut venue, "1");
        rest(&mut venue, Side::Buy, "50", "rests");
        let before = totals(&venue, usd());

        let outcome = place(&mut venue, Side::Buy, "60", "trades");

        assert_eq!(outcome.response.state.is_accepted(), accepted, "{cash}");
        if accepted {
            assert_eq!(option_position(&venue), None);
            assert_eq!(totals(&venue, usd()), (d("5000"), Decimal::ZERO));
        } else {
            assert_eq!(option_position(&venue), Some(d("-1")));
            assert_eq!(totals(&venue, usd()), before);
        }
    }
}

/// A buy that turns a short into a long leaves the buy it passed needing its premium, and a resting
/// sale needing one strike where it held two. The strike is given back first, so it pays.
#[test]
fn what_a_hold_gives_back_pays_for_one_that_grows() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("30500", "0")(config);
    });
    feed(&mut venue, "100", "7", time(2));
    sell(&mut venue, "1");
    for (side, price, quantity, cid) in [
        (Side::Sell, "9", "2", "sale"),
        (Side::Buy, "5", "1", "passed"),
        (Side::Buy, "6", "2", "fills"),
    ] {
        let placed = venue.open_order(limit(option_name(), side, price, quantity, cid));
        assert!(placed.response.state.is_accepted(), "{cid}");
    }
    assert_eq!(totals(&venue, usd()), (d("31200"), Decimal::ZERO));
    // All that the short's strike gives back once it is bought, so the fill leaves nothing free.
    let _ = venue.account.charge(&usd(), d("-10000"), time(2));

    let events = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("5.5")),
        time(3),
    );

    assert!(cancelled(&events).is_empty());
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(venue.account.orders_open().count(), 2);
    assert_eq!(totals(&venue, usd()), (d("20000"), d("9500")));
}

/// A buy that opens a long leaves a sale resting to open a short closing that long instead.
#[test]
fn a_buy_frees_what_a_resting_sale_held_for_the_short_it_no_longer_opens() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("10100", "0")(config);
    });
    feed(&mut venue, "100", "1", time(2));
    rest(&mut venue, Side::Sell, "8", "rests");
    assert_eq!(totals(&venue, usd()), (d("10100"), d("100")));

    buy(&mut venue, "1");

    assert_eq!(totals(&venue, usd()), (d("10000"), d("10000")));
}

/// A resting fill was accepted long before, so where a charge has left the account unable to cover
/// the order it passed, that order is cancelled at once, and one behind it is costed again.
#[test]
fn a_resting_sale_the_account_can_no_longer_cover_is_cancelled_when_passed() {
    let mut venue = long_a_put("20100", |_| {});
    for (price, cid) in [("8", "first"), ("6", "second"), ("9", "third")] {
        rest(&mut venue, Side::Sell, price, cid);
    }
    assert_eq!(totals(&venue, usd()), (d("20000"), Decimal::ZERO));
    let _ = venue.account.charge(&usd(), d("-1000"), time(2));

    let events = venue.apply_market(&option_name(), MarketObservation::new(traded("7")), time(3));

    assert_eq!(
        cancelled(&events),
        [("first", Some(&EndReason::InsufficientFunds))]
    );
    assert_eq!(option_position(&venue), None);
    assert_eq!(
        venue.account.orders_open().count(),
        1,
        "the third still rests"
    );
    assert_eq!(
        totals(&venue, usd()),
        (d("19600"), d("9600")),
        "and holds its strike"
    );
}

/// A sale cancelled for want of cover leaves the one behind it to close the long, so that one gives
/// its strike back.
#[test]
fn a_sale_behind_one_the_account_can_no_longer_cover_closes_the_long_instead() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
        funds("20200", "0")(config);
    });
    feed(&mut venue, "100", "1", time(2));
    buy(&mut venue, "2");
    for (price, quantity, cid) in [
        ("8", "2", "first"),
        ("6", "1", "second"),
        ("9", "1", "third"),
    ] {
        let placed = venue.open_order(limit(option_name(), Side::Sell, price, quantity, cid));
        assert!(placed.response.state.is_accepted(), "{cid}");
    }
    assert_eq!(totals(&venue, usd()), (d("20000"), Decimal::ZERO));
    let _ = venue.account.charge(&usd(), d("-1000"), time(2));

    let events = venue.apply_market(&option_name(), MarketObservation::new(traded("7")), time(3));

    assert_eq!(
        cancelled(&events),
        [("first", Some(&EndReason::InsufficientFunds))]
    );
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(venue.account.orders_open().count(), 1);
    assert_eq!(totals(&venue, usd()), (d("19600"), d("19600")));
}

/// What a hold gives back is returned even to an account a charge has left below zero.
#[test]
fn a_hold_shrinks_with_free_below_zero() {
    let mut venue = long_a_put("20100", |_| {});
    let mut second = limit(option_name(), Side::Sell, "6", "2", "second");
    rest(&mut venue, Side::Sell, "8", "first");
    second.state.time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
    assert!(venue.open_order(second).response.state.is_accepted());
    assert_eq!(totals(&venue, usd()), (d("20000"), Decimal::ZERO));
    let _ = venue.account.charge(&usd(), d("-15000"), time(2));

    let events = cancel(&mut venue, "first");

    assert!(cancelled(&events).is_empty());
    assert_eq!(
        frees(&events),
        [d("-15000"), d("-5000")],
        "the cancel, then the hold restated once"
    );
    assert_eq!(venue.account.orders_open().count(), 1);
    assert_eq!(totals(&venue, usd()), (d("5000"), d("-5000")));
}

/// A held call sale that was to open a short holds its shares. If a buy released before it has it
/// close a long instead, it gives them back, and the client is told so, though the sale neither
/// pays nor receives shares.
#[test]
fn a_held_call_sale_that_comes_to_close_a_long_reports_the_shares_it_gives_back() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("1000", "100")(config);
        waits(config);
    });
    feed(&mut venue, "100", "1", time(2));
    advance(&mut venue, time(13));
    hold(&mut venue, Side::Buy, "2", "1", "opens");
    hold(&mut venue, Side::Sell, "1", "1", "closes");
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));

    let events = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("1")),
        time(14),
    );

    assert_eq!(trades(&events).len(), 2);
    assert_eq!(option_position(&venue), None);
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(snapshots_of(&events, &spy()), 1, "the shares, free again");
}

/// So does a resting one, where the same bar first fills a resting buy.
#[test]
fn a_resting_call_sale_filled_after_a_buy_in_one_bar_reports_the_shares_it_gives_back() {
    let mut venue = driven_venue(
        OptionKind::Call,
        OptionSettlement::Physical,
        funds("1000", "100"),
    );
    feed(&mut venue, "100", "2", time(2));
    rest(&mut venue, Side::Buy, "1", "opens");
    rest(&mut venue, Side::Sell, "3", "closes");
    assert_eq!(totals(&venue, spy()), (d("100"), Decimal::ZERO));

    let bar = MarketBar::new(d("2"), d("4"), d("0.5"), d("2")).with_period(Duration::from_secs(1));
    let events = venue.apply_market(
        &option_name(),
        MarketObservation::new(traded("2")).with_bar(Some(bar)),
        time(3),
    );

    assert_eq!(trades(&events).len(), 2);
    assert_eq!(option_position(&venue), None);
    assert_eq!(totals(&venue, spy()), (d("100"), d("100")));
    assert_eq!(snapshots_of(&events, &spy()), 1, "the shares, free again");
}

/// The bar began before the order came, and is given 10 s after it ended. Dated by when it is
/// given, it would seem to begin after.
#[test]
fn an_option_bar_given_late_is_dated_by_its_own_instant() {
    let bar = MarketBar::new(d("2"), d("4"), d("0.5"), d("2")).with_period(Duration::from_secs(10));
    let bar = MarketObservation::new(traded("2")).with_bar(Some(bar));
    for (as_of, fills) in [(Some(time(3)), 0), (None, 1)] {
        let mut venue = driven_venue(
            OptionKind::Call,
            OptionSettlement::Physical,
            funds("1000", "100"),
        );
        feed(&mut venue, "100", "2", time(2));
        rest(&mut venue, Side::Buy, "1", "resting");

        let events = venue.apply_market(&option_name(), bar.with_as_of(as_of), time(13));
        assert_eq!(trades(&events).len(), fills, "{as_of:?}");
    }
}

/// A venue holding market orders for the next bar, long `contracts` of the option bought at 1.
fn long_awaiting_bars(
    kind: OptionKind,
    (usd_balance, spy_balance): (&str, &str),
    contracts: &str,
) -> SimulatedVenue {
    let mut venue = driven_venue(kind, OptionSettlement::Physical, |config| {
        funds(usd_balance, spy_balance)(config);
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
        config.stale_market = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        };
    });
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(2));
    let _ = venue.apply_market(&option_name(), bar_at("1"), time(2));
    let bought = venue.open_order(limit(option_name(), Side::Buy, "1", contracts, "long"));
    assert_eq!(trades(&bought.events).len(), 1);
    venue
}

/// Places a market sale of the option, which waits for the next bar.
fn hold_market_sale(venue: &mut SimulatedVenue, quantity: &str) {
    let mut request = limit(option_name(), Side::Sell, "1", quantity, "held");
    request.state.kind = OrderKind::Market;
    request.state.price = None;
    request.state.time_in_force = TimeInForce::ImmediateOrCancel;
    let held = venue.open_order(request);
    assert!(
        held.response.state.is_accepted(),
        "{:?}",
        held.response.state
    );
    assert!(venue.account.orders().holds(&option_name()));
}

/// A bar that opens and closes at `price`.
pub(super) fn bar_at(price: &str) -> MarketObservation {
    let bar = MarketBar::new(d(price), d(price), d(price), d(price));
    MarketObservation::new(traded(price)).with_bar(Some(bar))
}

/// An immediate sale held for a bar in which nothing trades is ended, which leaves the sale behind
/// it to close the long.
#[test]
fn a_sale_behind_a_held_one_a_bar_ends_gives_back_the_strike() {
    let mut venue = long_awaiting_bars(OptionKind::Put, ("10100", "0"), "1");
    hold_market_sale(&mut venue, "1");
    rest(&mut venue, Side::Sell, "8", "rests");
    assert_eq!(totals(&venue, usd()), (d("10000"), Decimal::ZERO));

    let events = venue.apply_market(&option_name(), bar_at("7").with_fresh(false), time(3));

    assert!(trades(&events).is_empty());
    assert_eq!(venue.account.orders_open().count(), 1);
    assert_eq!(totals(&venue, usd()), (d("10000"), d("10000")));
}

/// A held call sale is not costed again while it waits. One that only closed a long holds no shares,
/// so if they are gone once it would take the long from a sale resting before it, it is the held
/// one that is cancelled.
#[test]
fn a_held_call_sale_that_would_leave_one_resting_uncovered_is_cancelled_at_its_release() {
    let mut venue = long_awaiting_bars(OptionKind::Call, ("1000", "100"), "2");
    rest(&mut venue, Side::Sell, "8", "rests");
    hold_market_sale(&mut venue, "1");
    let passes = place(&mut venue, Side::Sell, "1", "passes");
    assert_eq!(trades(&passes.events).len(), 1);
    assert_eq!(option_position(&venue), Some(d("1")));
    let shares = venue.open_order(limit(spy_name(), Side::Sell, "100", "100", "shares"));
    assert_eq!(trades(&shares.events).len(), 1);

    let events = venue.apply_market(&option_name(), bar_at("7"), time(3));

    assert_eq!(
        cancelled(&events),
        [("held", Some(&EndReason::InsufficientFunds))]
    );
    assert_eq!(option_position(&venue), Some(d("1")));
    assert_eq!(venue.account.orders_open().count(), 1);
}

/// A held call sale that was to close a long holds the part of its fee its premium does not pay. If
/// another sale closes that long first, it opens a short instead: it gives that cash back and is
/// paid its premium in one balance, not a second one from before the premium.
#[test]
fn a_held_call_sale_that_comes_to_open_a_short_reports_its_cash_once() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        funds("1000", "100")(config);
        config.fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("0.65"),
        });
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    });
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(2));
    let _ = venue.apply_market(&option_name(), bar_at("0.005"), time(2));
    let bought = place(&mut venue, Side::Buy, "0.005", "long");
    assert_eq!(trades(&bought.events).len(), 1);
    hold_market_sale(&mut venue, "1");
    assert_eq!(totals(&venue, usd()), (d("998.85"), d("998.70")));
    let passes = place(&mut venue, Side::Sell, "0.005", "passes");
    assert_eq!(trades(&passes.events).len(), 1);
    assert_eq!(option_position(&venue), None);

    let events = venue.apply_market(&option_name(), bar_at("7"), time(3));

    assert_eq!(trades(&events).len(), 1);
    assert_eq!(option_position(&venue), Some(d("-1")));
    assert_eq!(totals(&venue, usd()), (d("1698.05"), d("1698.05")));
    assert_eq!(snapshots_of(&events, &usd()), 1, "the cash, once");
}

/// The shares a held call sale holds count towards what it leaves the resting one to need, along
/// with the shares of the short it opens itself: 100 each, of the 200 it holds.
#[test]
fn a_held_call_sale_trades_if_the_shares_it_holds_cover_it_and_the_one_it_passes() {
    for (charged, trades) in [("0", true), ("-0.01", false)] {
        let mut venue = long_awaiting_bars(OptionKind::Call, ("1000", "200"), "1");
        rest(&mut venue, Side::Sell, "8", "rests");
        hold_market_sale(&mut venue, "2");
        assert_eq!(totals(&venue, spy()), (d("200"), Decimal::ZERO));
        let _ = venue.account.charge(&spy(), d(charged), time(2));

        let events = venue.apply_market(&option_name(), bar_at("7"), time(3));

        assert_eq!(cancelled(&events).is_empty(), trades, "{charged}");
        assert_eq!(venue.account.orders_open().count(), 1, "{charged}");
        assert_eq!(
            option_position(&venue),
            Some(if trades { d("-1") } else { d("1") }),
            "{charged}"
        );
    }
}

/// Under `NextBar`, an option's bar at its expiry releases nothing: `apply_market` retires the
/// option's orders as it expires, before it releases what is held. So nothing fills ahead of it.
#[test]
fn an_option_bar_at_its_expiry_fills_nothing_ahead_of_it() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    });
    let bar = MarketObservation::new(traded("2.5")).with_bar(Some(MarketBar::new(
        d("2"),
        d("3"),
        d("1"),
        d("2.5"),
    )));
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(2));
    assert!(venue.apply_market(&option_name(), bar, time(2)).is_empty());
    let outcome = venue.open_order(option_request(Side::Buy, "1", None));
    assert!(outcome.response.state.is_accepted(), "{outcome:?}");
    assert!(venue.account.orders().holds(&option_name()));
    assert!(
        venue.fills_ahead_of(&option_name(), &bar, time(3)),
        "a bar before the expiry releases it"
    );

    assert!(!venue.fills_ahead_of(&option_name(), &bar, expiry()));
    let events = venue.apply_market(&option_name(), bar, expiry());
    assert!(trades(&events).is_empty(), "{events:?}");
    assert!(
        !venue.account.orders().holds(&option_name()),
        "retired, not held"
    );
}

/// Under `NextBar`, a driver asks [`SimulatedVenue::fills_ahead_of`] before it applies an
/// observation. For an option, the answer must judge the observation `apply_market` will apply,
/// which drops a bar touching zero: such a bar releases nothing, so nothing fills ahead of it.
#[test]
fn an_option_bar_touching_zero_releases_nothing_and_fills_nothing_ahead_of_it() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |config| {
        config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
    });
    let bar = |low: &str| MarketBar::new(d("2"), d("3"), d(low), d("2.5"));
    let _ = venue.apply_market(&spy_name(), MarketObservation::new(traded("100")), time(2));
    let first = MarketObservation::new(traded("2.5")).with_bar(Some(bar("1")));
    assert!(
        venue
            .apply_market(&option_name(), first, time(2))
            .is_empty()
    );
    let outcome = venue.open_order(option_request(Side::Buy, "1", None));
    assert!(outcome.response.state.is_accepted(), "{outcome:?}");
    assert!(venue.account.orders().holds(&option_name()));

    let zero_low = MarketObservation::new(traded("2.5")).with_bar(Some(bar("0")));
    assert!(!venue.fills_ahead_of(&option_name(), &zero_low, time(3)));
    let _ = venue.apply_market(&option_name(), zero_low, time(3));
    assert!(
        venue.account.orders().holds(&option_name()),
        "the bar touching zero released the order fills_ahead_of said it would not"
    );
    // It was the first bar of its instant all the same, so another there is not a next bar.
    let coarser = MarketObservation::new(traded("2.5")).with_bar(Some(bar("1")));
    assert!(!venue.fills_ahead_of(&option_name(), &coarser, time(3)));
    let _ = venue.apply_market(&option_name(), coarser, time(3));
    assert!(venue.account.orders().holds(&option_name()));

    let priced = MarketObservation::new(traded("2.5")).with_bar(Some(bar("1")));
    assert!(venue.fills_ahead_of(&option_name(), &priced, time(4)));
    let events = venue.apply_market(&option_name(), priced, time(4));
    assert_eq!(trades(&events).len(), 1, "{events:?}");
}
