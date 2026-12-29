//! What a US stock margin account lets an order open: the maintenance requirement each opening
//! order is checked against, and what is never refused.

use super::{
    amend::{amend_of, price},
    options::{
        balance, config as option_config, driven_instruments, limit, option_instrument,
        option_name, spy, spy_instrument, spy_name, usd,
    },
    *,
};
use crate::{
    exchange::mock::venue::{
        NotQuotedInCash, StockFeesInShares, VenueConfigError, VenueRestoreError,
    },
    order::amend::AmendPatch,
    stock_margin::{MarginBand, MarginSchedule, StockMarginRequirement, UsEquityMarginConfig},
};
use rustrade_instrument::instrument::kind::option::{OptionKind, OptionSettlement};

pub(super) fn qqq() -> AssetNameExchange {
    AssetNameExchange::new("qqq")
}

pub(super) fn qqq_name() -> InstrumentNameExchange {
    InstrumentNameExchange::new("QQQ")
}

/// SPY, a call on it, and QQQ.
pub(super) fn instruments()
-> FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>> {
    let mut instruments = driven_instruments(OptionKind::Call, OptionSettlement::Physical);
    let spy = spy_instrument();
    instruments.insert(
        qqq_name(),
        Instrument {
            name_internal: InstrumentNameInternal::new("qqq"),
            name_exchange: qqq_name(),
            underlying: Underlying {
                base: qqq(),
                quote: usd(),
            },
            ..spy
        },
    );
    instruments
}

/// FINRA's minimums, $2,000 to borrow, lending unasked.
pub(super) fn finra() -> UsEquityMarginConfig {
    UsEquityMarginConfig::new(usd(), MarginEffect::Borrow)
}

pub(super) fn config_with(cash: &str, margin: UsEquityMarginConfig) -> MockExecutionConfig {
    option_config(cash, FeeModelConfig::default()).with_spot_margin(margin)
}

/// Sets `instrument` trading at `bid` and `ask` at `time(at)`.
pub(super) fn quote_at(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    bid: &str,
    ask: &str,
    at: i64,
) {
    let _ = venue.apply_market(
        &instrument,
        MarketObservation::new(book(bid, ask)),
        time(at),
    );
}

/// A venue under `config` with every stock at 100 and the call at 5, neither with a spread.
pub(super) fn venue_of(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, instruments());
    advance(&mut venue, time(1));
    quote_at(&mut venue, spy_name(), "100", "100", 1);
    quote_at(&mut venue, qqq_name(), "100", "100", 1);
    quote_at(&mut venue, option_name(), "5", "5", 1);
    venue
}

/// An account of `cash` under [`finra`], on [`venue_of`].
fn account(cash: &str) -> SimulatedVenue {
    venue_of(&config_with(cash, finra()))
}

pub(super) fn market(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    side: Side,
    quantity: &str,
) -> OpenOutcome {
    let mut order = request(instrument, side, quantity, None);
    order.key.cid = ClientOrderId::new(format!("{side}-{quantity}-{}", venue.order_sequence));
    venue.open_order(order)
}

#[track_caller]
pub(super) fn fills(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    side: Side,
    quantity: &str,
) {
    let outcome = market(venue, instrument, side, quantity);
    assert!(
        outcome.response.state.is_accepted(),
        "{side} {quantity}: {:?}",
        outcome.response.state
    );
}

#[track_caller]
pub(super) fn rests(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    side: Side,
    price: &str,
    quantity: &str,
    cid: &str,
) {
    let outcome = venue.open_order(limit(instrument, side, price, quantity, cid));
    assert!(
        outcome.response.state.is_accepted(),
        "{side} {quantity} at {price}: {:?}",
        outcome.response.state
    );
}

/// Asserts `outcome` refused its order for the account's margin, in its cash, with `why` in the
/// reason, and moved nothing.
#[track_caller]
pub(super) fn refused(outcome: &OpenOutcome, why: &str) {
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::BalanceInsufficient(Some(asset), reason),
        ))) => {
            assert_eq!(*asset, usd());
            assert!(reason.contains(why), "{reason}");
        }
        other => panic!("expected a margin refusal, got: {other:?}"),
    }
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
}

const REQUIREMENT: &str = "maintenance requirement";

#[test]
fn a_buy_may_take_long_stock_to_four_times_the_equity() {
    let mut venue = account("10000");
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "400.01"),
        "an equity of 10000 usd against a maintenance requirement of 10000.25",
    );
    fills(&mut venue, spy_name(), Side::Buy, "400");
    assert_eq!(venue.account.borrowed(&usd()), d("30000"));

    refused(
        &market(&mut venue, spy_name(), Side::Buy, "0.01"),
        REQUIREMENT,
    );
    // The limit is the account's, not the stock's.
    refused(
        &market(&mut venue, qqq_name(), Side::Buy, "0.01"),
        REQUIREMENT,
    );
}

#[test]
fn a_short_is_held_to_its_own_requirement() {
    let mut venue = account("10000");
    // 30% of 100 a share.
    refused(
        &market(&mut venue, spy_name(), Side::Sell, "333.4"),
        REQUIREMENT,
    );
    fills(&mut venue, spy_name(), Side::Sell, "333");
    assert_eq!(venue.account.borrowed(&spy()), d("333"));
    refused(
        &market(&mut venue, spy_name(), Side::Sell, "1"),
        REQUIREMENT,
    );
}

#[test]
fn cash_from_a_short_does_not_pay_for_what_the_equity_cannot_support() {
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Sell, "300");
    assert_eq!(balance(&venue, usd()).free, d("40000"));

    // Needs no loan, but 9,000 of the 10,000 already backs the short.
    refused(
        &market(&mut venue, qqq_name(), Side::Buy, "41"),
        "an equity of 10000 usd against a maintenance requirement of 10025",
    );
    fills(&mut venue, qqq_name(), Side::Buy, "40");
    assert_eq!(venue.account.borrowed(&usd()), Decimal::ZERO);
}

#[test]
fn a_stock_s_own_requirement_decides_what_it_may_be_bought_with() {
    let whole = MarginSchedule::new(vec![MarginBand::new(d("0"), d("1"))]).unwrap();
    let margin = finra()
        .with_stock_maintenance(
            qqq(),
            StockMarginRequirement {
                long: whole.clone(),
                short: whole,
            },
        )
        .unwrap();
    let mut venue = venue_of(&config_with("10000", margin));

    refused(
        &market(&mut venue, qqq_name(), Side::Buy, "101"),
        REQUIREMENT,
    );
    fills(&mut venue, spy_name(), Side::Buy, "400");
}

#[test]
fn the_spread_and_fee_an_order_pays_lower_the_equity_it_is_checked_against() {
    // Bought at 101 and worth 100: 10,000 less a share's loss each is what 25 a share needs.
    let mut venue = account("10000");
    quote_at(&mut venue, spy_name(), "99", "101", 2);
    refused(&market(&mut venue, spy_name(), Side::Buy, "385"), "9615");
    fills(&mut venue, spy_name(), Side::Buy, "384");

    // Sold at 99 and worth 100, against 30 a share.
    let mut venue = account("10000");
    quote_at(&mut venue, spy_name(), "99", "101", 2);
    refused(&market(&mut venue, spy_name(), Side::Sell, "323"), "9677");
    fills(&mut venue, spy_name(), Side::Sell, "322");

    // 1% of 40,000.
    let mut config = config_with("10000", finra());
    config.fee_model = FeeModelConfig::Percentage(PercentageFeeModel::new(d("0.01")));
    let mut venue = venue_of(&config);
    refused(&market(&mut venue, spy_name(), Side::Buy, "400"), "9600");
}

#[test]
fn a_fee_taken_in_another_asset_counts_undiscounted() {
    let mut config = config_with("10000", finra())
        .with_fee_asset(FeeAssetConfig::new(qqq(), d("0.25")).unwrap());
    config.fee_model = FeeModelConfig::Percentage(PercentageFeeModel::new(d("0.01")));
    config.initial_state.balances.push(funded(qqq(), d("10")));
    let mut venue = venue_of(&config);
    // An equity of 11,000 less the fee, against 250 for QQQ and 25 a share.
    refused(&market(&mut venue, spy_name(), Side::Buy, "424"), "10576");
    fills(&mut venue, spy_name(), Side::Buy, "412");
}

#[test]
fn a_resting_order_that_opens_counts_as_if_filled_at_its_limit() {
    let mut venue = account("10000");
    // 9,000 at 25% of 90.
    rests(&mut venue, spy_name(), Side::Buy, "90", "400", "spy");
    refused(
        &venue.open_order(limit(qqq_name(), Side::Buy, "90", "45", "over")),
        "requirement of 10012.5",
    );
    refused(
        &market(&mut venue, qqq_name(), Side::Buy, "41"),
        REQUIREMENT,
    );
    rests(&mut venue, qqq_name(), Side::Buy, "90", "44", "qqq");

    // A sell short rests at 30% of its limit.
    let mut venue = account("10000");
    refused(
        &venue.open_order(limit(spy_name(), Side::Sell, "110", "304", "over")),
        "requirement of 10032",
    );
    rests(&mut venue, spy_name(), Side::Sell, "110", "303", "spy");
}

#[test]
fn a_stock_s_resting_buys_and_sells_are_not_added_together() {
    let mut venue = account("10000");
    rests(&mut venue, spy_name(), Side::Buy, "90", "400", "buy");
    // 9,900 were it alone, against the buy's 9,000: only one side can be the position.
    rests(&mut venue, spy_name(), Side::Sell, "110", "300", "sell");
    refused(
        &venue.open_order(limit(spy_name(), Side::Sell, "110", "4", "over")),
        "requirement of 10032",
    );
}

#[test]
fn a_resting_order_that_closes_releases_nothing_until_it_fills() {
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    rests(&mut venue, spy_name(), Side::Sell, "110", "400", "exit");
    refused(&market(&mut venue, qqq_name(), Side::Buy, "1"), REQUIREMENT);
    // The resting sell already closes the whole position, so this one would open a short.
    refused(
        &venue.open_order(limit(spy_name(), Side::Sell, "120", "300", "again")),
        REQUIREMENT,
    );
}

#[test]
fn an_order_that_only_reduces_is_never_refused_for_margin() {
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    quote_at(&mut venue, spy_name(), "70", "80", 2);
    refused(
        &market(&mut venue, spy_name(), Side::Sell, "500"),
        "below the minimum of 2000",
    );
    rests(&mut venue, spy_name(), Side::Sell, "110", "100", "exit");
    fills(&mut venue, spy_name(), Side::Sell, "300");

    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Sell, "300");
    quote_at(&mut venue, spy_name(), "140", "140", 2);
    // It costs 2,000 more than the account's cash, which the venue lends below its minimum equity.
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "301"),
        "below the minimum of 2000",
    );
    fills(&mut venue, spy_name(), Side::Buy, "300");
    assert_eq!(venue.account.borrowed(&usd()), d("2000"));
}

#[test]
fn an_order_that_only_reduces_needs_nothing_valued() {
    // Each request prices its own stock alone, so the QQQ owed has no price when SPY is sold.
    let mut stocks = instruments();
    let _ = stocks.remove(&option_name());
    let mut venue = SimulatedVenue::new(&config_with("10000", finra()), stocks);
    let mut order = |instrument, side, quantity: &str| {
        let mut order = request(instrument, side, quantity, market_prices("100"));
        order.key.cid = ClientOrderId::new(format!("{side}-{quantity}"));
        venue.open_order(order)
    };
    assert!(
        order(spy_name(), Side::Buy, "40")
            .response
            .state
            .is_accepted()
    );
    assert!(
        order(qqq_name(), Side::Sell, "10")
            .response
            .state
            .is_accepted()
    );
    let unvalued = "owes a stock this venue cannot value";
    refused(&order(spy_name(), Side::Sell, "41"), unvalued);
    assert!(
        order(spy_name(), Side::Sell, "40")
            .response
            .state
            .is_accepted()
    );

    // Nor does a sell of a stock that has no price itself.
    let mut config = config_with("10000", finra());
    config.initial_state.balances.push(funded(qqq(), d("10")));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    advance(&mut venue, time(1));
    rests(&mut venue, qqq_name(), Side::Sell, "100", "6", "first");
    refused(
        &venue.open_order(limit(qqq_name(), Side::Sell, "100", "5", "more")),
        "cannot value qqq",
    );
    rests(&mut venue, qqq_name(), Side::Sell, "100", "4", "rest");
}

#[test]
fn an_option_order_s_market_does_not_value_the_stock_beneath_it() {
    let mut config = config_with("10000", finra());
    config.long_option_expiry = LongOptionExpiry::Lapse;
    let mut venue = SimulatedVenue::new(&config, instruments());
    let sold = venue.open_order(request(spy_name(), Side::Sell, "10", market_prices("100")));
    assert!(sold.response.state.is_accepted());
    let mut call = request(option_name(), Side::Buy, "1", market_prices("5"));
    call.key.cid = ClientOrderId::new("call");
    refused(
        &venue.open_order(call),
        "owes a stock this venue cannot value",
    );
}

/// The events of an SPY bar opening at `open` and closing at `close`, at `time(at)`.
fn bar(venue: &mut SimulatedVenue, open: &str, close: &str, at: i64) -> Vec<UnindexedAccountEvent> {
    let (open, close) = (d(open), d(close));
    let bar = MarketBar::new(open, open.max(close), open.min(close), close);
    let observation = MarketObservation::new(MarketSnapshot::from_last_price(Some(close)));
    venue.apply_market(&spy_name(), observation.with_bar(Some(bar)), time(at))
}

/// Whether the last of `events` cancelled an order for want of funds.
fn unaffordable(events: &[UnindexedAccountEvent]) -> bool {
    matches!(
        &order_of(events.last().unwrap()).state,
        OrderState::Inactive(InactiveOrderState::Cancelled(cancelled))
            if cancelled.reason == Some(EndReason::InsufficientFunds)
    )
}

#[test]
fn a_market_order_held_for_a_bar_is_checked_again_at_the_bar_s_price() {
    let config = config_with("10000", finra())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let holding = |side, quantity: &str| {
        let mut venue = venue_of(&config);
        assert!(bar(&mut venue, "100", "100", 2).is_empty());
        fills(&mut venue, spy_name(), side, quantity);
        assert_eq!(venue.orders_open(&[]).unwrap().len(), 1, "held");
        venue
    };

    // 400 shares were all the account could buy at 100.
    let mut venue = holding(Side::Buy, "400");
    assert!(unaffordable(&bar(&mut venue, "100.01", "100.01", 3)));
    assert_eq!(venue.account.borrowed(&usd()), d("0"));
    assert_eq!(venue.account.free(&usd()), d("10000"));

    // The stock is worth what the bar opened at when the order trades, not what it closed at.
    for close in ["100", "50", "200"] {
        let mut venue = holding(Side::Buy, "400");
        let events = bar(&mut venue, "100", close, 3);
        let trades = trades_in(&events);
        assert_eq!(trades.len(), 1, "{close}");
        assert_eq!(trades[0].price, d("100"));
        assert_eq!(venue.account.borrowed(&usd()), d("30000"));
    }

    // Below the minimum equity by the time it is released, the account borrows nothing to open.
    let mut venue = venue_of(&config);
    assert!(bar(&mut venue, "100", "100", 2).is_empty());
    let qqq_bar = MarketBar::new(d("100"), d("100"), d("100"), d("100"));
    let qqq_at = |price: &str| MarketObservation::new(book(price, price)).with_bar(Some(qqq_bar));
    let _ = venue.apply_market(&qqq_name(), qqq_at("100"), time(2));
    fills(&mut venue, qqq_name(), Side::Buy, "100");
    let _ = venue.apply_market(&qqq_name(), qqq_at("100"), time(3));
    assert_eq!(balance(&venue, qqq()).total, d("100"));
    // Sold short at an equity of 3,000, and released at one of 1,990.
    quote_at(&mut venue, qqq_name(), "30", "30", 3);
    fills(&mut venue, spy_name(), Side::Sell, "1");
    quote_at(&mut venue, qqq_name(), "19.9", "19.9", 3);
    assert!(unaffordable(&bar(&mut venue, "100", "100", 4)));
}

#[test]
fn of_orders_held_for_one_bar_the_first_to_arrive_is_decided_first() {
    let config = config_with("10000", finra())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let traded = |events: &[UnindexedAccountEvent]| {
        trades_in(events)
            .iter()
            .map(|trade| (trade.side, trade.quantity))
            .collect::<Vec<_>>()
    };

    // Together they are all the account could buy at 100, so at 100.01 the second goes.
    let mut venue = venue_of(&config);
    assert!(bar(&mut venue, "100", "100", 2).is_empty());
    fills(&mut venue, spy_name(), Side::Buy, "201");
    fills(&mut venue, spy_name(), Side::Buy, "199");
    let events = bar(&mut venue, "100.01", "100.01", 3);
    assert_eq!(traded(&events), [(Side::Buy, d("201"))]);
    assert!(unaffordable(&events));

    // The first sell only closes the long, so it is let through by an account below its
    // requirement: 4,000 against the 4,800 its short in QQQ needs at 160.
    let mut short = config;
    short.initial_state.balances = vec![
        funded(usd(), d("10000")),
        funded(spy(), d("100")),
        AssetBalance::new(
            qqq(),
            Balance::new_margin(d("0"), d("0"), d("100"), d("0")),
            time(0),
        ),
    ];
    let mut venue = venue_of(&short);
    quote_at(&mut venue, qqq_name(), "50", "50", 2);
    assert!(bar(&mut venue, "100", "100", 2).is_empty());
    fills(&mut venue, spy_name(), Side::Sell, "100");
    fills(&mut venue, spy_name(), Side::Sell, "101");
    quote_at(&mut venue, qqq_name(), "160", "160", 3);
    let events = bar(&mut venue, "100", "100", 4);
    assert_eq!(traded(&events), [(Side::Sell, d("100"))]);
    assert!(unaffordable(&events));
}

/// A bar that repeats a print releases the sell that print came after, and not the one sent since.
/// The first is still ahead of the other, so it only closes the long, and is let through by an
/// account below its requirement.
#[test]
fn a_sell_released_ahead_of_one_left_held_only_closes_the_long() {
    let max_age = Duration::from_secs(3_600);
    let mut config = config_with("10000", finra())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open))
        .with_stale_market(StaleMarketPolicy::Wait { max_age });
    config.initial_state.balances = vec![
        funded(usd(), d("10000")),
        funded(spy(), d("100")),
        AssetBalance::new(
            qqq(),
            Balance::new_margin(d("0"), d("0"), d("100"), d("0")),
            time(0),
        ),
    ];
    let mut venue = venue_of(&config);
    quote_at(&mut venue, qqq_name(), "50", "50", 2);
    assert!(bar(&mut venue, "100", "100", 2).is_empty());
    fills(&mut venue, spy_name(), Side::Sell, "100");
    let print = MarketObservation::new(traded("100")).with_trade(Some(MarketTrade::new(d("100"))));
    assert!(venue.apply_market(&spy_name(), print, time(5)).is_empty());
    fills(&mut venue, spy_name(), Side::Sell, "101");
    quote_at(&mut venue, qqq_name(), "160", "160", 6);

    let minute =
        MarketBar::new(d("100"), d("100"), d("100"), d("100")).with_period(Duration::from_secs(60));
    let repeat = MarketObservation::new(traded("100")).with_bar(Some(minute));
    let events = venue.apply_market(&spy_name(), repeat, time(60));

    let sold = trades_in(&events)
        .iter()
        .map(|trade| trade.quantity)
        .collect::<Vec<_>>();
    assert_eq!(sold, [d("100")]);
}

#[test]
fn a_limit_order_held_on_a_stale_market_is_checked_again_when_it_is_released() {
    let max_age = std::time::Duration::from_millis(5);
    let config =
        config_with("10000", finra()).with_stale_market(StaleMarketPolicy::Wait { max_age });
    for (qqq_falls_to, accepted) in [("100", true), ("99.9", false)] {
        let mut venue = venue_of(&config);
        fills(&mut venue, qqq_name(), Side::Buy, "200");
        advance(&mut venue, time(50));
        rests(&mut venue, spy_name(), Side::Buy, "100", "200", "held");
        quote_at(&mut venue, qqq_name(), qqq_falls_to, qqq_falls_to, 51);
        let events = venue.apply_market(
            &spy_name(),
            MarketObservation::new(book("100", "100")),
            time(52),
        );
        assert_eq!(trades_in(&events).len(), usize::from(accepted));
        assert_eq!(unaffordable(&events), !accepted);
    }
}

#[test]
fn a_limit_order_released_by_a_bar_the_model_cannot_price_is_checked_at_the_bar_s_price() {
    /// Prices a taker from the book alone, which a bar without a spread does not have.
    #[derive(Debug)]
    struct BookOnly;
    impl FillModel for BookOnly {
        fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal> {
            fill.market.best_ask
        }
    }
    let max_age = std::time::Duration::from_millis(5);
    let mut config = config_with("0", finra())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open))
        .with_stale_market(StaleMarketPolicy::Wait { max_age });
    config.initial_state.balances = vec![funded(usd(), d("0")), funded(qqq(), d("100"))];
    let mut venue = venue_of(&config).with_fill_model(Arc::new(BookOnly));
    assert!(bar(&mut venue, "100", "100", 2).is_empty());
    advance(&mut venue, time(50));
    rests(&mut venue, spy_name(), Side::Buy, "120", "150", "held");

    // 8,900 against 5,975 at the bar's 100. At the limit it would lose 3,000 of that.
    quote_at(&mut venue, qqq_name(), "89", "89", 51);
    let events = bar(&mut venue, "100", "100", 52);
    let trades = trades_in(&events);
    assert_eq!(trades.len(), 1, "{events:?}");
    assert_eq!(trades[0].price, d("100"));
}

#[test]
fn an_arriving_order_values_the_stock_as_the_rest_of_the_account_is_valued() {
    // The same stock listed twice: the first by name values it.
    let second = InstrumentNameExchange::new("SPY_B");
    let mut listed = instruments();
    listed.insert(
        second.clone(),
        Instrument {
            name_internal: InstrumentNameInternal::new("spy_b"),
            name_exchange: second.clone(),
            ..spy_instrument()
        },
    );
    let mut venue = SimulatedVenue::new_market_driven(&config_with("10000", finra()), listed);
    advance(&mut venue, time(1));
    quote_at(&mut venue, spy_name(), "100", "100", 1);
    quote_at(&mut venue, second.clone(), "200", "200", 1);

    refused(
        &market(&mut venue, second, Side::Buy, "90"),
        "an equity of 1000 usd against a maintenance requirement of 2250",
    );
}

#[test]
fn an_order_resting_on_another_stock_closes_nothing_of_this_one() {
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Buy, "300");
    rests(&mut venue, qqq_name(), Side::Sell, "110", "50", "short");
    // 1,000 of equity, against 1,650 for the short alone.
    quote_at(&mut venue, spy_name(), "70", "70", 2);
    fills(&mut venue, spy_name(), Side::Sell, "300");
}

#[test]
fn a_price_of_zero_values_no_stock() {
    let mut stocks = instruments();
    let _ = stocks.remove(&option_name());
    let mut venue = SimulatedVenue::new(&config_with("10000", finra()), stocks);
    refused(
        &venue.open_order(request(spy_name(), Side::Sell, "1", market_prices("0"))),
        "cannot value spy",
    );
}

#[test]
fn a_flip_needs_margin_for_the_part_it_opens() {
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    refused(
        &market(&mut venue, spy_name(), Side::Sell, "734"),
        "requirement of 10020",
    );
    fills(&mut venue, spy_name(), Side::Sell, "733");
}

#[test]
fn an_account_below_the_minimum_equity_borrows_nothing_to_open() {
    let mut venue = account("1999");
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "20"),
        "an equity of 1999 usd is below the minimum of 2000",
    );
    refused(&market(&mut venue, spy_name(), Side::Sell, "1"), "minimum");
    // Paid for with cash, to the last dollar.
    let mut venue = account("1900");
    fills(&mut venue, spy_name(), Side::Buy, "19");
    // An amend may spend what the order holds.
    let mut venue = account("1900");
    rests(&mut venue, spy_name(), Side::Buy, "90", "20", "spy");
    let more = AmendPatch::default().with_quantity(d("21"));
    assert_eq!(amend_refusal(amend(&mut venue, "spy", more)), None);

    let mut venue = account("2000");
    fills(&mut venue, spy_name(), Side::Buy, "21");
    let mut venue = venue_of(&config_with(
        "1000",
        finra().with_minimum_equity(d("1000")).unwrap(),
    ));
    fills(&mut venue, spy_name(), Side::Buy, "40");
}

#[test]
fn an_order_that_may_not_borrow_is_refused_for_its_balance() {
    let mut venue = venue_of(&config_with(
        "10000",
        UsEquityMarginConfig::new(usd(), MarginEffect::NoSideEffect),
    ));
    let outcome = market(&mut venue, spy_name(), Side::Buy, "500");
    assert!(insufficient_reason(&outcome).starts_with("Available Balance"));
    fills(&mut venue, spy_name(), Side::Buy, "100");
}

#[test]
fn an_option_s_premium_comes_off_the_equity() {
    // The short needs 9,000 of the 10,000, and a contract costs 500.
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Sell, "300");
    refused(
        &market(&mut venue, option_name(), Side::Buy, "3"),
        "an equity of 8500 usd against a maintenance requirement of 9000",
    );
    fills(&mut venue, option_name(), Side::Buy, "1");
    fills(&mut venue, option_name(), Side::Buy, "1");
    // Selling one is not refused, and gives its premium back.
    fills(&mut venue, option_name(), Side::Sell, "1");

    // A resting buy's premium counts as paid.
    let mut venue = account("10000");
    rests(&mut venue, option_name(), Side::Buy, "4", "10", "call");
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "241"),
        "an equity of 6000 usd against a maintenance requirement of 6025",
    );
    fills(&mut venue, spy_name(), Side::Buy, "240");
}

#[test]
fn selling_a_covered_call_is_not_refused_for_margin() {
    let mut config = config_with("10000", finra());
    config.initial_state.balances = vec![funded(usd(), d("10000")), funded(spy(), d("100"))];
    let mut venue = venue_of(&config);
    // An equity of 20,000 backs exactly this.
    fills(&mut venue, qqq_name(), Side::Buy, "700");
    fills(&mut venue, option_name(), Side::Sell, "1");

    // One resting takes no premium off the equity: it would be paid it.
    let mut venue = venue_of(&config);
    rests(&mut venue, option_name(), Side::Sell, "10", "1", "call");
    fills(&mut venue, qqq_name(), Side::Buy, "700");
}

#[test]
fn an_account_whose_cash_is_overdrawn_is_lent_that_too() {
    let mut config = config_with("0", finra());
    config.initial_state.balances = vec![
        AssetBalance::new(
            usd(),
            Balance::new_margin(d("-10"), d("-10"), d("0"), d("0")),
            time(0),
        ),
        funded(spy(), d("100")),
    ];
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "1");
    assert_eq!(venue.account.borrowed(&usd()), d("110"));
}

#[test]
fn buying_back_a_short_option_is_not_refused_for_margin() {
    let mut config = config_with("10000", finra());
    config.initial_state.balances = vec![funded(usd(), d("10000")), funded(spy(), d("100"))];
    let mut venue = venue_of(&config);
    fills(&mut venue, option_name(), Side::Sell, "1");
    fills(&mut venue, qqq_name(), Side::Sell, "600");
    quote_at(&mut venue, qqq_name(), "110", "110", 2);

    refused(
        &market(&mut venue, option_name(), Side::Buy, "2"),
        REQUIREMENT,
    );
    fills(&mut venue, option_name(), Side::Buy, "1");
}

#[test]
fn option_buys_resting_close_a_short_option_only_once() {
    let mut config = config_with("10000", finra());
    config.initial_state.balances = vec![funded(usd(), d("10000")), funded(spy(), d("100"))];
    let mut venue = venue_of(&config);
    fills(&mut venue, option_name(), Side::Sell, "1");
    fills(&mut venue, qqq_name(), Side::Sell, "600");
    quote_at(&mut venue, qqq_name(), "110", "110", 2);

    rests(&mut venue, option_name(), Side::Buy, "4", "1", "close");
    refused(
        &venue.open_order(limit(option_name(), Side::Buy, "4", "1", "again")),
        REQUIREMENT,
    );
}

/// Amends the SPY order resting under `cid`.
fn amend(venue: &mut SimulatedVenue, cid: &str, patch: AmendPatch) -> AmendOutcome {
    let request = amend_of(venue, spy_name(), cid, patch);
    venue.amend_order(request)
}

/// Why an amend was refused for the account's margin, or `None` if it was made.
fn amend_refusal(outcome: AmendOutcome) -> Option<String> {
    match outcome.response.state {
        Ok(_) => None,
        Err(OrderError::Rejected(ApiError::BalanceInsufficient(Some(_), reason))) => Some(reason),
        Err(other) => panic!("expected a margin refusal, got: {other:?}"),
    }
}

#[test]
fn an_amend_is_refused_only_when_it_leaves_the_account_shorter() {
    let quantity = |quantity: &str| AmendPatch::default().with_quantity(d(quantity));
    let mut venue = account("10000");
    fills(&mut venue, qqq_name(), Side::Buy, "40");
    rests(&mut venue, spy_name(), Side::Buy, "90", "400", "spy");

    // The order as it was does not count beside the order as amended.
    for (patch, required) in [
        (quantity("401"), "requirement of 10022.5"),
        (price("91"), "requirement of 10100"),
        // Through the market, so it would fill.
        (price("101"), "requirement of 11000"),
    ] {
        let reason = amend_refusal(amend(&mut venue, "spy", patch)).expect("a refusal");
        assert!(reason.contains(required), "{reason}");
    }

    // QQQ's fall leaves 9,000 against 9,900: the order may shrink, not grow.
    quote_at(&mut venue, qqq_name(), "75", "75", 2);
    assert_eq!(
        amend_refusal(amend(&mut venue, "spy", quantity("399"))),
        None
    );
    assert!(amend_refusal(amend(&mut venue, "spy", quantity("400"))).is_some());
    assert_eq!(amend_refusal(amend(&mut venue, "spy", price("89"))), None);
}

#[test]
fn an_account_owing_a_stock_with_no_price_opens_nothing() {
    let mut config = config_with("10000", finra());
    config.initial_state.balances.push(AssetBalance::new(
        qqq(),
        Balance::new_margin(d("0"), d("0"), d("1"), d("0")),
        time(0),
    ));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    advance(&mut venue, time(1));
    quote_at(&mut venue, spy_name(), "100", "100", 1);

    refused(
        &market(&mut venue, spy_name(), Side::Buy, "1"),
        "owes a stock this venue cannot value",
    );
    // A stock with no price itself is not opened either, even at a limit.
    let mut venue =
        SimulatedVenue::new_market_driven(&config_with("10000", finra()), instruments());
    advance(&mut venue, time(1));
    refused(
        &venue.open_order(limit(qqq_name(), Side::Buy, "100", "1", "blind")),
        "cannot value qqq",
    );
}

fn capacity(
    venue: &SimulatedVenue,
    instrument: InstrumentNameExchange,
    side: Side,
) -> Option<Decimal> {
    venue
        .borrow_capacity(&instrument, side)
        .unwrap()
        .borrowable_now
}

#[test]
fn the_borrow_capacity_is_the_loan_behind_the_largest_order_accepted() {
    type Setup = fn(&mut SimulatedVenue);
    let cases: [(Setup, &str, &str); 11] = [
        // 40,000 of stock on 10,000 of cash; 333.33 shares short.
        (|_| {}, "30000", "333.33"),
        // Holding 100: the rest of the 40,000; sold, then 333.33 short.
        (
            |venue| fills(venue, spy_name(), Side::Buy, "100"),
            "30000",
            "333.33",
        ),
        // Short 100: bought back out of the 20,000 of cash, then 40,000 long.
        (
            |venue| fills(venue, spy_name(), Side::Sell, "100"),
            "30000",
            "233.33",
        ),
        // 2,500 backs QQQ, whose 10,000 took all the cash.
        (
            |venue| fills(venue, qqq_name(), Side::Buy, "100"),
            "30000",
            "250",
        ),
        // A resting buy takes 2,250 of the equity, and holds 9,000 of the cash.
        (
            |venue| rests(venue, spy_name(), Side::Buy, "90", "100", "rest"),
            "30000",
            "333.33",
        ),
        // A resting sell takes 3,300, and has borrowed 100.
        (
            |venue| rests(venue, spy_name(), Side::Sell, "110", "100", "rest"),
            "30000",
            "223.33",
        ),
        // A resting option buy takes 4,000 of both.
        (
            |venue| rests(venue, option_name(), Side::Buy, "4", "10", "rest"),
            "18000",
            "200",
        ),
        // Long 100, and a resting sell of 200 takes 6,600 of a sell's room, none of a buy's.
        (
            |venue| {
                fills(venue, spy_name(), Side::Buy, "100");
                rests(venue, spy_name(), Side::Sell, "110", "200", "rest");
            },
            "30000",
            "213.33",
        ),
        // 3,250 left for SPY: selling all 100 would leave two resting sells to open 3,450, so
        // 6.06 stay for the lower of them to close.
        (
            |venue| {
                fills(venue, spy_name(), Side::Buy, "100");
                rests(venue, spy_name(), Side::Sell, "120", "50", "far");
                rests(venue, spy_name(), Side::Sell, "110", "50", "near");
                fills(venue, qqq_name(), Side::Buy, "270");
            },
            "3000",
            "93.93",
        ),
        // The mirror image: 3,250 left, and two resting buys would open 4,250, so 44.44 of the
        // short stay for the higher of them to close. Selling opens 250 more at 30 a share.
        (
            |venue| {
                fills(venue, spy_name(), Side::Sell, "100");
                rests(venue, spy_name(), Side::Buy, "80", "100", "far");
                rests(venue, spy_name(), Side::Buy, "90", "100", "near");
                fills(venue, qqq_name(), Side::Buy, "270");
            },
            "5555.55",
            "8.33",
        ),
        // Nothing to close, and just room for what rests.
        (
            |venue| {
                rests(venue, spy_name(), Side::Buy, "80", "100", "rest");
                fills(venue, qqq_name(), Side::Buy, "320");
            },
            "0",
            "66.66",
        ),
    ];
    for (index, (setup, buy, sell)) in cases.into_iter().enumerate() {
        for (side, expected) in [(Side::Buy, buy), (Side::Sell, sell)] {
            let mut venue = account("10000");
            setup(&mut venue);
            let room = capacity(&venue, spy_name(), side).expect("every stock has a price");
            assert_eq!(
                room.trunc_with_scale(2),
                d(expected),
                "case {index}, {side}"
            );

            // What the account has free goes first, at a price of 100 a share.
            let (asset, per_share) = match side {
                Side::Buy => (usd(), d("100")),
                Side::Sell => (spy(), d("1")),
            };
            let most = ((venue.account.free(&asset) + room) / per_share).trunc_with_scale(2);
            refused(
                &market(
                    &mut venue,
                    spy_name(),
                    side,
                    &(most + d("0.01")).to_string(),
                ),
                REQUIREMENT,
            );
            if !most.is_zero() {
                fills(&mut venue, spy_name(), side, &most.to_string());
            }
        }
    }
}

#[test]
fn an_account_with_no_equity_to_spare_has_no_capacity() {
    // Below the minimum equity.
    let venue = account("1999");
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("0")));
    assert_eq!(capacity(&venue, spy_name(), Side::Sell), Some(d("0")));
    // At the minimum it borrows: 8,000 of stock on 2,000 of cash, or 66.66 shares short.
    let venue = account("2000");
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("6000")));
    assert_eq!(
        capacity(&venue, spy_name(), Side::Sell).map(|room| room.trunc_with_scale(2)),
        Some(d("66.66"))
    );

    // Below it, what closes a position is still lent: 300 shares at 140, on 40,000 of cash.
    let mut venue = account("10000");
    fills(&mut venue, spy_name(), Side::Sell, "300");
    quote_at(&mut venue, spy_name(), "140", "140", 2);
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("2000")));
    assert_eq!(capacity(&venue, spy_name(), Side::Sell), Some(d("0")));
    fills(&mut venue, spy_name(), Side::Buy, "300");

    // Every dollar backs QQQ.
    let mut venue = account("10000");
    fills(&mut venue, qqq_name(), Side::Buy, "400");
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("0")));
    assert_eq!(capacity(&venue, spy_name(), Side::Sell), Some(d("0")));

    // Below its requirement.
    quote_at(&mut venue, qqq_name(), "95", "95", 2);
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("0")));
    assert_eq!(capacity(&venue, qqq_name(), Side::Buy), Some(d("0")));

    // QQQ's fall leaves 2,362.5 for SPY. Whatever that bought, the sells resting on SPY would
    // still open more than it backs.
    let mut venue = account("10000");
    rests(&mut venue, spy_name(), Side::Sell, "110", "200", "rest");
    fills(&mut venue, qqq_name(), Side::Buy, "130");
    quote_at(&mut venue, qqq_name(), "55", "55", 2);
    assert_eq!(capacity(&venue, spy_name(), Side::Buy), Some(d("0")));
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "94"),
        REQUIREMENT,
    );
}

#[test]
fn a_call_is_kept_for_exercise_on_what_the_account_may_borrow() {
    use crate::expiry::{ExpiryAnchor, ExpirySellOut};
    // Exercising one takes 10,000 of cash for 100 shares, on a tenth of a contract's premium.
    for (cash, kept) in [("4000", true), ("2900", false)] {
        let mut config = config_with(cash, finra());
        config.expiry_sell_out = Some(ExpirySellOut::new(ExpiryAnchor::BeforeExpiry(
            std::time::Duration::from_secs(10),
        )));
        let mut venue = venue_of(&config);
        fills(&mut venue, option_name(), Side::Buy, "1");
        quote_at(&mut venue, spy_name(), "120", "120", 50);
        quote_at(&mut venue, option_name(), "20", "20", 50);

        let sold = venue
            .advance_time(time(90))
            .iter()
            .any(|event| matches!(event.kind, AccountEventKind::Trade(_)));
        assert_eq!(sold, !kept, "{cash}");
    }
}

#[test]
fn a_put_held_leaves_what_a_call_may_borrow_to_exercise() {
    use crate::expiry::{ExpiryAnchor, ExpirySellOut};
    let put_name = InstrumentNameExchange::new("QQQ_P100");
    let mut listed = instruments();
    let mut put = option_instrument(OptionKind::Put, OptionSettlement::Physical);
    put.name_internal = InstrumentNameInternal::new("qqq_p100");
    put.name_exchange = put_name.clone();
    put.underlying.base = qqq();
    listed.insert(put_name.clone(), put);

    // Buying QQQ on this account needs all of its price, so it could borrow nothing to.
    let all = |_| MarginSchedule::new(vec![MarginBand::new(d("0"), d("1"))]).unwrap();
    let mut config = config_with(
        "4000",
        finra()
            .with_stock_maintenance(qqq(), StockMarginRequirement::new(all(()), all(())))
            .unwrap(),
    );
    config.expiry_sell_out = Some(ExpirySellOut::new(ExpiryAnchor::BeforeExpiry(
        std::time::Duration::from_secs(10),
    )));
    let mut venue = SimulatedVenue::new_market_driven(&config, listed);
    advance(&mut venue, time(1));
    for (name, price) in [
        (spy_name(), "100"),
        (qqq_name(), "100"),
        (option_name(), "5"),
        (put_name.clone(), "1"),
    ] {
        quote_at(&mut venue, name, price, price, 1);
    }
    fills(&mut venue, option_name(), Side::Buy, "1");
    fills(&mut venue, put_name, Side::Buy, "1");
    quote_at(&mut venue, spy_name(), "120", "120", 50);
    quote_at(&mut venue, option_name(), "20", "20", 50);

    let _ = venue.advance_time(time(90));
    assert!(
        venue
            .positions
            .get(&option_name())
            .is_some_and(NetPosition::is_long),
        "the call is kept for exercise"
    );
}

#[test]
fn an_instrument_quoted_in_another_asset_is_refused_when_the_venue_is_built() {
    let mut foreign = instruments();
    for (name, base) in [("ZZZ", "zzz"), ("VOD", "vod")] {
        foreign.insert(
            InstrumentNameExchange::new(name),
            Instrument {
                name_internal: InstrumentNameInternal::new(base),
                name_exchange: InstrumentNameExchange::new(name),
                underlying: Underlying {
                    base: AssetNameExchange::new(base),
                    quote: AssetNameExchange::new("gbp"),
                },
                ..spy_instrument()
            },
        );
    }
    let expected = NotQuotedInCash {
        instrument: InstrumentNameExchange::new("VOD"),
        quote: AssetNameExchange::new("gbp"),
        cash: usd(),
    };
    let config = config_with("10000", finra());
    assert_eq!(
        SimulatedVenue::try_new(&config, foreign.clone()).err(),
        Some(VenueConfigError::NotQuotedInCash(expected.clone()))
    );

    // A cross margin account may trade them, and its snapshot is not restored as this one's.
    let cross = option_config("10000", FeeModelConfig::default())
        .with_spot_margin(SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow).unwrap());
    let snapshot = SimulatedVenue::new(&cross, foreign.clone()).snapshot();
    assert_eq!(
        SimulatedVenue::from_snapshot(&config, foreign, snapshot).err(),
        Some(VenueRestoreError::NotQuotedInCash(expected))
    );
}

#[test]
fn fees_taken_in_shares_are_refused() {
    let config = config_with("10000", finra()).with_spot_fee_asset(SpotFeeAsset::Received);
    assert_eq!(
        SimulatedVenue::try_new(&config, instruments()).err(),
        Some(VenueConfigError::StockFeesInShares(StockFeesInShares))
    );
    let snapshot = account("10000").snapshot();
    assert_eq!(
        SimulatedVenue::from_snapshot(&config, instruments(), snapshot).err(),
        Some(VenueRestoreError::StockFeesInShares(StockFeesInShares))
    );
    // A cross margin account may be charged so.
    let cross = option_config("10000", FeeModelConfig::default())
        .with_spot_margin(SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow).unwrap())
        .with_spot_fee_asset(SpotFeeAsset::Received);
    assert!(SimulatedVenue::try_new(&cross, instruments()).is_ok());
}

#[test]
fn a_venue_priced_by_each_request_values_the_stock_at_the_order_s_own_market() {
    let mut instruments = instruments();
    let _ = instruments.remove(&option_name());
    let config = config_with("10000", finra());
    let mut venue = SimulatedVenue::new(&config, instruments);
    let mut buy = |instrument: InstrumentNameExchange, quantity: &str| {
        let mut order = request(instrument, Side::Buy, quantity, market_prices("100"));
        order.key.cid = ClientOrderId::new(quantity);
        venue.open_order(order)
    };

    refused(&buy(spy_name(), "401"), "requirement of 10025");
    assert!(buy(spy_name(), "300").response.state.is_accepted());
    // Nothing prices SPY now, so it counts as no equity beside the 20,000 owed.
    refused(&buy(qqq_name(), "1"), "an equity of -20000 usd is below");
}
