//! A US stock margin account that falls short of its requirements: the daily cutoff, margin calls,
//! and a liquidation of as much as ends the shortfall.

use super::{
    options::{balance, option_name, sell, spy, spy_name, usd},
    us_equity::{
        config_with, fills, finra, instruments, market, qqq, qqq_name, quote_at, refused, rests,
        venue_of,
    },
    *,
};
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig},
    margin::{SpotMarginKind, SpotMarginLiquidation, SpotMarginRegime},
    market::VenueTradingState,
    notice::{AccountNotice, NoticeKind},
    stock_margin::{MarginBand, MarginEnforcement, MarginSchedule, StockMarginRequirement},
};
use rustrade_instrument::{
    calendar::DailySession,
    corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy},
};
use std::time::Duration;

const LIQUIDATE: MarginEnforcement = MarginEnforcement::Liquidate {
    cutoff_before_close: None,
};

/// Ten minutes before the close: 20:50 UTC here.
const TEN_MINUTES: Duration = Duration::from_secs(600);

const LIQUIDATE_DAILY: MarginEnforcement = MarginEnforcement::Liquidate {
    cutoff_before_close: Some(TEN_MINUTES),
};

fn call(due_after: u8) -> MarginEnforcement {
    MarginEnforcement::Call {
        due_after,
        cutoff_before_close: TEN_MINUTES,
    }
}

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// November 2023, New York on EST: sessions from 14:30 to 21:00 UTC, every weekday.
fn sessions() -> SessionConfig {
    SessionConfig::new(SessionCalendarConfig::Daily(
        DailySession::new(
            jiff::civil::time(9, 30, 0, 0),
            jiff::civil::time(16, 0, 0, 0),
            rustrade_instrument::zone::new_york().clone(),
        )
        .unwrap(),
    ))
}

/// An account of `cash` under FINRA's minimums and `enforcement`, with every stock at 100.
fn account(cash: &str, enforcement: MarginEnforcement) -> SimulatedVenue {
    venue_of(&config_with(cash, finra().with_enforcement(enforcement)).with_sessions(sessions()))
}

/// [`account`], with its clock moved to `now` and every stock at 100 there.
fn account_at(cash: &str, enforcement: MarginEnforcement, now: &str) -> SimulatedVenue {
    let mut venue = account(cash, enforcement);
    let _ = venue.advance_time(at(now));
    let _ = set(&mut venue, spy_name(), "100", now);
    let _ = set(&mut venue, qqq_name(), "100", now);
    venue
}

/// Sets `instrument` trading at `price`, without a spread, at `when`.
fn set(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    price: &str,
    when: &str,
) -> Vec<UnindexedAccountEvent> {
    set_at(venue, instrument, price, at(when))
}

fn set_at(
    venue: &mut SimulatedVenue,
    instrument: InstrumentNameExchange,
    price: &str,
    when: Timestamp,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument,
        MarketObservation::new(book(price, price)),
        when,
    )
}

fn notices(events: &[UnindexedAccountEvent]) -> Vec<&AccountNotice<InstrumentNameExchange>> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::Notice(notice) => Some(notice),
            _ => None,
        })
        .collect()
}

/// The kind and status of each notice in `events`.
fn told(events: &[UnindexedAccountEvent]) -> Vec<(NoticeKind, String)> {
    notices(events)
        .iter()
        .map(|notice| (notice.kind, notice.status.to_string()))
        .collect()
}

fn says(kind: NoticeKind, status: &str) -> Vec<(NoticeKind, String)> {
    vec![(kind, status.to_owned())]
}

/// The instrument, side and quantity of each trade in `events`, each a forced one.
fn forced(events: &[UnindexedAccountEvent]) -> Vec<(InstrumentNameExchange, Side, Decimal)> {
    super::options::trades(events)
        .into_iter()
        .map(|trade| {
            assert_eq!(trade.origin, TradeOrigin::Liquidation);
            assert_eq!(trade.client_order_id, None);
            (trade.instrument.clone(), trade.side, trade.quantity)
        })
        .collect()
}

/// A requirement of `rate` of the price, long and short.
fn own(rate: &str) -> StockMarginRequirement {
    let schedule = || MarginSchedule::new(vec![MarginBand::new(Decimal::ZERO, d(rate))]).unwrap();
    StockMarginRequirement::new(schedule(), schedule())
}

fn net(venue: &SimulatedVenue, asset: AssetNameExchange) -> Decimal {
    balance(venue, asset).net_asset()
}

#[test]
fn an_account_without_enforcement_is_left_below_its_requirement() {
    let mut venue = venue_of(&config_with("10000", finra()));
    fills(&mut venue, spy_name(), Side::Buy, "400");
    assert!(set_at(&mut venue, spy_name(), "80", time(2)).is_empty());
    assert_eq!(net(&venue, spy()), d("400"));
}

#[test]
fn a_maintenance_shortfall_sells_only_as_many_shares_as_end_it() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");

    // An equity of 9,600 against 9,900: 300 short, and each share sold frees 24.75.
    let events = set_at(&mut venue, spy_name(), "99", time(2));

    assert_eq!(told(&events), says(NoticeKind::Liquidation, "maintenance"));
    let notice = notices(&events)[0];
    assert_eq!(notice.margin_level, Some(d("9600") / d("9900")));
    assert_eq!(notice.time_exchange, time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("13"))]);
    assert_eq!(net(&venue, spy()), d("387"));
    assert_eq!(
        venue.account.borrowed(&usd()),
        d("28713"),
        "the proceeds repay the loan"
    );
    assert!(!venue.liquidation.under_way());
    assert!(set_at(&mut venue, spy_name(), "99", time(3)).is_empty());
}

#[test]
fn equity_at_exactly_the_requirement_is_not_short() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    assert!(set_at(&mut venue, spy_name(), "100", time(2)).is_empty());
}

#[test]
fn the_spread_and_fee_a_forced_trade_pays_are_sold_for_too() {
    let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    config.fee_model = FeeModelConfig::Percentage(PercentageFeeModel {
        rate: d("0.01"),
        maker_rate: None,
    });
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "300");
    // 300 bought for 30,000 and a fee of 300: a debt of 20,300.
    // At a mid of 85: an equity of 5,200 against 6,375. A share sold at 84 frees 21.25, and costs
    // the spread of 1 and a fee of 0.84: 1,175 / 19.41, so 61.
    let events = venue.apply_market(
        &spy_name(),
        MarketObservation::new(book("84", "86")),
        time(2),
    );
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("61"))]);
    assert!(!venue.liquidation.under_way());
}

/// A fee of 1 an order, whatever its size.
fn a_dollar_an_order() -> FeeModelConfig {
    let component =
        FeeComponent::new(FeeBasis::PerContract(Decimal::ZERO)).with_min_per_order(d("1"));
    FeeModelConfig::Composite(CompositeFeeModel::new(vec![component]).unwrap())
}

#[test]
fn a_fee_per_order_does_not_make_a_small_shortfall_close_the_whole_position() {
    let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    config.fee_model = a_dollar_an_order();
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "399");
    // Short by 0.84. One share frees 24.98, and costs 1.
    let events = set_at(&mut venue, spy_name(), "99.917", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("1"))]);
    assert!(!venue.liquidation.under_way());

    // A debt of 29,802.083 against 398 shares: short by 24.62. A share frees 24.94, which the fee
    // makes too little.
    let events = set_at(&mut venue, spy_name(), "99.757", time(3));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("2"))]);
}

#[test]
fn a_position_whose_closing_costs_more_than_it_frees_is_closed_whole() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    // At a mid of 99 each share frees 24.75, and selling it costs 30.
    let events = venue.apply_market(
        &spy_name(),
        MarketObservation::new(book("69", "129")),
        time(2),
    );
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("400"))]);
}

#[test]
fn a_position_is_closed_by_its_instrument_s_step() {
    // 300 short, at 24.75 a share: 12.1. A step of zero is no step.
    for (step, sold) in [("0.5", "12.5"), ("0", "13")] {
        let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
        let mut rules = OrderRules::default();
        rules.quantity.step = Some(d(step));
        config.order_rules.insert(spy_name(), rules);
        let mut venue = venue_of(&config);
        fills(&mut venue, spy_name(), Side::Buy, "400");
        let events = set_at(&mut venue, spy_name(), "99", time(2));
        assert_eq!(forced(&events), [(spy_name(), Side::Sell, d(sold))]);
    }
}

#[test]
fn the_position_that_frees_the_most_is_closed_first() {
    let margin = finra()
        .with_enforcement(LIQUIDATE)
        .with_stock_maintenance(qqq(), own("0.9"))
        .unwrap();
    let mut venue = venue_of(&config_with("10000", margin));
    // The smaller position requires more: 4,500, against 5,000 at first and 4,500 at 90.
    fills(&mut venue, spy_name(), Side::Buy, "200");
    fills(&mut venue, qqq_name(), Side::Buy, "55");
    // SPY at 90: an equity of 8,000 against 4,500 and 4,950.
    let events = set_at(&mut venue, spy_name(), "90", time(2));
    // 1,450 short, at 90 a share.
    assert_eq!(forced(&events), [(qqq_name(), Side::Sell, d("17"))]);
}

#[test]
fn a_position_that_is_not_enough_is_closed_whole_before_the_next() {
    let mut venue = account("10000", LIQUIDATE);
    // 100 owed and 200 held take all the cash the short raised.
    fills(&mut venue, spy_name(), Side::Sell, "100");
    fills(&mut venue, qqq_name(), Side::Buy, "200");
    assert_eq!(net(&venue, usd()), Decimal::ZERO);

    // An equity of 1,000 against 5,700 for the short and 5,000 for the long.
    let events = set_at(&mut venue, spy_name(), "190", time(2));

    assert_eq!(
        forced(&events),
        [
            (spy_name(), Side::Buy, d("100")),
            (qqq_name(), Side::Sell, d("160")),
        ]
    );
    let owed = venue.account.borrowed(&spy());
    assert_eq!(
        owed,
        Decimal::ZERO,
        "the buy borrows cash and repays the shares"
    );
    assert_eq!(net(&venue, spy()), Decimal::ZERO);
    assert_eq!(net(&venue, qqq()), d("40"));
    assert_eq!(net(&venue, usd()), d("-3000"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "maintenance"));
}

#[test]
fn a_short_is_bought_back_as_far_as_needed_and_its_loan_repaid() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Sell, "333");
    // An equity of 9,001 against 10,289.7, at 30.9 a share: 41.7 shares.
    let events = set_at(&mut venue, spy_name(), "103", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Buy, d("42"))]);
    assert_eq!(venue.account.borrowed(&spy()), d("291"));
}

#[test]
fn a_short_bought_back_with_exactly_the_cash_held_borrows_nothing() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Sell, "100");
    let events = set_at(&mut venue, spy_name(), "200", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Buy, d("100"))]);
    assert_eq!(net(&venue, usd()), Decimal::ZERO);
    let restated = events
        .iter()
        .filter(|event| {
            matches!(&event.kind, AccountEventKind::BalanceSnapshot(balance) if balance.0.asset == spy())
        })
        .count();
    assert_eq!(restated, 1, "the buy repays the shares itself: {events:?}");
}

#[test]
fn a_liquidation_goes_on_as_depth_allows_and_opens_nothing_until_it_ends() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let thin = |price: &str| {
        MarketObservation::new(book(price, price))
            .with_depth(MarketDepth::new(Some(d("5")), Some(d("5"))))
    };

    let events = venue.apply_market(&spy_name(), thin("99"), time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("5"))]);
    assert!(venue.liquidation.under_way());
    refused(
        &market(&mut venue, qqq_name(), Side::Buy, "1"),
        "being liquidated",
    );
    rests(&mut venue, spy_name(), Side::Sell, "120", "10", "reduces");

    let events = venue.apply_market(&spy_name(), thin("99"), time(3));
    assert_eq!(told(&events), [], "told once");
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("5"))]);
    assert_eq!(venue.account.orders_open().count(), 0, "and cancelled");

    // 300 less 10 at 24.75: 2.1 more.
    let events = venue.apply_market(&spy_name(), thin("99"), time(4));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("3"))]);
    assert!(!venue.liquidation.under_way());
}

#[test]
fn a_book_with_nothing_left_is_not_traded_or_priced() {
    let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    config.slippage = SlippageConfig::uniform(d("0.001"), d("0.002"), 7).unwrap();
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "390");
    let mut one_draw_on = venue.slippage.clone();
    let _ = one_draw_on.apply(Side::Sell, d("98"));

    let thin = MarketObservation::new(book("98", "98"))
        .with_depth(MarketDepth::new(Some(d("5")), Some(d("5"))));
    let events = venue.apply_market(&spy_name(), thin, time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("5"))]);
    assert_eq!(venue.slippage, one_draw_on, "one fill, one draw");

    assert!(venue.liquidation.under_way());
    assert_eq!(venue.advance_time(time(3)), []);
    assert_eq!(venue.slippage, one_draw_on, "no fill, no draw");
}

/// Charges 10 for each loan of cash as it is taken, and nothing after.
#[derive(Debug)]
struct TenAtBorrow;

impl MarginInterestModel for TenAtBorrow {
    fn next_boundary(&self, _: &AssetNameExchange, _: Timestamp) -> Option<Timestamp> {
        None
    }

    fn charge(
        &self,
        asset: &AssetNameExchange,
        _: Decimal,
        due: InterestDue,
    ) -> Option<InterestCharge> {
        (*asset == usd() && matches!(due, InterestDue::Borrow(_)))
            .then(|| InterestCharge::new(d("10"), None))
    }
}

#[test]
fn what_a_forced_trade_leaves_short_is_closed_in_the_same_stock() {
    let margin = finra()
        .with_enforcement(LIQUIDATE)
        .with_stock_maintenance(qqq(), own("0.01"))
        .unwrap();
    let mut venue = SimulatedVenue::new_market_driven(&config_with("10000", margin), instruments())
        .with_margin_interest(Arc::new(TenAtBorrow));
    advance(&mut venue, time(1));
    quote_at(&mut venue, spy_name(), "100", "100", 1);
    quote_at(&mut venue, qqq_name(), "100", "100", 1);
    fills(&mut venue, spy_name(), Side::Sell, "100");
    fills(&mut venue, qqq_name(), Side::Buy, "200");
    assert_eq!(net(&venue, usd()), Decimal::ZERO);

    // An equity of 4,000 against 4,800 and 200, at 48 a share: 21, which frees 8 more than needed.
    // The cash borrowed to pay for them costs 10, so the account is still 2 short.
    let events = set_at(&mut venue, spy_name(), "160", time(2));
    assert_eq!(
        forced(&events),
        [
            (spy_name(), Side::Buy, d("21")),
            (spy_name(), Side::Buy, d("1")),
        ]
    );
    assert!(!venue.liquidation.under_way());
}

#[test]
fn a_halted_stock_waits_to_trade_and_the_next_is_sold_instead() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "300");
    fills(&mut venue, qqq_name(), Side::Buy, "100");
    let halted =
        MarketObservation::new(book("80", "80")).with_trading(Some(VenueTradingState::Halted));

    // An equity of 4,000 against 6,000 and 2,500: QQQ frees no more than 2,500.
    let events = venue.apply_market(&spy_name(), halted, time(2));
    assert_eq!(forced(&events), [(qqq_name(), Side::Sell, d("100"))]);
    assert!(venue.liquidation.under_way());

    let resumed =
        MarketObservation::new(book("80", "80")).with_trading(Some(VenueTradingState::Trading));
    let events = venue.apply_market(&spy_name(), resumed, time(3));
    // 2,000 left, at 20 a share.
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("100"))]);
    assert!(!venue.liquidation.under_way());
}

#[test]
fn a_stock_whose_session_is_closed_waits_for_the_open() {
    let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    config.sessions = Some(sessions().with_when_closed(ClosedSessionPolicy::Hold));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    advance(&mut venue, at("2023-11-15T15:00:00Z"));
    let _ = set(&mut venue, spy_name(), "100", "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");

    let events = set(&mut venue, spy_name(), "99", "2023-11-15T23:00:00Z");
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "maintenance"));
    assert_eq!(forced(&events), []);

    let events = venue.advance_time(at("2023-11-16T14:30:00Z"));
    assert_eq!(forced(&events), [], "open, but not observed since");
    let events = set(&mut venue, spy_name(), "99", "2023-11-16T14:31:00Z");
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("13"))]);
}

#[test]
fn shares_securing_a_short_call_are_not_sold() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "390");
    let _ = sell(&mut venue, "3");
    assert_eq!(balance(&venue, spy()).free, d("90"));
    // The premium of 1,500 is equity: 3,700 against 8,190 at 84.
    let events = set_at(&mut venue, spy_name(), "84", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("90"))]);
    assert_eq!(net(&venue, spy()), d("300"));
    assert!(venue.liquidation.under_way());
}

#[test]
fn a_liquidation_cancels_the_orders_that_rest() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "390");
    rests(&mut venue, spy_name(), Side::Sell, "120", "390", "ask");
    assert_eq!(balance(&venue, spy()).free, Decimal::ZERO);
    let events = set_at(&mut venue, spy_name(), "98", time(2));
    assert_eq!(venue.account.orders_open().count(), 0);
    assert_eq!(forced(&events).len(), 1, "of the shares the order held");
}

#[test]
fn a_maintenance_call_is_restored_by_a_price_that_recovers() {
    let mut venue = account_at("10000", call(2), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");

    let events = set(&mut venue, spy_name(), "99", "2023-11-15T15:01:00Z");
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "maintenance"));
    assert_eq!(forced(&events), []);
    let events = set(&mut venue, spy_name(), "98", "2023-11-15T15:02:00Z");
    assert_eq!(told(&events), [], "called once");

    let events = set(&mut venue, spy_name(), "101", "2023-11-15T15:03:00Z");
    assert_eq!(
        told(&events),
        says(NoticeKind::MarginRestored, "maintenance")
    );
    assert_eq!(
        notices(&events)[0].margin_level,
        Some(d("10400") / d("10100"))
    );
    assert_eq!(net(&venue, spy()), d("400"));
}

/// A maintenance call sent at `called` and due `due_after` cutoffs after that day's is liquidated
/// at `due`, and not before.
#[track_caller]
fn a_call_falls_due(due_after: u8, called: &str, due: &str) {
    let mut venue = account_at("10000", call(due_after), "2023-11-15T15:00:00Z");
    // Bought at twice the equity, so that no cutoff finds the initial requirement short.
    let _ = venue.advance_time(at(called) - SignedDuration::from_secs(1));
    let _ = set_at(
        &mut venue,
        spy_name(),
        "100",
        at(called) - SignedDuration::from_secs(1),
    );
    fills(&mut venue, spy_name(), Side::Buy, "200");
    let events = set(&mut venue, spy_name(), "60", called);
    // An equity of 2,000 against 3,000.
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "maintenance"));

    let before = venue.advance_time(at(due) - SignedDuration::from_secs(1));
    assert_eq!(forced(&before), [], "{before:?}");
    assert_eq!(venue.next_deadline(), Some(at(due)));
    let events = venue.advance_time(at(due));
    assert_eq!(
        told(&events).last(),
        says(NoticeKind::Liquidation, "maintenance").last()
    );
    assert_eq!(forced(&events)[0], (spy_name(), Side::Sell, d("67")));
}

#[test]
fn a_call_falls_due_the_days_after_the_one_it_was_sent_on() {
    // Wednesday to Friday.
    a_call_falls_due(2, "2023-11-15T16:00:00Z", "2023-11-17T20:50:00Z");
    // Friday to Tuesday.
    a_call_falls_due(2, "2023-11-17T16:00:00Z", "2023-11-21T20:50:00Z");
    // After Wednesday's cutoff, so on Thursday.
    a_call_falls_due(1, "2023-11-15T20:55:00Z", "2023-11-17T20:50:00Z");
    // By the end of the day.
    a_call_falls_due(0, "2023-11-15T16:00:00Z", "2023-11-15T20:50:00Z");
}

#[test]
fn a_day_s_purchases_beyond_twice_the_equity_are_called_at_the_cutoff() {
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    assert_eq!(venue.next_deadline(), Some(at("2023-11-15T20:50:00Z")));

    // The driver may pass the cutoff: the call is stamped at it.
    let events = venue.advance_time(at("2023-11-15T21:30:00Z"));
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "initial"));
    let notice = notices(&events)[0];
    assert_eq!(notice.time_exchange, at("2023-11-15T20:50:00Z"));
    assert_eq!(notice.margin_level, Some(d("0.5")));

    let events = venue.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "initial"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("200"))]);
    assert!(!venue.liquidation.under_way());
    let events = venue.advance_time(at("2023-11-20T21:00:00Z"));
    assert_eq!(events, [], "and holds from then on");
}

#[test]
fn an_initial_call_is_met_by_selling() {
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let _ = set(&mut venue, spy_name(), "100", "2023-11-16T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Sell, "199");
    assert_eq!(told(&venue.advance_time(at("2023-11-16T15:01:00Z"))), []);
    fills(&mut venue, spy_name(), Side::Sell, "1");
    assert_eq!(
        told(&venue.advance_time(at("2023-11-16T15:02:00Z"))),
        says(NoticeKind::MarginRestored, "initial")
    );
    assert_eq!(told(&venue.advance_time(at("2023-11-20T21:00:00Z"))), []);
}

#[test]
fn a_round_trip_within_the_day_is_not_called() {
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    fills(&mut venue, spy_name(), Side::Sell, "200");
    assert_eq!(venue.advance_time(at("2023-11-15T20:50:00Z")), []);
}

#[test]
fn a_fall_in_price_alone_is_not_called_at_the_cutoff_and_a_purchase_only_for_itself() {
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "200");
    assert_eq!(venue.advance_time(at("2023-11-15T20:50:00Z")), []);

    // An equity of 8,000 against 9,000.
    let _ = set(&mut venue, spy_name(), "90", "2023-11-16T15:00:00Z");
    assert_eq!(venue.advance_time(at("2023-11-16T20:50:00Z")), []);

    // 9,450 with 10 more: 1,450 short, of which the day's trades added 450, at 45 a share.
    let _ = set(&mut venue, spy_name(), "90", "2023-11-17T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "10");
    let events = venue.advance_time(at("2023-11-17T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "initial"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("10"))]);
}

#[test]
fn what_the_day_s_trades_added_is_closed_without_counting_the_fee_against_it() {
    let mut config =
        config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY)).with_sessions(sessions());
    config.fee_model = FeeModelConfig::Percentage(PercentageFeeModel {
        rate: d("0.01"),
        maker_rate: None,
    });
    let mut venue = venue_of(&config);
    let _ = venue.advance_time(at("2023-11-15T15:00:00Z"));
    fills(&mut venue, spy_name(), Side::Buy, "190");
    assert_eq!(venue.advance_time(at("2023-11-15T20:50:00Z")), []);

    // An equity of 7,901 against 9,000, of which the 190 shares held before require 8,550. The
    // fee lowers the equity, but not below what already falls short: 450, at 45 a share.
    let _ = set(&mut venue, spy_name(), "90", "2023-11-16T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "10");
    let events = venue.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "initial"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("10"))]);
    assert!(!venue.liquidation.under_way());
}

#[test]
fn a_short_opened_is_held_to_the_initial_requirement_at_the_cutoff() {
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Sell, "300");
    let events = venue.advance_time(at("2023-11-15T20:50:00Z"));
    assert_eq!(forced(&events), [(spy_name(), Side::Buy, d("100"))]);
}

#[test]
fn a_stock_s_maintenance_above_the_initial_requirement_is_checked_at_the_cutoff() {
    let margin = finra()
        .with_enforcement(LIQUIDATE_DAILY)
        .with_initial(StockMarginRequirement::finra_minimum())
        .with_stock_maintenance(qqq(), own("0.8"))
        .unwrap();
    let mut venue = venue_of(&config_with("10000", margin).with_sessions(sessions()));
    let _ = venue.advance_time(at("2023-11-15T15:00:00Z"));
    fills(&mut venue, qqq_name(), Side::Buy, "125");
    // Exactly the 10,000 that maintenance asks, and no more than it.
    assert_eq!(venue.advance_time(at("2023-11-15T20:50:00Z")), []);
}

#[test]
fn an_account_may_be_called_for_both_requirements() {
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let events = set(&mut venue, spy_name(), "99", "2023-11-16T15:00:00Z");
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "maintenance"));

    // The initial call is due first, and selling for it ends the other.
    let events = venue.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(
        told(&events),
        [
            (NoticeKind::Liquidation, "initial".to_owned()),
            (NoticeKind::MarginRestored, "maintenance".to_owned()),
        ]
    );
    // 19,800 less 9,600, at 49.5 a share.
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("207"))]);
}

#[test]
fn a_split_overnight_is_not_a_purchase() {
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "200");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let _ = set(&mut venue, spy_name(), "90", "2023-11-15T20:55:00Z");
    let split = apply_action(
        &mut venue,
        "split",
        &spy_name(),
        &CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(d("2")).unwrap(),
        },
        SplitRoundingPolicy::Fractional,
        at("2023-11-16T05:00:00Z"),
    );
    assert_eq!(split.response, CorporateActionResponse::Applied);
    let _ = set(&mut venue, spy_name(), "45", "2023-11-16T15:00:00Z");
    assert_eq!(venue.advance_time(at("2023-11-16T20:50:00Z")), []);
    assert_eq!(net(&venue, spy()), d("400"));
}

/// 200 shares held at the last cutoff are 200 again, not 100 bought since.
#[test]
fn a_split_undone_overnight_is_not_a_purchase() {
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "200");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let _ = set(&mut venue, spy_name(), "90", "2023-11-15T20:55:00Z");
    let held = venue.stock_calls.clone();
    let ratio = SplitRatio::new(d("0.5")).unwrap();
    for (id, kind) in [
        ("wrong", CorporateActionKind::StockSplit { ratio }),
        (
            "undo",
            CorporateActionKind::UndoStockSplit { id: "wrong".into() },
        ),
    ] {
        let applied = apply_action(
            &mut venue,
            id,
            &spy_name(),
            &kind,
            SplitRoundingPolicy::Fractional,
            at("2023-11-16T05:00:00Z"),
        );
        assert_eq!(applied.response, CorporateActionResponse::Applied, "{id}");
    }
    assert_eq!(venue.stock_calls, held);
    let _ = set(&mut venue, spy_name(), "90", "2023-11-16T15:00:00Z");
    assert_eq!(venue.advance_time(at("2023-11-16T20:50:00Z")), []);
    assert_eq!(net(&venue, spy()), d("200"));
}

#[test]
fn a_restored_venue_keeps_the_calls_and_when_they_fall_due() {
    let margin = finra().with_enforcement(call(1));
    let config = config_with("10000", margin).with_sessions(sessions());
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));

    let json = serde_json::to_string(&venue.snapshot()).unwrap();
    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments(), serde_json::from_str(&json).unwrap())
            .unwrap();
    assert_eq!(restored.stock_calls, venue.stock_calls);
    assert_eq!(restored.next_deadline(), venue.next_deadline());
    let _ = set(&mut restored, spy_name(), "100", "2023-11-16T15:00:00Z");
    let events = restored.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("200"))]);
}

#[test]
fn a_venue_restored_without_the_positions_at_its_last_cutoff_records_them_at_the_next() {
    let config =
        config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY)).with_sessions(sessions());
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    assert!(
        json.as_object_mut()
            .unwrap()
            .remove("stock_calls")
            .is_some()
    );

    let snapshot = serde_json::from_value(json).unwrap();
    let mut restored = SimulatedVenue::from_snapshot(&config, instruments(), snapshot).unwrap();
    let _ = set(&mut restored, spy_name(), "100", "2023-11-15T16:00:00Z");
    assert_eq!(restored.advance_time(at("2023-11-15T20:50:00Z")), []);
    let _ = set(&mut restored, spy_name(), "101", "2023-11-16T16:00:00Z");
    fills(&mut restored, spy_name(), Side::Buy, "1");
    let events = restored.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("1"))]);
}

#[test]
fn a_short_that_cannot_be_valued_leaves_the_account_unchecked() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Sell, "10");
    fills(&mut venue, qqq_name(), Side::Buy, "380");
    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap();
    // QQQ alone has a price, and without the short an equity of 7,200 would be against 8,550.
    assert_eq!(set_at(&mut restored, qqq_name(), "90", time(2)), []);
    let events = set_at(&mut restored, spy_name(), "100", time(3));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "maintenance"));
}

#[test]
fn a_long_with_no_price_yet_leaves_the_account_unchecked() {
    let config = config_with("12000", finra().with_enforcement(LIQUIDATE));
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "200");
    fills(&mut venue, qqq_name(), Side::Buy, "200");
    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap();
    // Without QQQ's 20,000 the account would seem to owe 8,000 more than it holds.
    assert_eq!(set_at(&mut restored, spy_name(), "100", time(2)), []);
    assert_eq!(set_at(&mut restored, qqq_name(), "100", time(3)), []);
    // An equity of 8,000 against 9,000.
    let events = set_at(&mut restored, qqq_name(), "80", time(4));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "maintenance"));
}

#[test]
fn an_asset_no_instrument_prices_counts_for_nothing_and_the_account_is_checked() {
    let mut config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    config.initial_state.balances.push(AssetBalance::new(
        AssetNameExchange::new("eur"),
        Balance::new(d("5000"), d("5000")),
        time(0),
    ));
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let events = set_at(&mut venue, spy_name(), "99", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("13"))]);
}

#[test]
fn a_cutoff_that_cannot_value_the_account_leaves_the_day_to_the_next() {
    let config =
        config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY)).with_sessions(sessions());
    let mut venue = account_at("10000", LIQUIDATE_DAILY, "2023-11-15T15:00:00Z");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap();
    assert_eq!(restored.advance_time(at("2023-11-15T20:50:00Z")), []);
    let _ = set(&mut restored, spy_name(), "100", "2023-11-16T15:00:00Z");
    let events = restored.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "initial"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("200"))]);
}

#[test]
fn a_stock_sold_since_the_last_cutoff_and_never_priced_again_leaves_the_call_as_it_is() {
    let config = config_with("10000", finra().with_enforcement(call(1))).with_sessions(sessions());
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, qqq_name(), Side::Buy, "100");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let _ = set(&mut venue, spy_name(), "100", "2023-11-16T15:00:00Z");
    let _ = set(&mut venue, qqq_name(), "100", "2023-11-16T15:00:00Z");
    fills(&mut venue, qqq_name(), Side::Sell, "100");
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let events = venue.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "initial"));

    let restore =
        || SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap();
    // Due, and liquidated down to twice the equity, though QQQ has no price.
    let mut due = restore();
    let _ = set(&mut due, spy_name(), "100", "2023-11-17T15:00:00Z");
    let events = due.advance_time(at("2023-11-17T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::Liquidation, "initial"));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("200"))]);
    assert!(!due.liquidation.under_way());

    // Met by selling, and a later day is still checked.
    let mut met = restore();
    let _ = set(&mut met, spy_name(), "100", "2023-11-17T15:00:00Z");
    fills(&mut met, spy_name(), Side::Sell, "200");
    let events = met.advance_time(at("2023-11-17T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::MarginRestored, "initial"));
    let _ = set(&mut met, spy_name(), "100", "2023-11-20T15:00:00Z");
    fills(&mut met, spy_name(), Side::Buy, "1");
    let events = met.advance_time(at("2023-11-20T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "initial"));
}

#[test]
fn a_cutoff_is_checked_though_a_stock_held_at_the_one_before_has_no_price() {
    let config = config_with("10000", finra().with_enforcement(call(1))).with_sessions(sessions());
    let mut venue = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut venue, qqq_name(), Side::Buy, "100");
    let _ = venue.advance_time(at("2023-11-15T20:50:00Z"));
    let _ = set(&mut venue, qqq_name(), "100", "2023-11-16T15:00:00Z");
    fills(&mut venue, qqq_name(), Side::Sell, "100");

    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap();
    let _ = set(&mut restored, spy_name(), "100", "2023-11-16T16:00:00Z");
    fills(&mut restored, spy_name(), Side::Buy, "400");
    let events = restored.advance_time(at("2023-11-16T20:50:00Z"));
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "initial"));
}

/// An account of 400 SPY at 99, being liquidated once SPY trades again.
fn waiting_on_a_halt() -> SimulatedVenue {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let halted =
        MarketObservation::new(book("99", "99")).with_trading(Some(VenueTradingState::Halted));
    let events = venue.apply_market(&spy_name(), halted, time(2));
    assert_eq!(forced(&events), []);
    assert!(venue.liquidation.under_way());
    venue
}

#[test]
fn a_restore_without_enforcement_ends_the_liquidation() {
    let venue = waiting_on_a_halt();
    let restore = |margin| {
        let config = config_with("10000", margin).with_sessions(sessions());
        SimulatedVenue::from_snapshot(&config, instruments(), venue.snapshot()).unwrap()
    };
    let kept = restore(finra().with_enforcement(LIQUIDATE));
    assert!(kept.liquidation.under_way());
    assert_eq!(kept.stock_calls, venue.stock_calls);

    let mut dropped = restore(finra());
    assert!(!dropped.liquidation.under_way());
    assert!(dropped.stock_calls.is_empty());
    assert_eq!(set_at(&mut dropped, spy_name(), "110", time(3)), []);
    assert_eq!(set_at(&mut dropped, qqq_name(), "100", time(3)), []);
    fills(&mut dropped, qqq_name(), Side::Buy, "1");
}

#[test]
fn an_account_being_liquidated_writes_no_option_but_sells_one_it_holds() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, option_name(), Side::Buy, "1");
    fills(&mut venue, spy_name(), Side::Buy, "380");
    let halted =
        MarketObservation::new(book("95", "95")).with_trading(Some(VenueTradingState::Halted));
    let _ = venue.apply_market(&spy_name(), halted, time(2));
    assert!(venue.liquidation.under_way());
    refused(
        &market(&mut venue, option_name(), Side::Sell, "2"),
        "being liquidated",
    );
    fills(&mut venue, option_name(), Side::Sell, "1");
    refused(
        &market(&mut venue, option_name(), Side::Sell, "1"),
        "being liquidated",
    );
}

#[test]
fn resting_orders_that_close_a_cfd_leave_nothing_for_another_during_a_liquidation() {
    let cfd = InstrumentNameExchange::new("GOLD");
    let mut instruments = instruments();
    instruments.insert(
        cfd.clone(),
        Instrument {
            name_exchange: cfd.clone(),
            underlying: Underlying {
                base: AssetNameExchange::new("gold"),
                quote: usd(),
            },
            kind: InstrumentKind::Cfd(CfdContract {
                contract_size: Decimal::ONE,
                settlement_asset: usd(),
            }),
            ..cfd_instrument()
        },
    );
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments);
    advance(&mut venue, time(1));
    quote_at(&mut venue, spy_name(), "100", "100", 1);
    quote_at(&mut venue, cfd.clone(), "10", "10", 1);
    fills(&mut venue, cfd.clone(), Side::Buy, "2");
    fills(&mut venue, spy_name(), Side::Buy, "380");
    let halted =
        MarketObservation::new(book("90", "90")).with_trading(Some(VenueTradingState::Halted));
    let _ = venue.apply_market(&spy_name(), halted, time(2));
    assert!(venue.liquidation.under_way());

    rests(&mut venue, cfd.clone(), Side::Sell, "20", "1", "one");
    rests(&mut venue, cfd.clone(), Side::Sell, "20", "1", "two");
    let third = venue.open_order(super::options::limit(
        cfd.clone(),
        Side::Sell,
        "20",
        "1",
        "three",
    ));
    refused(&third, "being liquidated");
    refused(&market(&mut venue, cfd, Side::Buy, "1"), "being liquidated");
}

#[test]
fn an_account_with_nothing_left_to_close_is_told_once_and_opens_nothing() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let events = set_at(&mut venue, spy_name(), "50", time(2));
    assert_eq!(forced(&events), [(spy_name(), Side::Sell, d("400"))]);
    assert_eq!(net(&venue, usd()), d("-10000"));
    assert!(venue.liquidation.under_way());
    assert_eq!(set_at(&mut venue, spy_name(), "50", time(3)), []);
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "1"),
        "being liquidated",
    );
}

#[test]
#[should_panic(expected = "no session calendar to place it")]
fn a_daily_cutoff_without_a_session_calendar_panics() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    let _ = venue.advance_time(time(1));
}

#[test]
#[should_panic(expected = "no session calendar to place it")]
fn a_daily_cutoff_without_a_session_calendar_has_no_next_deadline() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY));
    let venue = SimulatedVenue::new_market_driven(&config, instruments());
    let _ = venue.next_deadline();
}

#[test]
#[should_panic(expected = "no session calendar to place it")]
fn a_daily_cutoff_on_a_venue_that_never_closes_panics() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY))
        .with_sessions(SessionConfig::new(SessionCalendarConfig::Continuous));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    let _ = venue.advance_time(time(1));
}

#[test]
fn an_enforcement_without_a_daily_cutoff_needs_no_session_calendar() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE));
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments());
    let _ = venue.advance_time(time(1));
    assert_eq!(venue.next_margin_cutoff, None);
}

#[test]
fn a_session_calendar_given_later_places_the_cutoff() {
    let config = config_with("10000", finra().with_enforcement(LIQUIDATE_DAILY));
    let SessionCalendarConfig::Daily(daily) = sessions().calendar else {
        panic!("a daily calendar");
    };
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments())
        .with_session_calendar(Arc::new(daily), ClosedSessionPolicy::Off)
        .unwrap();
    let _ = venue.advance_time(at("2023-11-17T21:00:00Z"));
    assert_eq!(venue.next_deadline(), Some(at("2023-11-20T20:50:00Z")));
}

#[test]
fn an_account_being_liquidated_may_still_borrow_to_close_a_short() {
    let mut venue = account("10000", LIQUIDATE);
    fills(&mut venue, spy_name(), Side::Sell, "100");
    fills(&mut venue, qqq_name(), Side::Buy, "200");
    let halted = |price: &str| {
        MarketObservation::new(book(price, price)).with_trading(Some(VenueTradingState::Halted))
    };
    let _ = venue.apply_market(&qqq_name(), halted("100"), time(2));
    let thin = MarketObservation::new(book("190", "190"))
        .with_depth(MarketDepth::new(Some(d("1")), Some(d("1"))));
    let events = venue.apply_market(&spy_name(), thin, time(3));
    assert_eq!(forced(&events), [(spy_name(), Side::Buy, d("1"))]);
    quote_at(&mut venue, option_name(), "5", "5", 3);
    assert!(venue.liquidation.under_way());

    rests(&mut venue, spy_name(), Side::Buy, "150", "99", "cover");
    refused(
        &market(&mut venue, spy_name(), Side::Buy, "100"),
        "being liquidated",
    );
}

/// A cross margin account in dollars, liquidated at a level of 1.1 and called at 1.3.
fn cross() -> SpotMarginConfig {
    SpotMarginConfig::new(usd(), d("5"), MarginEffect::Borrow)
        .unwrap()
        .with_liquidation(
            SpotMarginLiquidation::new(d("1.1"), Decimal::ZERO)
                .unwrap()
                .with_margin_call(d("1.3"))
                .unwrap(),
        )
        .unwrap()
}

/// `snapshot`, written to JSON and read back, restored into an account following `regime`.
fn restore_as(
    snapshot: serde_json::Value,
    regime: impl Into<SpotMarginRegime>,
) -> Result<SimulatedVenue, VenueRestoreError> {
    let config = config_with("10000", finra())
        .with_spot_margin(regime)
        .with_sessions(sessions());
    SimulatedVenue::from_snapshot(
        &config,
        instruments(),
        serde_json::from_value(snapshot).unwrap(),
    )
}

fn json(venue: &SimulatedVenue) -> serde_json::Value {
    serde_json::to_value(venue.snapshot()).unwrap()
}

/// [`json`] as a release that did not record the kind of margin account wrote it.
fn json_without_kind(venue: &SimulatedVenue) -> serde_json::Value {
    let mut snapshot = json(venue);
    let removed = snapshot.as_object_mut().unwrap().remove("margin_kind");
    assert!(removed.is_some());
    snapshot
}

/// A cross margin account of 400 SPY at 96 against 30,000 owed, with a margin call outstanding.
fn called_cross() -> SimulatedVenue {
    let config = config_with("10000", finra()).with_spot_margin(cross());
    let mut venue = venue_of(&config);
    fills(&mut venue, spy_name(), Side::Buy, "400");
    let events = set_at(&mut venue, spy_name(), "96", time(2));
    assert_eq!(told(&events), says(NoticeKind::MarginCall, "margin call"));
    venue
}

/// Carried on as a cross margin account, the liquidation would sell stock at any margin level.
#[test]
fn a_stock_margin_snapshot_is_not_restored_as_a_cross_margin_account() {
    let venue = waiting_on_a_halt();
    let error = restore_as(json(&venue), cross()).unwrap_err();
    assert_eq!(
        error,
        VenueRestoreError::MarginKindMismatch {
            snapshot: SpotMarginKind::UsEquity,
            config: SpotMarginKind::Cross,
        }
    );
    assert_eq!(
        error.to_string(),
        "venue snapshot is of a US stock margin account, but the configuration sets a cross \
         margin account"
    );
    let restored = restore_as(json(&venue), finra().with_enforcement(LIQUIDATE)).unwrap();
    assert!(restored.liquidation.under_way());
}

/// Without a [`MarginEnforcement`] the account records no calls or positions, so only the recorded
/// kind tells.
#[test]
fn a_stock_margin_snapshot_without_calls_is_refused_by_its_recorded_kind() {
    let venue = venue_of(&config_with("10000", finra()));
    assert!(venue.stock_calls.is_empty());
    assert_eq!(
        restore_as(json(&venue), cross()).unwrap_err(),
        VenueRestoreError::MarginKindMismatch {
            snapshot: SpotMarginKind::UsEquity,
            config: SpotMarginKind::Cross,
        }
    );
}

#[test]
fn a_cross_margin_snapshot_is_not_restored_as_a_stock_margin_account() {
    let venue = called_cross();
    assert_eq!(
        restore_as(json(&venue), finra().with_enforcement(LIQUIDATE)).unwrap_err(),
        VenueRestoreError::MarginKindMismatch {
            snapshot: SpotMarginKind::Cross,
            config: SpotMarginKind::UsEquity,
        }
    );
    let restored = restore_as(json(&venue), cross()).unwrap();
    assert!(restored.liquidation.margin_called());
}

#[test]
fn a_snapshot_that_does_not_say_its_kind_is_refused_only_where_its_calls_show_it() {
    let mut called = account_at("10000", call(1), "2023-11-15T15:00:00Z");
    fills(&mut called, spy_name(), Side::Buy, "400");
    let _ = called.advance_time(at("2023-11-15T20:50:00Z"));
    assert_eq!(
        restore_as(json_without_kind(&called), cross()).unwrap_err(),
        VenueRestoreError::MarginKindMismatch {
            snapshot: SpotMarginKind::UsEquity,
            config: SpotMarginKind::Cross,
        }
    );
    let restored = restore_as(
        json_without_kind(&called),
        finra().with_enforcement(call(1)),
    )
    .unwrap();
    assert_eq!(restored.stock_calls, called.stock_calls);

    // Nothing in this one says which kind it is of.
    let restored = restore_as(json_without_kind(&called_cross()), cross()).unwrap();
    assert!(restored.liquidation.margin_called());
}
