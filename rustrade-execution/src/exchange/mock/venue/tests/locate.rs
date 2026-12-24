//! What locating the shares a short borrows costs: charged with the order, in whole lots, and what
//! a lot leaves over kept for the next short until the cutoff.

use super::{
    amend::{amend, amended, price},
    stock_borrow::{at, charged_venue, close, cutoffs, fees, trade, unpriced_fee},
    *,
};
use crate::{
    fill::{BarShare, RestingLiquidity},
    market::MarketTrade,
    order::amend::AmendPatch,
    stock_borrow::{LocateCharge, StockBorrowCharge, StockBorrowFee, StockBorrowTerms},
};
use rustrade_instrument::corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy};

/// A stock charged `prices` a share to locate, in lots of 1, and nothing to borrow.
fn located_at(prices: RateSeries) -> StockBorrowFee {
    unpriced_fee().with_stock(
        instrument_name(),
        StockBorrowTerms::new(RateSeries::constant(d("0")), close("50000"))
            .unwrap()
            .with_locate_prices(prices)
            .unwrap(),
    )
}

/// A margin account holding 100,000 of quote, whose locates cost `price` a share.
fn locating_venue(price: &str) -> SimulatedVenue {
    charged_venue("100000", located_at(RateSeries::constant(d(price))))
}

fn delivery(asset: AssetNameExchange, amount: &str) -> Delivery {
    Delivery {
        asset,
        amount: d(amount),
    }
}

fn free(venue: &SimulatedVenue) -> Decimal {
    balance_now(venue, quote()).free
}

fn short(venue: &mut SimulatedVenue, quantity: &str) -> OpenOutcome {
    let outcome = venue.open_order(with_effect(
        market_order(
            "short",
            Side::Sell,
            quantity,
            TimeInForce::ImmediateOrCancel,
        ),
        MarginEffect::Borrow,
    ));
    assert_eq!(filled_trade(&outcome).quantity, d(quantity));
    outcome
}

/// The shares each locate fee in `events` was charged on.
fn located(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::CashFlow(CashFlow {
                kind: CashFlowKind::LocateFee { quantity, .. },
                ..
            }) => *quantity,
            _ => None,
        })
        .collect()
}

fn flows(
    events: &[UnindexedAccountEvent],
) -> Vec<&CashFlow<AssetNameExchange, InstrumentNameExchange>> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::CashFlow(flow) => Some(flow),
            _ => None,
        })
        .collect()
}

/// The shares of the stock located and not yet borrowed.
fn unused(venue: &SimulatedVenue) -> Decimal {
    LocatedShares::live(
        venue.located.get(&base()).copied(),
        venue.time_exchange_latest,
    )
    .map_or(Decimal::ZERO, |unused| unused.shares)
}

fn quote_balances(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::BalanceSnapshot(balance) if balance.0.asset == quote() => {
                Some(balance.0.balance.free)
            }
            _ => None,
        })
        .collect()
}

fn cancel(venue: &mut SimulatedVenue, cid: &str) -> Vec<UnindexedAccountEvent> {
    let outcome = venue.cancel_order(OrderRequestCancel {
        key: gtc_limit(cid, Side::Sell, "1", "50000").key,
        state: RequestCancel { id: None },
    });
    assert!(outcome.response.state.is_ok());
    outcome.events
}

#[test]
fn a_short_pays_for_locating_what_it_borrows_in_whole_lots() {
    let mut plain = margin_market_venue("0", "100000");
    let _ = short(&mut plain, "0.4");
    let mut venue = locating_venue("2");

    let outcome = short(&mut venue, "0.4");

    assert_eq!(free(&venue), free(&plain) - d("2"));
    assert_eq!(
        quote_balances(&outcome.events),
        [free(&venue)],
        "the proceeds and the fee are one restatement"
    );
    let [flow] = flows(&outcome.events)[..] else {
        panic!("expected one cash flow: {:?}", outcome.events);
    };
    assert_eq!(
        flow.kind,
        CashFlowKind::LocateFee {
            price: Some(d("2")),
            quantity: Some(d("1")),
        }
    );
    assert_eq!((&flow.asset, flow.amount), (&quote(), d("-2")));
    assert_eq!(flow.instrument, Some(instrument_name()));
    assert_eq!(
        flow.loan.as_ref().map(|loan| &loan.order_id),
        Some(&filled_trade(&outcome).order_id),
        "so a consumer gives it to the position the order opened"
    );
    assert!(
        matches!(
            outcome.events.last().map(|event| &event.kind),
            Some(AccountEventKind::CashFlow(_))
        ),
        "reported after the fill"
    );
}

/// The rest of a lot covers later shorts until it is used up, and then another is located.
#[test]
fn what_a_lot_leaves_over_covers_the_next_short() {
    let mut venue = locating_venue("2");
    assert_eq!(located(&short(&mut venue, "0.4").events), [d("1")]);
    assert!(located(&short(&mut venue, "0.5").events).is_empty());
    assert!(located(&short(&mut venue, "0.1").events).is_empty());
    assert_eq!(located(&short(&mut venue, "1.5").events), [d("2")]);
    assert_eq!(
        located(&short(&mut venue, "0.7").events),
        [d("1")],
        "0.5 was left, so 0.2 more is located"
    );
}

#[test]
fn what_a_lot_leaves_over_lapses_at_the_cutoff() {
    let [cutoff, ..] = cutoffs();
    let before = cutoff - SignedDuration::from_nanos(1);
    for (then, expected) in [(before, vec![]), (cutoff, vec![d("1")])] {
        let mut venue = locating_venue("2");
        let _ = short(&mut venue, "0.4");
        let _ = venue.advance_time(then);
        assert_eq!(
            located(&short(&mut venue, "0.4").events),
            expected,
            "{then}"
        );
    }
}

#[test]
fn covering_a_short_returns_no_locate() {
    let mut venue = locating_venue("2");
    let _ = short(&mut venue, "1");
    trade(&mut venue, Side::Buy, "1", MarginEffect::Repay);
    assert_eq!(venue.account.borrowed(&base()), d("0"));
    assert_eq!(located(&short(&mut venue, "1").events), [d("1")]);
}

/// The fee is debited as the order rests. Its cash flow waits for the order to trade or end, as
/// the interest on its loan does.
#[test]
fn a_resting_sell_pays_as_it_is_accepted_and_reports_it_when_it_ends() {
    let mut venue = locating_venue("2");
    let rested = venue.open_order(gtc_limit("resting", Side::Sell, "0.4", "50000"));
    assert!(rested.response.state.is_accepted());
    assert_eq!(free(&venue), d("99998"));
    assert_eq!(quote_balances(&rested.events), [d("99998")]);
    assert!(flows(&rested.events).is_empty());

    let cancelled = cancel(&mut venue, "resting");

    assert_eq!(located(&cancelled), [d("1")]);
    assert_eq!(free(&venue), d("99998"), "the fee is not refunded");
    assert_eq!(venue.account.borrowed(&base()), d("0"));
    assert!(
        located(&short(&mut venue, "1").events).is_empty(),
        "the whole lot is unused again"
    );
}

#[test]
fn a_resting_sells_fill_reports_the_fee_it_paid() {
    let mut venue = locating_venue("2");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "0.4", "50000"));
    let events = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("50100", "50200")),
        time(2),
    );
    assert!(venue.account.is_filled(&ClientOrderId::new("resting")));
    assert_eq!(located(&events), [d("1")]);
    assert_eq!(
        located(&short(&mut venue, "0.7").events),
        [d("1")],
        "the 0.4 sold is used, and 0.6 is left"
    );
}

/// The locate an order was placed with has lapsed by the time it is cancelled, whether or not
/// another has been bought since.
#[test]
fn an_order_cancelled_after_the_cutoff_returns_no_locate() {
    for another in [false, true] {
        let mut venue = locating_venue("2");
        let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
        let _ = venue.advance_time(cutoffs()[0]);
        if another {
            let _ = short(&mut venue, "0.5");
        }
        let _ = cancel(&mut venue, "resting");
        assert_eq!(
            located(&short(&mut venue, "1").events),
            [d("1")],
            "{another}"
        );
    }
}

/// A raised order pays only for what it adds, and once cancelled returns only what has not lapsed.
#[test]
fn an_order_raised_after_the_cutoff_pays_for_what_it_adds() {
    let mut venue = locating_venue("2");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    let _ = venue.advance_time(cutoffs()[0]);

    let raised = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("3")),
    );
    assert_eq!(amended(&raised).quantity, d("3"));
    assert_eq!(
        free(&venue),
        d("99994"),
        "2 for the first share, 4 for two more"
    );
    assert_eq!(quote_balances(&raised.events), [d("99994")]);

    assert_eq!(located(&cancel(&mut venue, "resting")), [d("1"), d("2")]);
    assert!(located(&short(&mut venue, "2").events).is_empty());
    assert_eq!(located(&short(&mut venue, "1").events), [d("1")]);
}

/// Lowering an order returns the shares it no longer needs, and cancelling it the rest. The first
/// is less what the repayment spent on interest, which is owed in the stock and paid first.
#[test]
fn a_lowered_order_returns_the_locates_it_no_longer_needs() {
    for (interest, left) in [("0", "2"), ("0.5", "1.5")] {
        let mut venue = locating_venue("2");
        let _ = venue.open_order(gtc_limit("resting", Side::Sell, "3", "50000"));
        if interest != "0" {
            let _ = venue.account.charge_interest(&base(), d(interest), time(1));
        }
        let lowered = amend(
            &mut venue,
            "resting",
            AmendPatch::default().with_quantity(d("1")),
        );
        assert_eq!(amended(&lowered).quantity, d("1"));
        assert_eq!(free(&venue), d("99994"), "nothing is refunded");
        assert_eq!(unused(&venue), d(left), "{interest}");

        let _ = cancel(&mut venue, "resting");
        assert_eq!(unused(&venue), d(left) + d("1"), "{interest}");
    }
}

/// An order raised after the cutoff and lowered again returns the shares located since, and not the
/// one that has lapsed.
#[test]
fn an_order_raised_after_the_cutoff_and_lowered_returns_only_live_locates() {
    let mut venue = locating_venue("2");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "2", "50000"));
    let _ = venue.advance_time(cutoffs()[0]);
    for (quantity, left) in [("3", "0"), ("1", "1")] {
        let outcome = amend(
            &mut venue,
            "resting",
            AmendPatch::default().with_quantity(d(quantity)),
        );
        assert_eq!(amended(&outcome).quantity, d(quantity));
        assert_eq!(unused(&venue), d(left), "{quantity}");
    }

    let _ = cancel(&mut venue, "resting");
    assert_eq!(venue.account.borrowed(&base()), d("0"));
    assert_eq!(unused(&venue), d("1"), "the last share's locate has lapsed");
}

/// An order lowered to what the account holds has no loan left, so it keeps no locate.
#[test]
fn an_order_lowered_to_the_shares_held_keeps_no_locate() {
    let mut venue = locating_venue("2");
    let _ = venue
        .account
        .deliver(&delivery(base(), "2"), MarginEffect::NoSideEffect, time(1));
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "3", "50000"));
    let kept = |venue: &SimulatedVenue| {
        let cid = ClientOrderId::new("resting");
        let resting = venue.account.orders().resting_order(&cid).unwrap();
        let reservation = resting.reservation.as_ref().unwrap();
        reservation.located.map(|located| located.shares)
    };
    assert_eq!(kept(&venue), Some(d("1")));

    let lowered = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("2")),
    );
    assert_eq!(amended(&lowered).quantity, d("2"));
    assert_eq!(kept(&venue), None);
    assert_eq!(unused(&venue), d("1"));
}

/// An amend the account cannot pay to locate for leaves the order, its hold and its locate alone.
#[test]
fn an_amend_whose_locate_cannot_be_paid_is_refused() {
    let mut venue = locating_venue("60000");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    let before = venue.snapshot();
    let outcome = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("1.5")),
    );
    assert!(
        matches!(
            &outcome.response.state,
            Err(OrderError::Rejected(ApiError::BalanceInsufficient(Some(asset), _)))
                if *asset == quote()
        ),
        "{outcome:?}"
    );
    assert_eq!(venue.snapshot(), before);
    let _ = cancel(&mut venue, "resting");
    assert_eq!(unused(&venue), d("1"));
}

/// An order held for a fresh market pays when it is accepted, not again when it is released.
#[test]
fn an_order_held_for_a_fresh_market_pays_once() {
    let config = margin_config("0", "100000", "3").with_stale_market(StaleMarketPolicy::Wait {
        max_age: Duration::from_secs(10),
    });
    let held = || {
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
            .with_stock_borrow(Arc::new(located_at(RateSeries::constant(d("2")))))
            .unwrap();
        advance(&mut venue, time(1));
        let quoted = MarketObservation::new(book("49000", "49100"));
        let _ = venue.apply_market(&instrument_name(), quoted, time(1));
        advance(&mut venue, time(20));
        let outcome = venue.open_order(market_order(
            "held",
            Side::Sell,
            "0.4",
            TimeInForce::GoodUntilEndOfDay,
        ));
        assert!(outcome.response.state.is_accepted(), "{outcome:?}");
        assert_eq!(quote_balances(&outcome.events), [d("99998")]);
        assert!(flows(&outcome.events).is_empty());
        venue
    };

    let mut venue = held();
    let released = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("49000", "49100")),
        time(21),
    );
    assert!(venue.account.is_filled(&ClientOrderId::new("held")));
    assert_eq!(located(&released), [d("1")]);
    assert_eq!(unused(&venue), d("0.6"));

    let mut venue = held();
    assert_eq!(located(&cancel(&mut venue, "held")), [d("1")]);
    assert_eq!(unused(&venue), d("1"));
}

/// Where a cancelled order's loan stays owed, its shares are still borrowed, so none are returned.
#[test]
fn a_cancel_that_repays_nothing_returns_no_locate() {
    let mut config = margin_config("0", "100000", "3");
    let margin = config.spot_margin.take().unwrap();
    let config = config.with_spot_margin(margin.with_auto_repay_at_cancel(false));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
        .with_stock_borrow(Arc::new(located_at(RateSeries::constant(d("2")))))
        .unwrap();
    advance(&mut venue, time(1));
    let quoted = MarketObservation::new(book("49000", "49100"));
    let _ = venue.apply_market(&instrument_name(), quoted, time(1));
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    let _ = cancel(&mut venue, "resting");
    assert_eq!(venue.account.borrowed(&base()), d("1"));
    assert_eq!(unused(&venue), d("0"));
    assert!(
        located(&short(&mut venue, "1").events).is_empty(),
        "it sells the shares it still has"
    );
}

/// Repricing an order that borrowed keeps the locate it has.
#[test]
fn an_order_repriced_and_cancelled_before_the_cutoff_returns_its_locate() {
    let mut venue = locating_venue("2");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    let _ = amended(&amend(&mut venue, "resting", price("51000")));
    assert_eq!(free(&venue), d("99998"));
    let _ = cancel(&mut venue, "resting");
    assert!(located(&short(&mut venue, "1").events).is_empty());
}

/// The proceeds of the sale do not pay for its locate, and one that is refused leaves no trace.
#[test]
fn a_short_whose_locate_the_free_balance_cannot_pay_is_refused() {
    let mut venue = locating_venue("100000.01");
    let before = venue.snapshot();
    for order in [
        market_order("a", Side::Sell, "1", TimeInForce::ImmediateOrCancel),
        gtc_limit("b", Side::Sell, "1", "50000"),
    ] {
        let outcome = venue.open_order(order);
        assert!(
            matches!(
                open_error(&outcome),
                OrderError::Rejected(ApiError::BalanceInsufficient(Some(asset), _))
                    if *asset == quote()
            ),
            "{outcome:?}"
        );
        assert!(outcome.events.is_empty());
    }
    assert_eq!(venue.snapshot(), before);

    let mut venue = locating_venue("100000");
    assert_eq!(located(&short(&mut venue, "1").events), [d("1")]);
}

/// What a minimum borrow lends beyond the order is located with it, and returned with the rest of
/// what the order leaves unsold.
#[test]
fn a_part_filled_order_returns_the_locate_of_its_minimum_borrow() {
    for limit in ["48000", "50000"] {
        let config = with_min_borrow(margin_config("0", "100000", "3"), base(), "2");
        let (mut venue, events) = part_filled(config, limit);
        assert_eq!(located(&events), [d("2")], "{limit}");
        assert_eq!(unused(&venue), d("0"), "{limit}");

        let _ = cancel(&mut venue, "resting");
        assert_eq!(venue.account.borrowed(&base()), d("0.4"), "{limit}");
        assert_eq!(unused(&venue), d("1.6"), "{limit}: 0.6 unsold, 1 extra");
    }
}

/// A sell of 1 at a price of 1 for a commission of 2, through `instrument`, from a margin account
/// holding 5 of quote and 10 ETH, whose locates cost `price` a share. The fill owes 1 of what the
/// instrument is quoted in.
fn sell_below_its_commission(
    instrument: InstrumentNameExchange,
    price: &str,
) -> (SimulatedVenue, OpenOutcome) {
    let config = config_from_balances(
        vec![
            funded(base(), d("0")),
            funded(quote(), d("5")),
            funded(eth(), d("10")),
        ],
        FeeModelConfig::PerContract(PerContractFeeModel {
            commission_per_contract: d("2"),
        }),
    )
    .with_spot_margin(SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow).unwrap());
    let mut instruments = btc_and_eth_instruments();
    let btc_eth = spot_instrument("BTCETH", "BTC", "ETH");
    instruments.insert(btc_eth.name_exchange.clone(), btc_eth);
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments)
        .with_stock_borrow(Arc::new(located_at(RateSeries::constant(d(price)))))
        .unwrap();
    advance(&mut venue, time(1));
    for name in ["BTCUSDT", "ETHUSDT", "BTCETH"] {
        let _ = venue.apply_market(
            &InstrumentNameExchange::new(name),
            MarketObservation::new(book("1", "1.1")),
            time(1),
        );
    }
    let mut order = market_order("short", Side::Sell, "1", TimeInForce::ImmediateOrCancel);
    order.key.instrument = instrument;
    let outcome = venue.open_order(order);
    (venue, outcome)
}

/// A fill whose commission exceeds its proceeds takes the rest from the balance the locate is paid
/// from, so that balance must cover both.
#[test]
fn a_locate_and_what_a_fill_owes_are_paid_from_one_balance() {
    let (venue, outcome) = sell_below_its_commission(instrument_name(), "4");
    assert_eq!(located(&outcome.events), [d("1")]);
    assert_eq!(free(&venue), d("0"));

    let (venue, outcome) = sell_below_its_commission(instrument_name(), "4.5");
    assert!(
        matches!(
            open_error(&outcome),
            OrderError::Rejected(ApiError::BalanceInsufficient(Some(asset), _))
                if *asset == quote()
        ),
        "{outcome:?}"
    );
    assert_eq!(free(&venue), d("5"));
}

/// Sold through an instrument quoted in another asset, the fill owes that asset, and the locate is
/// still paid in what the stock is quoted in.
#[test]
fn a_locate_is_not_paid_from_what_the_fill_owes_in_another_asset() {
    let (venue, outcome) = sell_below_its_commission(InstrumentNameExchange::new("BTCETH"), "5");
    assert_eq!(located(&outcome.events), [d("1")]);
    assert_eq!(free(&venue), d("0"));
    assert_eq!(balance_now(&venue, eth()).free, d("9"));
}

/// A stock easy to borrow for now has a price of zero: its short needs no cash and reports nothing.
#[test]
fn a_free_locate_charges_nothing_and_reports_nothing() {
    let mut venue = locating_venue("0");
    let _ = venue
        .account
        .deliver(&delivery(base(), "10"), MarginEffect::NoSideEffect, time(1));
    let _ = venue.account.charge(&quote(), d("-100001"), time(1));
    let outcome = short(&mut venue, "11");
    assert_eq!(venue.account.borrowed(&base()), d("1"));
    assert!(flows(&outcome.events).is_empty());
}

/// A book at 49,000 / 49,100, bidding for `bid_size`.
fn bidding(bid_size: &str) -> MarketObservation {
    MarketObservation::new(book("49000", "49100"))
        .with_depth(MarketDepth::new(Some(d(bid_size)), Some(d("10"))))
}

/// A venue configured by `config`, whose locates cost 2 a share, that has filled 0.4 of a sell of
/// 1 named "resting": as it arrived for a `limit` of 48,000, and from the book for one of 50,000.
/// With it, the events that reported the fill.
fn part_filled(
    config: MockExecutionConfig,
    limit: &str,
) -> (SimulatedVenue, Vec<UnindexedAccountEvent>) {
    let config = config.with_resting_liquidity(RestingLiquidity::Capped {
        bar_share: BarShare::new(d("0.1")).unwrap(),
    });
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
        .with_stock_borrow(Arc::new(located_at(RateSeries::constant(d("2")))))
        .unwrap();
    advance(&mut venue, time(1));
    let _ = venue.apply_market(&instrument_name(), bidding("0.4"), time(1));
    let mut events = venue
        .open_order(gtc_limit("resting", Side::Sell, "1", limit))
        .events;
    if limit == "50000" {
        assert!(located(&events).is_empty(), "nothing has traded");
        events = venue.apply_market(
            &instrument_name(),
            MarketObservation::new(traded("50100"))
                .with_trade(Some(MarketTrade::new(d("50100")).with_size(Some(d("0.4"))))),
            time(2),
        );
    }
    (venue, events)
}

/// An order the market fills in part keeps the locate of the part that rests, whether it fills as
/// it arrives or later.
#[test]
fn a_part_filled_order_returns_the_locate_of_its_remainder() {
    for limit in ["48000", "50000"] {
        let (mut venue, events) = part_filled(margin_config("0", "100000", "3"), limit);
        assert_eq!(located(&events), [d("1")], "{limit}");

        assert!(located(&cancel(&mut venue, "resting")).is_empty());
        assert_eq!(venue.account.borrowed(&base()), d("0.4"), "{limit}");
        let _ = venue.apply_market(&instrument_name(), bidding("10"), time(3));
        assert!(
            located(&short(&mut venue, "0.6").events).is_empty(),
            "{limit}"
        );
        assert_eq!(
            located(&short(&mut venue, "0.1").events),
            [d("1")],
            "{limit}"
        );
    }
}

#[test]
fn a_stock_with_no_locate_price_yet_or_none_at_all_is_lent_free() {
    let later = RateSeries::new(vec![(cutoffs()[0], d("2"))]).unwrap();
    let mut venue = charged_venue("100000", located_at(later));
    assert!(flows(&short(&mut venue, "1").events).is_empty());
    let _ = venue.advance_time(cutoffs()[0]);
    assert_eq!(located(&short(&mut venue, "1").events), [d("1")]);

    let terms = StockBorrowTerms::new(RateSeries::constant(d("0")), close("50000")).unwrap();
    let mut venue = charged_venue(
        "100000",
        unpriced_fee().with_stock(instrument_name(), terms),
    );
    assert!(flows(&short(&mut venue, "1").events).is_empty());
}

/// Cash borrowed to buy the stock is no short.
#[test]
fn a_buy_and_a_sell_of_shares_held_locate_nothing() {
    let mut venue = locating_venue("2");
    trade(&mut venue, Side::Buy, "3", MarginEffect::Borrow);
    assert!(venue.account.borrowed(&quote()) > d("0"));
    assert!(located(&short(&mut venue, "3").events).is_empty());
}

/// A stock charged a borrow fee is hard to borrow, so a lender that does not say how much it has
/// lends none of it. Any other stock is lent without limit, as before.
#[test]
fn a_charged_stock_whose_availability_is_unknown_cannot_be_shorted() {
    let lent = |shortability: Shortability, fee: StockBorrowFee| {
        let mut venue = charged_venue("100000", fee)
            .with_shortability(Arc::new(ShortabilityTable::new(shortability)));
        let capacity = venue
            .borrow_capacity(&instrument_name(), Side::Sell)
            .unwrap()
            .borrowable_now;
        let outcome = venue.open_order(market_order(
            "short",
            Side::Sell,
            "1",
            TimeInForce::ImmediateOrCancel,
        ));
        (capacity, outcome)
    };
    let charged = || located_at(RateSeries::constant(d("2")));

    let (capacity, outcome) = lent(Shortability::new().with_shortable(true), charged());
    assert_eq!(capacity, Some(d("0")));
    let reject = borrow_rejection(&outcome);
    assert_eq!(reject.reason, BorrowRejectReason::InventoryUnavailable);
    assert_eq!(reject.available, None);

    let (capacity, outcome) = lent(Shortability::new().with_available(d("1")), charged());
    assert_eq!(capacity, Some(d("1")));
    assert_eq!(located(&outcome.events), [d("1")]);

    let (capacity, outcome) = lent(Shortability::new(), unpriced_fee());
    assert!(capacity.is_some_and(|capacity| capacity > d("1")));
    assert_eq!(filled_trade(&outcome).quantity, d("1"));
}

/// A restored venue keeps what a lot left over, and an order's own claim to return its shares.
#[test]
fn a_restored_venue_keeps_its_unused_locates() {
    let restore = |venue: &SimulatedVenue| {
        let json = serde_json::to_string(&venue.snapshot()).unwrap();
        SimulatedVenue::from_snapshot(
            &margin_config("0", "100000", "3"),
            spot_instruments(),
            serde_json::from_str(&json).unwrap(),
        )
        .unwrap()
        .with_stock_borrow(Arc::new(located_at(RateSeries::constant(d("2")))))
        .unwrap()
    };
    let observe = |venue: &mut SimulatedVenue, now: Timestamp| {
        let _ = venue.apply_market(
            &instrument_name(),
            MarketObservation::new(book("49000", "49100")),
            now,
        );
    };

    let mut venue = locating_venue("2");
    let _ = short(&mut venue, "0.4");
    let mut restored = restore(&venue);
    observe(&mut restored, time(2));
    assert!(located(&short(&mut restored, "0.6").events).is_empty());

    let mut venue = locating_venue("2");
    let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    let mut restored = restore(&venue);
    observe(&mut restored, time(2));
    let _ = cancel(&mut restored, "resting");
    assert!(located(&short(&mut restored, "1").events).is_empty());

    // A venue with nothing located, used up or lapsed, writes the snapshot it did before locates.
    let written = |venue: &SimulatedVenue| {
        serde_json::to_value(venue.snapshot())
            .unwrap()
            .get("located")
            .is_some()
    };
    let mut venue = locating_venue("2");
    let _ = short(&mut venue, "1");
    assert!(!written(&venue));
    let _ = short(&mut venue, "0.5");
    assert!(written(&venue));
    let _ = venue.advance_time(cutoffs()[0]);
    assert!(!written(&venue));
}

/// Shares located before a split are not the shares lent after it.
#[test]
fn a_split_ends_an_unused_locate() {
    let mut venue = locating_venue("2");
    let _ = short(&mut venue, "0.4");
    let _ = venue.apply_corporate_action(
        "split",
        &instrument_name(),
        &CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(d("2")).unwrap(),
        },
        SplitRoundingPolicy::Fractional,
        time(2),
    );
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("24500", "24600")),
        time(3),
    );
    assert_eq!(located(&short(&mut venue, "0.4").events), [d("1")]);
}

/// A locate fee and the daily fee are separate, and the first is no part of the second.
#[test]
fn the_daily_fee_is_charged_beside_the_locate() {
    let terms = StockBorrowTerms::new(RateSeries::constant(d("0.36")), close("50000"))
        .unwrap()
        .with_locate_prices(RateSeries::constant(d("2")))
        .unwrap();
    let mut venue = charged_venue(
        "100000",
        unpriced_fee().with_stock(instrument_name(), terms),
    );
    let shorted = short(&mut venue, "1");
    assert_eq!(located(&shorted.events), [d("1")]);
    let charged = fees(&venue.advance_time(cutoffs()[0]));
    assert_eq!(charged.len(), 1);
    assert_eq!(charged[0].1.amount, d("-51"));
    assert_ne!(charged[0].1.id, flows(&shorted.events)[0].id);
}

/// A caller's own model, which answers every locate with `answer` and has no boundary.
#[derive(Debug)]
struct Answering(InstrumentNameExchange, Option<Locate>);

impl StockBorrowModel for Answering {
    fn stocks(&self) -> Vec<&InstrumentNameExchange> {
        vec![&self.0]
    }

    fn next_boundary(&self, _: &InstrumentNameExchange, _: Timestamp) -> Option<Timestamp> {
        None
    }

    fn charge(&self, _: &HeldShort<'_>, _: Timestamp) -> Option<StockBorrowCharge> {
        None
    }

    fn locate(&self, stock: &InstrumentNameExchange, _: Decimal, _: Timestamp) -> Locate {
        assert_eq!(*stock, instrument_name());
        self.1.unwrap_or(Locate::NotNeeded)
    }
}

fn answering(fee: &str, shares: &str) -> SimulatedVenue {
    let answer = Locate::Located(LocateCharge::new(d(fee), d(shares), None));
    margin_market_venue("0", "100000")
        .with_stock_borrow(Arc::new(Answering(instrument_name(), Some(answer))))
        .unwrap()
}

/// With no boundary to lapse at, what is located stays located.
#[test]
fn a_model_with_no_boundary_locates_for_good() {
    let mut venue = answering("7", "2");
    let first = short(&mut venue, "1");
    assert_eq!(located(&first.events), [d("2")]);
    assert_eq!(flows(&first.events)[0].amount, d("-7"));
    let _ = venue.advance_time(at("2030-01-01T00:00:00Z"));
    assert!(located(&short(&mut venue, "1").events).is_empty());
}

/// A caller's own model may say the rest of what an order borrows needs no locate. What was located
/// already is used up all the same, and returned if the order is cancelled.
#[test]
fn a_locate_is_used_up_beside_shares_that_need_none() {
    for answer in [Locate::NotNeeded, Locate::Unpriced] {
        let model = Answering(instrument_name(), Some(answer));
        let mut venue = margin_market_venue("0", "100000")
            .with_stock_borrow(Arc::new(model))
            .unwrap();
        venue.located.insert(
            base(),
            LocatedShares {
                shares: d("0.6"),
                until: cutoffs()[0],
            },
        );
        let _ = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
        assert_eq!(unused(&venue), d("0"), "{answer:?}");
        let _ = cancel(&mut venue, "resting");
        assert_eq!(unused(&venue), d("0.6"), "{answer:?}");
    }
}

/// A stock lent without a price for its locate is warned of once. One that needs no locate is not.
#[test]
fn an_unpriced_locate_is_warned_of_once() {
    for (answer, expected) in [(Locate::Unpriced, 1), (Locate::NotNeeded, 0)] {
        let mut venue = margin_market_venue("0", "100000")
            .with_stock_borrow(Arc::new(Answering(instrument_name(), Some(answer))))
            .unwrap();
        let ((), logged) = warnings(|| {
            for _ in 0..2 {
                let _ = short(&mut venue, "1");
            }
        });
        let logged = logged
            .iter()
            .filter(|message| message.contains("charged no locate fee"))
            .count();
        assert_eq!(logged, expected, "{answer:?}");
    }
}

#[test]
fn a_snapshot_locating_one_asset_twice_is_refused() {
    let mut venue = locating_venue("2");
    let _ = short(&mut venue, "0.4");
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    let entries = json["located"].as_array_mut().unwrap();
    entries.push(entries[0].clone());
    let restored = SimulatedVenue::from_snapshot(
        &margin_config("0", "100000", "3"),
        spot_instruments(),
        serde_json::from_value(json).unwrap(),
    );
    assert_eq!(
        restored.err(),
        Some(VenueRestoreError::DuplicateAsset(base()))
    );
}

#[test]
#[should_panic(expected = "for a fee of -1")]
fn a_negative_locate_fee_panics() {
    let _ = short(&mut answering("-1", "1"), "1");
}

#[test]
#[should_panic(expected = "located 0.5 of the 1")]
fn a_locate_of_fewer_shares_than_asked_for_panics() {
    let _ = short(&mut answering("1", "0.5"), "1");
}
