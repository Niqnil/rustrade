//! What a margin account's short in a stock costs to borrow: a cash fee at each cutoff, on what is
//! short rather than on what is owed.

use super::options::{buy, driven_venue, expiry, feed, spy, spy_name};
use super::*;
use crate::stock_borrow::{CloseSeries, StockBorrowCharge, StockBorrowFee, StockBorrowTerms};

/// Charged at 20:00 New York time every calendar day, in lots of 1. At 36% a year on 102% of a
/// 50,000 close, 51 a day for each lot.
fn daily_fee() -> StockBorrowFee {
    unpriced_fee().with_stock(
        instrument_name(),
        StockBorrowTerms::new(RateSeries::constant(d("0.36")), close("50000")).unwrap(),
    )
}

/// [`daily_fee`] with no stock given terms.
pub(super) fn unpriced_fee() -> StockBorrowFee {
    StockBorrowFee::new(DailyAccrual::new(
        Time::constant(20, 0, 0, 0),
        rustrade_instrument::zone::new_york().clone(),
        AccrualDays::Calendar,
        DayCount::Act360,
    ))
    .with_lot(d("1"))
}

pub(super) fn close(price: &str) -> CloseSeries {
    CloseSeries::new(vec![(Timestamp::MIN, d(price))]).unwrap()
}

pub(super) fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// The first three cutoffs of a run, which starts at 17:13 in New York on 2023-11-14.
pub(super) fn cutoffs() -> [Timestamp; 3] {
    [
        at("2023-11-15T01:00:00Z"),
        at("2023-11-16T01:00:00Z"),
        at("2023-11-17T01:00:00Z"),
    ]
}

/// A margin account holding `usdt` of quote and no BTC, its book at 49,000 / 49,100, charged `fee`.
pub(super) fn charged_venue(usdt: &str, fee: StockBorrowFee) -> SimulatedVenue {
    margin_market_venue("0", usdt)
        .with_stock_borrow(Arc::new(fee))
        .unwrap()
}

pub(super) fn trade(venue: &mut SimulatedVenue, side: Side, quantity: &str, effect: MarginEffect) {
    let outcome = venue.open_order(with_effect(
        market_order("order", side, quantity, TimeInForce::ImmediateOrCancel),
        effect,
    ));
    assert_eq!(filled_trade(&outcome).quantity, d(quantity));
}

/// The cash flows of `events`, each with the balance restated right before it.
pub(super) fn fees(
    events: &[UnindexedAccountEvent],
) -> Vec<(
    AssetBalance<AssetNameExchange>,
    CashFlow<AssetNameExchange, InstrumentNameExchange>,
)> {
    charges(events)
        .into_iter()
        .map(|(balance, flow)| (balance.clone(), flow.clone()))
        .collect()
}

#[test]
fn a_short_pays_the_fee_in_cash_at_each_cutoff() {
    let mut venue = charged_venue("100000", daily_fee());
    assert_eq!(venue.next_deadline(), None, "nothing is borrowed");
    trade(&mut venue, Side::Sell, "0.4", MarginEffect::Borrow);
    let free = balance_now(&venue, quote()).free;
    assert_eq!(venue.next_deadline(), Some(cutoffs()[0]));

    let events = venue.advance_time(at("2023-11-17T12:00:00Z"));

    let charged = fees(&events);
    assert_eq!(charged.len(), 3, "{events:?}");
    let mut left = free;
    for ((balance, flow), cutoff) in charged.iter().zip(cutoffs()) {
        left -= d("51");
        assert_eq!((&balance.asset, balance.balance.free), (&quote(), left));
        assert_eq!(balance.time_exchange, cutoff);
        assert_eq!(
            flow.kind,
            CashFlowKind::BorrowFee {
                rate: Some(d("0.36")),
                quantity: Some(d("1")),
            }
        );
        assert_eq!((&flow.asset, flow.amount), (&quote(), d("-51")));
        assert_eq!(flow.instrument, Some(instrument_name()));
        assert_eq!(flow.time_exchange, cutoff);
    }
    assert_ne!(charged[0].1.id, charged[1].1.id);
    assert_eq!(
        venue.account.borrowed(&base()),
        d("0.4"),
        "the fee is cash, not shares"
    );
    assert_eq!(venue.next_deadline(), Some(at("2023-11-18T01:00:00Z")));
}

/// Shares bought back cover the short whether they repay the loan or are only held against it.
#[test]
fn a_covered_short_pays_nothing() {
    for (effect, owed) in [
        (MarginEffect::Repay, "0"),
        (MarginEffect::NoSideEffect, "2"),
    ] {
        let mut venue = charged_venue("100000", daily_fee());
        trade(&mut venue, Side::Sell, "2", MarginEffect::Borrow);
        trade(&mut venue, Side::Buy, "0.5", effect);
        let events = venue.advance_time(cutoffs()[0]);
        let charged = fees(&events);
        assert_eq!(charged.len(), 1, "{effect:?}");
        assert_eq!(charged[0].1.amount, d("-102"), "1.5 is short, as 2 lots");

        trade(&mut venue, Side::Buy, "1.5", effect);
        assert_eq!(venue.account.borrowed(&base()), d(owed), "{effect:?}");
        assert!(fees(&venue.advance_time(cutoffs()[2])).is_empty());
    }
}

/// A resting sell borrowed its shares when it was placed, but has sold nothing short yet.
#[test]
fn shares_borrowed_for_a_resting_sell_cost_nothing_until_it_fills() {
    let mut venue = charged_venue("100000", daily_fee());
    let rested = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    assert!(rested.response.state.is_accepted());
    assert_eq!(venue.account.borrowed(&base()), d("1"));

    assert!(fees(&venue.advance_time(cutoffs()[0])).is_empty());

    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("50100", "50200")),
        at("2023-11-15T02:00:00Z"),
    );
    assert!(venue.account.is_filled(&ClientOrderId::new("resting")));
    assert_eq!(fees(&venue.advance_time(cutoffs()[1])).len(), 1);
}

#[test]
fn cash_borrowed_to_buy_a_stock_is_not_charged_a_borrow_fee() {
    let mut venue = charged_venue("10000", daily_fee());
    trade(&mut venue, Side::Buy, "0.4", MarginEffect::Borrow);
    assert!(venue.account.borrowed(&quote()) > Decimal::ZERO);

    assert_eq!(venue.next_deadline(), None);
    assert!(fees(&venue.advance_time(cutoffs()[2])).is_empty());
}

/// The fee and the interest on a loan fall due by their own clocks, and at one instant the interest
/// comes first.
#[test]
fn a_borrow_fee_and_margin_interest_are_each_charged_when_due() {
    let mut venue = charged_venue("100000", daily_fee())
        .with_margin_interest(Arc::new(hourly_interest(base())));
    trade(&mut venue, Side::Sell, "1", MarginEffect::Borrow);
    assert_eq!(venue.next_deadline(), Some(at("2023-11-14T23:00:00Z")));
    let _ = venue.advance_time(at("2023-11-15T00:30:00Z"));

    let kinds: Vec<_> = fees(&venue.advance_time(cutoffs()[0]))
        .into_iter()
        .map(|(_, flow)| (flow.asset, flow.amount < Decimal::ZERO))
        .collect();

    assert_eq!(kinds, [(base(), true), (quote(), true)]);
}

/// The fee is charged whether or not the account can cover it.
#[test]
fn a_fee_the_account_cannot_cover_takes_free_below_zero() {
    let mut venue = charged_venue("100", daily_fee());
    trade(&mut venue, Side::Sell, "0.001", MarginEffect::Borrow);

    let events = venue.advance_time(cutoffs()[2]);

    assert_eq!(fees(&events).len(), 3);
    assert_eq!(
        balance_now(&venue, quote()).free,
        d("100") + d("49") - d("153")
    );
}

#[test]
fn a_cutoff_before_a_stocks_first_rate_or_at_a_zero_rate_charges_nothing() {
    let [first, second, third] = cutoffs();
    let rates = RateSeries::new(vec![(second, d("0")), (third, d("0.36"))]).unwrap();
    let fee = unpriced_fee().with_stock(
        instrument_name(),
        StockBorrowTerms::new(rates, close("50000")).unwrap(),
    );
    let mut venue = charged_venue("100000", fee);
    trade(&mut venue, Side::Sell, "1", MarginEffect::Borrow);

    assert!(venue.advance_time(first).is_empty());
    assert!(venue.advance_time(second).is_empty());
    assert_eq!(fees(&venue.advance_time(third)).len(), 1);
}

/// A stock with no terms is free to short. The venue finds it only where the provider says it is
/// not easy to borrow, which it then warns of.
#[test]
fn a_short_with_no_terms_is_free_and_known_for_hard_to_borrow_when_the_provider_says_so() {
    let venue_saying = |easy: Option<bool>| {
        let mut shortability = Shortability::new();
        shortability.easy_to_borrow = easy;
        let mut venue = charged_venue("100000", unpriced_fee())
            .with_shortability(Arc::new(ShortabilityTable::new(shortability)));
        trade(&mut venue, Side::Sell, "1", MarginEffect::Borrow);
        assert!(fees(&venue.advance_time(cutoffs()[0])).is_empty());
        venue
    };
    let hard = |venue: &SimulatedVenue, asset| {
        let borrow = venue.stock_borrow.as_ref().unwrap();
        venue.hard_to_borrow(borrow, &asset, cutoffs()[0]).cloned()
    };

    assert_eq!(
        hard(&venue_saying(Some(false)), base()),
        Some(instrument_name())
    );
    assert_eq!(hard(&venue_saying(Some(false)), quote()), None);
    assert_eq!(hard(&venue_saying(Some(true)), base()), None);
    assert_eq!(hard(&venue_saying(None), base()), None);
}

#[test]
fn a_fee_the_venue_could_not_charge_is_refused() {
    let refused = |config: &MockExecutionConfig, instruments, fee: StockBorrowFee| {
        SimulatedVenue::new_market_driven(config, instruments)
            .with_stock_borrow(Arc::new(fee))
            .unwrap_err()
    };
    let margin = margin_config("0", "100000", "3");
    let terms = || StockBorrowTerms::new(RateSeries::constant(d("0.1")), close("1")).unwrap();

    assert_eq!(
        refused(
            &spot_config("0", "100000", FeeModelConfig::default()),
            spot_instruments(),
            daily_fee()
        ),
        StockBorrowError::NoSpotMargin
    );
    let unknown = InstrumentNameExchange::new("unknown");
    assert_eq!(
        refused(
            &margin,
            spot_instruments(),
            daily_fee().with_stock(unknown.clone(), terms())
        ),
        StockBorrowError::NotSpot(unknown)
    );
    assert_eq!(
        refused(
            &margin,
            instruments_of(cfd_instrument()),
            unpriced_fee().with_stock(cfd_instrument_name(), terms())
        ),
        StockBorrowError::NotSpot(cfd_instrument_name())
    );
    let mut shared = btc_and_eth_instruments();
    shared
        .get_mut(&eth_instrument_name())
        .unwrap()
        .underlying
        .base = base();
    assert_eq!(
        refused(
            &margin,
            shared,
            daily_fee().with_stock(eth_instrument_name(), terms())
        ),
        StockBorrowError::SharedBase {
            base: base(),
            first: instrument_name(),
            second: eth_instrument_name(),
        }
    );
}

/// A minimum borrow lends more than the sale needs. What is left free is not short.
#[test]
fn shares_lent_beyond_the_sale_are_not_charged() {
    let config = with_min_borrow(margin_config("0", "100000", "3"), base(), "2");
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments())
        .with_stock_borrow(Arc::new(daily_fee()))
        .unwrap();
    advance(&mut venue, time(1));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("49000", "49100")),
        time(1),
    );
    trade(&mut venue, Side::Sell, "0.4", MarginEffect::Borrow);
    assert_eq!(venue.account.borrowed(&base()), d("2"));

    let charged = fees(&venue.advance_time(cutoffs()[0]));

    assert_eq!(charged.len(), 1);
    assert_eq!(charged[0].1.amount, d("-51"), "0.4 is short, as 1 lot");
}

/// A put exercised without the shares leaves the account short from its expiry, so a clock that
/// jumps past it charges each cutoff after it, as one stopping at each instant does, the fee and
/// the interest alike.
#[test]
fn a_jump_past_an_expiry_charges_the_short_it_opened() {
    let run = |stops: &[Timestamp]| {
        let interest =
            PeriodicMarginInterest::new(SignedDuration::from_hours(24), DayCount::Act365)
                .with_rates(spy(), RateSeries::constant(d("0.365")));
        let fee = unpriced_fee().with_stock(
            spy_name(),
            StockBorrowTerms::new(RateSeries::constant(d("0.36")), close("80")).unwrap(),
        );
        let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |config| {
            config.spot_margin = Some(
                SpotMarginConfig::new(usd(), d("3"), MarginEffect::Borrow)
                    .unwrap()
                    .into(),
            );
        })
        .with_margin_interest(Arc::new(interest))
        .with_stock_borrow(Arc::new(fee))
        .unwrap();
        feed(&mut venue, "100", "1.5", time(2));
        buy(&mut venue, "1");
        feed(&mut venue, "80", "20", time(50));
        stops
            .iter()
            .flat_map(|stop| venue.advance_time(*stop))
            .filter_map(|event| match event.kind {
                AccountEventKind::CashFlow(flow) => {
                    Some((flow.time_exchange, flow.asset, flow.amount))
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let end = at("2023-11-16T12:00:00Z");
    let [first, second, _] = cutoffs();

    let jumped = run(&[end]);

    let borrow_fees: Vec<_> = jumped
        .iter()
        .filter(|(_, asset, _)| *asset == usd())
        .map(|(time, _, amount)| (*time, *amount))
        .collect();
    // 100 shares at 82 (81.6 rounded up), at 0.1% a day.
    assert_eq!(borrow_fees, [(first, d("-8.2")), (second, d("-8.2"))]);
    assert!(
        jumped
            .iter()
            .filter(|(_, asset, _)| *asset == spy())
            .count()
            > 1
    );
    let stepped = run(&[
        expiry(),
        at("2023-11-15T00:00:00Z"),
        first,
        at("2023-11-16T00:00:00Z"),
        second,
        end,
    ]);
    assert_eq!(jumped, stepped);
}

/// One loan of the stock is owed whichever instrument sold it, so it is charged on the terms of the
/// one that has them, and named for it.
#[test]
fn a_short_sold_through_another_instrument_is_charged_on_the_stocks_terms() {
    let mut instruments = btc_and_eth_instruments();
    instruments
        .get_mut(&eth_instrument_name())
        .unwrap()
        .underlying
        .base = base();
    let mut venue =
        SimulatedVenue::new_market_driven(&margin_config("0", "100000", "3"), instruments)
            .with_stock_borrow(Arc::new(daily_fee()))
            .unwrap();
    advance(&mut venue, time(1));
    let _ = venue.apply_market(
        &eth_instrument_name(),
        MarketObservation::new(book("49000", "49100")),
        time(1),
    );
    let mut order = market_order("other", Side::Sell, "1", TimeInForce::ImmediateOrCancel);
    order.key.instrument = eth_instrument_name();
    assert_eq!(filled_trade(&venue.open_order(order)).quantity, d("1"));

    let charged = fees(&venue.advance_time(cutoffs()[0]));

    assert_eq!(charged.len(), 1);
    assert_eq!(charged[0].1.instrument, Some(instrument_name()));
}

/// A stock with no terms has nothing done for it at a cutoff unless a provider can say it is hard
/// to borrow, whichever of the two the venue is given first.
#[test]
fn a_cutoff_is_due_only_for_a_stock_with_terms_or_a_provider_to_ask() {
    let mut venue = charged_venue("100000", unpriced_fee());
    trade(&mut venue, Side::Sell, "1", MarginEffect::Borrow);
    assert_eq!(venue.next_deadline(), None);

    let venue = venue.with_shortability(Arc::new(ShortabilityTable::new(Shortability::new())));
    assert_eq!(venue.next_deadline(), Some(cutoffs()[0]));
}

/// The fee is a model, not state, so a restored venue is given it again and charges the short it
/// restored.
#[test]
fn a_restored_venue_given_the_fee_charges_the_short_it_held() {
    let mut venue = charged_venue("100000", daily_fee());
    trade(&mut venue, Side::Sell, "1", MarginEffect::Borrow);
    let mut restored = SimulatedVenue::from_snapshot(
        &margin_config("0", "100000", "3"),
        spot_instruments(),
        venue.snapshot(),
    )
    .unwrap()
    .with_stock_borrow(Arc::new(daily_fee()))
    .unwrap();

    assert_eq!(restored.next_deadline(), Some(cutoffs()[0]));
    assert_eq!(fees(&restored.advance_time(cutoffs()[0])).len(), 1);
}

/// One stock of a [`Flat`] model.
#[derive(Debug)]
struct FlatStock {
    name: InstrumentNameExchange,
    /// Seconds between its boundaries, counted from `time(1)`. `Some(0)` breaks the contract.
    every: Option<i64>,
    /// The fee at each, or `None` where nothing prices it.
    fee: Option<Decimal>,
    /// Whether the model names it among its stocks.
    charged: bool,
}

/// A caller's own model: each stock charged a flat fee at its own interval.
#[derive(Debug, Default)]
struct Flat(Vec<FlatStock>);

impl Flat {
    fn with(self, name: InstrumentNameExchange, every: Option<i64>, fee: Option<&str>) -> Self {
        self.push(name, every, fee, true)
    }

    /// Gives a stock the model does not charge its boundaries.
    fn watching(self, name: InstrumentNameExchange, every: i64) -> Self {
        self.push(name, Some(every), None, false)
    }

    fn push(
        mut self,
        name: InstrumentNameExchange,
        every: Option<i64>,
        fee: Option<&str>,
        charged: bool,
    ) -> Self {
        self.0.push(FlatStock {
            name,
            every,
            fee: fee.map(d),
            charged,
        });
        self
    }

    fn stock(&self, name: &InstrumentNameExchange) -> Option<&FlatStock> {
        self.0.iter().find(|stock| stock.name == *name)
    }
}

impl StockBorrowModel for Flat {
    fn stocks(&self) -> Vec<&InstrumentNameExchange> {
        self.0
            .iter()
            .filter(|stock| stock.charged)
            .map(|stock| &stock.name)
            .collect()
    }

    fn next_boundary(&self, stock: &InstrumentNameExchange, after: Timestamp) -> Option<Timestamp> {
        let every = self.stock(stock)?.every?;
        if every == 0 {
            return Some(after);
        }
        let origin = time(1).as_second();
        let passed = (after.as_second() - origin).div_euclid(every);
        Some(Timestamp::from_second(origin + (passed + 1) * every).unwrap())
    }

    fn charge(&self, short: &HeldShort<'_>, _: Timestamp) -> Option<StockBorrowCharge> {
        let fee = self.stock(short.stock)?.fee?;
        Some(StockBorrowCharge::new(fee, short.quantity, None))
    }
}

/// A margin venue trading `instruments`, at `time(1)`, short 1 of each of `stocks`, charged by
/// `model`.
fn short_in(
    instruments: FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>>,
    stocks: &[InstrumentNameExchange],
    model: Flat,
) -> SimulatedVenue {
    let mut venue =
        SimulatedVenue::new_market_driven(&margin_config("0", "100000", "3"), instruments)
            .with_stock_borrow(Arc::new(model))
            .unwrap();
    advance(&mut venue, time(1));
    for stock in stocks {
        let _ = venue.apply_market(stock, MarketObservation::new(book("100", "101")), time(1));
        let mut order = market_order(
            stock.name().as_str(),
            Side::Sell,
            "1",
            TimeInForce::ImmediateOrCancel,
        );
        order.key.instrument = stock.clone();
        assert_eq!(filled_trade(&venue.open_order(order)).quantity, d("1"));
    }
    venue
}

/// [`short_in`] both BTC and ETH.
fn short_two_stocks(model: Flat) -> SimulatedVenue {
    short_in(
        btc_and_eth_instruments(),
        &[instrument_name(), eth_instrument_name()],
        model,
    )
}

/// A caller's own model is charged as it says, each stock at its own boundaries, however often the
/// clock is moved.
#[test]
fn each_stock_is_charged_at_the_boundaries_its_model_gives_it() {
    let run = |stops: &[i64]| -> Vec<_> {
        let mut venue = short_two_stocks(
            Flat::default()
                .with(instrument_name(), Some(20), Some("3"))
                .with(eth_instrument_name(), Some(30), Some("5")),
        );
        assert_eq!(venue.next_deadline(), Some(time(21)));
        stops
            .iter()
            .flat_map(|stop| fees(&venue.advance_time(time(*stop))))
            .map(|(_, flow)| (flow.time_exchange, flow.instrument, flow.amount, flow.kind))
            .collect()
    };

    let jumped = run(&[50]);

    let kind = CashFlowKind::BorrowFee {
        rate: None,
        quantity: Some(d("1")),
    };
    let (btc, eth) = (Some(instrument_name()), Some(eth_instrument_name()));
    assert_eq!(
        jumped,
        [
            (time(21), btc.clone(), d("-3"), kind.clone()),
            (time(31), eth, d("-5"), kind.clone()),
            (time(41), btc, d("-3"), kind),
        ]
    );
    assert_eq!(run(&[11, 21, 22, 30, 31, 40, 50]), jumped);
}

/// A stock with no boundary is never charged, and does not hide another's boundaries.
#[test]
fn a_stock_with_no_boundary_is_not_charged() {
    let mut venue = short_two_stocks(
        Flat::default()
            .with(instrument_name(), Some(20), Some("3"))
            .with(eth_instrument_name(), None, Some("5")),
    );
    assert_eq!(venue.next_deadline(), Some(time(21)));

    let charged: Vec<_> = fees(&venue.advance_time(time(50)))
        .into_iter()
        .map(|(_, flow)| (flow.time_exchange, flow.instrument))
        .collect();

    let btc = Some(instrument_name());
    assert_eq!(charged, [(time(21), btc.clone()), (time(41), btc)]);
}

#[test]
fn a_stock_the_model_cannot_price_is_not_charged() {
    let mut venue = short_two_stocks(Flat::default().with(instrument_name(), Some(20), None));
    assert_eq!(venue.next_deadline(), Some(time(21)));
    assert!(venue.advance_time(time(50)).is_empty());
}

/// One asset two instruments borrow has the boundaries of the one the model charges, or, where it
/// charges neither and a provider can be asked, those of the first by name.
#[test]
fn an_asset_two_instruments_borrow_has_one_of_their_boundaries() {
    let mut names = [instrument_name(), eth_instrument_name()];
    names.sort();
    let [first, second] = names;
    let deadline = |model: Flat| {
        let mut instruments = btc_and_eth_instruments();
        for instrument in instruments.values_mut() {
            instrument.underlying.base = base();
        }
        short_in(instruments, std::slice::from_ref(&first), model)
            .with_shortability(Arc::new(ShortabilityTable::new(Shortability::new())))
            .next_deadline()
    };

    let neither = Flat::default()
        .watching(first.clone(), 30)
        .watching(second.clone(), 20);
    assert_eq!(deadline(neither), Some(time(31)));
    let only_second =
        Flat::default()
            .watching(first.clone(), 30)
            .with(second.clone(), Some(20), Some("1"));
    assert_eq!(deadline(only_second), Some(time(21)));
}

/// Naming one stock twice is not two stocks sharing a base.
#[test]
fn a_model_may_name_a_stock_twice() {
    let model = Flat::default()
        .with(instrument_name(), Some(20), Some("3"))
        .with(instrument_name(), Some(20), Some("3"));
    let mut venue = short_in(btc_and_eth_instruments(), &[instrument_name()], model);
    assert_eq!(fees(&venue.advance_time(time(21))).len(), 1);
}

#[test]
#[should_panic(expected = "charged a negative fee")]
fn a_model_charging_a_negative_fee_panics() {
    let mut venue =
        short_two_stocks(Flat::default().with(instrument_name(), Some(20), Some("-0.01")));
    let _ = venue.advance_time(time(50));
}

#[test]
#[should_panic(expected = "which is not after")]
fn a_model_whose_boundary_is_not_after_the_instant_asked_panics() {
    let _ = short_two_stocks(Flat::default().with(instrument_name(), Some(0), Some("1")));
}
