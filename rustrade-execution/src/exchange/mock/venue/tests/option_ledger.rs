//! Properties of the option ledger over random sequences of orders, cancels and market data: what
//! each order holds, what the balances add up to, and what the client is told.
//!
//! What an order must hold is worked out here from the rules in `SimulatedVenue`'s
//! `# How an option is accounted`, not by the venue's own costing. That a refusal was needed is not
//! checked, only that it changed nothing.

use super::options::{
    bar_at, config, driven_instruments, funds, limit, option_name, option_position, spy, spy_name,
    usd,
};
use super::*;
use crate::{
    expiry::LongOptionExpiry,
    fill::{BarShare, RestingLiquidity},
    market::MarketTrade,
    short_option::ShortPutCollateral,
};
use proptest::{collection::vec, prelude::*, sample::select};
use rustrade_instrument::instrument::kind::option::{OptionKind, OptionSettlement};
use std::{collections::BTreeMap, time::Duration};

const CONTRACT_SIZE: Decimal = Decimal::ONE_HUNDRED;
const STRIKE: Decimal = Decimal::ONE_HUNDRED;

/// How a venue under test is set up.
#[derive(Debug, Clone)]
struct Setup {
    kind: OptionKind,
    settlement: OptionSettlement,
    collateral: ShortPutCollateral,
    cash: u32,
    shares: u32,
    /// The contracts it is long to begin with.
    long: u32,
    /// Per contract, and per share.
    fee: &'static str,
    /// Market orders wait for the next bar.
    next_bar: bool,
    /// A resting order fills at most what a print traded.
    capped: bool,
    long_expiry: LongOptionExpiry,
    /// What the underlying trades at just before the expiry.
    settles_at: &'static str,
}

/// One thing that happens to a venue.
#[derive(Debug, Clone)]
enum Step {
    Limit {
        side: Side,
        price: &'static str,
        quantity: u32,
        until: Until,
    },
    Market {
        side: Side,
        quantity: u32,
    },
    /// Cancels the `n`th open order, counted round.
    Cancel(usize),
    /// A trade of the option, `size` contracts of it.
    Print {
        price: &'static str,
        size: u32,
    },
    /// A bar of the option that opens and closes at `open` and also reaches `to`, in which
    /// something traded or nothing did.
    Bar {
        open: &'static str,
        to: &'static str,
        traded: bool,
    },
    /// Shares of the underlying bought or sold at the market.
    Shares {
        side: Side,
        quantity: u32,
    },
    /// Cash taken from the account, as interest is.
    Charge(u32),
    /// Time passes with no market data. More than 10 seconds leave the market stale.
    Wait(i64),
}

#[derive(Debug, Clone, Copy)]
enum Until {
    Cancelled,
    Immediate,
    /// This many seconds from now.
    After(i64),
}

fn any_setup() -> impl Strategy<Value = Setup> {
    (
        (
            select(vec![OptionKind::Put, OptionKind::Call]),
            prop_oneof![
                3 => Just(OptionSettlement::Physical),
                1 => Just(OptionSettlement::Cash),
            ],
        ),
        select(vec![
            ShortPutCollateral::Strike,
            ShortPutCollateral::StrikeLessPremium,
        ]),
        // Around the strike of one to five contracts, 10000 each.
        (1_u32..=5, 0_u32..=20).prop_map(|(strikes, more)| strikes * 10_000 + more * 100),
        (0_u32..=10).prop_map(|lots| lots * 50),
        0_u32..=3,
        // The second is more than the premium at the lowest price below.
        select(vec!["0", "0.65"]),
        any::<bool>(),
        any::<bool>(),
        (
            select(vec![LongOptionExpiry::Exercise, LongOptionExpiry::Lapse]),
            select(vec!["80", "100", "120"]),
        ),
    )
        .prop_map(
            |(
                (kind, settlement),
                collateral,
                cash,
                shares,
                long,
                fee,
                next_bar,
                capped,
                (long_expiry, settles_at),
            )| Setup {
                settlement,
                settles_at,
                kind,
                collateral,
                cash,
                shares,
                long,
                fee,
                next_bar,
                capped,
                long_expiry,
            },
        )
}

fn any_step_or_charge() -> impl Strategy<Value = Step> {
    prop_oneof![
        12 => any_step(),
        1 => (1_u32..=20).prop_map(|hundreds| Step::Charge(hundreds * 500)),
    ]
}

fn any_step() -> impl Strategy<Value = Step> {
    let side = || select(vec![Side::Buy, Side::Sell]);
    let price = || select(vec!["0.005", "1", "2", "3", "4", "5", "6"]);
    let until = prop_oneof![
        6 => Just(Until::Cancelled),
        1 => Just(Until::Immediate),
        1 => (1_i64..20).prop_map(Until::After),
    ];
    prop_oneof![
        8 => (side(), price(), 1_u32..=3, until).prop_map(|(side, price, quantity, until)| {
            Step::Limit { side, price, quantity, until }
        }),
        2 => (side(), 1_u32..=3).prop_map(|(side, quantity)| Step::Market { side, quantity }),
        2 => any::<usize>().prop_map(Step::Cancel),
        4 => (price(), 1_u32..=4).prop_map(|(price, size)| Step::Print { price, size }),
        3 => (price(), price(), any::<bool>())
            .prop_map(|(open, to, traded)| Step::Bar { open, to, traded }),
        2 => (side(), (1_u32..=6).prop_map(|lots| lots * 50))
            .prop_map(|(side, quantity)| Step::Shares { side, quantity }),
        2 => prop_oneof![1_i64..=3, 11_i64..=14].prop_map(Step::Wait),
    ]
}

/// A venue and what its client knows of it: the responses and events it was sent, nothing else.
struct Run {
    venue: SimulatedVenue,
    setup: Setup,
    now: i64,
    next_cid: usize,
    /// What the option last traded at.
    last: Decimal,
    /// The last balance reported of each asset, or its opening one.
    balances: BTreeMap<AssetNameExchange, Balance>,
    /// Each asset's total as its opening balance, trades and charges make it.
    totals: BTreeMap<AssetNameExchange, Decimal>,
    /// The option position its trades make.
    position: Decimal,
    /// The orders the client believes open.
    open: BTreeMap<usize, Side>,
    /// What each order still held was found to hold when it was first seen held.
    held: BTreeMap<usize, Hold>,
    charged: bool,
    /// The orders cancelled because the account could not cover them.
    uncovered: Vec<usize>,
}

/// What an order holds: nothing of any asset, or an amount of one.
type Hold = Option<(AssetNameExchange, Decimal)>;

impl Run {
    fn new(setup: Setup) -> Self {
        let mut config = config(
            "0",
            FeeModelConfig::PerContract(PerContractFeeModel {
                commission_per_contract: d(setup.fee),
            }),
        );
        funds(&setup.cash.to_string(), &setup.shares.to_string())(&mut config);
        config.short_put_collateral = setup.collateral;
        config.long_option_expiry = setup.long_expiry;
        config.stale_market = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(10),
        };
        if setup.next_bar {
            config.market_order_timing = MarketOrderTiming::NextBar(NextBarPrice::Open);
        }
        if setup.capped {
            config.resting_liquidity = RestingLiquidity::Capped {
                bar_share: BarShare::new(Decimal::ONE).unwrap(),
            };
        }
        let instruments = driven_instruments(setup.kind, setup.settlement);
        let opening = [(usd(), setup.cash), (spy(), setup.shares)];
        let mut run = Self {
            venue: SimulatedVenue::new_market_driven(&config, instruments),
            now: 1,
            next_cid: 0,
            last: d("3"),
            balances: opening
                .iter()
                .map(|(asset, amount)| {
                    let amount = Decimal::from(*amount);
                    (asset.clone(), Balance::new(amount, amount))
                })
                .collect(),
            totals: opening
                .into_iter()
                .map(|(asset, amount)| (asset, amount.into()))
                .collect(),
            position: Decimal::ZERO,
            open: BTreeMap::new(),
            held: BTreeMap::new(),
            charged: false,
            uncovered: Vec::new(),
            setup,
        };
        run.pass(0);
        // Bars, without which a venue that fills at the next bar refuses a market order.
        run.observe(spy_name(), bar_at("100"));
        run.observe(option_name(), bar_at("3"));
        if run.setup.long > 0 {
            let long = limit(
                option_name(),
                Side::Buy,
                "3",
                &run.setup.long.to_string(),
                "",
            );
            run.place(long).unwrap();
            assert_eq!(run.position, run.setup.long.into());
        }
        run
    }

    fn pass(&mut self, seconds: i64) {
        self.now += seconds;
        let events = self.venue.advance_time(time(self.now));
        self.told(&events);
    }

    fn observe(&mut self, instrument: InstrumentNameExchange, observation: MarketObservation) {
        let events = self
            .venue
            .apply_market(&instrument, observation, time(self.now));
        self.told(&events);
    }

    /// Takes in what the venue reported.
    fn told(&mut self, events: &[UnindexedAccountEvent]) {
        for event in events {
            match &event.kind {
                AccountEventKind::BalanceSnapshot(Snapshot(balance)) => {
                    self.balances.insert(balance.asset.clone(), balance.balance);
                }
                AccountEventKind::OrderSnapshot(Snapshot(report)) => {
                    self.ordered(&report.order);
                }
                AccountEventKind::Trade(trade) => {
                    let signed = match trade.side {
                        Side::Buy => trade.quantity,
                        Side::Sell => -trade.quantity,
                    };
                    let units = if trade.instrument == option_name() {
                        self.position += signed;
                        signed * CONTRACT_SIZE
                    } else {
                        *self.totals.get_mut(&spy()).unwrap() += signed;
                        signed
                    };
                    *self.totals.get_mut(&usd()).unwrap() -= units * trade.price + trade.fees.fees;
                }
                other => panic!("an unexpected event: {other:?}"),
            }
        }
    }

    fn ordered(&mut self, order: &UnindexedOrderSnapshot) {
        let cid = number(&order.key.cid);
        match &order.state {
            OrderState::Active(_) => {
                self.open.insert(cid, order.side);
            }
            OrderState::Inactive(ended) => {
                self.open.remove(&cid);
                if ended.end_reason() == Some(&EndReason::InsufficientFunds) {
                    self.uncovered.push(cid);
                }
            }
        }
    }

    /// Places an order, checking that a refused one changed nothing.
    fn place(
        &mut self,
        mut request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
    ) -> Result<(), TestCaseError> {
        request.key.cid = ClientOrderId::new(self.next_cid.to_string());
        self.next_cid += 1;
        let before = self.state();
        let outcome = self.venue.open_order(request);
        if !outcome.response.state.is_accepted() {
            prop_assert!(outcome.events.is_empty(), "{:?}", outcome.events);
            prop_assert_eq!(before, self.state(), "a refused order changed the account");
        }
        self.ordered(&outcome.response);
        self.told(&outcome.events);
        Ok(())
    }

    /// The venue's balances and position, and each open order's hold.
    fn state(&self) -> (Vec<Balance>, Option<Decimal>, Vec<(usize, Hold)>) {
        (
            [usd(), spy()].map(|asset| self.balance(asset)).to_vec(),
            option_position(&self.venue),
            self.orders().map(|(cid, _, hold)| (cid, hold)).collect(),
        )
    }

    fn balance(&self, asset: AssetNameExchange) -> Balance {
        self.venue.balances(&[asset]).remove(0).balance
    }

    /// Each order the venue has open, earliest first, with what it holds.
    fn orders(&self) -> impl Iterator<Item = (usize, &OpenOrder, Hold)> {
        let orders = self.venue.account.orders();
        let mut open = orders
            .iter()
            .map(|order| {
                let resting = orders.resting_order(&order.key.cid).unwrap();
                let hold = resting.reservation.as_ref().unwrap();
                let hold = (!hold.amount.is_zero()).then(|| (hold.asset.clone(), hold.amount));
                (number(&order.key.cid), order, hold)
            })
            .collect::<Vec<_>>();
        open.sort_by_key(|(cid, ..)| *cid);
        open.into_iter()
    }

    fn step(&mut self, step: &Step) -> Result<(), TestCaseError> {
        let rested: Vec<usize> = self
            .orders()
            .filter(|(_, order, _)| {
                !self.venue.account.orders().is_held(&order.key.cid)
                    && !self.may_lack_its_fee(order)
            })
            .map(|(cid, ..)| cid)
            .collect();
        match step.clone() {
            Step::Limit {
                side,
                price,
                quantity,
                until,
            } => {
                let mut order = limit(option_name(), side, price, &quantity.to_string(), "");
                order.state.time_in_force = match until {
                    Until::Cancelled => gtc(),
                    Until::Immediate => TimeInForce::ImmediateOrCancel,
                    Until::After(seconds) => TimeInForce::GoodTillDate {
                        expiry: time(self.now + seconds),
                    },
                };
                self.place(order)?;
            }
            Step::Market { side, quantity } => {
                self.place(market_order(option_name(), side, quantity))?;
            }
            Step::Shares { side, quantity } => {
                // The bar makes the market fresh, and one after the order fills it if it waited.
                self.pass(1);
                self.observe(spy_name(), bar_at("100"));
                self.place(market_order(spy_name(), side, quantity))?;
                self.pass(1);
                self.observe(spy_name(), bar_at("100"));
            }
            Step::Cancel(n) => {
                let open: Vec<usize> = self.open.keys().copied().collect();
                if !open.is_empty() {
                    let key = OrderKey {
                        cid: ClientOrderId::new(open[n % open.len()].to_string()),
                        ..limit(option_name(), Side::Buy, "1", "1", "").key
                    };
                    let outcome = self.venue.cancel_order(OrderRequestCancel {
                        key,
                        state: RequestCancel { id: None },
                    });
                    prop_assert!(outcome.response.state.is_ok(), "{:?}", outcome.response);
                    self.open.remove(&open[n % open.len()]);
                    self.told(&outcome.events);
                }
            }
            Step::Print { price, size } => {
                self.pass(1);
                let trade = MarketTrade::new(d(price)).with_size(Some(size.into()));
                let print = MarketObservation::new(traded(price)).with_trade(Some(trade));
                self.last = d(price);
                self.observe(option_name(), print);
            }
            Step::Bar {
                open,
                to,
                traded: fresh,
            } => {
                self.pass(1);
                let (at, to) = (d(open), d(to));
                let bar = MarketBar::new(at, at.max(to), at.min(to), at)
                    .with_volume(Some(Decimal::from(if fresh { 3 } else { 0 })));
                let bar = MarketObservation::new(traded(open)).with_bar(Some(bar));
                self.last = at;
                self.observe(option_name(), bar.with_fresh(fresh));
            }
            Step::Charge(cash) => {
                let cash = Decimal::from(cash);
                let _ = self.venue.account.charge(&usd(), -cash, time(self.now));
                *self.totals.get_mut(&usd()).unwrap() -= cash;
                self.balances.insert(usd(), self.balance(usd()));
                self.charged = true;
            }
            Step::Wait(seconds) => self.pass(seconds),
        }
        // An order that rests keeps its cover: only a charge can take it, but for a call sale
        // whose fee it does not hold.
        if !self.charged {
            let lost = self.uncovered.iter().find(|cid| rested.contains(cid));
            prop_assert_eq!(lost, None, "a resting order cancelled for want of cover");
        }
        self.check()
    }

    fn check(&mut self) -> Result<(), TestCaseError> {
        // The client has been told everything.
        for asset in [usd(), spy()] {
            let balance = self.balance(asset.clone());
            prop_assert_eq!(
                &self.balances[&asset],
                &balance,
                "{} as last reported",
                asset
            );
            prop_assert_eq!(
                self.totals[&asset],
                balance.total,
                "{} as its trades make it",
                asset
            );
            if asset == spy() || !self.charged {
                prop_assert!(balance.free >= Decimal::ZERO, "{asset}: {balance:?}");
            }
        }
        prop_assert_eq!(
            self.open.keys().copied().collect::<Vec<_>>(),
            self.orders().map(|(cid, ..)| cid).collect::<Vec<_>>(),
            "the orders open"
        );
        prop_assert_eq!(
            option_position(&self.venue).unwrap_or_default(),
            self.position
        );

        // Every balance is free, or held by an order or by the short.
        let mut held = BTreeMap::from([(usd(), Decimal::ZERO), (spy(), Decimal::ZERO)]);
        for (_, _, hold) in self.orders() {
            if let Some((asset, amount)) = hold {
                *held.get_mut(&asset).unwrap() += amount;
            }
        }
        if self.position < Decimal::ZERO {
            let (asset, amount) = self.secures(-self.position);
            *held.get_mut(&asset).unwrap() += amount;
        }
        for (asset, held) in held {
            let balance = self.balance(asset.clone());
            prop_assert_eq!(balance.total - balance.free, held, "{} held", asset);
        }

        // Every resting order holds what it needs, and every held one what it needed on arrival.
        let mut ahead = BTreeMap::from([(Side::Buy, Decimal::ZERO), (Side::Sell, Decimal::ZERO)]);
        let mut waiting = BTreeMap::new();
        for (cid, order, hold) in self.orders() {
            let remaining = order.quantity - order.state.filled_quantity;
            let ahead = ahead.get_mut(&order.side).unwrap();
            let is_held = self.venue.account.orders().is_held(&order.key.cid);
            if let Some(first) = self.held.get(&cid).filter(|_| is_held) {
                prop_assert_eq!(&hold, first, "held {}", cid);
            } else {
                let price = match (order.price, order.side) {
                    // It would trade at the market it arrived to, if that is no worse.
                    (Some(limit), Side::Buy) if is_held => limit.min(self.last),
                    (Some(limit), Side::Sell) if is_held => limit.max(self.last),
                    (limit, _) => limit.unwrap_or(self.last),
                };
                let opposing = match order.side {
                    Side::Buy => -self.position,
                    Side::Sell => self.position,
                };
                let closes = (opposing - *ahead).clamp(Decimal::ZERO, remaining);
                let needs = self.needs(order.side, price, remaining, closes);
                prop_assert_eq!(&hold, &needs, "order {} with {} ahead", cid, ahead);
            }
            if is_held {
                waiting.insert(cid, hold);
            }
            *ahead += remaining;
        }
        self.held = waiting;
        Ok(())
    }

    /// Lets the option expire, and checks what it settles and that nothing is left held or open.
    fn expire(&mut self) -> Result<(), TestCaseError> {
        self.now = self.now.max(99);
        self.pass(0);
        let settles_at = MarketObservation::new(traded(self.setup.settles_at));
        self.observe(spy_name(), settles_at);
        self.check()?;
        let mut settled = self.totals.clone();
        for (asset, amount) in self.settles() {
            *settled.get_mut(&asset).unwrap() += amount;
        }
        self.now = self.now.max(101);
        self.pass(0);
        prop_assert_eq!(option_position(&self.venue), None);
        prop_assert_eq!(self.position, Decimal::ZERO);
        prop_assert!(self.open.is_empty(), "{:?}", self.open);
        prop_assert_eq!(&self.totals, &settled, "what the expiry settles");
        for asset in [usd(), spy()] {
            let balance = self.balance(asset.clone());
            prop_assert_eq!(balance.free, balance.total, "{}", asset);
            prop_assert_eq!(self.totals[&asset], balance.total, "{} as settled", asset);
            prop_assert_eq!(
                &self.balances[&asset],
                &balance,
                "{} as last reported",
                asset
            );
        }
        Ok(())
    }

    /// What the position's expiry adds to each asset.
    fn settles(&self) -> [(AssetNameExchange, Decimal); 2] {
        let price = d(self.setup.settles_at);
        let worth = match self.setup.kind {
            OptionKind::Call => price - STRIKE,
            OptionKind::Put => STRIKE - price,
        };
        let lapses = self.position > Decimal::ZERO
            && matches!(self.setup.long_expiry, LongOptionExpiry::Lapse);
        let units = self.position * CONTRACT_SIZE;
        let (cash, shares) = match (self.setup.settlement, self.setup.kind) {
            _ if worth <= Decimal::ZERO || lapses => (Decimal::ZERO, Decimal::ZERO),
            (OptionSettlement::Cash, _) => (units * worth, Decimal::ZERO),
            (OptionSettlement::Physical, OptionKind::Call) => (-units * STRIKE, units),
            (OptionSettlement::Physical, OptionKind::Put) => (units * STRIKE, -units),
        };
        [(usd(), cash), (spy(), shares)]
    }

    /// Whether `order` is a call sale whose fee exceeds its premium. Opening a short, it holds
    /// shares alone, and is cancelled at its fill if the rest of the fee is not free.
    fn may_lack_its_fee(&self, order: &OpenOrder) -> bool {
        self.setup.kind == OptionKind::Call
            && order.side == Side::Sell
            && order
                .price
                .is_some_and(|price| price * CONTRACT_SIZE < d(self.setup.fee))
    }

    /// What secures a short of `contracts`.
    fn secures(&self, contracts: Decimal) -> (AssetNameExchange, Decimal) {
        match self.setup.kind {
            OptionKind::Put => (usd(), STRIKE * contracts * CONTRACT_SIZE),
            OptionKind::Call => (spy(), contracts * CONTRACT_SIZE),
        }
    }

    /// What an order for `quantity` at `price` needs while it rests, `closes` of it closing a
    /// position and the rest opening one.
    fn needs(&self, side: Side, price: Decimal, quantity: Decimal, closes: Decimal) -> Hold {
        let premium = price * quantity * CONTRACT_SIZE;
        let fee = d(self.setup.fee) * quantity;
        let opens = quantity - closes;
        let (asset, amount) = match (side, self.setup.kind) {
            // The strike a short put gives back pays for the buy. A call gives back shares.
            (Side::Buy, OptionKind::Put) => (usd(), premium + fee - self.secures(closes).1),
            (Side::Buy, OptionKind::Call) => (usd(), premium + fee),
            (Side::Sell, OptionKind::Call) if !opens.is_zero() => self.secures(opens),
            (Side::Sell, OptionKind::Call) => (usd(), fee - premium),
            (Side::Sell, OptionKind::Put) => {
                let strike = self.secures(opens).1;
                let less_premium = strike + fee - premium;
                let amount = match self.setup.collateral {
                    ShortPutCollateral::Strike => less_premium.max(strike),
                    ShortPutCollateral::StrikeLessPremium => less_premium,
                };
                (usd(), amount)
            }
        };
        (amount > Decimal::ZERO).then_some((asset, amount))
    }
}

/// The number a [`Run`] gave an order, which is also its place among them.
fn number(cid: &ClientOrderId) -> usize {
    cid.0.parse().unwrap()
}

fn market_order(
    instrument: InstrumentNameExchange,
    side: Side,
    quantity: u32,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut order = limit(instrument, side, "1", &quantity.to_string(), "");
    order.state.kind = OrderKind::Market;
    order.state.price = None;
    order.state.time_in_force = TimeInForce::ImmediateOrCancel;
    order
}

fn run(setup: Setup, steps: &[Step]) -> Result<(), TestCaseError> {
    let mut run = Run::new(setup);
    for step in steps {
        run.step(step)?;
    }
    run.expire()
}

proptest! {
    // A failure prints its shrunk input, not a seed, and saves no file in the source tree. To
    // keep a case, copy that input into an example test.
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        cases: 2_000,
        ..ProptestConfig::default()
    })]

    #[test]
    fn every_hold_follows_the_position(setup in any_setup(), steps in vec(any_step(), 1..40)) {
        run(setup, &steps)?;
    }

    #[test]
    fn every_hold_follows_the_position_of_an_account_that_is_charged(
        setup in any_setup(), steps in vec(any_step_or_charge(), 1..40)
    ) {
        run(setup, &steps)?;
    }
}
