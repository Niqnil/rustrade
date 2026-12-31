#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! Undoing a split the `Engine` applied by mistake, with
//! [`CorporateActionKind::UndoStockSplit`].
//!
//! Every event goes to the live `Engine` and to its audit replica, which must agree after each.

use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent, Sequence,
    engine::{
        Engine, EngineOutput, UnsupportedCorporateActionReason as Reason,
        audit::{
            AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
        },
        clock::HistoricalClock,
        execution_tx::MultiExchangeTxMap,
        in_flight::InFlightDeadlines,
        process_with_audit,
        state::{
            EngineState,
            builder::EngineStateBuildError,
            global::DefaultGlobalData,
            instrument::{
                CorporateActionsCheckpoint, CorporateActionsRestoreError, InstrumentState,
                data::{DefaultInstrumentMarketData, InstrumentDataState},
            },
            position::{EngineCheckpoint, OmsMode, Position, SplitRoundingPolicy},
            trading::TradingState,
        },
    },
    execution::{AccountStreamEvent, request::ExecutionRequest},
    risk::DefaultRiskManager,
    strategy::DefaultStrategy,
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::trade::PublicTrade,
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot,
    client::mock::{MockExecutionConfig, VenueLatency},
    exchange::mock::SimulatedVenue,
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
        report::{OrderReport, ReportedTerms},
        state::{Open, OrderState},
    },
    trade::{AssetFees, Trade, TradeId},
};
use rustrade_instrument::{
    Side, Underlying,
    asset::AssetIndex,
    corporate_action::{CorporateActionKind, SplitRatio},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{
            InstrumentKind,
            option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
        },
        quote::InstrumentQuoteAsset,
    },
};
use rustrade_integration::{
    channel::{UnboundedRx, UnboundedTx, mpsc_unbounded},
    collection::snapshot::Snapshot,
};

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type TestEngine = Engine<
    HistoricalClock,
    State,
    MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
    DefaultStrategy<State>,
    DefaultRiskManager<State>,
>;
type Audits = std::iter::Empty<AuditTick<EngineAudit<EngineEvent<DataKind>, EngineOutput<(), ()>>>>;

const CALL: InstrumentIndex = InstrumentIndex(0);
const EQUITY: InstrumentIndex = InstrumentIndex(1);
/// Divided by 3 and multiplied by 3 again, this is 237.99999999999999999999999999.
const STRIKE: Decimal = dec!(238);

fn at(hours: i64) -> Timestamp {
    Timestamp::UNIX_EPOCH
        .checked_add(SignedDuration::from_hours(hours))
        .unwrap()
}

/// The live `Engine` and its audit replica.
struct Pair {
    engine: TestEngine,
    replica: StateReplicaManager<State, Audits>,
    _requests: UnboundedRx<ExecutionRequest>,
}

impl Pair {
    fn new() -> Self {
        Self::with_mode(OmsMode::Netting)
    }

    /// The call and the equity, as listed before any split.
    fn instruments() -> IndexedInstruments {
        let pair = || Underlying::new("spy", "usd");
        IndexedInstruments::builder()
            .add_instrument(Instrument::new(
                ExchangeId::Mock,
                "a_call",
                "a_call",
                pair(),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Option(OptionContract {
                    contract_size: dec!(100),
                    settlement_asset: "usd".into(),
                    kind: OptionKind::Call,
                    exercise: OptionExercise::American,
                    settlement: OptionSettlement::Physical,
                    expiry: at(100_000),
                    strike: STRIKE,
                }),
                None,
            ))
            .add_instrument(Instrument::spot(
                ExchangeId::Mock,
                "spy",
                "spy",
                pair(),
                None,
            ))
            .build()
    }

    fn with_mode(mode: OmsMode) -> Self {
        let instruments = Self::instruments();
        let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
            DefaultInstrumentMarketData::default()
        })
        .time_engine_start(at(0))
        .oms_mode(mode)
        .trading_state(TradingState::Disabled)
        .build();
        Self::from_state(state)
    }

    /// A new engine of the instruments as listed, given the engine half of `checkpoint`.
    fn restored(checkpoint: EngineCheckpoint) -> Self {
        let state = EngineState::builder(&Self::instruments(), DefaultGlobalData, |_| {
            DefaultInstrumentMarketData::default()
        })
        .time_engine_start(at(0))
        .trading_state(TradingState::Disabled)
        .restored_checkpoint(&checkpoint)
        .build();
        Self::from_state(state)
    }

    /// The checkpoint the engine answers a venue's with, written out and read back.
    fn checkpoint(&mut self) -> EngineCheckpoint {
        let config = MockExecutionConfig::new(
            ExchangeId::Mock,
            AccountSnapshot {
                exchange: ExchangeId::Mock,
                balances: vec![],
                instruments: vec![],
            },
            VenueLatency::ZERO,
        );
        let venue = SimulatedVenue::new(&config, Default::default()).checkpoint();
        let outputs = self.process(account(AccountEventKind::VenueCheckpoint(Box::new(venue))));
        let [EngineOutput::Checkpoint(checkpoint)] = &outputs[..] else {
            panic!("a checkpoint is answered with one: {outputs:?}");
        };
        let json = serde_json::to_string(checkpoint).unwrap();
        let read = serde_json::from_str(&json).unwrap();
        assert_eq!(**checkpoint, read);
        read
    }

    fn from_state(state: State) -> Self {
        let (tx, requests) = mpsc_unbounded();
        let engine = Engine::new(
            HistoricalClock::new(at(0)),
            state,
            MultiExchangeTxMap::from_iter([(ExchangeId::Mock, Some(tx))]),
            InFlightDeadlines::default(),
            DefaultStrategy::default(),
            DefaultRiskManager::default(),
        );
        let seed = AuditTick {
            event: engine.state.clone(),
            context: EngineContext {
                time: at(0),
                sequence: Sequence(0),
            },
        };
        Self {
            engine,
            replica: StateReplicaManager::new(seed, std::iter::empty()),
            _requests: requests,
        }
    }

    /// Processes `event` on both, which must then agree, and returns what the `Engine` reported.
    fn process(&mut self, event: EngineEvent<DataKind>) -> Vec<EngineOutput<(), ()>> {
        let audit = process_with_audit(&mut self.engine, event.clone());
        let EngineAudit::Process(audit) = audit.event else {
            panic!("the feed goes on");
        };
        self.replica.update_from_event(event, &audit.outputs);
        for key in [CALL, EQUITY] {
            assert_eq!(
                self.replica
                    .replica_engine_state()
                    .instruments
                    .instrument_index(&key),
                self.state(key)
            );
        }
        audit.outputs.into_iter().collect()
    }

    fn state(&self, key: InstrumentIndex) -> &InstrumentState<DefaultInstrumentMarketData> {
        self.engine.state.instruments.instrument_index(&key)
    }

    fn strike(&self) -> Decimal {
        match &self.state(CALL).instrument.kind {
            InstrumentKind::Option(contract) => contract.strike,
            other => panic!("not an option: {other:?}"),
        }
    }

    /// The quantity, entry price and largest quantity of the position in `key`.
    fn held(&self, key: InstrumentIndex) -> Option<(Decimal, Decimal, Decimal)> {
        let position = self.state(key).position.positions.values().next()?;
        Some((
            position.quantity_abs,
            position.price_entry_average,
            position.quantity_abs_max,
        ))
    }

    /// The price, quantity and filled quantity of the order `cid` on `key`.
    fn order(&self, key: InstrumentIndex, cid: &str) -> (Option<Decimal>, Decimal, Decimal) {
        let order = &self.state(key).orders.0[&ClientOrderId::new(cid)].order;
        let filled = order.state.open_meta().unwrap().filled_quantity;
        (order.price, order.quantity, filled)
    }

    /// Processes the undo of `undone` under `id`, which must be refused for `reason`, changing
    /// nothing.
    fn refused(&mut self, id: &str, undone: &str, reason: Reason) {
        let before = [self.state(CALL).clone(), self.state(EQUITY).clone()];
        assert_eq!(
            self.process(undo(20, id, undone)),
            [EngineOutput::UnsupportedCorporateAction {
                instrument: EQUITY,
                kind: CorporateActionKind::UndoStockSplit { id: undone.into() },
                reason,
            }]
        );
        assert_eq!(
            before,
            [self.state(CALL).clone(), self.state(EQUITY).clone()]
        );
    }
}

fn action(hours: i64, id: &str, kind: CorporateActionKind) -> EngineEvent<DataKind> {
    EngineEvent::CorporateAction {
        id: id.into(),
        instrument: EQUITY,
        kind,
        policy: SplitRoundingPolicy::Floor,
        effective_time: at(hours),
    }
}

fn split(hours: i64, id: &str, ratio: Decimal) -> EngineEvent<DataKind> {
    let ratio = SplitRatio::new(ratio).unwrap();
    action(hours, id, CorporateActionKind::StockSplit { ratio })
}

fn undo(hours: i64, id: &str, undone: &str) -> EngineEvent<DataKind> {
    let kind = CorporateActionKind::UndoStockSplit { id: undone.into() };
    action(hours, id, kind)
}

fn price(hours: i64, instrument: InstrumentIndex, price: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: at(hours),
        time_received: at(hours),
        exchange: ExchangeId::Mock,
        instrument,
        kind: DataKind::Trade(PublicTrade {
            id: hours.to_string().into(),
            price,
            amount: Decimal::ONE,
            side: Some(Side::Buy),
        }),
    }))
}

fn account(
    kind: AccountEventKind<ExchangeIndex, AssetIndex, InstrumentIndex>,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind,
    }))
}

fn fill(
    hours: i64,
    instrument: InstrumentIndex,
    side: Side,
    quantity: Decimal,
    price: Decimal,
) -> EngineEvent<DataKind> {
    let id = format!("{hours}-{instrument}");
    account(AccountEventKind::Trade(Trade::new(
        TradeId::new(&id),
        OrderId::new(&id),
        instrument,
        StrategyId::new("test"),
        at(hours),
        side,
        price,
        quantity,
        None,
        AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
    )))
}

/// The venue's report of the resting buy limit order `cid`.
fn order(
    hours: i64,
    instrument: InstrumentIndex,
    cid: &str,
    price: Decimal,
    quantity: Decimal,
    filled: Decimal,
) -> EngineEvent<DataKind> {
    account(AccountEventKind::OrderSnapshot(Snapshot(OrderReport::new(
        Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument,
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new(cid),
            },
            side: Side::Buy,
            price: Some(price),
            quantity,
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(OrderId::new(cid)),
                time_exchange: at(hours),
                filled_quantity: filled,
            }),
        },
        ReportedTerms::ALL,
    ))))
}

/// 11 shares bought at 100 and 2 calls at 20, each with a partly filled buy resting below.
fn holding() -> Pair {
    let mut pair = Pair::new();
    for event in [
        price(1, EQUITY, dec!(100)),
        price(1, CALL, dec!(20)),
        fill(2, EQUITY, Side::Buy, dec!(11), dec!(100)),
        fill(2, CALL, Side::Buy, dec!(2), dec!(20)),
        order(3, EQUITY, "shares", dec!(98), dec!(7), dec!(2)),
        order(3, CALL, "calls", dec!(19), dec!(5), dec!(1)),
    ] {
        pair.process(event);
    }
    pair
}

/// The three-for-one split divides what it holds by a ratio no decimal undoes, so what comes back
/// was kept, not worked out.
#[test]
fn an_undone_split_leaves_everything_as_it_was() {
    let mut pair = holding();
    let before = (
        pair.strike(),
        [CALL, EQUITY].map(|key| pair.held(key).unwrap()),
        pair.order(CALL, "calls"),
        pair.order(EQUITY, "shares"),
    );

    pair.process(split(10, "wrong", dec!(3)));
    assert_eq!(pair.strike(), STRIKE / dec!(3));
    assert_eq!(pair.held(CALL).unwrap().0, dec!(6));
    assert_eq!(pair.held(EQUITY).unwrap().0, dec!(33));
    assert_eq!(pair.state(CALL).last_split.as_ref().unwrap().id(), "wrong");

    let outputs = pair.process(undo(20, "undo", "wrong"));

    assert_eq!(
        (
            pair.strike(),
            [CALL, EQUITY].map(|key| pair.held(key).unwrap()),
            pair.order(CALL, "calls"),
            pair.order(EQUITY, "shares"),
        ),
        before
    );
    let listed = outputs
        .iter()
        .filter_map(|output| match output {
            EngineOutput::OpenOrdersAtSplit { instrument, orders } => {
                Some((*instrument, orders.len(), orders[0].post_split.price))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        listed,
        [(EQUITY, 1, Some(dec!(98))), (CALL, 1, Some(dec!(19)))]
    );
    assert_eq!(
        outputs.first(),
        Some(&EngineOutput::SplitUndone {
            instrument: EQUITY,
            id: "wrong".into(),
            ratio: SplitRatio::new(dec!(3)).unwrap(),
            options: vec![CALL],
        })
    );
    assert_eq!(outputs.len(), 3);
}

/// The case a reversal by `1 / ratio` got wrong: it left the option adjusted for the wrong split,
/// and the right one adjusted it again.
#[test]
fn a_split_undone_and_applied_again_right_ends_as_the_right_one_alone() {
    let mut corrected = holding();
    corrected.process(split(10, "wrong", dec!(10)));
    corrected.process(undo(10, "undo", "wrong"));
    corrected.process(split(10, "right", dec!(2)));
    let mut right = holding();
    right.process(split(10, "right", dec!(2)));

    assert_eq!(corrected.strike(), dec!(119));
    assert_eq!(corrected.strike(), right.strike());
    for key in [CALL, EQUITY] {
        let (corrected, right) = (corrected.state(key), right.state(key));
        assert_eq!(corrected.position, right.position);
        assert_eq!(corrected.data, right.data);
        assert_eq!(corrected.orders, right.orders);
    }
    assert_eq!(corrected.state(EQUITY).data.price(), Some(dec!(50)));
    assert_eq!(corrected.state(CALL).data.price(), Some(dec!(10)));
}

/// A reverse split leaves the options alone, and so does undoing it. Its reversal, a whole-number
/// forward split, would have adjusted them.
#[test]
fn undoing_a_reverse_split_leaves_the_options_alone() {
    let mut pair = Pair::new();
    pair.process(price(1, EQUITY, dec!(100)));
    pair.process(fill(2, EQUITY, Side::Buy, dec!(10), dec!(100)));
    pair.process(split(10, "wrong", dec!(0.1)));
    assert_eq!(pair.held(EQUITY), Some((dec!(1), dec!(1000), dec!(1))));

    let outputs = pair.process(undo(20, "undo", "wrong"));

    assert!(
        matches!(&outputs[..], [EngineOutput::SplitUndone { options, .. }] if options.is_empty())
    );
    assert_eq!(pair.strike(), STRIKE);
    assert_eq!(pair.held(EQUITY), Some((dec!(10), dec!(100), dec!(10))));
}

/// A price that arrived since the split is on the market's own scale already.
#[test]
fn undoing_a_split_takes_back_only_the_prices_from_before_it() {
    let mut pair = holding();
    pair.process(split(10, "wrong", dec!(10)));
    assert_eq!(pair.state(EQUITY).data.price(), Some(dec!(10)));
    pair.process(price(11, EQUITY, dec!(101)));

    pair.process(undo(20, "undo", "wrong"));

    assert_eq!(pair.state(EQUITY).data.price(), Some(dec!(101)));
    assert_eq!(pair.state(CALL).data.price(), Some(dec!(20)));
    let position = pair.state(EQUITY).position.positions.values().next();
    assert_eq!(position.unwrap().pnl_unrealised, dec!(11));
}

/// The venue has the last word on an order it reported since the split, and an order it reported
/// first since was never rescaled.
#[test]
fn undoing_a_split_leaves_the_orders_the_venue_reported_since() {
    let mut pair = holding();
    pair.process(split(10, "wrong", dec!(10)));
    let reported = (Some(dec!(98)), dec!(7), dec!(2));
    pair.process(order(11, EQUITY, "shares", dec!(98), dec!(7), dec!(2)));
    pair.process(order(11, EQUITY, "since", dec!(97), dec!(4), dec!(0)));

    let outputs = pair.process(undo(20, "undo", "wrong"));

    assert_eq!(pair.order(EQUITY, "shares"), reported);
    assert_eq!(
        pair.order(EQUITY, "since"),
        (Some(dec!(97)), dec!(4), dec!(0))
    );
    assert!(!outputs.iter().any(|output| matches!(
        output,
        EngineOutput::OpenOrdersAtSplit { instrument, .. } if *instrument == EQUITY
    )));
}

#[test]
fn a_split_never_applied_or_no_longer_the_last_is_not_undone() {
    let mut pair = holding();
    pair.refused("undo", "unknown", Reason::SplitNotApplied);

    pair.process(split(10, "first", dec!(2)));
    pair.process(split(11, "second", dec!(5)));
    pair.refused("undo", "first", Reason::SplitNotLast);

    pair.process(undo(20, "undo", "second"));
    pair.refused("again", "second", Reason::SplitNotLast);
    // Undoing one leaves the one before it as it stands, with nothing kept to undo it by.
    pair.refused("again", "first", Reason::SplitNotLast);
    assert_eq!(pair.strike(), dec!(119));

    // An undo is an action like any other: its id is applied once, and undoes no split.
    let repeated = pair.process(undo(21, "undo", "second"));
    assert!(matches!(
        &repeated[..],
        [EngineOutput::CorporateActionAlreadyProcessed { .. }]
    ));
    pair.refused("again", "undo", Reason::SplitNotLast);
}

/// A second delivery of the wrong split is skipped, undone or not.
#[test]
fn an_undone_split_is_not_applied_again_by_a_second_delivery() {
    let mut pair = holding();
    pair.process(split(10, "wrong", dec!(3)));
    pair.process(undo(20, "undo", "wrong"));

    let outputs = pair.process(split(10, "wrong", dec!(3)));

    assert!(matches!(
        &outputs[..],
        [EngineOutput::CorporateActionAlreadyProcessed { .. }]
    ));
    assert_eq!(pair.strike(), STRIKE);
    assert_eq!(pair.held(EQUITY).unwrap().0, dec!(11));
}

#[test]
fn a_split_is_not_undone_once_the_equity_or_an_option_on_it_has_traded() {
    // Bought and sold in between, the position is as the split left it, but not its realised PnL.
    let round_trip = |instrument, at_price| {
        vec![
            fill(11, instrument, Side::Buy, dec!(1), at_price),
            fill(12, instrument, Side::Sell, dec!(1), at_price),
        ]
    };
    for since in [
        vec![fill(11, EQUITY, Side::Sell, dec!(1), dec!(50))],
        vec![fill(11, CALL, Side::Sell, dec!(1), dec!(10))],
        round_trip(EQUITY, dec!(10)),
        round_trip(CALL, dec!(2)),
    ] {
        let mut pair = holding();
        pair.process(split(10, "wrong", dec!(10)));
        let traded = |pair: &Pair| {
            [CALL, EQUITY].map(|key| pair.state(key).last_split.as_ref().unwrap().traded())
        };
        assert_eq!(traded(&pair), [false, false]);
        let filled = match &since[0] {
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                kind: AccountEventKind::Trade(trade),
                ..
            })) => trade.instrument,
            other => panic!("not a fill: {other:?}"),
        };
        for event in since {
            pair.process(event);
        }
        assert_eq!(traded(&pair), [filled == CALL, filled == EQUITY]);
        pair.refused("undo", "wrong", Reason::TradedSinceSplit);
    }
}

/// A position opened by the first fill since is one the split never saw.
#[test]
fn a_split_of_nothing_held_is_undone_until_the_equity_trades() {
    let mut pair = Pair::new();
    pair.process(split(10, "wrong", dec!(10)));
    pair.process(fill(11, EQUITY, Side::Buy, dec!(5), dec!(100)));
    pair.refused("undo", "wrong", Reason::TradedSinceSplit);

    let mut pair = Pair::new();
    pair.process(split(10, "wrong", dec!(10)));
    pair.process(undo(20, "undo", "wrong"));
    assert_eq!(pair.strike(), STRIKE);
}

/// What the engine settles at an expiry reaches the position without a fill.
#[test]
fn a_split_is_not_undone_once_an_option_on_it_has_expired() {
    let mut pair = holding();
    pair.process(split(10, "wrong", dec!(10)));
    pair.process(EngineEvent::ContractExpiry(CALL));
    assert_eq!(pair.held(CALL), None, "the engine settled the expired call");
    pair.refused("undo", "wrong", Reason::TradedSinceSplit);
}

/// The state is public, so its owner may correct a position with no fill. As many positions are
/// held as the split left, but not as it left them.
#[test]
fn a_split_is_not_undone_once_a_position_was_corrected_by_hand() {
    let corrections: [fn(&mut Position); 3] = [
        |position| position.quantity_abs = dec!(100),
        |position| position.price_entry_average = dec!(11),
        |position| position.side = Side::Sell,
    ];
    for correct in corrections {
        let mut pair = holding();
        pair.process(split(10, "wrong", dec!(10)));
        let mut state = pair.engine.state.clone();
        let equity = state.instruments.instrument_index_mut(&EQUITY);
        correct(equity.position.positions.values_mut().next().unwrap());

        Pair::from_state(state).refused("undo", "wrong", Reason::TradedSinceSplit);
    }
}

/// A long and a short of one call, each in its own slot.
#[test]
fn an_undone_split_puts_back_each_hedged_position() {
    let mut pair = Pair::with_mode(OmsMode::Hedging);
    pair.process(price(1, EQUITY, dec!(100)));
    pair.process(price(1, CALL, dec!(20)));
    pair.process(fill(2, CALL, Side::Buy, dec!(2), dec!(20)));
    pair.process(fill(3, CALL, Side::Sell, dec!(5), dec!(19)));
    let held = |pair: &Pair| {
        let positions = &pair.state(CALL).position.positions;
        positions
            .iter()
            .map(|(id, held)| {
                let entry = held.price_entry_average;
                (id.clone(), held.side, held.quantity_abs, entry)
            })
            .collect::<Vec<_>>()
    };
    let before = held(&pair);
    assert_eq!(before.len(), 2, "{before:?}");

    pair.process(split(10, "wrong", dec!(3)));
    assert_eq!(
        held(&pair).iter().map(|held| held.2).collect::<Vec<_>>(),
        [dec!(6), dec!(15)]
    );
    pair.process(undo(20, "undo", "wrong"));

    assert_eq!(held(&pair), before);
}

/// 24 by a third and back is 23.999999999999999999999999999. The orders are kept by their ids,
/// whatever order the engine's map holds them in.
#[test]
fn an_undone_split_puts_back_what_each_order_had_filled() {
    let mut pair = Pair::new();
    let cids = ["d", "a", "c", "b"];
    for cid in cids {
        pair.process(order(3, EQUITY, cid, dec!(98), dec!(48), dec!(24)));
    }
    pair.process(split(10, "wrong", Decimal::ONE / dec!(3)));
    let record = serde_json::to_value(&pair.state(EQUITY).last_split).unwrap();
    let kept = record["orders"].as_array().unwrap();
    let kept = kept.iter().map(|order| order["cid"].as_str().unwrap());
    assert_eq!(kept.collect::<Vec<_>>(), ["a", "b", "c", "d"]);

    pair.process(undo(20, "undo", "wrong"));

    for cid in cids {
        assert_eq!(
            pair.order(EQUITY, cid),
            (Some(dec!(98)), dec!(48), dec!(24))
        );
    }
}

/// 11 shares by a tenth leave a fraction, which `Floor` takes off the position.
#[test]
fn a_split_that_disposed_of_a_fraction_is_not_undone() {
    let mut pair = Pair::new();
    pair.process(price(1, EQUITY, dec!(100)));
    pair.process(fill(2, EQUITY, Side::Buy, dec!(11), dec!(100)));
    pair.process(split(10, "wrong", dec!(0.1)));
    assert_eq!(pair.held(EQUITY).unwrap().0, dec!(1));
    pair.refused("undo", "wrong", Reason::SplitDisposedFraction);
}

/// The record is part of the state, and a state written before it existed says which splits were
/// applied but not what they changed.
#[test]
fn a_restored_state_undoes_a_split_only_with_its_record() {
    let mut pair = holding();
    pair.process(split(10, "wrong", dec!(3)));

    let restored = |strip: bool| {
        let mut json = serde_json::to_value(&pair.engine.state).unwrap();
        if strip {
            for (_, state) in json["instruments"].as_object_mut().unwrap() {
                assert!(
                    state
                        .as_object_mut()
                        .unwrap()
                        .remove("last_split")
                        .is_some()
                );
            }
        }
        Pair::from_state(serde_json::from_value(json).unwrap())
    };

    let mut whole = restored(false);
    whole.process(undo(20, "undo", "wrong"));
    assert_eq!(whole.strike(), STRIKE);
    assert_eq!(whole.held(EQUITY).unwrap().0, dec!(11));

    restored(true).refused("undo", "wrong", Reason::SplitNotLast);
}

/// Restored from a checkpoint taken after a split, an engine built with the instruments as listed
/// holds the strike the split left, and skips the split when it is delivered again.
#[test]
fn an_engine_restored_after_a_split_has_its_strike_and_applies_it_once() {
    let mut saved = holding();
    saved.process(split(10, "s", dec!(2)));
    let held = [CALL, EQUITY].map(|key| saved.held(key).unwrap());

    let mut restored = Pair::restored(saved.checkpoint());

    assert_eq!(restored.strike(), dec!(119));
    assert_eq!([CALL, EQUITY].map(|key| restored.held(key).unwrap()), held);
    for key in [CALL, EQUITY] {
        assert_eq!(
            restored.state(key).corporate_actions_processed,
            saved.state(key).corporate_actions_processed
        );
    }

    let outputs = restored.process(split(10, "s", dec!(2)));

    assert!(
        matches!(
            &outputs[..],
            [EngineOutput::CorporateActionAlreadyProcessed { .. }]
        ),
        "{outputs:?}"
    );
    assert_eq!(restored.strike(), dec!(119));
    assert_eq!([CALL, EQUITY].map(|key| restored.held(key).unwrap()), held);
}

/// A restored engine undoes the last split as the one that saved it would. It keeps the prices it
/// was given since the restore, having none from before the split, and leaves an order as the venue
/// reported it. A checkpoint taken after the undo holds no split to undo again.
#[test]
fn a_restored_engine_undoes_the_last_split() {
    let mut saved = holding();
    let before = [CALL, EQUITY].map(|key| saved.held(key).unwrap());
    saved.process(split(10, "wrong", dec!(3)));

    let mut restored = Pair::restored(saved.checkpoint());
    restored.process(order(11, EQUITY, "shares", dec!(33), dec!(21), dec!(6)));
    restored.process(price(12, EQUITY, dec!(100)));
    let outputs = restored.process(undo(20, "undo", "wrong"));

    assert_eq!(
        outputs,
        [EngineOutput::SplitUndone {
            instrument: EQUITY,
            id: "wrong".into(),
            ratio: SplitRatio::new(dec!(3)).unwrap(),
            options: vec![CALL],
        }]
    );
    assert_eq!(restored.strike(), STRIKE);
    assert_eq!(
        [CALL, EQUITY].map(|key| restored.held(key).unwrap()),
        before
    );
    assert_eq!(restored.state(EQUITY).data.price(), Some(dec!(100)));
    assert_eq!(restored.state(CALL).data.price(), None);
    assert_eq!(
        restored.order(EQUITY, "shares"),
        (Some(dec!(33)), dec!(21), dec!(6))
    );

    let mut again = Pair::restored(restored.checkpoint());
    assert_eq!(again.strike(), STRIKE);
    again.refused("again", "wrong", Reason::SplitNotLast);
}

/// What stops a split being undone is saved with it: a fill since, whether it came before the
/// checkpoint or after the restore, and a fraction taken off a position.
#[test]
fn a_restored_engine_refuses_an_undo_the_saved_one_would() {
    let sold = |hours| fill(hours, CALL, Side::Sell, dec!(1), dec!(7));
    let mut saved = holding();
    saved.process(split(10, "wrong", dec!(3)));
    let untraded = saved.checkpoint();
    // Bought back, so the position is again what the split left and only the record tells.
    saved.process(sold(11));
    saved.process(fill(12, CALL, Side::Buy, dec!(1), dec!(7)));
    Pair::restored(saved.checkpoint()).refused("undo", "wrong", Reason::TradedSinceSplit);

    let mut restored = Pair::restored(untraded);
    restored.process(sold(11));
    restored.refused("undo", "wrong", Reason::TradedSinceSplit);

    let mut disposed = Pair::new();
    disposed.process(price(1, EQUITY, dec!(100)));
    disposed.process(fill(2, EQUITY, Side::Buy, dec!(11), dec!(100)));
    disposed.process(split(10, "wrong", dec!(0.1)));
    Pair::restored(disposed.checkpoint()).refused("undo", "wrong", Reason::SplitDisposedFraction);
}

/// An engine that applied no action saves none. A checkpoint written before they were saved reads
/// as holding none, so the engine has the listed strike and applies the split again.
#[test]
fn a_checkpoint_without_corporate_actions_restores_none() {
    assert_eq!(holding().checkpoint().corporate_actions, []);

    let mut saved = holding();
    saved.process(split(10, "s", dec!(2)));
    let mut older = serde_json::to_value(saved.checkpoint()).unwrap();
    let actions = older.as_object_mut().unwrap().remove("corporate_actions");
    assert_eq!(actions.unwrap().as_array().unwrap().len(), 2);

    let mut restored = Pair::restored(serde_json::from_value(older).unwrap());

    assert_eq!(restored.strike(), STRIKE);
    restored.process(split(10, "s", dec!(2)));
    assert_eq!(restored.held(EQUITY).unwrap().0, dec!(44));
}

/// The actions are listed in instrument order, with what each holds readable, and those that do
/// not fit the instruments the engine is built with are refused.
#[test]
fn a_checkpoint_s_corporate_actions_must_fit_the_instruments() {
    let mut saved = holding();
    saved.process(split(10, "s", dec!(2)));
    saved.process(split(11, "r", dec!(2)));
    let checkpoint = saved.checkpoint();
    let actions = checkpoint.corporate_actions.clone();
    let listed = actions
        .iter()
        .map(|saved| {
            let name = saved.instrument().name().as_str();
            (name, saved.applied().to_vec(), saved.strike())
        })
        .collect::<Vec<_>>();
    let ids = vec!["r".into(), "s".into()];
    assert_eq!(
        listed,
        [
            ("a_call", ids.clone(), Some(dec!(59.5))),
            ("spy", ids, None)
        ]
    );
    assert_eq!(
        saved
            .engine
            .state
            .corporate_action_checkpoints(ExchangeIndex(1)),
        []
    );

    let build = |corporate_actions| {
        let mut checkpoint = checkpoint.clone();
        checkpoint.corporate_actions = corporate_actions;
        EngineState::builder(&Pair::instruments(), DefaultGlobalData, |_| {
            DefaultInstrumentMarketData::default()
        })
        .restored_checkpoint(&checkpoint)
        .try_build::<DefaultInstrumentMarketData>()
        .map(|_| ())
    };
    let [call, equity] = &actions[..] else {
        panic!("one for each instrument: {actions:?}");
    };
    let edited = |saved: &CorporateActionsCheckpoint, edit: fn(&mut serde_json::Value)| {
        let mut json = serde_json::to_value(saved).unwrap();
        edit(&mut json);
        serde_json::from_value::<CorporateActionsCheckpoint>(json).unwrap()
    };
    let refused = |error| Err(EngineStateBuildError::CorporateActions(error));
    let name = |saved: &CorporateActionsCheckpoint| saved.instrument().clone();

    assert_eq!(build(actions.clone()), Ok(()));
    // The first of two is refused a second whatever it holds.
    let empty = edited(equity, |json| json["applied"] = serde_json::json!([]));
    for first in [equity.clone(), empty] {
        assert_eq!(
            build(vec![first, equity.clone()]),
            refused(CorporateActionsRestoreError::DuplicateInstrument(name(
                equity
            )))
        );
    }
    let unknown = edited(equity, |json| json["instrument"] = "qqq".into());
    assert_eq!(
        build(vec![unknown.clone()]),
        refused(CorporateActionsRestoreError::UnknownInstrument(name(
            &unknown
        )))
    );
    // Each strike by itself: the current one, and the one the last split changed.
    for (saved, edit) in [
        (
            call,
            (|json| json["strike"] = serde_json::Value::Null) as fn(&mut serde_json::Value),
        ),
        (call, |json| {
            json["last_split"]["strike"] = serde_json::Value::Null
        }),
        (equity, |json| json["strike"] = "5".into()),
        (equity, |json| json["last_split"]["strike"] = "5".into()),
    ] {
        assert_eq!(
            build(vec![edited(saved, edit)]),
            refused(CorporateActionsRestoreError::StrikeMismatch(name(saved)))
        );
    }
}

/// A checkpoint of another format version is refused, whichever of those given it is.
#[test]
fn a_checkpoint_of_another_format_version_is_refused() {
    let checkpoint = holding().checkpoint();
    let mut later = serde_json::to_value(&checkpoint).unwrap();
    later["version"] = (EngineCheckpoint::VERSION + 1).into();
    let later = serde_json::from_value::<EngineCheckpoint>(later).unwrap();

    for given in [[&later, &checkpoint], [&checkpoint, &later]] {
        let built = given
            .into_iter()
            .fold(
                EngineState::builder(&Pair::instruments(), DefaultGlobalData, |_| {
                    DefaultInstrumentMarketData::default()
                }),
                |builder, checkpoint| builder.restored_checkpoint(checkpoint),
            )
            .try_build::<DefaultInstrumentMarketData>()
            .map(|_| ());
        assert_eq!(
            built,
            Err(EngineStateBuildError::UnsupportedCheckpoint {
                found: EngineCheckpoint::VERSION + 1,
                supported: EngineCheckpoint::VERSION,
            })
        );
    }
}
