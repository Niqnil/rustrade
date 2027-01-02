#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

use fnv::FnvHashMap;
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent, Sequence, Timed,
    engine::{
        ContractExpiryNotSettledReason, Engine, EngineOutput, Processor,
        UnsupportedCorporateActionReason,
        action::{
            ActionOutput,
            generate_algo_orders::GenerateAlgoOrdersOutput,
            send_requests::{SendCancelsAndOpensOutput, SendRequestsOutput},
        },
        audit::{AuditTick, EngineAudit},
        clock::{EngineClock, EngineInstant, HistoricalClock},
        command::Command,
        error::{EngineError, RecoverableEngineError, UnrecoverableEngineError},
        execution_tx::MultiExchangeTxMap,
        in_flight::{InFlightDeadlines, InFlightOverdue, InFlightRequest},
        process_with_audit,
        state::{
            EngineState, MarketSnapshotSource,
            asset::AssetStates,
            connectivity::{ConnectivityDimension, Health, UntrackedExchange},
            global::DefaultGlobalData,
            instrument::{
                ExpiryHandling, FillBooked, LongOptionExpiry,
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            order::{applied::OrderNotAdoptedReason, terms::OrderTerms},
            position::{OmsMode, PositionDrift, PositionExited, SplitRoundingPolicy},
            trading::TradingState,
        },
    },
    execution::{AccountStreamEvent, request::ExecutionRequest},
    risk::DefaultRiskManager,
    statistic::time::Annual365,
    strategy::{
        algo::AlgoStrategy,
        cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::{ClosePositionsStrategy, close_open_positions_with_market_orders},
        on_disconnect::{Disconnect, OnDisconnectStrategy},
        on_trading_disabled::OnTradingDisabled,
    },
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::trade::PublicTrade,
};
use rustrade_execution::{
    AccountConnection, AccountEvent, AccountEventKind, AccountSnapshot, FeeModelConfig,
    InstrumentAccountSnapshot, MarketSnapshot, PerContractFeeModel,
    balance::{AssetBalance, AssetBalanceUpdate, Balance, BalanceUpdate},
    cash_flow::CashFlow,
    corporate_action::VenueCorporateAction,
    error::{AmendRefusal, ApiError, OrderError},
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        amend::{AmendPatch, AmendTarget, Amended},
        id::{ClientOrderId, OrderId, PositionId, StrategyId, VenueOrderId},
        report::{OrderReport, Replaces, ReportedTerms},
        request::{
            CancelThenOpen, CancelThenOpenError, OrderAmend, OrderRequestCancel, OrderRequestOpen,
            OrderResponseAmend, OrderResponseCancel, ReduceOnly, RequestCancel, RequestOpen,
        },
        state::{ActiveOrderState, Cancelled, Filled, InactiveOrderState, Open, OrderState},
    },
    position::{Position, PositionReport},
    trade::{AssetFees, Trade, TradeId, TradeOrigin},
};
use rustrade_instrument::{
    Side, Underlying,
    asset::{Asset, AssetIndex},
    corporate_action::{CorporateActionKind, SplitRatio},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{
            InstrumentKind,
            cfd::CfdContract,
            future::FutureContract,
            option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
            perpetual::PerpetualContract,
        },
        spec::{
            InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
            OrderQuantityUnits,
        },
    },
};
use rustrade_integration::{
    channel::{UnboundedRx, UnboundedTx, mpsc_unbounded},
    collection::{none_one_or_many::NoneOneOrMany, one_or_many::OneOrMany, snapshot::Snapshot},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const STARTING_TIMESTAMP: Timestamp = Timestamp::MIN;
const RISK_FREE_RETURN: Decimal = dec!(0.05);
const STARTING_BALANCE_USDT: Balance = Balance::new(dec!(40_000.0), dec!(40_000.0));
const STARTING_BALANCE_BTC: Balance = Balance::new(dec!(1.0), dec!(1.0));
const STARTING_BALANCE_ETH: Balance = Balance::new(dec!(10.0), dec!(10.0));
const QUOTE_FEES_PERCENT: f64 = 0.1; // 10%

fn time_plus_days(base: Timestamp, plus: u64) -> Timestamp {
    base.checked_add(SignedDuration::from_hours(
        24 * i64::try_from(plus).unwrap(),
    ))
    .unwrap()
}

// Asset indices after alphabetical sorting: btc(0), eth(1), usdt(2)
// For BTCUSDT (instrument 0): quote = usdt = AssetIndex(2)
// For ETHBTC (instrument 1): quote = btc = AssetIndex(0)
fn quote_asset_index(instrument: usize) -> AssetIndex {
    match instrument {
        0 => AssetIndex(2), // BTCUSDT → usdt
        1 => AssetIndex(0), // ETHBTC → btc
        other => panic!(
            "quote_asset_index: unknown instrument index {other}; update test setup if a new instrument is added"
        ),
    }
}

/// Create AssetFees with proper AssetIndex (simulates quote-denominated fees)
fn asset_fees(instrument: usize, amount: Decimal) -> AssetFees<AssetIndex> {
    AssetFees::new(quote_asset_index(instrument), amount, Some(amount))
}

// Type alias to avoid clippy::type_complexity warnings in test helper functions
type TestEngine<Strategy = TestBuyAndHoldStrategy> = Engine<
    HistoricalClock,
    EngineState<DefaultGlobalData, DefaultInstrumentMarketData>,
    MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
    Strategy,
    DefaultRiskManager<EngineState<DefaultGlobalData, DefaultInstrumentMarketData>>,
>;

// Empty audit-update iterator for `StateReplicaManager::new` in the parity tests, aliased so the
// deeply-nested type (and its `clippy::type_complexity` allow) isn't repeated at each call site.
type DummyAuditUpdates = std::iter::Empty<
    AuditTick<
        EngineAudit<
            EngineEvent<DataKind>,
            EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>,
        >,
    >,
>;

#[test]
fn test_engine_process_engine_event_with_audit() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();

    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    assert_eq!(engine.meta.sequence, Sequence(0));
    assert_eq!(engine.state.connectivity.global(), Health::Reconnecting);

    // Simulate AccountSnapshot from ExecutionManager::init
    let event = account_event_snapshot(&engine.state.assets);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(0));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(engine.state.connectivity.global(), Health::Reconnecting);

    // Process 1st MarketEvent for btc_usdt
    let event = market_event_trade(1, 0, dec!(10_000));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(1));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(engine.state.connectivity.global(), Health::Healthy);

    // Process 1st MarketEvent for eth_btc
    let event = market_event_trade(1, 1, dec!(0.1));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(2));
    assert_eq!(audit.event, EngineAudit::process(event));

    // TradingState::Enabled -> expect BuyAndHoldStrategy to open Buy orders
    let event = EngineEvent::TradingStateUpdate(TradingState::Enabled);
    let audit = process_with_audit(&mut engine, event);
    assert_eq!(audit.context.sequence, Sequence(3));
    let btc_usdt_buy_order = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(0),
            strategy: strategy_id(),
            cid: gen_cid(0),
        },
        state: RequestOpen::new(
            Side::Buy,
            None,
            dec!(1),
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        )
        // Stamped by the Engine as it emits the request: the last trade this instrument
        // processed above, and no book because the feed carries trades only.
        .with_market(MarketSnapshot::from_last_price(Some(dec!(10000)))),
    };
    let eth_btc_buy_order = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(1),
            strategy: strategy_id(),
            cid: gen_cid(1),
        },
        state: RequestOpen::new(
            Side::Buy,
            None,
            dec!(1),
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        )
        .with_market(MarketSnapshot::from_last_price(Some(dec!(0.1)))),
    };
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            EngineEvent::TradingStateUpdate(TradingState::Enabled),
            EngineOutput::AlgoOrders(GenerateAlgoOrdersOutput {
                cancels_and_opens: SendCancelsAndOpensOutput {
                    cancels: SendRequestsOutput::default(),
                    opens: SendRequestsOutput {
                        sent: NoneOneOrMany::Many(vec![
                            Box::new(btc_usdt_buy_order.clone()),
                            Box::new(eth_btc_buy_order.clone()),
                        ]),
                        errors: NoneOneOrMany::None,
                    },
                },
                ..Default::default()
            })
        )
    );

    // Ensure ExecutionRequests were sent to ExecutionManager
    assert_eq!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Open(btc_usdt_buy_order)
    );
    assert_eq!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Open(eth_btc_buy_order)
    );

    // TradingState::Disabled
    let event = EngineEvent::TradingStateUpdate(TradingState::Disabled);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(4));
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::OnTradingDisabled(OnTradingDisabledOutput)
        )
    );

    // Simulate OpenOrder response for Sequence(3) btc_usdt_buy_order
    let event = account_event_order_response(0, 2, Side::Buy, 1.0, 1.0);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(5));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .orders
            .0
            .is_empty()
    );

    // Simulate Trade update for Sequence(3) btc_usdt_buy_order (fees 10% -> 1000usdt)
    let event = account_event_trade(0, 2, Side::Buy, 10_000.0, 1.0);
    let mut audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(6));
    assert_booked_as_reported(&mut audit.event, dec!(0), dec!(1));
    assert_eq!(audit.event, EngineAudit::process(event));

    // Simulate Balance update for Sequence(3) btc_usdt_buy_order, AssetIndex(2)/usdt reduction
    let event = account_event_balance(2, 2, 9_000.0, 9_000.0); // 10k - 10% fees
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(7));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(2))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(9_000.0), dec!(9_000.0)),
            time_plus_days(STARTING_TIMESTAMP, 2)
        )
    );
    // Simulate Balance update for Sequence(3) btc_usdt_buy_order, AssetIndex(0)/btc increase
    let event = account_event_balance(0, 2, 2.0, 2.0); // 1btc + 1btc
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(8));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(0))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(2.0), dec!(2.0)),
            time_plus_days(STARTING_TIMESTAMP, 2)
        )
    );

    // Simulate OpenOrder response for Sequence(3) eth_btc_buy_order
    let event = account_event_order_response(1, 2, Side::Buy, 1.0, 1.0);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(9));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .orders
            .0
            .is_empty()
    );

    // Simulate Trade update for Sequence(3) eth_btc_buy_order (fees 10% -> 0.01btc)
    let event = account_event_trade(1, 2, Side::Buy, 0.1, 1.0);
    let mut audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(10));
    assert_booked_as_reported(&mut audit.event, dec!(0), dec!(1));
    assert_eq!(audit.event, EngineAudit::process(event));

    // Simulate Balance update for Sequence(3) eth_btc_buy_order, AssetIndex(0)/btc reduction
    let event = account_event_balance(0, 2, 0.99, 0.99); // 1btc - 10% fees
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(11));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(0))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(0.99), dec!(0.99)),
            time_plus_days(STARTING_TIMESTAMP, 2)
        )
    );

    // Simulate Balance update for Sequence(3) eth_btc_buy_order, AssetIndex(1)/eth increase
    let event = account_event_balance(1, 2, 11.0, 11.0); // 10eth + 1eth
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(12));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(1))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(11.0), dec!(11.0)),
            time_plus_days(STARTING_TIMESTAMP, 2)
        )
    );

    // Process 2nd MarketEvent for btc_usdt
    let event = market_event_trade(2, 0, dec!(20_000));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(13));
    assert_eq!(audit.event, EngineAudit::process(event));

    // Process 2nd MarketEvent for eth_btc
    let event = market_event_trade(2, 1, dec!(0.05));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(14));
    assert_eq!(audit.event, EngineAudit::process(event));

    // Send ClosePositionsCommand for btc_usdt
    let event = command_close_position(0);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(15));
    let btc_usdt_sell_order = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(0),
            strategy: strategy_id(),
            // ClosePositionsStrategy uses pos_id.0.as_str() as the CID; for netting
            // mode the PositionId is PositionId::NETTING whose inner value is "netting".
            cid: ClientOrderId::new("netting"),
        },
        state: RequestOpen::new(
            Side::Sell,
            None,
            dec!(1),
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        )
        .with_position_id(PositionId::NETTING)
        .with_reduce_only(ReduceOnly::Position) // closing position
        // A close is stamped like any other open the Engine emits.
        .with_market(MarketSnapshot::from_last_price(Some(dec!(20000)))),
    };
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::Commanded(ActionOutput::ClosePositions(SendCancelsAndOpensOutput {
                cancels: SendRequestsOutput::default(),
                opens: SendRequestsOutput {
                    sent: NoneOneOrMany::One(Box::new(btc_usdt_sell_order.clone())),
                    errors: NoneOneOrMany::None,
                },
            }))
        )
    );

    // Ensure ClosePositions ExecutionRequest was sent to ExecutionManager
    assert_eq!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Open(btc_usdt_sell_order)
    );

    // Simulate OpenOrder response for Sequence(15) ClosePositionsCommand btc_usdt_sell_order.
    // CID must be "netting" (PositionId::NETTING.0) to match the order the engine placed.
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid: ClientOrderId::new("netting"),
            },
            side: Side::Sell,
            price: None,
            quantity: dec!(1),
            kind: OrderKind::Market,
            time_in_force: TimeInForce::ImmediateOrCancel,
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(gen_order_id(0)),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, 3),
                filled_quantity: dec!(1),
            }),
        }))),
    }));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(16));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .orders
            .0
            .is_empty()
    );

    // Simulate Balance update for Sequence(15) btc_usdt_sell_order, AssetIndex(2)/usdt increase
    let event = account_event_balance(2, 3, 27_000.0, 27_000.0); // 9k + 20k - 10% fees
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(17));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(2))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(27_000.0), dec!(27_000.0)),
            time_plus_days(STARTING_TIMESTAMP, 3)
        )
    );

    // Simulate Balance update for Sequence(15) btc_usdt_sell_order, AssetIndex(0)/btc decrease
    let event = account_event_balance(0, 3, 1.0, 1.0); // 2btc - 1btc
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(18));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(0))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(1.0), dec!(1.0)),
            time_plus_days(STARTING_TIMESTAMP, 3)
        )
    );

    // Simulate Trade update for Sequence(15) btc_usdt_sell_order (fees 10% -> 2000usdt)
    let event = account_event_trade(0, 3, Side::Sell, 20_000.0, 1.0);
    let mut audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(19));
    assert_booked_as_reported(&mut audit.event, dec!(1), dec!(0));
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            PositionExited {
                position_id: PositionId::NETTING,
                instrument: InstrumentIndex(0),
                side: Side::Buy,
                price_entry_average: dec!(10_000.0),
                quantity_abs_max: dec!(1.0),
                pnl_realised: dec!(7000.0), // (-10k entry - 1k fees)+(20k exit - 2k fees) = 7k
                fees_enter: asset_fees(0, dec!(1_000.0)),
                carry: Decimal::ZERO,
                carry_assets: Default::default(),
                price_exit: Some(dec!(20_000.0)),
                fees_exit: asset_fees(0, dec!(2_000.0)),
                time_enter: time_plus_days(STARTING_TIMESTAMP, 2),
                time_exit: time_plus_days(STARTING_TIMESTAMP, 3),
                trades: vec![gen_trade_id(0), gen_trade_id(0)],
            }
        )
    );

    // Simulate exchange disconnection
    let event = EngineEvent::Market(MarketStreamEvent::Reconnecting(ExchangeId::BinanceSpot));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(20));
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::MarketDisconnect(OnDisconnectOutput(Disconnect::MarketStream))
        )
    );
    assert_eq!(engine.state.connectivity.global(), Health::Reconnecting);
    assert_eq!(
        engine
            .state
            .connectivity
            .connectivity(&ExchangeId::BinanceSpot)
            .market_data(),
        Health::Reconnecting
    );
    assert_eq!(
        engine
            .state
            .connectivity
            .connectivity(&ExchangeId::BinanceSpot)
            .account(),
        Health::Healthy
    );

    // Issue Command::SendOpenRequests OrderKind::LIMIT to close eth_btc position
    let eth_btc_sell_order = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(1),
            strategy: strategy_id(),
            cid: gen_cid(1),
        },
        state: RequestOpen::new(
            Side::Sell,
            Some(dec!(0.05)),
            dec!(1),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: true },
        )
        // No market: a caller outside the Engine cannot know what the Engine has processed. The
        // Engine stamps its own before sending.
        .with_reduce_only(ReduceOnly::Position), // closing position
    };
    // What the Engine actually sends: the same request, stamped with the market it observed as it
    // emitted it -- the last trade instrument 1 processed above, and no book because the feed
    // carries trades only.
    let eth_btc_sell_order_sent = {
        let mut sent = eth_btc_sell_order.clone();
        sent.state.market = Some(MarketSnapshot::from_last_price(Some(dec!(0.05))));
        sent
    };
    let event = EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(
        eth_btc_sell_order,
    )));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(21));
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::Commanded(ActionOutput::OpenOrders(SendRequestsOutput {
                sent: NoneOneOrMany::One(Box::new(eth_btc_sell_order_sent.clone())),
                errors: NoneOneOrMany::None,
            }))
        )
    );

    // Ensure ExecutionRequest for Sequence(21) Command::SendOpenRequests was sent to ExecutionManager
    assert_eq!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Open(eth_btc_sell_order_sent)
    );

    // Simulate LIMIT OpenOrder response for Sequence(21) eth_btc_sell_order (0/1 quantity filled)
    let event = account_event_order_response(1, 4, Side::Sell, 1.0, 0.0);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(22));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .orders
            .0
            .len(),
        1
    );
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .orders
            .get(&gen_cid(1))
            .unwrap(),
        &Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(1),
                strategy: strategy_id(),
                cid: gen_cid(1),
            },
            side: Side::Sell,
            price: Some(dec!(0.05)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: true },
            state: ActiveOrderState::Open(Open {
                id: VenueOrderId::Assigned(gen_order_id(1)),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, 4),
                filled_quantity: dec!(0),
            }),
        }
    );

    // Simulate Balance update for Sequence(21) eth_btc_sell_order, AssetIndex(1)/eth free reduction
    let event = account_event_balance(1, 4, 11.0, 10.0); // 1eth in order
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(23));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(1))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(11.0), dec!(10.0)),
            time_plus_days(STARTING_TIMESTAMP, 4)
        )
    );

    // Simulate Order FullyFilled update for Sequence(21) LIMIT eth_btc_sell_order
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(1),
                strategy: strategy_id(),
                cid: gen_cid(1),
            },
            side: Side::Sell,
            price: Some(dec!(0.05)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: true },
            state: OrderState::fully_filled(Filled::new(
                OrderId::new("eth_btc_sell_order"),
                time_plus_days(STARTING_TIMESTAMP, 4),
                dec!(1),
                None,
            )),
        }))),
    }));
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(24));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .orders
            .0
            .is_empty()
    );

    // Simulate Trade update for Sequence(21) LIMIT eth_btc_sell_order (fees 10% -> 0.05btc)
    let event = account_event_trade(1, 5, Side::Sell, 0.05, 1.0);
    let mut audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(25));
    assert_booked_as_reported(&mut audit.event, dec!(1), dec!(0));
    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            PositionExited {
                position_id: PositionId::NETTING,
                instrument: InstrumentIndex(1),
                side: Side::Buy,
                price_entry_average: dec!(0.1),
                quantity_abs_max: dec!(1.0),
                pnl_realised: dec!(-0.065), // 0.05 - 0.01 - 0.01 entry fees - 0.005 exit fees
                fees_enter: asset_fees(1, dec!(0.01)), // 0.01 btc
                fees_exit: asset_fees(1, dec!(0.005)), // 0.005 btc
                time_enter: time_plus_days(STARTING_TIMESTAMP, 2),
                carry: Decimal::ZERO,
                carry_assets: Default::default(),
                price_exit: Some(dec!(0.05)),
                time_exit: time_plus_days(STARTING_TIMESTAMP, 5),
                trades: vec![gen_trade_id(1), gen_trade_id(1)],
            }
        )
    );

    // Simulate Balance update for Sequence(21) eth_btc_sell_order Trade, AssetIndex(1)/eth total decrease
    let event = account_event_balance(1, 5, 10.0, 10.0);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.context.sequence, Sequence(26));
    assert_eq!(audit.event, EngineAudit::process(event));
    assert_eq!(
        engine
            .state
            .assets
            .asset_index(&AssetIndex(1))
            .balance
            .unwrap(),
        Timed::new(
            Balance::new(dec!(10.0), dec!(10.0)),
            time_plus_days(STARTING_TIMESTAMP, 5)
        )
    );

    // End trading session and produce TradingSummaryGenerator
    let mut summary = engine.trading_summary_generator(RISK_FREE_RETURN);
    summary.update_time_now(time_plus_days(STARTING_TIMESTAMP, 5));

    assert_eq!(summary.risk_free_return, RISK_FREE_RETURN);
    assert_eq!(
        summary.time_engine_now,
        time_plus_days(STARTING_TIMESTAMP, 5)
    );

    let btc_usdt_tear = summary.instruments.get_index(0).unwrap().1;
    assert_eq!(btc_usdt_tear.pnl_returns.pnl_raw, dec!(7000.0));

    let eth_btc_tear = summary.instruments.get_index(1).unwrap().1;
    assert_eq!(eth_btc_tear.pnl_returns.pnl_raw, dec!(-0.065));

    // Generate TradingSummary with Annual365 interval (crypto 24/7 trading)
    let trading_summary = summary.generate(Annual365);

    // Verify time bounds are consistent with the generator
    assert_eq!(trading_summary.time_engine_start, summary.time_engine_start);
    assert_eq!(trading_summary.time_engine_end, summary.time_engine_now);
    // Trading duration should be ~5 days (timestamps derived from STARTING_TIMESTAMP,
    // but engine processing introduces nanosecond-level drift)
    let duration = trading_summary.trading_duration();
    let five_days = SignedDuration::from_hours(24 * 5);
    let drift = (five_days - duration).abs();
    assert!(
        drift < SignedDuration::from_millis(1),
        "Expected ~5 days (within 1ms), got {:?} (drift: {:?})",
        duration,
        drift
    );

    // Verify instrument TearSheets were generated with correct PnL
    let btc_usdt_sheet = trading_summary.instruments.get_index(0).unwrap().1;
    assert_eq!(btc_usdt_sheet.pnl, dec!(7000.0));

    let eth_btc_sheet = trading_summary.instruments.get_index(1).unwrap().1;
    assert_eq!(eth_btc_sheet.pnl, dec!(-0.065));
}

/// Regression for #186: an open position's `pnl_unrealised` (and `time_exchange_update`) must
/// refresh on **every market tick**, not only on trade fills.
///
/// Before the wiring fix, `EngineState::update_from_market` called only
/// `instrument_state.data.process(event)` and never `InstrumentState::update_from_market` (its only
/// caller repo-wide), so `pnl_unrealised` stayed frozen at its post-fill value between fills — `0`
/// for a freshly opened position, regardless of how far the market moved. This drives a bare market
/// tick (no trade) through the real engine dispatch and asserts the position revalues.
#[test]
fn test_pnl_unrealised_updates_on_market_tick() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    let read_btc_position = |engine: &TestEngine| {
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .get(&PositionId::NETTING)
            .cloned()
            .expect("btc_usdt netting position should be open")
    };

    // Seed the account snapshot, then a first market price so btc_usdt is Healthy and priced.
    // (Bind the snapshot first — it borrows `engine.state` immutably, which cannot overlap the
    // `&mut engine` the call needs.)
    let snapshot = account_event_snapshot(&engine.state.assets);
    let _ = process_with_audit(&mut engine, snapshot);
    let _ = process_with_audit(&mut engine, market_event_trade(1, 0, dec!(10_000)));

    // Open a 1-unit btc_usdt LONG at 10_000 via an account Trade at day 2 (fees_quote = 10% of
    // notional = 1_000 usdt). `Position::from` seeds `pnl_unrealised = 0` — it is NOT recomputed on
    // open — so the position starts flat and only a later revaluation can move it.
    let _ = process_with_audit(
        &mut engine,
        account_event_trade(0, 2, Side::Buy, 10_000.0, 1.0),
    );

    let opened = read_btc_position(&engine);
    assert_eq!(opened.pnl_unrealised, dec!(0));
    assert_eq!(
        opened.time_exchange_update,
        time_plus_days(STARTING_TIMESTAMP, 2)
    );

    // A bare market tick at 20_000 (day 5, no trade) must now revalue the open position AND advance
    // its update clock — the exact refresh the pre-#186 engine skipped.
    let _ = process_with_audit(&mut engine, market_event_trade(5, 0, dec!(20_000)));

    let ticked = read_btc_position(&engine);
    // (20_000 − 10_000) × 1 − exit_fee, exit_fee = (qty/qty_max) × fees_enter.fees_quote
    //   = (1/1) × 1_000 = 1_000  ⇒  10_000 − 1_000 = 9_000.
    assert_eq!(ticked.pnl_unrealised, dec!(9_000));
    // Advanced to the tick's exchange time — proving a market tick, not a trade, refreshed it.
    assert_eq!(
        ticked.time_exchange_update,
        time_plus_days(STARTING_TIMESTAMP, 5)
    );
}

/// The Engine logs each user command it actions at DEBUG, payload included, never louder. A
/// simulation or training loop can command an order on every step, so an INFO line per command
/// would dominate a user's log.
#[test]
fn test_engine_logs_each_user_command_at_debug() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let snapshot = account_event_snapshot(&engine.state.assets);
    let _ = process_with_audit(&mut engine, snapshot);

    let open = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(1),
            strategy: strategy_id(),
            cid: gen_cid(1),
        },
        state: RequestOpen::new(
            Side::Sell,
            Some(dec!(0.05)),
            dec!(1),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: true },
        ),
    };
    let commands = [
        Command::SendOpenRequests(OneOrMany::One(open)),
        Command::CancelOrders(InstrumentFilter::None),
        Command::ClosePositions(InstrumentFilter::None),
    ];

    let ((), events) = rustrade_instrument::test_utils::logs::capture(|| {
        for command in commands {
            let _ = process_with_audit(&mut engine, EngineEvent::Command(command));
        }
    });

    let actioning: Vec<_> = events
        .iter()
        .filter(|event| {
            event
                .message()
                .starts_with("Engine actioning user Command::")
        })
        .collect();
    assert_eq!(actioning.len(), 3, "one line per command: {events:?}");
    for event in actioning {
        assert_eq!(event.level, tracing::Level::DEBUG, "{event:?}");
    }
}

/// Routes a `BalanceStreamUpdate` (the WS-sourced partial) end-to-end through
/// `EngineState::update_from_account` → `AssetState::apply_balance_update`, asserting both the
/// resulting balance state and the audit trail.
///
/// Complements 17.3.6's isolated unit tests by exercising the full dispatch path
/// (`indexer` → `EngineState` → `AssetState::apply_balance_update`). The second scenario validates
/// the Design-decision-#4 no-clobber contract end-to-end: a REST `BalanceSnapshot` seeds margin
/// debt, then a WS `BalanceStreamUpdate` keeps `free`/`locked` live without erasing `margin`.
#[test]
fn test_engine_process_balance_stream_update_with_audit() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    // --- Scenario 1: cash stream update applies free/locked, recomputes total, no margin ---
    // usdt = AssetIndex(2); free=9_000 + locked=1_000 → total=10_000.
    let event = account_event_balance_update(2, 1, 9_000.0, 1_000.0);
    let audit = process_with_audit(&mut engine, event.clone());
    // Balance stream updates produce no engine output, like a BalanceSnapshot.
    assert_eq!(audit.event, EngineAudit::process(event));

    let usdt = engine
        .state
        .assets
        .asset_index(&AssetIndex(2))
        .balance
        .unwrap();
    assert_eq!(
        usdt,
        Timed::new(
            Balance::new(dec!(10_000.0), dec!(9_000.0)),
            time_plus_days(STARTING_TIMESTAMP, 1)
        )
    );
    // Cash context: no debt was ever reported, so margin stays absent.
    assert_eq!(usdt.value.margin, None);

    // --- Scenario 2: snapshot seeds debt, stream update preserves margin (no-clobber) ---
    // btc = AssetIndex(0); REST snapshot: total=2, free=2, borrowed=1, interest=0.01.
    let event = account_event_balance_margin(0, 2, 2.0, 2.0, 1.0, 0.01);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.event, EngineAudit::process(event));

    // WS partial: free=1.5 + locked=0.5 → total=2.0. Carries no debt.
    let event = account_event_balance_update(0, 3, 1.5, 0.5);
    let audit = process_with_audit(&mut engine, event.clone());
    assert_eq!(audit.event, EngineAudit::process(event));

    let btc = engine
        .state
        .assets
        .asset_index(&AssetIndex(0))
        .balance
        .unwrap();
    // free/locked are live from the WS update; borrowed/interest survive from the snapshot.
    assert_eq!(
        btc,
        Timed::new(
            Balance::new_margin(dec!(2.0), dec!(1.5), dec!(1.0), dec!(0.01)),
            time_plus_days(STARTING_TIMESTAMP, 3)
        )
    );
    // net_asset reflects the preserved debt: total - borrowed - interest = 2 - 1 - 0.01.
    assert_eq!(btc.value.net_asset(), dec!(0.99));
}

struct TestBuyAndHoldStrategy {
    id: StrategyId,
}

impl AlgoStrategy for TestBuyAndHoldStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let opens = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter_map(|state| {
                // Don't open more if we have a Position already
                if !state.position.positions.is_empty() {
                    return None;
                }

                // Don't open more orders if there are already some InFlight
                if !state.orders.0.is_empty() {
                    return None;
                }

                // Don't open if there is no instrument market price available
                state.data.price()?;

                // Generate Market order to buy the minimum allowed quantity
                Some(OrderRequestOpen {
                    key: OrderKey {
                        exchange: state.instrument.exchange,
                        instrument: state.key,
                        strategy: self.id.clone(),
                        cid: gen_cid(state.key.index()),
                    },
                    state: RequestOpen::new(
                        Side::Buy,
                        None, // Market orders don't have a limit price
                        dec!(1),
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                })
            });

        (std::iter::empty(), opens)
    }
}

fn strategy_id() -> StrategyId {
    StrategyId::new("TestBuyAndHoldStrategy")
}

fn gen_cid(instrument: usize) -> ClientOrderId {
    ClientOrderId::new(InstrumentIndex(instrument).to_string())
}

fn gen_trade_id(instrument: usize) -> TradeId {
    TradeId::new(InstrumentIndex(instrument).to_string())
}

fn gen_order_id(instrument: usize) -> OrderId {
    OrderId::new(InstrumentIndex(instrument).to_string())
}

impl ClosePositionsStrategy for TestBuyAndHoldStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn close_positions_requests<'a>(
        &'a self,
        state: &'a Self::State,
        filter: &'a InstrumentFilter<ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        close_open_positions_with_market_orders(&self.id, state, filter, |_, pos_id| {
            ClientOrderId::new(pos_id.0.as_str())
        })
    }
}

impl CashFlowAttributionStrategy for TestBuyAndHoldStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn attribute_cash_flow(
        &mut self,
        _: &Self::State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

#[derive(Debug, Clone, PartialEq)]
struct OnDisconnectOutput(Disconnect);
impl<Clock>
    OnDisconnectStrategy<
        Clock,
        EngineState<DefaultGlobalData, DefaultInstrumentMarketData>,
        MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
        DefaultRiskManager<EngineState<DefaultGlobalData, DefaultInstrumentMarketData>>,
    > for TestBuyAndHoldStrategy
{
    type OnDisconnect = OnDisconnectOutput;

    fn on_disconnect(
        _: &mut Engine<
            Clock,
            EngineState<DefaultGlobalData, DefaultInstrumentMarketData>,
            MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
            Self,
            DefaultRiskManager<EngineState<DefaultGlobalData, DefaultInstrumentMarketData>>,
        >,
        _: ExchangeId,
        disconnect: Disconnect,
    ) -> Self::OnDisconnect {
        OnDisconnectOutput(disconnect)
    }
}

#[derive(Debug, Clone, PartialEq)]
struct OnTradingDisabledOutput;
impl<Clock>
    OnTradingDisabled<
        Clock,
        EngineState<DefaultGlobalData, DefaultInstrumentMarketData>,
        MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
        DefaultRiskManager<EngineState<DefaultGlobalData, DefaultInstrumentMarketData>>,
    > for TestBuyAndHoldStrategy
{
    type OnTradingDisabled = OnTradingDisabledOutput;

    fn on_trading_disabled(
        _: &mut Engine<
            Clock,
            EngineState<DefaultGlobalData, DefaultInstrumentMarketData>,
            MultiExchangeTxMap<UnboundedTx<ExecutionRequest>>,
            Self,
            DefaultRiskManager<EngineState<DefaultGlobalData, DefaultInstrumentMarketData>>,
        >,
    ) -> Self::OnTradingDisabled {
        OnTradingDisabledOutput
    }
}

fn build_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    build_engine_with_oms(trading_state, execution_tx, OmsMode::Netting)
}

fn build_engine_with_oms(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
    oms_mode: OmsMode,
) -> TestEngine {
    build_engine_with_deadlines(
        trading_state,
        execution_tx,
        oms_mode,
        InFlightDeadlines::default(),
    )
}

fn build_engine_with_deadlines(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
    oms_mode: OmsMode,
    in_flight_deadlines: InFlightDeadlines,
) -> TestEngine {
    let instruments = IndexedInstruments::builder()
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usdt",
            "BTCUSDT",
            Underlying::new("btc", "usdt"),
            Some(InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0.01), dec!(0.01)),
                InstrumentSpecQuantity::new(OrderQuantityUnits::Base, dec!(0.00001), dec!(0.00001)),
                InstrumentSpecNotional::new(dec!(5.0)),
            )),
        ))
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_eth_btc",
            "ETHBTC",
            Underlying::new("eth", "btc"),
            Some(InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0.00001), dec!(0.00001)),
                InstrumentSpecQuantity::new(OrderQuantityUnits::Base, dec!(0.0001), dec!(0.0001)),
                InstrumentSpecNotional::new(dec!(0.0001)),
            )),
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);

    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .oms_mode(oms_mode)
    .balances([
        (ExchangeId::BinanceSpot, "usdt", STARTING_BALANCE_USDT),
        (ExchangeId::BinanceSpot, "btc", STARTING_BALANCE_BTC),
        (ExchangeId::BinanceSpot, "eth", STARTING_BALANCE_ETH),
    ])
    .build();

    let initial_account = FnvHashMap::from(&state);
    assert_eq!(initial_account.len(), 1);

    let execution_txs =
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]);

    Engine::new(
        clock,
        state,
        execution_txs,
        in_flight_deadlines,
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

fn account_event_snapshot(assets: &AssetStates) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex(0),
            balances: assets
                .0
                .iter()
                .enumerate()
                .map(|(index, (_, state))| AssetBalance {
                    asset: AssetIndex(index),
                    balance: state.balance.unwrap().value,
                    time_exchange: state.balance.unwrap().time,
                })
                .collect(),
            instruments: vec![],
        }),
    }))
}

fn market_event_trade(time_plus: u64, instrument: usize, price: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
        time_received: time_plus_days(STARTING_TIMESTAMP, time_plus),
        exchange: ExchangeId::BinanceSpot,
        instrument: InstrumentIndex(instrument),
        kind: DataKind::Trade(PublicTrade {
            id: time_plus.to_string().into(),
            price,
            amount: Decimal::ONE,
            side: Some(Side::Buy),
        }),
    }))
}

fn account_event_order_response(
    instrument: usize,
    time_plus: u64,
    side: Side,
    quantity: f64,
    filled: f64,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(instrument),
                strategy: strategy_id(),
                cid: gen_cid(instrument),
            },
            side,
            price: None, // Market orders don't have a limit price
            quantity: Decimal::try_from(quantity).unwrap(),
            kind: OrderKind::Market,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: true },
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(gen_order_id(instrument)),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
                filled_quantity: Decimal::try_from(filled).unwrap(),
            }),
        }))),
    }))
}

fn account_event_balance(
    asset: usize,
    time_plus: u64,
    total: f64,
    free: f64,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::BalanceSnapshot(Snapshot(AssetBalance {
            asset: AssetIndex(asset),
            balance: Balance::new(
                Decimal::try_from(total).unwrap(),
                Decimal::try_from(free).unwrap(),
            ),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
        })),
    }))
}

/// WS partial balance update (`free`/`locked` only) — sibling to [`account_event_balance`],
/// which emits a full REST [`AccountEventKind::BalanceSnapshot`]. This emits the WS-sourced
/// [`AccountEventKind::BalanceStreamUpdate`] that the engine applies via
/// `AssetState::apply_balance_update` (free/locked live, existing `margin` preserved).
fn account_event_balance_update(
    asset: usize,
    time_plus: u64,
    free: f64,
    locked: f64,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::BalanceStreamUpdate(Snapshot(AssetBalanceUpdate {
            asset: AssetIndex(asset),
            update: BalanceUpdate::new(
                Decimal::try_from(free).unwrap(),
                Decimal::try_from(locked).unwrap(),
            ),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
        })),
    }))
}

/// Full REST [`AccountEventKind::BalanceSnapshot`] carrying margin debt (`borrowed`/`interest`).
/// Used to seed debt before a [`account_event_balance_update`] to verify the WS partial does
/// not clobber it (Design decision #4 no-clobber contract).
fn account_event_balance_margin(
    asset: usize,
    time_plus: u64,
    total: f64,
    free: f64,
    borrowed: f64,
    interest: f64,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::BalanceSnapshot(Snapshot(AssetBalance {
            asset: AssetIndex(asset),
            balance: Balance::new_margin(
                Decimal::try_from(total).unwrap(),
                Decimal::try_from(free).unwrap(),
                Decimal::try_from(borrowed).unwrap(),
                Decimal::try_from(interest).unwrap(),
            ),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
        })),
    }))
}

fn account_event_trade(
    instrument: usize,
    time_plus: u64,
    side: Side,
    price: f64,
    quantity: f64,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            gen_trade_id(instrument),
            gen_order_id(instrument),
            InstrumentIndex(instrument),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, time_plus),
            side,
            Decimal::try_from(price).unwrap(),
            Decimal::try_from(quantity).unwrap(),
            None,
            asset_fees(
                instrument,
                Decimal::try_from(price * quantity * QUOTE_FEES_PERCENT).unwrap(),
            ),
        )),
    }))
}

fn command_close_position(instrument: usize) -> EngineEvent<DataKind> {
    EngineEvent::Command(Command::ClosePositions(InstrumentFilter::Instruments(
        OneOrMany::One(InstrumentIndex(instrument)),
    )))
}

// ---------------------------------------------------------------------------
// ContractExpiry integration tests
// ---------------------------------------------------------------------------

/// Build an engine with one BTC/USD spot instrument and one BTC call option
/// (strike 50_000). Both use BinanceSpot as the exchange.
///
/// After `IndexedInstrumentsBuilder::build()` sorts instruments alphabetically,
/// the resulting indices are:
///   InstrumentIndex(0) = Option ("binance_btc_call_50k" sorts before "binance_spot_btc_usd")
///   InstrumentIndex(1) = Spot
fn build_option_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    build_option_engine_with_oms(trading_state, execution_tx, OmsMode::Netting)
}

fn build_option_engine_with_oms(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
    oms_mode: OmsMode,
) -> TestEngine {
    build_option_engine_with_strategy(
        trading_state,
        execution_tx,
        oms_mode,
        TestBuyAndHoldStrategy { id: strategy_id() },
    )
}

fn build_option_engine_with_strategy<Strategy>(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
    oms_mode: OmsMode,
    strategy: Strategy,
) -> TestEngine<Strategy> {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    let instruments = IndexedInstruments::builder()
        // index 0 (after sort): Option — "binance_btc_call_50k" < "binance_spot_btc_usd"
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_call_50k",
            "BTC-50000-C",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(50_000),
            }),
            None,
        ))
        // index 1 (after sort): Spot — "binance_spot_btc_usd" sorts after the option
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            None,
        ))
        // index 2 (after sort): a second split-eligible Spot on the same base and exchange but a
        // DIFFERENT quote. Present in every test on this fixture so the split-target uniqueness
        // guard is continuously exercised against a near-miss, rather than only against instruments
        // that share a full `(base, quote, exchange)` identity — see
        // `test_corporate_action_split_is_not_ambiguous_across_a_quote_boundary`. Inert otherwise:
        // it is never priced, never traded, and carries no position.
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usdc",
            "BTCUSDC",
            Underlying::new("btc", "usdc"),
            None,
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);

    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .oms_mode(oms_mode)
    .balances([
        (ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT),
        (ExchangeId::BinanceSpot, "btc", STARTING_BALANCE_BTC),
    ])
    .build();

    let execution_txs =
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]);

    Engine::new(
        clock,
        state,
        execution_txs,
        InFlightDeadlines::default(),
        strategy,
        DefaultRiskManager::default(),
    )
}

/// Send a market trade event to set the spot price for instrument at index `instrument`.
fn send_spot_price(engine: &mut TestEngine, instrument: usize, price: Decimal) {
    let event = market_event_trade(1, instrument, price);
    engine.process(event);
}

/// The `PositionExit`s from a direct `process_contract_expiry` call, checking that each follows the
/// `FillBooked` of the settlement that closed it, and panicking on any other output so a test
/// expecting a settlement (or a silent no-op) cannot pass on a `ContractExpiryNotSettled`.
fn expiry_exits(
    outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>>,
) -> Vec<PositionExited<AssetIndex, InstrumentIndex>> {
    let mut outputs = outputs.into_iter();
    let mut exits = Vec::new();
    while let Some(output) = outputs.next() {
        let EngineOutput::FillBooked(booked) = output else {
            panic!("expected a settlement's FillBooked, got {output:?}");
        };
        let Some(EngineOutput::PositionExit(exit)) = outputs.next() else {
            panic!("expected the PositionExit of {booked:?}");
        };
        assert_eq!(booked.trade.origin, TradeOrigin::Expiry);
        assert_eq!(booked.position_id, exit.position_id);
        assert_eq!(Some(booked.trade.price), exit.price_exit);
        assert_eq!(booked.trade.time_exchange, exit.time_exit);
        let held = match exit.side {
            Side::Buy => booked.trade.quantity,
            Side::Sell => -booked.trade.quantity,
        };
        assert_eq!(
            (booked.quantity_before, booked.quantity_after),
            (held, Decimal::ZERO)
        );
        exits.push(*exit);
    }
    exits
}

/// Take the one `FillBooked` out of the audit of a trade event, checking that the fill was booked
/// as the venue reported it, to the netting position, moving it from `before` to `after`.
fn assert_booked_as_reported(
    audit: &mut EngineAudit<
        EngineEvent<DataKind>,
        EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>,
    >,
    before: Decimal,
    after: Decimal,
) {
    let EngineAudit::Process(audit) = audit else {
        panic!("expected EngineAudit::Process");
    };
    let EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        kind: AccountEventKind::Trade(reported),
        ..
    })) = &audit.event
    else {
        panic!("expected a trade event");
    };
    let (booked, rest) = split_booked(std::mem::replace(&mut audit.outputs, NoneOneOrMany::None));
    let [booked] = booked.as_slice() else {
        panic!("expected one booked fill, got {booked:?}");
    };
    assert_eq!(booked.trade, *reported);
    assert_eq!(booked.position_id, PositionId::NETTING);
    assert_eq!(
        (booked.quantity_before, booked.quantity_after),
        (before, after)
    );
    audit.outputs = rest.into_iter().collect();
}

/// The fills `outputs` says were booked, and its other outputs, each in order.
#[allow(clippy::type_complexity)] // Test helper: naming the pair would say no more
fn split_booked(
    outputs: NoneOneOrMany<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>>,
) -> (
    Vec<FillBooked>,
    Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>>,
) {
    let mut booked = Vec::new();
    let mut rest = Vec::new();
    for output in outputs {
        match output {
            EngineOutput::FillBooked(fill) => booked.push(*fill),
            other => rest.push(other),
        }
    }
    (booked, rest)
}

/// Open a long position in the option instrument (index 0) by sending a buy trade.
fn open_option_position(engine: &mut TestEngine, quantity: Decimal, price: Decimal) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new("opt-trade-open"),
            gen_order_id(0),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            Side::Buy,
            price,
            quantity,
            // Option instrument quote is USD = AssetIndex(1) in option engine
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }));
    engine.process(event);
}

#[test]
fn test_contract_expiry_otm_call() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Set underlying spot price BELOW strike (50_000) → OTM (spot is at index 1)
    send_spot_price(&mut engine, 1, dec!(45_000));

    // Open a long call position with 2 contracts at premium 1_000
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    // Verify position exists before expiry (option is at index 0)
    assert!(
        !engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty()
    );

    // Process ContractExpiry
    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    // OTM: settlement price is 0, position closes at zero value → position exits
    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].pnl_realised, dec!(-2_000)); // bought at 1000*2, settled at 0
    assert_eq!(
        exited[0].price_exit,
        Some(Decimal::ZERO),
        "a settlement closes at the settlement price"
    );

    // Position should be cleared
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty()
    );

    // expiration_processed flag should be set
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

#[test]
fn test_contract_expiry_itm_call() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Set underlying spot price ABOVE strike (50_000) → ITM (spot is at index 1)
    // Intrinsic value = spot - strike = 55_000 - 50_000 = 5_000
    send_spot_price(&mut engine, 1, dec!(55_000));

    // Open a long call position with 1 contract at premium 2_000
    open_option_position(&mut engine, dec!(1), dec!(2_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    // ITM: 1 contract closed at intrinsic value 5_000
    assert_eq!(exited.len(), 1);
    // Entry: 1 * 2_000 = 2_000, Exit: 1 * 5_000 = 5_000 → pnl = 3_000
    assert_eq!(exited[0].pnl_realised, dec!(3_000));

    // Position should be cleared (consistency with OTM test)
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty()
    );

    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

/// Regression for #166: `ContractExpiry` advances the `HistoricalClock` to the expiring
/// instrument's `expiry` — engine-side ground truth on its `InstrumentKind` — so the synthetic
/// settlement fill is stamped at the expiry instant rather than the prior market tick. The
/// `ContractExpiry` event carries no timestamp on its payload (unlike `CorporateAction`'s
/// `effective_time`), so the advance is derived in the handler from state, not the event.
#[test]
fn test_contract_expiry_advances_clock_to_expiry() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // The option's expiry, matching `build_option_engine`. The clock starts at
    // `STARTING_TIMESTAMP` (`Timestamp::MIN`), far before this, so a genuine forward advance is
    // exercised.
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    // ITM call: spot (index 1) above strike (50_000) → settlement produces a closing fill.
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_option_position(&mut engine, dec!(1), dec!(2_000));

    // Pre-expiry the clock reflects only the `Timestamp::MIN` market/open events, nowhere near
    // 2030.
    assert!(
        engine.time() < expiry,
        "precondition: clock has not yet advanced to expiry"
    );

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert_eq!(exited.len(), 1);

    // The settlement fill is stamped at ~expiry: its `time_exit` derives from the synthetic
    // trade's `time_exchange = self.time()`, read after the clock advanced. An exact `==` is
    // impossible by construction — `HistoricalClock::time()` adds the sub-second wall-clock delta
    // since the advance — so a tight forward bound is the honest assertion (mirrors the
    // `CorporateAction` clock test).
    let fill_drift = exited[0].time_exit.duration_since(expiry);
    assert!(
        fill_drift >= SignedDuration::ZERO && fill_drift < SignedDuration::from_secs(1),
        "settlement fill stamped at ~expiry (drift {fill_drift})"
    );

    // The engine clock itself advanced to ~expiry (monotonic; no look-ahead beyond the expiry).
    let clock_drift = engine.time().duration_since(expiry);
    assert!(
        clock_drift >= SignedDuration::ZERO && clock_drift < SignedDuration::from_secs(1),
        "clock advanced to ~expiry (drift {clock_drift})"
    );
}

#[test]
fn test_contract_expiry_idempotent() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    send_spot_price(&mut engine, 1, dec!(45_000));
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    // First expiry processes the position
    let exited_first = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert_eq!(exited_first.len(), 1);
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );

    // Second call: idempotent — returns empty vec, does not panic
    let exited_second = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert!(exited_second.is_empty());
}

#[test]
fn test_contract_expiry_no_position() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    send_spot_price(&mut engine, 1, dec!(45_000));

    // No position open — expiry should still mark as processed
    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert!(exited.is_empty());
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

#[test]
fn test_contract_expiry_missing_spot_price() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Do NOT send any market data for the spot instrument

    // Open a position so expiry has something to settle
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    // Without spot price, expiry cannot compute settlement — it says so, and closes nothing
    let outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
        engine.process_contract_expiry(&InstrumentIndex(0));
    assert_eq!(
        outputs,
        vec![EngineOutput::ContractExpiryNotSettled {
            instrument: InstrumentIndex(0),
            reason: ContractExpiryNotSettledReason::SettlementPriceUnavailable,
        }]
    );
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .len(),
        1
    );

    // expiration_processed must NOT be set (event is retryable)
    assert!(
        !engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

/// An option whose underlying matches two `Spot` listings on its `(base, quote, exchange)` is not
/// settled: nothing says which listing's price is the settlement reference, so either would be a
/// guess. It is rejected as `AmbiguousUnderlying`, as a split on that identity is rejected as
/// `AmbiguousSplitTarget`, and re-injecting the event is rejected the same way.
#[test]
fn test_contract_expiry_ambiguous_underlying_not_settled() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);

    // The two listings disagree, so settling against either would change the result.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    engine.process(market_event_trade(1, 2, dec!(55_000)));
    open_position_on(&mut engine, 0, Side::Buy, dec!(1_000), dec!(2), "opt-open");

    for attempt in 1..=2 {
        let outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
            engine.process_contract_expiry(&InstrumentIndex(0));
        assert_eq!(
            outputs,
            vec![EngineOutput::ContractExpiryNotSettled {
                instrument: InstrumentIndex(0),
                reason: ContractExpiryNotSettledReason::AmbiguousUnderlying,
            }],
            "attempt {attempt}"
        );

        let option_state = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0));
        assert_eq!(
            option_state.position.positions.len(),
            1,
            "attempt {attempt}"
        );
        assert!(!option_state.expiration_processed, "attempt {attempt}");
    }
}

/// The ambiguity only matters when there is a position to settle: an option expiring with none
/// open needs no price, so its expiry completes even on an ambiguous underlying.
#[test]
fn test_contract_expiry_ambiguous_underlying_without_position_completes() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);

    engine.process(market_event_trade(1, 1, dec!(60_000)));
    engine.process(market_event_trade(1, 2, dec!(55_000)));

    let outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
        engine.process_contract_expiry(&InstrumentIndex(0));
    assert!(outputs.is_empty(), "{outputs:?}");
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

#[test]
fn test_contract_expiry_replica_state_cleared() {
    use rustrade::{
        engine::audit::state_replica::StateReplicaManager,
        engine::audit::{AuditTick, EngineAudit, context::EngineContext},
    };
    use rustrade_integration::collection::none_one_or_many::NoneOneOrMany;

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    send_spot_price(&mut engine, 1, dec!(45_000));
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    // Process ContractExpiry on the live engine to get the real audit outputs.
    let expiry_event = EngineEvent::ContractExpiry(InstrumentIndex(0));
    let audit_tick = process_with_audit(&mut engine, expiry_event.clone());

    // Build a separate replica state that mirrors the pre-expiry state.
    let (execution_tx2, _) = mpsc_unbounded();
    let mut replica_engine = build_option_engine(TradingState::Disabled, execution_tx2);
    send_spot_price(&mut replica_engine, 1, dec!(45_000));
    open_option_position(&mut replica_engine, dec!(1), dec!(1_000));

    let seed_context = EngineContext {
        time: STARTING_TIMESTAMP,
        sequence: Sequence(0),
    };
    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: replica_engine.state.clone(),
        context: seed_context,
    };

    // Type annotation required for StateReplicaManager::new to infer the iterator element type.
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    // Extract outputs from the audit to drive the replica update_from_event.
    // We reconstruct the outputs as a fresh NoneOneOrMany from the PositionExit items.
    let outputs: NoneOneOrMany<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
        match &audit_tick.event {
            EngineAudit::Process(audit) => {
                let exits: Vec<_> = audit
                    .outputs
                    .iter()
                    .filter_map(|o| match o {
                        EngineOutput::PositionExit(p) => {
                            Some(EngineOutput::PositionExit(p.clone()))
                        }
                        _ => None,
                    })
                    .collect();
                if exits.is_empty() {
                    NoneOneOrMany::None
                } else if exits.len() == 1 {
                    NoneOneOrMany::One(exits.into_iter().next().unwrap())
                } else {
                    NoneOneOrMany::Many(exits)
                }
            }
            _ => NoneOneOrMany::None,
        };

    // Directly call update_from_event (same path the StateReplicaManager::run uses).
    replica_manager.update_from_event(expiry_event, &outputs);

    let replica_instrument = replica_manager
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));

    // Positions must be cleared
    assert!(replica_instrument.position.positions.is_empty());
    // Orders map must be cleared
    assert!(replica_instrument.orders.0.is_empty());
    // expiration_processed must be set
    assert!(replica_instrument.expiration_processed);
}

/// A single-instrument engine — index 0, BTC/USD on `BinanceSpot`, quote USD = `AssetIndex(1)` —
/// whose instrument is of the given `kind`, for handler behaviour that depends on the kind alone.
fn build_single_kind_engine(
    kind: InstrumentKind<Asset>,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    let instruments = IndexedInstruments::builder()
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            kind,
            None,
        ))
        .build();

    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(TradingState::Disabled)
    .balances([
        (ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT),
        (ExchangeId::BinanceSpot, "btc", STARTING_BALANCE_BTC),
    ])
    .build();

    Engine::new(
        HistoricalClock::new(STARTING_TIMESTAMP),
        state,
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default(),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

/// A `ContractExpiry` naming an instrument that never expires is a caller error. It is rejected
/// observably and touches nothing: before, it closed every position at the last price and set
/// `expiration_processed` for good, so the instrument could never trade again.
///
/// The audit replica must reach the same verdict. The case that used to split them is the one
/// with no position: the replica took its "no positions" branch and marked the instrument
/// processed while the live engine had not.
#[test]
fn test_contract_expiry_rejects_never_expiring_instruments() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let usd = || Asset::from("usd");
    let kinds = [
        InstrumentKind::Spot,
        InstrumentKind::Perpetual(PerpetualContract {
            contract_size: dec!(1),
            settlement_asset: usd(),
        }),
        InstrumentKind::Cfd(CfdContract {
            contract_size: dec!(1),
            settlement_asset: usd(),
        }),
    ];

    for kind in kinds {
        for with_position in [false, true] {
            let context = format!("{kind:?}, with_position={with_position}");
            let (execution_tx, mut execution_rx) = mpsc_unbounded();
            let mut engine = build_single_kind_engine(kind.clone(), execution_tx);

            send_spot_price(&mut engine, 0, dec!(45_000));
            if with_position {
                open_option_position(&mut engine, dec!(1), dec!(40_000));
            }
            // A resting order, so a cancel sent before the rejection would be observable.
            send_order_ack(
                &mut engine,
                ClientOrderId::new("resting"),
                OrderId::new("resting-venue"),
                Side::Buy,
            );
            assert_eq!(
                engine
                    .state
                    .instruments
                    .instrument_index(&InstrumentIndex(0))
                    .orders
                    .0
                    .len(),
                1,
                "{context}: the resting order must be tracked before the expiry"
            );
            let pre_state = engine.state.clone();

            let event = EngineEvent::ContractExpiry(InstrumentIndex(0));
            let audit_tick = process_with_audit(&mut engine, event.clone());

            let outputs = match &audit_tick.event {
                EngineAudit::Process(audit) => audit.outputs.clone(),
                _ => panic!("{context}: expected EngineAudit::Process"),
            };
            assert_eq!(
                outputs,
                NoneOneOrMany::One(EngineOutput::ContractExpiryNotSettled {
                    instrument: InstrumentIndex(0),
                    reason: ContractExpiryNotSettledReason::InstrumentNeverExpires,
                }),
                "{context}"
            );

            let live_instrument = engine
                .state
                .instruments
                .instrument_index(&InstrumentIndex(0));
            assert_eq!(
                live_instrument,
                pre_state.instruments.instrument_index(&InstrumentIndex(0)),
                "{context}: a rejected expiry must not mutate the instrument"
            );
            assert!(!live_instrument.expiration_processed, "{context}");
            assert_eq!(
                live_instrument.position.positions.len(),
                usize::from(with_position),
                "{context}"
            );
            assert!(
                execution_rx.rx.try_recv().is_err(),
                "{context}: a rejected expiry must send no request"
            );

            let seed_tick: AuditTick<_, EngineContext> = AuditTick {
                event: pre_state,
                context: EngineContext {
                    time: STARTING_TIMESTAMP,
                    sequence: Sequence(0),
                },
            };
            let dummy_updates: DummyAuditUpdates = std::iter::empty();
            let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);
            replica_manager.update_from_event(event, &outputs);

            assert_eq!(
                replica_manager
                    .replica_engine_state()
                    .instruments
                    .instrument_index(&InstrumentIndex(0)),
                live_instrument,
                "{context}: replica diverged from the live engine"
            );
        }
    }
}

/// Drive `event` through the live engine with audit, then mirror it into `replica` from the same
/// outputs — the path `StateReplicaManager::run` takes. Evaluates to the live outputs.
macro_rules! process_live_and_replica {
    ($engine:expr, $replica:expr, $event:expr) => {{
        let event = $event;
        let audit_tick = process_with_audit($engine, event.clone());
        let outputs = match audit_tick.event {
            EngineAudit::Process(audit) => audit.outputs,
            _ => panic!("expected EngineAudit::Process"),
        };
        $replica.update_from_event(event, &outputs);
        outputs
    }};
}

/// The audit replica follows the live engine through every `ContractExpiry` branch that leaves an
/// instrument unsettled or already settled: a price bail (positions kept, retryable), the retry
/// that settles, and a repeated expiry after settlement, which must not clear orders the live
/// engine kept.
#[test]
fn test_contract_expiry_replica_parity_price_bail_then_settle_then_duplicate() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);
    let option = InstrumentIndex(0);

    // 1. No underlying price: the live engine declines, keeping the position; so must the replica.
    let outputs =
        process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(option));
    assert_eq!(
        outputs,
        NoneOneOrMany::One(EngineOutput::ContractExpiryNotSettled {
            instrument: option,
            reason: ContractExpiryNotSettledReason::SettlementPriceUnavailable,
        })
    );
    let live = engine.state.instruments.instrument_index(&option);
    assert_eq!(live.position.positions.len(), 1);
    assert!(!live.expiration_processed);
    assert_eq!(
        replica
            .replica_engine_state()
            .instruments
            .instrument_index(&option),
        live
    );

    // 2. The underlying price arrives and the retry settles on both sides.
    process_live_and_replica!(&mut engine, replica, market_event_trade(2, 1, dec!(45_000)));
    let pre_settle_tear_sheet = engine
        .state
        .instruments
        .instrument_index(&option)
        .tear_sheet
        .clone();
    let outputs =
        process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(option));
    assert!(
        outputs
            .iter()
            .any(|output| matches!(output, EngineOutput::PositionExit(_)))
    );
    let live = engine.state.instruments.instrument_index(&option);
    let mirrored = replica
        .replica_engine_state()
        .instruments
        .instrument_index(&option);
    assert!(live.position.positions.is_empty());
    // The whole manager, so the replica also records where the instrument's history restarts.
    assert_eq!(mirrored.position, live.position);
    assert!(live.position.time_history_start().is_some());
    assert!(live.expiration_processed && mirrored.expiration_processed);
    // The settlement's exit reaches the tear sheet on both sides.
    assert_ne!(live.tear_sheet, pre_settle_tear_sheet);
    assert_eq!(mirrored.tear_sheet, live.tear_sheet);

    // 3. An order snapshot lands after settlement and both sides track it. A repeated expiry is a
    //    no-op on the live engine, so the replica must keep that order too.
    process_live_and_replica!(
        &mut engine,
        replica,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                key: OrderKey {
                    exchange: ExchangeIndex(0),
                    instrument: option,
                    strategy: strategy_id(),
                    cid: ClientOrderId::new("late"),
                },
                side: Side::Buy,
                price: Some(dec!(1_000)),
                quantity: dec!(1),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                state: OrderState::active(Open {
                    id: VenueOrderId::Assigned(OrderId::new("late-venue")),
                    time_exchange: time_plus_days(STARTING_TIMESTAMP, 3),
                    filled_quantity: dec!(0),
                }),
            }))),
        }))
    );
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&option)
            .orders
            .0
            .len(),
        1
    );
    let outputs =
        process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(option));
    assert_eq!(outputs, NoneOneOrMany::None);
    let live = engine.state.instruments.instrument_index(&option);
    let mirrored = replica
        .replica_engine_state()
        .instruments
        .instrument_index(&option);
    assert_eq!(live.orders.0.len(), 1);
    assert_eq!(mirrored.orders, live.orders);
    assert_eq!(mirrored.exchange_id_to_cid, live.exchange_id_to_cid);
}

/// Make the venue, not the engine, settle the option (index 0) of an option engine.
fn venue_settles_option(engine: &mut TestEngine) {
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .expiry_handling = ExpiryHandling::Venue;
}

/// The trade a venue reports when the long option position (index 0) expires worthless.
fn venue_expiry_trade(quantity: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(
            Trade::new(
                TradeId::new("venue-expiry"),
                OrderId::new("venue-expiry"),
                InstrumentIndex(0),
                strategy_id(),
                time_plus_days(STARTING_TIMESTAMP, 2),
                Side::Sell,
                Decimal::ZERO,
                quantity,
                None,
                AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
            )
            .with_origin(TradeOrigin::Expiry),
        ),
    }))
}

/// With `ExpiryHandling::Venue`, `ContractExpiry` marks the instrument processed but closes
/// nothing, and needs no settlement price; the venue's own trade then closes the position, once.
#[test]
fn test_contract_expiry_venue_settles_leaves_positions_for_the_venue() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    venue_settles_option(&mut engine);
    // No underlying price is sent: the venue settling needs none.
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert!(exited.is_empty(), "the engine synthesises no settlement");
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(state.expiration_processed);
    assert_eq!(state.position.positions.len(), 1, "left for the venue");

    // The venue's expiry trade closes it at zero.
    let audit = process_with_audit(&mut engine, venue_expiry_trade(dec!(1)));
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    let exits: Vec<_> = audit
        .outputs
        .into_iter()
        .filter_map(|output| match output {
            EngineOutput::PositionExit(exit) => Some(exit),
            _ => None,
        })
        .collect();
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].pnl_realised, dec!(-1_000));
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(state.position.positions.is_empty());

    // A repeated expiry stays a no-op.
    assert!(expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0))).is_empty());
}

/// The default `ExpiryHandling::Engine` still settles, so a backtest is unchanged.
#[test]
fn test_contract_expiry_engine_handling_is_the_default() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let engine = build_option_engine(TradingState::Disabled, execution_tx);
    for state in engine
        .state
        .instruments
        .instruments(&InstrumentFilter::None)
    {
        assert_eq!(
            state.expiry_handling,
            ExpiryHandling::Engine(LongOptionExpiry::Exercise)
        );
    }
}

/// The audit replica follows the live engine when the venue settles: positions kept, instrument
/// marked processed, then closed by the venue's trade on both sides.
#[test]
fn test_contract_expiry_replica_parity_venue_settles() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    venue_settles_option(&mut engine);
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);
    let option = InstrumentIndex(0);

    let outputs =
        process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(option));
    assert_eq!(outputs, NoneOneOrMany::None);
    let live = engine.state.instruments.instrument_index(&option);
    assert_eq!(live.position.positions.len(), 1);
    assert!(live.expiration_processed);
    assert_eq!(
        replica
            .replica_engine_state()
            .instruments
            .instrument_index(&option),
        live
    );

    process_live_and_replica!(&mut engine, replica, venue_expiry_trade(dec!(1)));
    let live = engine.state.instruments.instrument_index(&option);
    assert!(live.position.positions.is_empty());
    assert_eq!(
        replica
            .replica_engine_state()
            .instruments
            .instrument_index(&option),
        live
    );
}

/// A `ContractExpiry` or `CorporateAction` is built by the caller, so its `InstrumentIndex` can
/// name no instrument the engine was built with. It is rejected observably and touches nothing,
/// on the live engine and on the audit replica, instead of panicking either.
#[test]
fn test_unknown_instrument_index_is_rejected_not_panicked() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    open_option_position(&mut engine, dec!(1), dec!(1_000));
    let pre_state = engine.state.clone();

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);

    let unknown = InstrumentIndex(pre_state.instruments.0.len());
    assert!(pre_state.instruments.get_index(&unknown).is_none());

    let outputs =
        process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(unknown));
    assert_eq!(
        outputs,
        NoneOneOrMany::One(EngineOutput::ContractExpiryNotSettled {
            instrument: unknown,
            reason: ContractExpiryNotSettledReason::UnknownInstrument,
        })
    );

    let kind = CorporateActionKind::StockSplit {
        ratio: SplitRatio::new(dec!(2)).unwrap(),
    };
    let outputs = process_live_and_replica!(
        &mut engine,
        replica,
        EngineEvent::CorporateAction {
            id: "unknown-split".into(),
            instrument: unknown,
            kind: kind.clone(),
            policy: SplitRoundingPolicy::Floor,
            effective_time: STARTING_TIMESTAMP,
        }
    );
    assert_eq!(
        outputs,
        NoneOneOrMany::One(EngineOutput::UnsupportedCorporateAction {
            instrument: unknown,
            kind,
            reason: UnsupportedCorporateActionReason::UnknownInstrument,
        })
    );

    assert_eq!(engine.state.instruments, pre_state.instruments);
    assert_eq!(
        replica.replica_engine_state().instruments,
        pre_state.instruments
    );
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "a rejected event must send no request"
    );
}

fn open_request(instrument: InstrumentIndex, cid: &str) -> OrderRequestOpen {
    OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument,
            strategy: strategy_id(),
            cid: ClientOrderId::new(cid),
        },
        state: RequestOpen::new(
            Side::Buy,
            Some(dec!(45_000)),
            dec!(1),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        ),
    }
}

fn cancel_request(instrument: InstrumentIndex, cid: &str) -> OrderRequestCancel {
    OrderRequestCancel {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument,
            strategy: strategy_id(),
            cid: ClientOrderId::new(cid),
        },
        state: RequestCancel { id: None },
    }
}

fn unknown_instrument_error(instrument: InstrumentIndex) -> EngineError {
    EngineError::Recoverable(RecoverableEngineError::UnknownInstrument(format!(
        "{instrument:?}"
    )))
}

/// A `Command` naming an instrument the engine was not built with is rejected before anything is
/// sent — the open before it is stamped, the cancel before it reaches the venue — and reported as a
/// recoverable error beside the requests that did go out. The engine keeps running.
#[test]
fn test_command_send_requests_unknown_instrument_rejected_before_send() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let pre_instruments = engine.state.instruments.clone();

    let unknown = InstrumentIndex(pre_instruments.0.len());
    let known = InstrumentIndex(1);
    assert!(pre_instruments.get_index(&unknown).is_none());

    // Opens: the unknown one is rejected, the known one is stamped, sent and recorded in flight.
    let unknown_open = open_request(unknown, "unknown-open");
    let known_open = open_request(known, "known-open");
    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::Many(vec![
            unknown_open.clone(),
            known_open.clone(),
        ]))),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    assert!(
        audit.errors.is_empty(),
        "an unknown instrument must not stop the engine"
    );
    let NoneOneOrMany::One(EngineOutput::Commanded(ActionOutput::OpenOrders(output))) =
        audit.outputs
    else {
        panic!("expected one OpenOrders output, got {:?}", audit.outputs);
    };
    assert_eq!(
        output.errors,
        NoneOneOrMany::One(Box::new((unknown_open, unknown_instrument_error(unknown))))
    );
    let sent: Vec<_> = output.sent_iter().collect();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].key, known_open.key);
    assert!(sent[0].state.market.is_some(), "a known open is stamped");

    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Open(request)) => assert_eq!(request.key, known_open.key),
        other => panic!("expected the known open to be sent, got {other:?}"),
    }
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "the unknown open must not be sent"
    );
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&known)
            .orders
            .0
            .len(),
        1,
        "the sent open is recorded in flight"
    );

    // Cancels: the unknown one is rejected before the send, so it never reaches the venue; the known
    // one beside it is sent and recorded in flight as usual.
    let unknown_cancel = cancel_request(unknown, "unknown-cancel");
    let known_cancel = cancel_request(known, "known-open");
    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendCancelRequests(OneOrMany::Many(vec![
            unknown_cancel.clone(),
            known_cancel.clone(),
        ]))),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    assert!(
        audit.errors.is_empty(),
        "an unknown instrument must not stop the engine"
    );
    assert_eq!(
        audit.outputs,
        NoneOneOrMany::One(EngineOutput::Commanded(ActionOutput::CancelOrders(
            SendRequestsOutput {
                sent: NoneOneOrMany::One(Box::new(known_cancel.clone())),
                errors: NoneOneOrMany::One(Box::new((
                    unknown_cancel,
                    unknown_instrument_error(unknown)
                ))),
            }
        )))
    );
    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Cancel(request)) => assert_eq!(request.key, known_cancel.key),
        other => panic!("expected the known cancel to be sent, got {other:?}"),
    }
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "the unknown cancel must not be sent"
    );
    let known_orders = &engine.state.instruments.instrument_index(&known).orders.0;
    assert_eq!(known_orders.len(), 1);
    assert!(matches!(
        known_orders[&known_cancel.key.cid].order.state,
        ActiveOrderState::CancelInFlight(_)
    ));

    // Asked directly, the state has no market for an unknown instrument rather than panicking.
    assert_eq!(engine.state.market_snapshot(&unknown), None);
    for (index, state) in engine.state.instruments.0.values().enumerate() {
        if index != known.index() {
            assert!(state.orders.0.is_empty());
        }
    }
}

fn duplicate_cid_error(cid: &str) -> EngineError {
    EngineError::Recoverable(RecoverableEngineError::DuplicateClientOrderId(
        cid.to_string(),
    ))
}

/// An open under a client order id the engine already tracks an order under, for that instrument,
/// is rejected before it is sent, and the tracked order is kept: whether the order holding the id
/// was recorded by an earlier action or by an earlier open in the same batch. The same id on
/// another instrument is a different order.
#[test]
fn test_command_send_open_requests_duplicate_cid_rejected_before_send() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let (known, other) = (InstrumentIndex(1), InstrumentIndex(0));
    let open_sized = |instrument, quantity| {
        let mut open = open_request(instrument, "dup");
        open.state.quantity = quantity;
        open
    };
    let opens_output = |engine: &mut TestEngine, opens: Vec<OrderRequestOpen>| {
        let audit = process_with_audit(
            engine,
            EngineEvent::Command(Command::SendOpenRequests(OneOrMany::Many(opens))),
        );
        let EngineAudit::Process(audit) = audit.event else {
            panic!("expected EngineAudit::Process");
        };
        assert!(
            audit.errors.is_empty(),
            "a duplicate must not stop the engine"
        );
        let NoneOneOrMany::One(EngineOutput::Commanded(ActionOutput::OpenOrders(output))) =
            audit.outputs
        else {
            panic!("expected one OpenOrders output, got {:?}", audit.outputs);
        };
        output
    };
    let tracked_quantity = |engine: &TestEngine| {
        engine.state.instruments.instrument_index(&known).orders.0[&ClientOrderId::new("dup")]
            .order
            .quantity
    };

    // In one batch: the second open under the id is rejected, the same id elsewhere is sent.
    let first = open_sized(known, dec!(1));
    let in_batch = open_sized(known, dec!(2));
    let elsewhere = open_sized(other, dec!(3));
    let output = opens_output(
        &mut engine,
        vec![first.clone(), in_batch.clone(), elsewhere.clone()],
    );
    assert_eq!(
        output.errors,
        NoneOneOrMany::One(Box::new((in_batch, duplicate_cid_error("dup"))))
    );
    let sent: Vec<_> = output.sent_iter().map(|open| open.key.clone()).collect();
    assert_eq!(sent, [first.key.clone(), elsewhere.key.clone()]);
    for expected in [&first, &elsewhere] {
        match execution_rx.rx.try_recv() {
            Ok(ExecutionRequest::Open(request)) => assert_eq!(request.key, expected.key),
            other => panic!("expected {:?} to be sent, got {other:?}", expected.key),
        }
    }
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "the duplicate must not be sent"
    );
    assert_eq!(
        tracked_quantity(&engine),
        dec!(1),
        "the first open is the one tracked"
    );

    // In a later action: the id is tracked, so an open under it is rejected.
    let later = open_sized(known, dec!(4));
    let output = opens_output(&mut engine, vec![later.clone()]);
    assert_eq!(
        output.errors,
        NoneOneOrMany::One(Box::new((later, duplicate_cid_error("dup"))))
    );
    assert!(output.sent.is_none());
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "the duplicate must not be sent"
    );
    assert_eq!(
        tracked_quantity(&engine),
        dec!(1),
        "and the tracked order is kept"
    );

    use rustrade::engine::state::order::in_flight_recorder::InFlightRequestRecorder;

    // Recorded directly, as a caller of the state's recorder could: none of the instrument's
    // parts takes it, so the tracked order keeps its routing as well as its state.
    let mut recorded = open_sized(known, dec!(5));
    recorded.state.position_id = Some(PositionId::new("other-position"));
    engine
        .state
        .record_in_flight_open(&recorded, Timestamp::MIN);
    assert_eq!(tracked_quantity(&engine), dec!(1));
    assert!(
        !engine
            .state
            .instruments
            .instrument_index(&known)
            .position_ids
            .contains_key(&ClientOrderId::new("dup")),
        "the refused request's position routing is not recorded"
    );
}

/// An amend is built from the order the engine tracks, sent, and recorded in flight; one the
/// engine cannot send is refused unsent: an order it does not track, an amend that changes
/// nothing, or a second amend of one order in a batch. The answer commits the amend's values.
#[test]
fn test_command_send_amend_requests_builds_each_from_the_tracked_order() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let known = InstrumentIndex(1);
    let cid = ClientOrderId::new("rest");

    // The resting order the amends change: opened, then acknowledged by the venue.
    let open = open_request(known, "rest");
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open.clone()))),
    );
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Open(_))
    ));
    let venue_open = Open {
        id: VenueOrderId::Assigned(OrderId::new("venue-1")),
        time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
        filled_quantity: dec!(0.25),
    };
    process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                key: open.key.clone(),
                side: open.state.side,
                price: open.state.price,
                quantity: open.state.quantity,
                kind: open.state.kind,
                time_in_force: open.state.time_in_force,
                state: OrderState::active(venue_open.clone()),
            }))),
        })),
    );

    let amend = |cid: &str, patch: AmendPatch| OrderAmend {
        key: OrderKey {
            cid: ClientOrderId::new(cid),
            ..open.key.clone()
        },
        state: patch,
    };
    let unchanged = amend("rest", AmendPatch::default().with_price(dec!(45_000)));
    let valid = amend("rest", AmendPatch::default().with_price(dec!(44_000)));
    let again = amend("rest", AmendPatch::default().with_quantity(dec!(2)));
    let untracked = amend("nothing", AmendPatch::default().with_price(dec!(44_000)));

    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendAmendRequests(OneOrMany::Many(vec![
            unchanged.clone(),
            valid.clone(),
            again.clone(),
            untracked.clone(),
        ]))),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    assert!(
        audit.errors.is_empty(),
        "a refused amend must not stop the engine"
    );
    let NoneOneOrMany::One(EngineOutput::Commanded(ActionOutput::Amends(output))) = audit.outputs
    else {
        panic!("expected one Amends output, got {:?}", audit.outputs);
    };

    let refused = |refusal| EngineError::Recoverable(RecoverableEngineError::AmendRefused(refusal));
    let errors: Vec<_> = output
        .errors
        .iter()
        .map(|error| (**error).clone())
        .collect();
    assert_eq!(
        errors,
        vec![
            (unchanged, refused(AmendRefusal::NoChange)),
            (again, refused(AmendRefusal::RequestInFlight)),
            (untracked, refused(AmendRefusal::Untracked)),
        ]
    );

    let sent: Vec<_> = output.sent_iter().cloned().collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    let request = &sent[0];
    assert_eq!(request.key, valid.key);
    assert_eq!(request.state.id, venue_open.id);
    assert_eq!(request.state.patch, valid.state);
    assert_eq!(
        request.state.current,
        AmendTarget {
            side: Side::Buy,
            price: Some(dec!(45_000)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            reduce_only: Some(ReduceOnly::No),
        }
    );
    assert_eq!(request.state.filled, dec!(0.25));
    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Amend(sent)) => assert_eq!(&sent, request),
        other => panic!("expected the amend to be sent, got {other:?}"),
    }
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "no refused amend may be sent"
    );

    let order = |engine: &TestEngine| {
        engine.state.instruments.instrument_index(&known).orders.0[&cid]
            .order
            .clone()
    };
    assert!(matches!(
        order(&engine).state,
        ActiveOrderState::AmendInFlight(_)
    ));

    // The venue's answer commits the new price.
    let amended = Open {
        time_exchange: time_plus_days(STARTING_TIMESTAMP, 2),
        ..venue_open
    };
    process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderAmended(OrderResponseAmend {
                key: valid.key.clone(),
                state: Ok(Amended::new(
                    amended.clone(),
                    Some(dec!(44_000)),
                    dec!(1),
                    OrderKind::Limit,
                    None,
                )),
            }),
        })),
    );
    let order = order(&engine);
    assert_eq!(order.price, Some(dec!(44_000)));
    assert_eq!(order.state, ActiveOrderState::Open(amended));
}

/// An order changed at the venue is tracked on the terms the venue reports for it, and the change
/// is an output: an order snapshot stating a new quantity and price is adopted, and the next amend
/// is built from those terms. An account snapshot listing the order with another time in force is
/// not adopted but reported as diverged.
#[test]
fn test_an_order_changed_at_the_venue_is_adopted_and_reported() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let known = InstrumentIndex(1);
    let open = open_request(known, "rest");
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open.clone()))),
    );
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Open(_))
    ));
    let order =
        |state: Open, price: Decimal, quantity: Decimal, time_in_force: TimeInForce| Order {
            key: open.key.clone(),
            side: open.state.side,
            price: Some(price),
            quantity,
            kind: open.state.kind,
            time_in_force,
            state: OrderState::active(state),
        };
    let working = |days| Open {
        id: VenueOrderId::Assigned(OrderId::new("venue-1")),
        time_exchange: time_plus_days(STARTING_TIMESTAMP, days),
        filled_quantity: dec!(0.25),
    };
    let gtc = open.state.time_in_force;
    let outputs = |engine: &mut TestEngine, kind| {
        let audit = process_with_audit(
            engine,
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: ExchangeIndex(0),
                kind,
            })),
        );
        let EngineAudit::Process(audit) = audit.event else {
            panic!("expected a processed event");
        };
        audit.outputs.into_iter().collect::<Vec<_>>()
    };

    // The acknowledgement echoes the request and states nothing.
    let acked = outputs(
        &mut engine,
        AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(order(
            working(1),
            dec!(45_000),
            dec!(1),
            gtc,
        )))),
    );
    assert!(acked.is_empty(), "{acked:?}");

    // The venue reports the order resized and repriced.
    let changed = outputs(
        &mut engine,
        AccountEventKind::OrderSnapshot(Snapshot(OrderReport::new(
            order(working(2), dec!(44_000), dec!(3), gtc),
            ReportedTerms::ALL,
        ))),
    );
    let [EngineOutput::OrderTermsChanged(changed)] = changed.as_slice() else {
        panic!("expected one OrderTermsChanged, got {changed:?}");
    };
    let terms = |price, quantity, time_in_force| OrderTerms {
        price: Some(price),
        quantity,
        kind: OrderKind::Limit,
        time_in_force,
    };
    assert_eq!(changed.key, open.key);
    assert_eq!(changed.from, terms(dec!(45_000), dec!(1), gtc));
    assert_eq!(changed.to, terms(dec!(44_000), dec!(3), gtc));

    // The next amend starts from the terms the venue reported.
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendAmendRequests(OneOrMany::One(OrderAmend {
            key: open.key.clone(),
            state: AmendPatch::default().with_price(dec!(43_000)),
        }))),
    );
    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Amend(sent)) => {
            assert_eq!(sent.state.current.price, Some(dec!(44_000)));
            assert_eq!(sent.state.current.quantity, dec!(3));
        }
        other => panic!("expected the amend to be sent, got {other:?}"),
    }
    process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderAmended(OrderResponseAmend {
                key: open.key.clone(),
                state: Ok(Amended::new(
                    working(3),
                    Some(dec!(43_000)),
                    dec!(3),
                    OrderKind::Limit,
                    None,
                )),
            }),
        })),
    );

    // A listing of the order with another time in force: the engine keeps its own.
    let ioc = TimeInForce::ImmediateOrCancel;
    let listed = outputs(
        &mut engine,
        AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex(0),
            balances: vec![],
            instruments: vec![InstrumentAccountSnapshot::new(
                known,
                vec![OrderReport::new(
                    order(working(4), dec!(43_000), dec!(3), ioc),
                    ReportedTerms::ALL,
                )],
                false,
                PositionReport::Unreported,
                None,
            )],
        }),
    );
    let [EngineOutput::OrderTermsDiverged(diverged)] = listed.as_slice() else {
        panic!("expected one OrderTermsDiverged, got {listed:?}");
    };
    assert_eq!(diverged.key, open.key);
    assert_eq!(diverged.tracked, terms(dec!(43_000), dec!(3), gtc));
    assert_eq!(diverged.reported, terms(dec!(43_000), dec!(3), ioc));
    assert_eq!(diverged.terms, ReportedTerms::NONE.with_time_in_force(true));
    assert!(!diverged.amend_in_flight);
    let tracked = &engine.state.instruments.instrument_index(&known).orders.0[&open.key.cid].order;
    assert_eq!(tracked.time_in_force, gtc);
    assert_eq!(tracked.state, ActiveOrderState::Open(working(4)));
}

/// An order the engine did not send, adopted from the venue's listing, is amended with its
/// reduce-only flag reported as not known, rather than guessed.
#[test]
fn test_an_adopted_order_is_amended_with_its_reduce_only_unknown() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let adopted = open_request(InstrumentIndex(1), "adopted");
    process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                key: adopted.key.clone(),
                side: adopted.state.side,
                price: adopted.state.price,
                quantity: adopted.state.quantity,
                kind: adopted.state.kind,
                time_in_force: adopted.state.time_in_force,
                state: OrderState::active(Open {
                    id: VenueOrderId::Assigned(OrderId::new("venue-adopted")),
                    time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
                    filled_quantity: dec!(0),
                }),
            }))),
        })),
    );

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendAmendRequests(OneOrMany::One(OrderAmend {
            key: adopted.key.clone(),
            state: AmendPatch::default().with_price(dec!(44_000)),
        }))),
    );
    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Amend(sent)) => {
            assert_eq!(sent.key, adopted.key);
            assert_eq!(sent.state.current.reduce_only, None);
        }
        other => panic!("expected the amend to be sent, got {other:?}"),
    }
}

/// An order the venue reports working that the engine did not send is adopted and reported, from
/// an order snapshot or an account snapshot, and one reported with no positive quantity is
/// refused and reported, untracked.
#[test]
fn test_an_untracked_order_is_adopted_or_refused_observably() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let instrument = InstrumentIndex(1);
    let order = |cid: &str, quantity: Decimal| {
        let request = open_request(instrument, cid);
        Order {
            key: request.key,
            side: request.state.side,
            price: request.state.price,
            quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(OrderId::new(format!("venue-{cid}"))),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
                filled_quantity: dec!(0),
            }),
        }
    };
    let outputs = |engine: &mut TestEngine, kind| {
        let audit = process_with_audit(
            engine,
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: ExchangeIndex(0),
                kind,
            })),
        );
        let EngineAudit::Process(audit) = audit.event else {
            panic!("expected a processed event");
        };
        audit.outputs.into_iter().collect::<Vec<_>>()
    };
    let tracked = |engine: &TestEngine, cid: &str| {
        engine
            .state
            .instruments
            .instrument_index(&instrument)
            .orders
            .get(&ClientOrderId::new(cid))
            .cloned()
    };

    // An order snapshot of an order the engine never sent.
    let streamed = order("streamed", dec!(1));
    let adopted = outputs(
        &mut engine,
        AccountEventKind::OrderSnapshot(Snapshot(OrderReport::new(
            streamed.clone(),
            ReportedTerms::ALL,
        ))),
    );
    let [EngineOutput::OrderAdopted(adopted)] = adopted.as_slice() else {
        panic!("expected one OrderAdopted, got {adopted:?}");
    };
    assert_eq!(Some(&adopted.order), tracked(&engine, "streamed").as_ref());
    assert_eq!(adopted.order.key, streamed.key);
    assert_eq!(adopted.reported, ReportedTerms::ALL);

    // An account snapshot listing one more, stating nothing, and one with no quantity.
    let listed = order("listed", dec!(2));
    let placeholder = order("placeholder", dec!(0));
    let snapshot = outputs(
        &mut engine,
        AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex(0),
            balances: vec![],
            instruments: vec![InstrumentAccountSnapshot::new(
                instrument,
                vec![
                    OrderReport::state_only(streamed),
                    OrderReport::state_only(listed.clone()),
                    OrderReport::state_only(placeholder.clone()),
                ],
                false,
                PositionReport::Unreported,
                None,
            )],
        }),
    );
    let [
        EngineOutput::OrderAdopted(adopted),
        EngineOutput::OrderNotAdopted(refused),
    ] = snapshot.as_slice()
    else {
        panic!("expected one OrderAdopted then one OrderNotAdopted, got {snapshot:?}");
    };
    assert_eq!(adopted.order.key, listed.key);
    assert_eq!(adopted.reported, ReportedTerms::NONE);
    assert_eq!(
        tracked(&engine, "listed").map(|order| order.quantity),
        Some(dec!(2))
    );
    assert_eq!(refused.order.key, placeholder.key);
    assert_eq!(refused.reason, OrderNotAdoptedReason::QuantityNotPositive);
    assert_eq!(tracked(&engine, "placeholder"), None);
}

/// An order a venue reports replaced under a new client order id and venue order id moves to
/// them, reported as one `OrderReplaced` ahead of the terms the replacement changed; the old
/// order's cancel, reported under its old ids, then ends nothing.
#[test]
fn test_an_order_replaced_at_the_venue_is_followed_observably() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    let instrument = InstrumentIndex(1);
    let order = |cid: &str, price: Decimal, state: OrderState| {
        let request = open_request(instrument, cid);
        Order {
            key: request.key,
            side: request.state.side,
            price: Some(price),
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state,
        }
    };
    let working = |venue_id: &str, days| {
        OrderState::active(Open {
            id: VenueOrderId::Assigned(OrderId::new(venue_id)),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, days),
            filled_quantity: dec!(0),
        })
    };
    let outputs = |engine: &mut TestEngine, report: OrderReport| {
        let audit = process_with_audit(
            engine,
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: ExchangeIndex(0),
                kind: AccountEventKind::OrderSnapshot(Snapshot(report)),
            })),
        );
        let EngineAudit::Process(audit) = audit.event else {
            panic!("expected a processed event");
        };
        audit.outputs.into_iter().collect::<Vec<_>>()
    };
    let tracked = |engine: &TestEngine, cid: &str| {
        engine
            .state
            .instruments
            .instrument_index(&instrument)
            .orders
            .get(&ClientOrderId::new(cid))
            .cloned()
    };

    let resting = order("resting", dec!(44_000), working("venue-1", 1));
    outputs(
        &mut engine,
        OrderReport::new(resting.clone(), ReportedTerms::ALL),
    );

    let replacement = order("replacement", dec!(44_500), working("venue-2", 2));
    let replaced = outputs(
        &mut engine,
        OrderReport::new(replacement.clone(), ReportedTerms::ALL).with_replaces(
            Replaces::new(OrderId::new("venue-1")).with_cid(resting.key.cid.clone()),
        ),
    );
    let [
        EngineOutput::OrderReplaced(replaced),
        EngineOutput::OrderTermsChanged(changed),
    ] = replaced.as_slice()
    else {
        panic!("expected one OrderReplaced then one OrderTermsChanged, got {replaced:?}");
    };
    assert_eq!(replaced.key.cid, replacement.key.cid);
    assert_eq!(replaced.id, OrderId::new("venue-2"));
    assert_eq!(
        replaced.replaced,
        Replaces::new(OrderId::new("venue-1")).with_cid(resting.key.cid.clone())
    );
    assert_eq!(changed.key.cid, replacement.key.cid);
    assert_eq!(tracked(&engine, "resting"), None);
    assert_eq!(
        tracked(&engine, "replacement").and_then(|order| order.price),
        Some(dec!(44_500))
    );

    // The old order's cancel, under either cid, names the venue order id replaced.
    for cid in ["resting", "replacement"] {
        let cancelled = order(
            cid,
            dec!(44_000),
            OrderState::inactive(Cancelled::new(
                OrderId::new("venue-1"),
                time_plus_days(STARTING_TIMESTAMP, 3),
                Some(dec!(0)),
            )),
        );
        let ended = outputs(&mut engine, OrderReport::state_only(cancelled));
        assert!(ended.is_empty(), "{cid}: {ended:?}");
        assert!(tracked(&engine, "replacement").is_some(), "{cid}");
    }
}

/// A `CancelThenOpen` group is sent whole, as one request, or refused whole, unsent and
/// unrecorded: when it is not valid, when a leg names an unknown instrument, or when an open's
/// client order id is tracked already, claimed by an earlier group in the call, or repeated in the
/// group. A sent group's opens are stamped, and every leg is recorded in flight.
#[test]
fn test_command_send_cancel_then_open_requests_sends_each_group_whole_or_not_at_all() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    send_spot_price(&mut engine, 1, dec!(45_000));
    // The fixture has three instruments (indices 0..=2), so index 3 is unknown.
    let (known, unknown) = (InstrumentIndex(1), InstrumentIndex(3));

    // The resting order the groups cancel, tracked by an earlier action.
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            known, "stop",
        )))),
    );
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Open(_))
    ));

    let group = |opens: &[(InstrumentIndex, &str)]| {
        CancelThenOpen::new(
            vec![cancel_request(known, "stop")],
            opens
                .iter()
                .map(|(instrument, cid)| open_request(*instrument, cid))
                .collect(),
        )
    };
    // Two opens on one instrument under different ids are not duplicates.
    let valid = group(&[(known, "exit"), (known, "exit-2")]);
    let no_cancels = CancelThenOpen::new(vec![], vec![open_request(known, "no-cancels")]);
    let untracked = group(&[(known, "sibling"), (unknown, "untracked")]);
    let tracked_id = group(&[(known, "stop")]);
    let claimed = group(&[(known, "exit")]);
    // Nor is an open under a fresh id on the instrument whose ids an earlier group claimed.
    let fresh = group(&[(known, "fresh")]);
    let repeated = group(&[(known, "twice"), (known, "twice")]);

    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendCancelThenOpenRequests(OneOrMany::Many(vec![
            valid.clone(),
            no_cancels.clone(),
            untracked.clone(),
            tracked_id.clone(),
            claimed.clone(),
            fresh.clone(),
            repeated.clone(),
        ]))),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    assert!(
        audit.errors.is_empty(),
        "a refused group must not stop the engine"
    );
    let NoneOneOrMany::One(EngineOutput::Commanded(ActionOutput::CancelThenOpens(output))) =
        audit.outputs
    else {
        panic!(
            "expected one CancelThenOpens output, got {:?}",
            audit.outputs
        );
    };

    let sent: Vec<_> = output.sent_iter().cloned().collect();
    assert_eq!(sent.len(), 2, "{sent:?}");
    for (sent, expected) in sent.iter().zip([&valid, &fresh]) {
        assert_eq!(sent.cancels, expected.cancels);
        let sent_keys: Vec<_> = sent.opens.iter().map(|open| &open.key).collect();
        assert_eq!(
            sent_keys,
            expected
                .opens
                .iter()
                .map(|open| &open.key)
                .collect::<Vec<_>>()
        );
        assert!(
            sent.opens.iter().all(|open| open.state.market.is_some()),
            "a sent open is stamped with the market"
        );
    }
    let errors: Vec<_> = output
        .errors
        .iter()
        .map(|error| (**error).clone())
        .collect();
    assert_eq!(
        errors,
        vec![
            (
                no_cancels,
                EngineError::Recoverable(RecoverableEngineError::InvalidCancelThenOpen(
                    CancelThenOpenError::NoCancels
                ))
            ),
            (untracked, unknown_instrument_error(unknown)),
            (tracked_id, duplicate_cid_error("stop")),
            (claimed, duplicate_cid_error("exit")),
            (repeated, duplicate_cid_error("twice")),
        ]
    );

    for sent in &sent {
        match execution_rx.rx.try_recv() {
            Ok(ExecutionRequest::CancelThenOpen(request)) => assert_eq!(&request, sent),
            other => panic!("expected each valid group to be sent as one request, got {other:?}"),
        }
    }
    assert!(
        execution_rx.rx.try_recv().is_err(),
        "no refused group may be sent"
    );

    let orders = &engine.state.instruments.instrument_index(&known).orders.0;
    assert!(matches!(
        orders[&ClientOrderId::new("stop")].order.state,
        ActiveOrderState::CancelInFlight(_)
    ));
    for open in ["exit", "fresh"] {
        assert!(matches!(
            orders[&ClientOrderId::new(open)].order.state,
            ActiveOrderState::OpenInFlight(_)
        ));
    }
    for refused in ["no-cancels", "sibling", "twice"] {
        assert!(
            !orders.contains_key(&ClientOrderId::new(refused)),
            "{refused} must not be recorded"
        );
    }
}

/// Emits one plain open, and two groups from the strategy's `CancelThenOpen` hook: one valid, one
/// reusing the plain open's client order id.
struct CancelThenOpenStrategy;

impl AlgoStrategy for CancelThenOpenStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn generate_algo_orders(
        &self,
        _: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (
            std::iter::empty(),
            [open_request(InstrumentIndex(1), "plain")],
        )
    }

    fn generate_cancel_then_opens(
        &self,
        _: &Self::State,
    ) -> impl IntoIterator<Item = CancelThenOpen<ExchangeIndex, InstrumentIndex>> {
        let known = InstrumentIndex(1);
        [
            CancelThenOpen::new(
                vec![cancel_request(known, "stop")],
                vec![open_request(known, "exit")],
            ),
            CancelThenOpen::new(
                vec![cancel_request(known, "stop")],
                vec![open_request(known, "plain")],
            ),
        ]
    }
}

/// A strategy's groups pass the risk manager and are sent after its plain requests, so a group
/// reusing a plain open's id is refused as a duplicate. They are reported in the algo output's
/// `cancel_then_opens`, which an output without a group leaves `None`.
#[test]
fn test_strategy_cancel_then_open_groups_are_sent_after_plain_requests() {
    use rustrade::engine::action::generate_algo_orders::GenerateAlgoOrders;

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine_with_strategy(
        TradingState::Enabled,
        execution_tx,
        OmsMode::Netting,
        CancelThenOpenStrategy,
    );

    let output = engine.generate_algo_orders();
    let groups = output
        .cancel_then_opens
        .as_deref()
        .expect("the strategy generated groups");
    assert!(
        groups.refused.is_none(),
        "the default risk manager approves"
    );
    let sent: Vec<_> = groups
        .sent
        .sent_iter()
        .map(|group| group.opens[0].key.cid.clone())
        .collect();
    assert_eq!(sent, [ClientOrderId::new("exit")]);
    let errors: Vec<_> = groups
        .sent
        .errors
        .iter()
        .map(|error| (error.0.opens[0].key.cid.clone(), error.1.clone()))
        .collect();
    assert_eq!(
        errors,
        [(ClientOrderId::new("plain"), duplicate_cid_error("plain"))]
    );

    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Open(open)) if open.key.cid == ClientOrderId::new("plain")
    ));
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::CancelThenOpen(group)) if group.opens[0].key.cid == ClientOrderId::new("exit")
    ));
    assert!(execution_rx.rx.try_recv().is_err());

    // A strategy without groups leaves the field `None`.
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine_with_strategy(
        TradingState::Enabled,
        execution_tx,
        OmsMode::Netting,
        FixedInstrumentStrategy {
            instrument: InstrumentIndex(1),
        },
    );
    assert!(engine.generate_algo_orders().cancel_then_opens.is_none());
}

/// Cancels its resting order "cancelled", and amends the price of it, of the resting order "rest"
/// and of an order it does not track.
struct AmendStrategy;

impl AlgoStrategy for AmendStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn generate_algo_orders(
        &self,
        _: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (
            [cancel_request(InstrumentIndex(1), "cancelled")],
            std::iter::empty(),
        )
    }

    fn generate_amends(
        &self,
        _: &Self::State,
    ) -> impl IntoIterator<Item = OrderAmend<ExchangeIndex, InstrumentIndex>> {
        ["rest", "cancelled", "nothing"].map(|cid| OrderAmend {
            key: cancel_request(InstrumentIndex(1), cid).key,
            state: AmendPatch::default().with_price(dec!(44_000)),
        })
    }
}

/// A strategy's amends are built from the orders the engine tracks, pass the risk manager, and are
/// sent after its cancels, each built again from its order as it then stands: an amend of an
/// order the strategy also cancels is refused unsent, as is one of an order the engine does not
/// track. They are reported in the algo output's `amends`, which an output without an amend leaves
/// `None`.
#[test]
fn test_strategy_amends_are_sent_after_cancels() {
    use rustrade::engine::action::generate_algo_orders::GenerateAlgoOrders;
    use rustrade::engine::state::order::in_flight_recorder::InFlightRequestRecorder;

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine_with_strategy(
        TradingState::Enabled,
        execution_tx,
        OmsMode::Netting,
        AmendStrategy,
    );
    let known = InstrumentIndex(1);

    // The two resting orders: opened, then acknowledged by the venue.
    for cid in ["rest", "cancelled"] {
        let open = open_request(known, cid);
        engine
            .state
            .record_in_flight_open(&open, STARTING_TIMESTAMP);
        engine.state.update_from_account(&AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                key: open.key.clone(),
                side: open.state.side,
                price: open.state.price,
                quantity: open.state.quantity,
                kind: open.state.kind,
                time_in_force: open.state.time_in_force,
                state: OrderState::active(Open {
                    id: VenueOrderId::Assigned(OrderId::new(format!("venue-{cid}"))),
                    time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
                    filled_quantity: dec!(0),
                }),
            }))),
        });
    }

    let output = engine.generate_algo_orders();
    let amends = output
        .amends
        .as_deref()
        .expect("the strategy generated amends");
    assert!(
        amends.refused.is_none(),
        "the default risk manager approves"
    );
    let sent: Vec<_> = amends
        .sent
        .sent_iter()
        .map(|amend| amend.key.cid.clone())
        .collect();
    assert_eq!(sent, [ClientOrderId::new("rest")]);
    let errors: Vec<_> = amends
        .sent
        .errors
        .iter()
        .map(|error| (error.0.key.cid.clone(), error.1.clone()))
        .collect();
    let refused = |refusal| EngineError::Recoverable(RecoverableEngineError::AmendRefused(refusal));
    assert_eq!(
        errors,
        [
            (
                ClientOrderId::new("nothing"),
                refused(AmendRefusal::Untracked)
            ),
            (
                ClientOrderId::new("cancelled"),
                refused(AmendRefusal::RequestInFlight)
            ),
        ]
    );

    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Cancel(cancel)) if cancel.key.cid == ClientOrderId::new("cancelled")
    ));
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Amend(amend))
            if amend.key.cid == ClientOrderId::new("rest") && amend.state.patch.price == Some(dec!(44_000))
    ));
    assert!(execution_rx.rx.try_recv().is_err());

    // A strategy without amends leaves the field `None`.
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine_with_strategy(
        TradingState::Enabled,
        execution_tx,
        OmsMode::Netting,
        FixedInstrumentStrategy {
            instrument: InstrumentIndex(1),
        },
    );
    assert!(engine.generate_algo_orders().amends.is_none());
}

/// Emits one cancel and one open for a fixed instrument, from both the algo and the
/// close-positions hooks, regardless of state — standing in for user strategy code that holds an
/// index the engine was not built with.
struct FixedInstrumentStrategy {
    instrument: InstrumentIndex,
}

impl AlgoStrategy for FixedInstrumentStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn generate_algo_orders(
        &self,
        _: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        (
            [cancel_request(self.instrument, "algo-cancel")],
            [open_request(self.instrument, "algo-open")],
        )
    }
}

impl ClosePositionsStrategy for FixedInstrumentStrategy {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;

    fn close_positions_requests<'a>(
        &'a self,
        _: &'a Self::State,
        _: &'a InstrumentFilter<ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        (
            [cancel_request(self.instrument, "close-cancel")],
            [open_request(self.instrument, "close-open")],
        )
    }
}

/// Strategy code is user code too: an algo or close-positions strategy that emits an unknown
/// instrument has its requests rejected unsent, exactly as a `Command` does.
#[test]
fn test_strategy_requests_unknown_instrument_rejected_before_send() {
    use rustrade::engine::action::{
        close_positions::ClosePositions, generate_algo_orders::GenerateAlgoOrders,
    };

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    // The fixture has three instruments (indices 0..=2), so index 3 is unknown.
    let unknown = InstrumentIndex(3);
    let mut engine = build_option_engine_with_strategy(
        TradingState::Enabled,
        execution_tx,
        OmsMode::Netting,
        FixedInstrumentStrategy {
            instrument: unknown,
        },
    );
    assert_eq!(engine.state.instruments.0.len(), 3);
    let pre_instruments = engine.state.instruments.clone();

    let output = engine.generate_algo_orders();
    let output = output.cancels_and_opens;
    assert_eq!(output.cancels.sent, NoneOneOrMany::None);
    assert_eq!(output.opens.sent, NoneOneOrMany::None);
    assert_eq!(
        output.cancels.errors,
        NoneOneOrMany::One(Box::new((
            cancel_request(unknown, "algo-cancel"),
            unknown_instrument_error(unknown)
        )))
    );
    assert_eq!(
        output.opens.errors,
        NoneOneOrMany::One(Box::new((
            open_request(unknown, "algo-open"),
            unknown_instrument_error(unknown)
        )))
    );
    assert!(output.unrecoverable_errors().is_none());

    let output = engine.close_positions(&InstrumentFilter::None);
    assert_eq!(output.cancels.sent, NoneOneOrMany::None);
    assert_eq!(output.opens.sent, NoneOneOrMany::None);
    assert_eq!(
        output.cancels.errors,
        NoneOneOrMany::One(Box::new((
            cancel_request(unknown, "close-cancel"),
            unknown_instrument_error(unknown)
        )))
    );
    assert_eq!(
        output.opens.errors,
        NoneOneOrMany::One(Box::new((
            open_request(unknown, "close-open"),
            unknown_instrument_error(unknown)
        )))
    );

    assert!(
        execution_rx.rx.try_recv().is_err(),
        "no request for an unknown instrument may be sent"
    );
    assert_eq!(engine.state.instruments, pre_instruments);
}

/// A future settles at its own last price, not at an option's intrinsic value, and — unlike an
/// option — needs no separate underlying instrument to do so.
#[test]
fn test_contract_expiry_future_settles_at_own_last_price() {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_single_kind_engine(
        InstrumentKind::Future(FutureContract {
            contract_size: dec!(1),
            settlement_asset: Asset::from("usd"),
            expiry,
        }),
        execution_tx,
    );

    open_option_position(&mut engine, dec!(2), dec!(1_000));
    send_spot_price(&mut engine, 0, dec!(1_100));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    // Long 2 at 1_000, settled at the future's own last price 1_100.
    assert_eq!(exited[0].pnl_realised, dec!(200));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

// ---------------------------------------------------------------------------
// CorporateAction (stock split) audit-replica parity tests
// ---------------------------------------------------------------------------

/// Open a position via a bare account `Trade` with an explicit `order_id`/`trade_id` tag.
///
/// `tag` populates **both** the `TradeId` and the `OrderId`. In `OmsMode::Hedging` the position
/// slot is keyed by `trade.order_id`, so distinct tags open distinct positions on the same
/// instrument (the routing "no order match" fallback). Fees are zero to keep `pnl_realised` clean
/// for the parity assertions.
fn open_position_via_trade(
    engine: &mut TestEngine,
    instrument: usize,
    time_plus: u64,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    tag: &str,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(tag),
            OrderId::new(tag),
            InstrumentIndex(instrument),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, time_plus),
            side,
            price,
            quantity,
            None,
            asset_fees(instrument, dec!(0)),
        )),
    }));
    engine.process(event);
}

/// Live engine vs audit-replica parity for a spot buy from flat whose base-asset fee takes all
/// it bought. It opens no position, and its fee is charged to the tear sheet's unattributed fees;
/// the replica, which replays the fill through the same state update, must agree.
#[test]
fn test_unattributed_fee_replica_parity() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let base = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .instrument
        .underlying
        .base;

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let fill = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new("all-fee"),
            OrderId::new("all-fee"),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            Side::Buy,
            dec!(100),
            dec!(0.5),
            None,
            AssetFees::new(base, dec!(0.5), Some(dec!(50))),
        )),
    }));
    let audit_tick = process_with_audit(&mut engine, fill.clone());
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(fill, &outputs);

    let live_instrument = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let replica_instrument = replica_manager
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));

    assert!(live_instrument.position.positions.is_empty());
    assert_eq!(
        live_instrument.tear_sheet.pnl_returns.fees_unattributed,
        dec!(50)
    );
    assert_eq!(replica_instrument, live_instrument);
}

/// The corporate action in `event` as a venue announces it on its account stream.
fn announced(event: EngineEvent<DataKind>) -> EngineEvent<DataKind> {
    let EngineEvent::CorporateAction {
        id,
        instrument,
        kind,
        policy,
        effective_time,
    } = event
    else {
        panic!("not a corporate action: {event:?}");
    };
    let action = VenueCorporateAction::new(id, instrument, kind, policy, effective_time);
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::CorporateAction(action),
    }))
}

/// A split asks the strategy for no orders, injected or announced by a venue, though this one would
/// open at the next event.
#[test]
fn a_corporate_action_generates_no_algo_orders() {
    for by_venue in [false, true] {
        let (execution_tx, _execution_rx) = mpsc_unbounded();
        let mut engine = build_engine(TradingState::Disabled, execution_tx);
        engine.process(market_event_trade(1, 0, dec!(100)));
        engine.state.trading = TradingState::Enabled;
        let split = EngineEvent::CorporateAction {
            id: "split".into(),
            instrument: InstrumentIndex(0),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(dec!(2)).unwrap(),
            },
            policy: SplitRoundingPolicy::Fractional,
            effective_time: time_plus_days(STARTING_TIMESTAMP, 2),
        };
        let split = if by_venue { announced(split) } else { split };

        engine.process(split);
        let processed = &engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .corporate_actions_processed;
        assert!(processed.contains("split"), "by the venue: {by_venue}");
        assert!(
            !engine.state.has_requests_in_flight(),
            "by the venue: {by_venue}"
        );

        engine.process(EngineEvent::TradingStateUpdate(TradingState::Enabled));
        assert!(
            engine.state.has_requests_in_flight(),
            "by the venue: {by_venue}"
        );
    }
}

/// Live engine vs audit-replica parity for a `CorporateAction` reverse split under `Floor`,
/// across multiple positions (Hedging) — one surviving, one floored to zero.
///
/// The replica arm event-replays `apply_split` from the payload (it does **not** mirror outputs),
/// so this test guards against the live handler (`process_corporate_action`) and the replica
/// (`StateReplicaManager::update_from_event`) drifting apart. The gold-standard assertion is full
/// `InstrumentState` equality, which also covers tear-sheet parity for the closed position.
#[test]
fn test_corporate_action_replica_parity_floor_split() {
    for announced in [false, true] {
        corporate_action_replica_parity_floor_split(announced);
    }
}

fn corporate_action_replica_parity_floor_split(by_venue: bool) {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);

    // Set a last price so apply_split eagerly recomputes pnl_unrealised (not the None⇒0 path).
    engine.process(market_event_trade(1, 0, dec!(100)));

    // Two long positions on the same Spot instrument (index 0). Under a 1:2 reverse split (Floor):
    //   - "survivor" 21 → floor(10.5) = 10 (survives, with a 0.5 fractional remainder)
    //   - "dust"      1 → floor(0.5)  = 0  (floored to zero ⇒ removed + PositionExit)
    open_position_via_trade(
        &mut engine,
        0,
        2,
        Side::Buy,
        dec!(100),
        dec!(21),
        "survivor",
    );
    open_position_via_trade(&mut engine, 0, 3, Side::Buy, dec!(100), dec!(1), "dust");

    // A resting order, half filled, which the split rescales in both.
    engine.process(account_event_order_response(0, 4, Side::Buy, 1.0, 0.5));

    // An unanswered order routed to each position. The route to the one floored to zero goes, and
    // the other stays.
    for leg in ["survivor", "dust"] {
        send_open_order_with_position_id(
            &mut engine,
            ClientOrderId::new(format!("to-{leg}")),
            PositionId::new(leg),
            Side::Buy,
            dec!(100),
            ReduceOnly::No,
        );
    }

    // Seed the replica from the exact pre-split state.
    let pre_split_state = engine.state.clone();

    // Process the split on the live engine.
    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-reverse-1-2".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let ca_event = if by_venue {
        announced(ca_event)
    } else {
        ca_event
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    // Seed the replica from the pre-split snapshot. The CorporateAction arm output-mirrors the
    // Floor-to-zero close (folding the live PositionExit), so it does not depend on the seed time.
    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    // Type annotation required for StateReplicaManager::new to infer the iterator element type.
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    // Drive the replica with the live outputs. The CorporateAction arm event-replays and ignores
    // them, but pass them through to exercise the real run() contract faithfully.
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &outputs);

    let live_instrument = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let replica_instrument = replica_manager
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));

    // Gold-standard: full InstrumentState parity (positions, tear sheet, processed-id set, …).
    assert_eq!(replica_instrument, live_instrument);

    // Explicit checks that the LIVE handler did what we expect — so the parity assert above is
    // not vacuously comparing two unchanged states.
    let survivor_id = PositionId::new("survivor");
    let dust_id = PositionId::new("dust");

    // "dust" floored to zero ⇒ slot removed in both.
    assert!(!live_instrument.position.positions.contains_key(&dust_id));
    assert!(!replica_instrument.position.positions.contains_key(&dust_id));

    // "survivor" persists, split-adjusted: qty floor(21*0.5)=10, avg 100/0.5=200, max 21*0.5=10.5
    // (unfloored). The last price 100 is from before the split, so it is restated to 200 and
    // pnl_unrealised is (200-200)*10 = 0, as it was before.
    let survivor = live_instrument
        .position
        .positions
        .get(&survivor_id)
        .expect("survivor position should persist");
    assert_eq!(survivor.quantity_abs, dec!(10));
    assert_eq!(survivor.price_entry_average, dec!(200));
    assert_eq!(survivor.quantity_abs_max, dec!(10.5));
    assert_eq!(survivor.pnl_unrealised, dec!(0));

    // The resting order rescaled: quantity 1 × 0.5, filled 0.5 × 0.5.
    let order = live_instrument
        .orders
        .get(&gen_cid(0))
        .expect("still tracked");
    assert_eq!(order.quantity, dec!(0.5));
    assert_eq!(
        order.state.open_meta().map(|open| open.filled_quantity),
        Some(dec!(0.25))
    );

    // The unanswered orders are rescaled at a split injected, and left as sent at one the venue
    // announced.
    let unanswered = live_instrument
        .orders
        .get(&ClientOrderId::new("to-survivor"))
        .expect("still tracked");
    let expected = if by_venue { dec!(1) } else { dec!(0.5) };
    assert_eq!(unanswered.quantity, expected);
    let routed = live_instrument.position_ids.values().collect::<Vec<_>>();
    assert_eq!(routed, [&survivor_id]);

    // Idempotency key recorded in both.
    assert!(
        live_instrument
            .corporate_actions_processed
            .contains("BTCUSDT-reverse-1-2")
    );
    assert!(
        replica_instrument
            .corporate_actions_processed
            .contains("BTCUSDT-reverse-1-2")
    );

    // Output ordering: within a single position's processing a `SplitRemainder` is pushed BEFORE its
    // paired `PositionExit`. "dust" (1 → floor(0.5) = 0) both disposes a 0.5 fractional sliver AND
    // floors to zero, so it emits BOTH observables — the cash-in-lieu record must precede the close
    // so a consumer can credit the CIL against a still-referenced position id before seeing it exit.
    let dust_remainder_idx = outputs
        .iter()
        .position(|o| {
            matches!(
                o,
                EngineOutput::SplitRemainder { position_id, .. } if *position_id == dust_id
            )
        })
        .expect("dust must emit a SplitRemainder (0.5 disposed)");
    let dust_exit_idx = outputs
        .iter()
        .position(|o| {
            matches!(
                o,
                EngineOutput::PositionExit(exit) if exit.position_id == dust_id
            )
        })
        .expect("dust floored to zero must emit a PositionExit");
    let dust_exit = outputs
        .iter()
        .find_map(|o| match o {
            EngineOutput::PositionExit(exit) if exit.position_id == dust_id => Some(exit),
            _ => None,
        })
        .expect("the PositionExit found above");
    assert_eq!(
        dust_exit.price_exit, None,
        "a position floored to zero closed with no trade, so it has no exit price"
    );
    assert!(
        dust_remainder_idx < dust_exit_idx,
        "SplitRemainder (idx {dust_remainder_idx}) must precede its paired PositionExit \
         (idx {dust_exit_idx}) for the same floored-to-zero position"
    );
}

/// End-to-end idempotency for `CorporateAction`: the identical event fired twice must apply the
/// split exactly **once**. The second call hits the per-instrument `corporate_actions_processed`
/// guard (`process_corporate_action` step 1) and must be a no-op — it re-emits no
/// `SplitRemainder`/`PositionExit` and leaves `quantity_abs`/`price_entry_average` unchanged (a
/// double-apply would re-scale the basis and re-dispose a remainder). Mirrors
/// `test_contract_expiry_idempotent` for the split path, exercising the guard end-to-end through
/// `process_with_audit`.
#[test]
fn test_corporate_action_idempotent() {
    use rustrade::engine::audit::EngineAudit;

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);

    // Last price so apply_split takes the eager pnl_unrealised recompute path (not None ⇒ 0).
    engine.process(market_event_trade(1, 0, dec!(100)));

    // One long position; a 1:2 reverse split under Floor leaves a fractional remainder
    // (21 → floor(10.5) = 10), so the FIRST application emits a SplitRemainder we can assert is
    // NOT re-emitted by the second (idempotent) call.
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(21), "pos");

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "AAPL-2026-split".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };

    // First application: split applied, id recorded, SplitRemainder emitted.
    let first = process_with_audit(&mut engine, ca_event.clone());
    let first_outputs = match &first.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    assert!(
        first_outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::SplitRemainder { .. })),
        "first application should emit a SplitRemainder (21 → floor(10.5) = 10, 0.5 disposed)"
    );

    // Snapshot the split-adjusted position after the first application.
    let pos_id = PositionId::new("pos");
    let after_first = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .position
        .positions
        .get(&pos_id)
        .expect("position should persist after the first split")
        .clone();
    assert_eq!(after_first.quantity_abs, dec!(10));
    assert_eq!(after_first.price_entry_average, dec!(200));

    // Second application of the IDENTICAL event: suppressed by the idempotency guard.
    let second = process_with_audit(&mut engine, ca_event.clone());
    let second_outputs = match &second.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    assert!(
        !second_outputs.iter().any(|o| matches!(
            o,
            EngineOutput::SplitRemainder { .. } | EngineOutput::PositionExit(_)
        )),
        "second (idempotent) application must re-emit no SplitRemainder/PositionExit"
    );

    // The idempotent skip IS surfaced on the output/audit stream as exactly one
    // CorporateActionAlreadyProcessed carrying the re-submitted event's instrument/kind/id — the
    // observable that lets a stream-only consumer distinguish a duplicate-id skip from a successful
    // split that had nothing to adjust.
    assert_eq!(
        second_outputs
            .iter()
            .filter(|o| matches!(o, EngineOutput::CorporateActionAlreadyProcessed { .. }))
            .count(),
        1,
        "second (idempotent) application must emit exactly one CorporateActionAlreadyProcessed"
    );
    assert!(
        second_outputs.iter().any(|o| matches!(
            o,
            EngineOutput::CorporateActionAlreadyProcessed { instrument, kind, id }
                if *instrument == InstrumentIndex(0)
                    && id.as_str() == "AAPL-2026-split"
                    && matches!(
                        kind,
                        CorporateActionKind::StockSplit { ratio }
                            if *ratio == SplitRatio::new(dec!(0.5)).unwrap()
                    )
        )),
        "CorporateActionAlreadyProcessed must carry the re-submitted event's instrument/kind/id"
    );

    // State unchanged by the second call (no double basis-adjust / re-dispose).
    let after_second = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .position
        .positions
        .get(&pos_id)
        .expect("position should still persist")
        .clone();
    assert_eq!(after_second, after_first);
}

/// Live engine vs audit-replica parity for a `CorporateAction` reverse split under `Floor` on
/// **short** positions (`Side::Sell`), across multiple positions (Hedging) — one surviving, one
/// floored to zero. `position.rs` unit tests cover shorts, but every other handler/replica parity
/// test opens `Side::Buy`; this exercises the opposite `pnl_unrealised` sign branch and the
/// floor-to-zero `PositionExit` for a short at the integration level.
#[test]
fn test_corporate_action_replica_parity_short_reverse_split() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);

    // Last price so apply_split eagerly recomputes pnl_unrealised (not the None ⇒ 0 path). Below
    // the entry of 100, so the shorts are in profit and the side's sign shows.
    engine.process(market_event_trade(1, 0, dec!(95)));

    // Two SHORT positions (Side::Sell) on the same Spot instrument (index 0). Under a 1:2 reverse
    // split (Floor):
    //   - "survivor" 21 → floor(10.5) = 10 (survives, with a 0.5 fractional remainder)
    //   - "dust"      1 → floor(0.5)  = 0  (floored to zero ⇒ removed + PositionExit)
    open_position_via_trade(
        &mut engine,
        0,
        2,
        Side::Sell,
        dec!(100),
        dec!(21),
        "survivor",
    );
    open_position_via_trade(&mut engine, 0, 3, Side::Sell, dec!(100), dec!(1), "dust");

    // Seed the replica from the exact pre-split state.
    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-reverse-1-2-short".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    // Type annotation required for StateReplicaManager::new to infer the iterator element type.
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &outputs);

    let live_instrument = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let replica_instrument = replica_manager
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));

    // Gold-standard: full InstrumentState parity (positions, tear sheet, processed-id set, …).
    assert_eq!(replica_instrument, live_instrument);

    let survivor_id = PositionId::new("survivor");
    let dust_id = PositionId::new("dust");

    // "dust" short floored to zero ⇒ slot removed in both.
    assert!(!live_instrument.position.positions.contains_key(&dust_id));
    assert!(!replica_instrument.position.positions.contains_key(&dust_id));

    // "survivor" short persists, split-adjusted: qty floor(21*0.5)=10, avg 100/0.5=200,
    // max 21*0.5=10.5 (unfloored). pnl_unrealised uses the SHORT branch, at the last price 95
    // restated to 190: (entry - price) * qty = (200 - 190) * 10 = +100.
    let survivor = live_instrument
        .position
        .positions
        .get(&survivor_id)
        .expect("survivor short position should persist");
    assert_eq!(survivor.side, Side::Sell);
    assert_eq!(survivor.quantity_abs, dec!(10));
    assert_eq!(survivor.price_entry_average, dec!(200));
    assert_eq!(survivor.quantity_abs_max, dec!(10.5));
    assert_eq!(survivor.pnl_unrealised, dec!(100));
}

/// Live vs replica parity for a `CorporateAction` targeting a non-`Spot` instrument: both reject
/// (no state change, `id` not recorded), so the replica's guards must stay symmetric with the
/// handler's. Validates the `InstrumentKindNotSupported` rejection path.
#[test]
fn test_corporate_action_replica_parity_unsupported_non_spot() {
    use rustrade::engine::{
        UnsupportedCorporateActionReason,
        audit::{
            AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
        },
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Option position at index 0 (non-Spot). Spot underlying is index 1.
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    let pre_state = engine.state.clone();

    // Target the OPTION (index 0) — unsupported (equity splits apply to Spot only).
    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "opt-split".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    // Live must emit the dedicated rejection output (and NOT record the id ⇒ retryable).
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::UnsupportedCorporateAction {
                reason: UnsupportedCorporateActionReason::InstrumentKindNotSupported,
                ..
            }
        )),
        "expected UnsupportedCorporateAction(InstrumentKindNotSupported)"
    );

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    // Type annotation required for StateReplicaManager::new to infer the iterator element type.
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);
    replica_manager.update_from_event(ca_event, &outputs);

    let live_instrument = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let replica_instrument = replica_manager
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));

    // Rejected ⇒ unchanged and symmetric: replica == live, position intact, id NOT recorded.
    assert_eq!(replica_instrument, live_instrument);
    assert_eq!(live_instrument.position.positions.len(), 1);
    assert!(live_instrument.corporate_actions_processed.is_empty());
    assert!(replica_instrument.corporate_actions_processed.is_empty());
}

/// End-to-end: a `CorporateAction` injected **mid-stream** through the audit path — the engine-level
/// behaviour of the backtest aux-injection seam, asserting what the `backtest()` smoke tests cannot.
///
/// `backtest()` hardcodes `AuditMode::Disabled`, so it produces no output/audit stream; the
/// post-split position, the `SplitRemainder` observable, and the **exact clock stamp** (Option A:
/// the `HistoricalClock` advances to `effective_time` on the event) are asserted here by driving a
/// pre-merged, time-ordered event sequence through `process_with_audit`. Ordering is exercised by a
/// market event *after* the split that must see the post-split position scale.
#[test]
fn test_corporate_action_injected_mid_stream_clock_and_outputs() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx); // Netting

    // Pre-split market context: a trade at t+1 sets the instrument's last (mark) price to 105 — the
    // source `commit_split` reads for the eager pnl_unrealised recompute, deliberately distinct from
    // the position's fill basis (100 below) so the pnl assertion pins the mark-price source (not the
    // entry price reused as the mark) — and advances the clock to t+1.
    engine.process(market_event_trade(1, 0, dec!(105)));

    // One long position of 101 @ 100 on Spot instrument 0.
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(101), "pos");

    // The split, time-ordered after the t+1 market event and before the t+11 one below — exactly
    // where the backtest seam's merge interleaves it. 1:2 reverse, Floor: floor(101*0.5)=50 survives
    // with a 0.5 fractional sliver disposed.
    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-reverse-1-2".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    // Clock stamp (Option A): the `HistoricalClock` advanced to effective_time on the split. Its
    // `time()` derives from `time_exchange_last + (now − last_event_live_time)`, so it reads
    // effective_time plus only the sub-second test-execution delta — proving the split advanced the
    // clock to its own instant (not the prior market event's t+1, and not beyond), the no-look-ahead
    // guarantee. An exact `==` is impossible by construction (the wall-clock term is nondeterministic,
    // the same drift the audit-replica parity tests output-mirror around); a tight bound is the
    // honest assertion. `context.time` is captured the same way during `audit()`.
    let drift = engine.time().duration_since(effective_time);
    assert!(
        drift >= SignedDuration::ZERO && drift < SignedDuration::from_secs(1),
        "clock advanced to ~effective_time (drift {drift})"
    );

    // The SplitRemainder observable is emitted with post-split-era fields (Convention A).
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };
    let remainder = outputs
        .iter()
        .find_map(|o| match o {
            EngineOutput::SplitRemainder {
                instrument,
                side,
                quantity_fractional_disposed,
                price_entry_average_post_split,
                ..
            } => Some((
                *instrument,
                *side,
                *quantity_fractional_disposed,
                *price_entry_average_post_split,
            )),
            _ => None,
        })
        .expect("a SplitRemainder output must be emitted for the floored fractional sliver");
    assert_eq!(remainder.0, InstrumentIndex(0));
    assert_eq!(remainder.1, Side::Buy);
    assert_eq!(remainder.2, dec!(0.5)); // floor(50.5) disposes 0.5 (post-split units)
    assert_eq!(remainder.3, dec!(200)); // post-split basis = old_avg / ratio = 100 / 0.5

    // Post-split position: qty floored to 50, avg 200, max 50.5 (unfloored even under Floor),
    // pnl_unrealised recomputed from the last (mark) price 105, restated to 105 / 0.5 = 210:
    // (210 - 200) * 50 = 500. It was 505 before the split; the disposed half share took the rest.
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instrument_state.position.positions.len(), 1);
    let position = instrument_state.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(50));
    assert_eq!(position.price_entry_average, dec!(200));
    assert_eq!(position.quantity_abs_max, dec!(50.5));
    assert_eq!(position.pnl_unrealised, dec!(500));
    assert!(
        instrument_state
            .corporate_actions_processed
            .contains("BTCUSDT-reverse-1-2")
    );

    // The split read the last price the t+1 market event set (105, restated to 210) for its eager
    // pnl recompute (500 above), proving that earlier market event was processed *before* the
    // split. A market event AFTER the split (t+11) is then processed in order and updates the
    // instrument's last price — confirming the split landed mid-stream, between the two.
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instrument_state.data.price(), Some(dec!(210)));
    engine.process(market_event_trade(11, 0, dec!(90)));
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instrument_state.data.price(), Some(dec!(90)));
}

// ---------------------------------------------------------------------------
// CorporateAction — option standard / non-standard split handling
// ---------------------------------------------------------------------------

/// Open a long option position (index 0) via a tagged account `Trade`, so that distinct `tag`s
/// create distinct Hedging slots (the slot is keyed by `order_id`). Mirrors
/// [`open_position_via_trade`] but uses the option engine's USD quote asset (`AssetIndex(1)`) for
/// fees — `asset_fees`/`quote_asset_index` map the *spot* engine's instruments only.
fn open_option_position_via_trade(
    engine: &mut TestEngine,
    time_plus: u64,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    tag: &str,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(tag),
            OrderId::new(tag),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, time_plus),
            side,
            price,
            quantity,
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }));
    engine.process(event);
}

/// Standard (whole-number forward) split on the underlying equity adjusts an option position on
/// that underlying **in place**: strike ÷ ratio, contracts × ratio, premium basis ÷ ratio, and
/// `pnl_unrealised` recomputed from the **option's own** mark — `contract_size` (the multiplier)
/// stays unchanged. One `OptionPositionAdjustedForSplit` per position, plus an `OpenOrdersAtSplit`
/// for the option's own resting orders; no `SplitRemainder` (integer ratio × integer contracts).
/// The equity `id` is recorded on the `Spot` target.
#[test]
fn test_corporate_action_option_standard_split_adjusts_in_place() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Distinct marks: the option (idx0) at 1200, the spot (idx1) at 60_000. The split must use the
    // OPTION's mark for the pnl recompute — distinct values pin that the option's price is read,
    // not the splitting equity's.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // Long call: 2 contracts @ premium 1000.
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    // A resting order on the OPTION (idx0) — must be surfaced via OpenOrdersAtSplit (Q1).
    let event = account_event_order_response(0, 1, Side::Buy, 1.0, 0.0);
    engine.process(event);

    // 2:1 standard forward split, targeting the Spot underlying (idx1).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    // Option (idx0) adjusted in place: strike halved, multiplier (contract_size) untouched.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    assert_eq!(contract.contract_size, dec!(1));

    // Position: contracts ×2 = 4, premium basis ÷2 = 500, pnl recomputed from the OPTION mark 1200,
    // restated to 600: 4 * (600 - 500) * contract_size(1) = 400, as before the split.
    assert_eq!(option_state.position.positions.len(), 1);
    let position = option_state.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(4));
    assert_eq!(position.price_entry_average, dec!(500));
    assert_eq!(position.pnl_unrealised, dec!(400));
    assert_eq!(option_state.data.price(), Some(dec!(600)));

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Exactly one OptionPositionAdjustedForSplit, carrying the expected per-position fields.
    let adjusted: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::OptionPositionAdjustedForSplit {
                option_instrument,
                ratio,
                strike_pre_split,
                strike_post_split,
                position_id,
            } => Some((
                *option_instrument,
                ratio.get(),
                *strike_pre_split,
                *strike_post_split,
                position_id.clone(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(adjusted.len(), 1);
    assert_eq!(adjusted[0].0, InstrumentIndex(0));
    assert_eq!(adjusted[0].1, dec!(2));
    assert_eq!(adjusted[0].2, dec!(50_000));
    assert_eq!(adjusted[0].3, dec!(25_000));
    assert_eq!(adjusted[0].4, PositionId::NETTING);

    // The option's resting order is surfaced (Q1) — OpenOrdersAtSplit for idx0.
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OpenOrdersAtSplit { instrument, .. } if *instrument == InstrumentIndex(0)
        )),
        "expected OpenOrdersAtSplit for the option's resting order"
    );

    // No CIL on a standard option adjustment (integer ratio × integer contracts).
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::SplitRemainder { .. })),
        "a standard option split must not produce a SplitRemainder"
    );

    // The equity split was applied + recorded on the Spot target (idx1).
    let spot_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(1));
    assert!(
        spot_state
            .corporate_actions_processed
            .contains("BTCUSD-2-1-split")
    );
}

/// Standard split on an option with **no resting orders**: the `if !option_orders.is_empty()`
/// suppression on the option path must withhold `OpenOrdersAtSplit` for that option, while the
/// in-place `OptionPositionAdjustedForSplit` is still emitted. Pins that the empty-orders guard
/// gates *only* the order observable, never the position adjustment — deleting the guard, or
/// letting it suppress the adjustment too, both fail here.
#[test]
fn test_corporate_action_option_standard_split_no_orders_suppresses_open_orders_at_split() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Marks for the option (idx0) and the splitting spot underlying (idx1).
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // Open a long option position but place NO resting order on it (the case the guard suppresses).
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    // 2:1 standard forward split on the Spot underlying (idx1).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // No resting orders ⇒ the suppression guard withholds OpenOrdersAtSplit for the option.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OpenOrdersAtSplit { instrument, .. } if *instrument == InstrumentIndex(0)
        )),
        "an option with no resting orders must not emit OpenOrdersAtSplit"
    );

    // Load-bearing: the guard gates ONLY the order observable — the in-place adjustment is still
    // emitted for the option position even when there are no resting orders.
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OptionPositionAdjustedForSplit { option_instrument, .. }
                if *option_instrument == InstrumentIndex(0)
        )),
        "the option position must still be adjusted in place even with no resting orders"
    );
}

/// Hedging: a standard split emits one `OptionPositionAdjustedForSplit` **per option position**
/// (per-`position_id` granularity, like `SplitRemainder`), each carrying the same instrument-level
/// strike change.
#[test]
fn test_corporate_action_option_standard_split_hedging_per_position() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine =
        build_option_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);

    engine.process(market_event_trade(1, 0, dec!(1200)));

    // Two independent option positions — distinct Hedging slots keyed by order_id/tag.
    open_option_position_via_trade(&mut engine, 1, Side::Buy, dec!(1_000), dec!(2), "opt-a");
    open_option_position_via_trade(&mut engine, 1, Side::Buy, dec!(1_000), dec!(3), "opt-b");

    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    let adjusted: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::OptionPositionAdjustedForSplit {
                option_instrument,
                strike_pre_split,
                strike_post_split,
                position_id,
                ..
            } => Some((
                *option_instrument,
                *strike_pre_split,
                *strike_post_split,
                position_id.clone(),
            )),
            _ => None,
        })
        .collect();

    // One record per position (two positions ⇒ two records), each with the same strike change.
    assert_eq!(adjusted.len(), 2);
    for (instrument, strike_pre, strike_post, _pos_id) in &adjusted {
        assert_eq!(*instrument, InstrumentIndex(0));
        assert_eq!(*strike_pre, dec!(50_000));
        assert_eq!(*strike_post, dec!(25_000));
    }
    // Distinct per-position attribution (Hedging slot id == the order/trade tag).
    let ids: Vec<_> = adjusted.iter().map(|a| a.3.clone()).collect();
    assert!(ids.contains(&PositionId::new("opt-a")));
    assert!(ids.contains(&PositionId::new("opt-b")));
}

/// Non-standard splits — every fractional forward (3:2) and every reverse split (1:2) — cannot
/// adjust an option in place (the OCC assigns a new contract identity). The option is left
/// **unchanged** and a single `OptionPositionsRequireIdentityChange` is emitted; the equity split
/// is still applied and its `id` recorded.
#[test]
fn test_corporate_action_option_non_standard_requires_identity_change() {
    for (ratio, id) in [
        (dec!(1.5), "BTCUSD-3-2-split"),   // fractional forward (3:2)
        (dec!(0.5), "BTCUSD-1-2-reverse"), // reverse (1:2)
    ] {
        let (execution_tx, _execution_rx) = mpsc_unbounded();
        let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

        engine.process(market_event_trade(1, 0, dec!(1200)));
        open_option_position(&mut engine, dec!(2), dec!(1_000));

        let ca_event = EngineEvent::CorporateAction {
            id: id.into(),
            instrument: InstrumentIndex(1),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(ratio).unwrap(),
            },
            policy: SplitRoundingPolicy::Floor,
            effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
        };
        let audit_tick = process_with_audit(&mut engine, ca_event);

        // Option (idx0) UNCHANGED: strike, qty, and basis all at pre-split terms.
        let option_state = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0));
        let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
            panic!("instrument 0 must be an option");
        };
        assert_eq!(
            contract.strike,
            dec!(50_000),
            "ratio {ratio}: option strike must be untouched"
        );
        let position = option_state.position.positions.values().next().unwrap();
        assert_eq!(position.quantity_abs, dec!(2), "ratio {ratio}");
        assert_eq!(position.price_entry_average, dec!(1_000), "ratio {ratio}");

        let outputs = match &audit_tick.event {
            EngineAudit::Process(audit) => &audit.outputs,
            _ => panic!("expected EngineAudit::Process"),
        };

        // Exactly one identity-change signal listing the option.
        let signals: Vec<_> = outputs
            .iter()
            .filter_map(|o| match o {
                EngineOutput::OptionPositionsRequireIdentityChange {
                    split_instrument,
                    ratio: r,
                    affected_options,
                } => Some((*split_instrument, r.get(), affected_options.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(signals.len(), 1, "ratio {ratio}");
        assert_eq!(signals[0].0, InstrumentIndex(1));
        assert_eq!(signals[0].1, ratio);
        assert!(
            signals[0].2.contains(&InstrumentIndex(0)),
            "ratio {ratio}: affected_options must list the option"
        );

        // No in-place option adjustment occurred.
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, EngineOutput::OptionPositionAdjustedForSplit { .. })),
            "ratio {ratio}: must not adjust the option in place"
        );

        // The equity split is still applied + recorded (the Spot target always splits).
        let spot_state = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1));
        assert!(
            spot_state.corporate_actions_processed.contains(id),
            "ratio {ratio}: equity id must be recorded"
        );
    }
}

/// A **non-standard** split where the affected option holds a **resting order** must NOT emit an
/// `OpenOrdersAtSplit` for that option. The non-standard path signals a wrapper-side identity change
/// and touches no option state — it never snapshots the option's resting orders (unlike the standard
/// path, which price-adjusts them and reports them). Pins that the order snapshot is exclusive to the
/// in-place-adjustment branch: a resting order on an option facing a reverse/fractional split is
/// surfaced only via the identity-change signal, never as a now-meaningless `OpenOrdersAtSplit`.
#[test]
fn test_corporate_action_option_non_standard_no_open_orders_at_split() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // Long option position AND a resting order on the OPTION (idx0). The standard path WOULD surface
    // this order via OpenOrdersAtSplit (see the adjusts-in-place test); the non-standard path must not.
    open_option_position(&mut engine, dec!(2), dec!(1_000));
    let order_event = account_event_order_response(0, 1, Side::Buy, 1.0, 0.0);
    engine.process(order_event);

    // 1:2 reverse split on the Spot underlying (idx1) — non-standard (OCC assigns a new identity).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-1-2-reverse".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // No OpenOrdersAtSplit for the option (idx0): the non-standard path snapshots no option orders.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OpenOrdersAtSplit { instrument, .. } if *instrument == InstrumentIndex(0)
        )),
        "a non-standard split must not emit OpenOrdersAtSplit for an option holding a resting order"
    );

    // Sanity: the identity-change signal IS emitted for the option, and no in-place adjustment.
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OptionPositionsRequireIdentityChange { affected_options, .. }
                if affected_options.contains(&InstrumentIndex(0))
        )),
        "the option must be listed for a wrapper-side identity change"
    );
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::OptionPositionAdjustedForSplit { .. })),
        "a non-standard split must not adjust the option in place"
    );
}

/// Pre-validation rejects a standard split **atomically** when a held option position carries a
/// non-integer contract count (state corruption): the engine emits
/// `UnsupportedCorporateAction { reason: PositionStateInvalid }`, mutates **nothing** (option strike
/// and the corrupt quantity are left as-is), and does **not** record the `id` — so the action stays
/// retryable once the position is reconciled. Directly exercises the read-only pre-computation pass
/// (`prepare_corporate_action_split`) and the new rejection reason.
#[test]
fn test_corporate_action_pre_validation_rejects_non_integer_option_contracts() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // Open a normal (integer) option position, then PLANT corruption: force a fractional contract
    // count directly on the position slot (a valid feed can never produce this).
    open_option_position(&mut engine, dec!(2), dec!(1_000));
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .position
        .positions
        .get_mut(&PositionId::NETTING)
        .expect("option position should exist")
        .quantity_abs = dec!(2.5);

    // 2:1 STANDARD forward split on the Spot underlying (idx1) — would adjust the option in place,
    // but pre-validation must reject it because idx0 holds 2.5 contracts.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Exactly the rejection observable, attributed to the splitting equity with the corruption reason.
    let rejections: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::UnsupportedCorporateAction {
                instrument, reason, ..
            } => Some((*instrument, *reason)),
            _ => None,
        })
        .collect();
    assert_eq!(rejections.len(), 1, "expected exactly one rejection");
    assert_eq!(rejections[0].0, InstrumentIndex(1));
    assert_eq!(
        rejections[0].1,
        UnsupportedCorporateActionReason::PositionStateInvalid
    );

    // Atomic: nothing was mutated. Option strike still pre-split, corrupt quantity untouched.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(
        contract.strike,
        dec!(50_000),
        "option strike must be untouched"
    );
    assert_eq!(
        option_state
            .position
            .positions
            .get(&PositionId::NETTING)
            .expect("option position should persist")
            .quantity_abs,
        dec!(2.5),
        "the corrupt contract count must be left as-is (no partial rescale)"
    );

    // The `id` was NOT recorded ⇒ retryable once the position is reconciled.
    let spot_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(1));
    assert!(
        !spot_state
            .corporate_actions_processed
            .contains("BTCUSD-2-1-split"),
        "a rejected action must not record its id"
    );

    // No adjustment or CIL leaked through.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OptionPositionAdjustedForSplit { .. }
                | EngineOutput::SplitRemainder { .. }
        )),
        "a rejected split must emit no adjustment or remainder"
    );
}

/// Pre-validation rejects a stock split **atomically** when rescaling an affected position would
/// overflow `Decimal` (an extreme/adversarial quantity, not a transient condition): the engine
/// emits `UnsupportedCorporateAction { reason: ArithmeticOverflow }`, mutates **nothing**, and does
/// **not** record the `id`. The end-to-end handler counterpart to the unit-level
/// `position::tests::test_apply_split_ratio_overflow_is_err_and_leaves_position_unmutated` —
/// exercising the overflow branch of the read-only pre-computation pass
/// (`prepare_corporate_action_split`) through the full `process_corporate_action` path.
#[test]
fn test_corporate_action_pre_validation_rejects_arithmetic_overflow() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx); // Netting spot

    // Mark 100, long 10 @ 100 on Spot instrument 0.
    engine.process(market_event_trade(1, 0, dec!(100)));
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(10), "pos");

    // PLANT an adversarial quantity a forward split cannot rescale without overflowing `Decimal`
    // (`Decimal::MAX * 2` has no representation). A valid feed can never produce this.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .position
        .positions
        .values_mut()
        .next()
        .expect("spot position should exist")
        .quantity_abs = Decimal::MAX;

    // 2:1 STANDARD forward split on the same Spot instrument — pre-validation must reject it because
    // rescaling the planted quantity overflows before any mutation.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-overflow-2-1".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Exactly the rejection observable, attributed to the splitting equity with the overflow reason.
    let rejections: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::UnsupportedCorporateAction {
                instrument, reason, ..
            } => Some((*instrument, *reason)),
            _ => None,
        })
        .collect();
    assert_eq!(rejections.len(), 1, "expected exactly one rejection");
    assert_eq!(rejections[0].0, InstrumentIndex(0));
    assert_eq!(
        rejections[0].1,
        UnsupportedCorporateActionReason::ArithmeticOverflow
    );

    // Atomic: nothing was mutated. The planted quantity and its untouched basis / high-water mark
    // are all left exactly as they were (no partial rescale).
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let position = instrument_state
        .position
        .positions
        .values()
        .next()
        .expect("spot position should persist");
    assert_eq!(
        position.quantity_abs,
        Decimal::MAX,
        "the planted quantity must be left as-is (no partial rescale)"
    );
    assert_eq!(
        position.price_entry_average,
        dec!(100),
        "basis must be untouched"
    );
    assert_eq!(
        position.quantity_abs_max,
        dec!(10),
        "high-water mark must be untouched"
    );

    // The `id` was NOT recorded ⇒ retryable once the feed is corrected.
    assert!(
        !instrument_state
            .corporate_actions_processed
            .contains("BTCUSDT-overflow-2-1"),
        "a rejected action must not record its id"
    );

    // No rescale, remainder, or open-orders snapshot leaked through the rejection.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::SplitRemainder { .. } | EngineOutput::OpenOrdersAtSplit { .. }
        )),
        "a rejected split must emit no remainder or open-orders snapshot"
    );
}

/// A **standard** split on an underlying whose option leg would overflow `Decimal` on rescale is
/// rejected **atomically** — the option's strike is left at its pre-split value rather than being
/// divided in place before the overflow. This is the option-path analog of
/// `test_corporate_action_pre_validation_rejects_arithmetic_overflow` (which plants the overflow on
/// the equity leg), and it exercises the fix that extended the read-only pre-computation pass
/// (`prepare_corporate_action_split`) to cover **every option on the underlying** before any
/// mutation: the handler used to divide `contract.strike` in place first, then panic when a held
/// option position could not be rescaled, leaving a half-adjusted strike behind.
///
/// Note on the strike arithmetic itself: a standard split's `ratio` is always a whole number ≥ 2
/// (OCC classification, `SplitAdjustmentKind::Standard`), so `strike ÷ ratio` only ever *shrinks*
/// the strike and cannot itself overflow — its `checked_div` is defence-in-depth. The reachable
/// option-leg overflow is the position's `quantity_abs × ratio`, planted here on a held option; the
/// pre-computation still rejects the whole action before the strike (or anything else) is touched.
#[test]
fn test_corporate_action_pre_validation_rejects_option_leg_overflow() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Marks for the option (idx0) and the spot underlying (idx1); open a small long call on the
    // option so it is HELD (an unheld option's only split arithmetic is the strike division, which
    // cannot overflow — see the doc comment).
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    // PLANT an adversarial contract count a forward split cannot rescale without overflowing
    // `Decimal` (`Decimal::MAX × 2` has no representation). It is still a whole number, so it passes
    // the integer-contract invariant and is rejected on the overflow branch, not `PositionStateInvalid`.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .position
        .positions
        .values_mut()
        .next()
        .expect("option position should exist")
        .quantity_abs = Decimal::MAX;

    // 2:1 STANDARD forward split on the Spot underlying (idx1). Pre-computation reaches the option
    // scan (standard classification), pre-checks the strike (fine), then overflows on the option
    // position rescale — rejecting the whole action.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-option-overflow-2-1".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Exactly the rejection observable, attributed to the splitting equity with the overflow reason.
    let rejections: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::UnsupportedCorporateAction {
                instrument, reason, ..
            } => Some((*instrument, *reason)),
            _ => None,
        })
        .collect();
    assert_eq!(rejections.len(), 1, "expected exactly one rejection");
    assert_eq!(rejections[0].0, InstrumentIndex(1));
    assert_eq!(
        rejections[0].1,
        UnsupportedCorporateActionReason::ArithmeticOverflow
    );

    // Atomic — the key #181 assertion: the option's STRIKE was NOT divided in place. Before the fix
    // the handler halved it (50_000 → 25_000) before hitting the un-rescalable position; now the
    // whole action is rejected before any strike or position is touched.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(
        contract.strike,
        dec!(50_000),
        "the option strike must be left at its pre-split value (no partial in-place division)"
    );
    let position = option_state
        .position
        .positions
        .values()
        .next()
        .expect("option position should persist");
    assert_eq!(
        position.quantity_abs,
        Decimal::MAX,
        "the planted contract count must be left as-is (no partial rescale)"
    );

    // The `id` was NOT recorded on the Spot target ⇒ retryable once the feed is corrected.
    assert!(
        !engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .corporate_actions_processed
            .contains("BTCUSD-option-overflow-2-1"),
        "a rejected action must not record its id"
    );

    // No option adjustment, remainder, or open-orders snapshot leaked through the rejection.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OptionPositionAdjustedForSplit { .. }
                | EngineOutput::SplitRemainder { .. }
                | EngineOutput::OpenOrdersAtSplit { .. }
        )),
        "a rejected split must emit no option adjustment, remainder, or open-orders snapshot"
    );
}

/// Live engine vs audit-replica parity for a **standard** option adjustment: the replica
/// commits the pre-computed `SplitPlan` (post-split strike + per-position rescale) deterministically
/// (no output-mirror). Full `InstrumentState` equality for BOTH the option (idx0) and the spot (idx1)
/// guards against the handler and the replica drifting apart on the option path.
#[test]
fn test_corporate_action_option_replica_parity_standard_split() {
    for announced in [false, true] {
        corporate_action_option_replica_parity_standard_split(announced);
    }
}

fn corporate_action_option_replica_parity_standard_split(by_venue: bool) {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Option mark (idx0) for the eager pnl recompute; spot mark (idx1) deliberately different.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));
    // A resting order on the option, half filled, which the split rescales in both.
    engine.process(account_event_order_response(0, 2, Side::Buy, 1.0, 0.5));

    // Seed the replica from the exact pre-split state.
    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let ca_event = if by_venue {
        announced(ca_event)
    } else {
        ca_event
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    // Type annotation required for StateReplicaManager::new to infer the iterator element type.
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    // Drive the replica with the live outputs. The standard option adjustment is pure event-replay
    // (it ignores the outputs), but pass them through to exercise the real run() contract faithfully.
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &outputs);

    // Gold-standard: full InstrumentState parity for BOTH the adjusted option (idx0) and the split
    // equity (idx1) — positions, instrument kind (strike), tear sheet, processed-id set, …
    for idx in [InstrumentIndex(0), InstrumentIndex(1)] {
        let live = engine.state.instruments.instrument_index(&idx);
        let replica = replica_manager
            .replica_engine_state()
            .instruments
            .instrument_index(&idx);
        assert_eq!(replica, live, "replica/live divergence at {idx:?}");
    }

    // Explicit checks that the LIVE handler actually adjusted the option — so the parity assert
    // above is not vacuously comparing two unchanged states.
    let option_live = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_live.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    let position = option_live.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(4));
    assert_eq!(position.price_entry_average, dec!(500));

    // The option's resting order rescaled: contracts 1 × 2, filled 0.5 × 2.
    let order = option_live.orders.get(&gen_cid(0)).expect("still tracked");
    assert_eq!(order.quantity, dec!(2));
    assert_eq!(
        order.state.open_meta().map(|open| open.filled_quantity),
        Some(dec!(1))
    );
}

/// Replica-parity for the **non-standard** option-split branch: a reverse (or fractional-forward)
/// split leaves held options UNTOUCHED (the OCC assigns a new contract identity the engine cannot
/// apply in place), so the replica's `adjust_options_in_place == false` skip branch must match the
/// live handler byte-for-byte. Complements `test_corporate_action_option_replica_parity_standard_split`,
/// which only exercises the Standard (mutating) branch — this covers the "skip" branch the author's
/// comments worry could silently drift.
#[test]
fn test_corporate_action_option_replica_parity_non_standard_split() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    // Seed the replica from the exact pre-split state.
    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    // 1:2 reverse split (non-standard) on the Spot underlying (idx1).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-1-2-reverse".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &outputs);

    // Gold-standard: full InstrumentState parity for BOTH the untouched option (idx0) and the split
    // equity (idx1) — the replica's "skip" branch must reproduce live byte-for-byte.
    for idx in [InstrumentIndex(0), InstrumentIndex(1)] {
        let live = engine.state.instruments.instrument_index(&idx);
        let replica = replica_manager
            .replica_engine_state()
            .instruments
            .instrument_index(&idx);
        assert_eq!(replica, live, "replica/live divergence at {idx:?}");
    }

    // Non-vacuous: the LIVE handler actually took the non-standard branch — the held option was left
    // UNTOUCHED (strike + position identical to pre-split) and an identity-change signal was emitted.
    let option_live = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_live.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(
        contract.strike,
        dec!(50_000),
        "a non-standard split must NOT touch the option strike"
    );
    let position = option_live.position.positions.values().next().unwrap();
    assert_eq!(
        position.quantity_abs,
        dec!(2),
        "held option position must be untouched"
    );
    assert_eq!(position.price_entry_average, dec!(1_000));
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::OptionPositionsRequireIdentityChange { .. })),
        "a non-standard split with a held option must emit OptionPositionsRequireIdentityChange"
    );
    // The equity split itself WAS applied and its id recorded on the Spot target (idx1).
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .corporate_actions_processed
            .contains("BTCUSD-1-2-reverse")
    );
}

/// Build an engine with TWO BTC/USD call options on the same underlying plus the BTC/USD spot, for
/// the non-standard-split wrapper-handling flow. The "old" option is the one held at split time; the
/// "new" identity is **pre-declared at construction** (never runtime-registered) and only trades
/// after the wrapper migrates exposure to it.
///
/// Indices after the alphabetical `name_internal` sort:
///   InstrumentIndex(0) = old option   ("binance_btc_call_50k")
///   InstrumentIndex(1) = new identity  ("binance_btc_call_50k_new")
///   InstrumentIndex(2) = spot          ("binance_spot_btc_usd")
fn build_two_option_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    let instruments = IndexedInstruments::builder()
        // index 0: old option — the identity held across the split.
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_call_50k",
            "BTC-50000-C",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(50_000),
            }),
            None,
        ))
        // index 1: pre-declared new identity (distinct OCC contract after a non-standard split).
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_call_50k_new",
            "BTC1-33333-C",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(33_333),
            }),
            None,
        ))
        // index 2: spot underlying — the CorporateAction target.
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            None,
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);
    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .balances([
        (ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT),
        (ExchangeId::BinanceSpot, "btc", STARTING_BALANCE_BTC),
    ])
    .build();

    Engine::new(
        clock,
        state,
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default(),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

/// Build an option-engine Account `Trade` for an arbitrary instrument index, with USD-quote
/// (`AssetIndex(1)`) zero fees. Returned (not processed) so the caller can `engine.process` an open
/// or route a close fill through `process_with_audit` when the resulting `PositionExit` matters.
fn option_trade_event(
    instrument: usize,
    time_plus: u64,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    tag: &str,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(tag),
            OrderId::new(tag),
            InstrumentIndex(instrument),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, time_plus),
            side,
            price,
            quantity,
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }))
}

/// End-to-end proof that a downstream wrapper can handle a **non-standard** split's option-identity
/// change with existing primitives only — no runtime instrument re-registration. Both the old option
/// and the new identity are pre-declared at construction; the engine emits the signal, the wrapper
/// closes the old option via the normal `Command` path, and trades the pre-declared new identity on
/// its post-split data.
///
/// NOTE: the close trigger here is *pre-planned* (the test injects the `Command` directly), not
/// *reactive-from-output* — the reactive decision logic lives in the wrapper and is unit-tested
/// there. This direct `process_with_audit` path is the only one where the observable is visible
/// (`backtest()` hardcodes `AuditMode::Disabled`); the backtest counterpart asserts plumbing only.
#[test]
fn test_corporate_action_option_non_standard_wrapper_close_and_new_identity() {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_two_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Hold the OLD option (idx0): long 2 contracts @ premium 1000. The NEW identity (idx1) holds
    // nothing at split time.
    engine.process(option_trade_event(
        0,
        1,
        Side::Buy,
        dec!(1_000),
        dec!(2),
        "old-open",
    ));
    // A live mark on the old option — `close_open_positions_with_market_orders` only flattens
    // instruments with a current price feed (it skips stale/price-less instruments).
    engine.process(market_event_trade(2, 0, dec!(1_200)));

    // --- Step 1: a NON-STANDARD split on the spot underlying (idx2) signals an identity change. ---
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-3-2-split".into(),
        instrument: InstrumentIndex(2),
        // 3:2 fractional forward ⇒ non-standard (the OCC assigns a new contract identity).
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(1.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Exactly one identity-change signal, naming the OLD option and NOT the position-less new identity.
    let signals: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::OptionPositionsRequireIdentityChange {
                split_instrument,
                ratio,
                affected_options,
            } => Some((*split_instrument, ratio.get(), affected_options.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(signals.len(), 1);
    assert_eq!(signals[0].0, InstrumentIndex(2));
    assert_eq!(signals[0].1, dec!(1.5));
    assert!(
        signals[0].2.contains(&InstrumentIndex(0)),
        "the held old option must be flagged"
    );
    assert!(
        !signals[0].2.contains(&InstrumentIndex(1)),
        "the position-less pre-declared new identity must NOT be flagged"
    );

    // The old option is untouched (the engine cannot mechanically adjust a non-standard split).
    let old_option = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &old_option.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(50_000));
    assert_eq!(
        old_option
            .position
            .positions
            .values()
            .next()
            .unwrap()
            .quantity_abs,
        dec!(2)
    );

    // The equity split is applied + id recorded on the Spot target (idx2) regardless.
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(2))
            .corporate_actions_processed
            .contains("BTCUSD-3-2-split")
    );

    // --- Step 2: the wrapper closes the OLD option via the normal Command path. ---
    let audit_tick = process_with_audit(&mut engine, command_close_position(0));
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };
    // A Commanded(ClosePositions) output fires, carrying a reduce-only Sell order for the old option.
    let commanded_sell = outputs.iter().any(|o| match o {
        // `Commanded` now carries `ActionOutput` inline, so the nested variant is matched directly
        // (no `Box` deref / unstable box pattern needed).
        EngineOutput::Commanded(ActionOutput::ClosePositions(out)) => {
            out.opens.sent_iter().any(|order| {
                order.key.instrument == InstrumentIndex(0) && order.state.side == Side::Sell
            })
        }
        _ => false,
    });
    assert!(
        commanded_sell,
        "expected a Commanded ClosePositions Sell for the old option"
    );
    // The close order is actually dispatched to the execution manager.
    assert!(matches!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Open(order)
            if order.key.instrument == InstrumentIndex(0) && order.state.side == Side::Sell
    ));

    // Simulate the close fill: a Sell trade of the full quantity nets the old position to zero.
    let audit_tick = process_with_audit(
        &mut engine,
        option_trade_event(0, 11, Side::Sell, dec!(1_500), dec!(2), "old-close"),
    );
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::PositionExit(p) if p.instrument == InstrumentIndex(0)
        )),
        "closing the old option must emit a PositionExit"
    );
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty(),
        "the old option slot must be empty after the close fill"
    );

    // --- Step 3: the pre-declared new identity trades on its post-split data. ---
    // The new identity prints only after the split (natural — it did not exist before).
    engine.process(market_event_trade(12, 1, dec!(900)));
    engine.process(option_trade_event(
        1,
        13,
        Side::Buy,
        dec!(800),
        dec!(3),
        "new-open",
    ));

    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .position
            .positions
            .len(),
        1,
        "the pre-declared new identity must trade once exposure migrates to it"
    );
    // Exposure migrated entirely from the old identity to the new one — no runtime re-registration.
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// T1: ITM Put option expiry
// ---------------------------------------------------------------------------

/// Build an engine with one BTC/USD put option (strike 50_000) and one BTC/USD spot.
/// Index assignment after alphabetical sort:
///   InstrumentIndex(0) = Option  ("binance_btc_put_50k" < "binance_spot_btc_usd")
///   InstrumentIndex(1) = Spot
fn build_put_option_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    let instruments = IndexedInstruments::builder()
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_put_50k",
            "BTC-50000-P",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Put,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(50_000),
            }),
            None,
        ))
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            None,
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);
    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .balances([(ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT)])
    .build();

    Engine::new(
        clock,
        state,
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default(),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

/// Open a long or short option position at instrument index 0.
fn open_option_position_side(
    engine: &mut TestEngine,
    side: Side,
    quantity: Decimal,
    price: Decimal,
) {
    let trade_id = match side {
        Side::Buy => TradeId::new("opt-trade-open-buy"),
        Side::Sell => TradeId::new("opt-trade-open-sell"),
    };
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            trade_id,
            gen_order_id(0),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            side,
            price,
            quantity,
            // Put option instrument quote is USD = AssetIndex(1)
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }));
    engine.process(event);
}

#[test]
fn test_contract_expiry_itm_put() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_put_option_engine(TradingState::Disabled, execution_tx);

    // Spot BELOW strike (50_000) → ITM for put.
    // Intrinsic value = strike - spot = 50_000 - 45_000 = 5_000
    send_spot_price(&mut engine, 1, dec!(45_000));
    open_option_position(&mut engine, dec!(1), dec!(2_000)); // bought at 2_000 premium

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    // Entry: 1 * 2_000, Exit: 1 * 5_000 → pnl = 3_000
    assert_eq!(exited[0].pnl_realised, dec!(3_000));
    assert_eq!(exited[0].side, Side::Buy);
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .is_empty()
    );
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

#[test]
fn test_contract_expiry_otm_put() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_put_option_engine(TradingState::Disabled, execution_tx);

    // Spot ABOVE strike → OTM for put → settlement = 0
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_option_position(&mut engine, dec!(1), dec!(2_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    // Bought at 2_000, settled at 0 → loss of 2_000
    assert_eq!(exited[0].pnl_realised, dec!(-2_000));
}

// ---------------------------------------------------------------------------
// T2: Short position expiry
// ---------------------------------------------------------------------------

#[test]
fn test_contract_expiry_short_call_itm() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Spot ABOVE strike (50_000) → ITM for call.
    // Intrinsic = 55_000 - 50_000 = 5_000
    // Short writer must "pay" intrinsic at settlement: pnl = premium_received - intrinsic
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_option_position_side(&mut engine, Side::Sell, dec!(1), dec!(2_000)); // sold at 2_000 premium

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].side, Side::Sell);
    // Entry (sell): +2_000 premium. Closing buy at 5_000 intrinsic → loss of 3_000.
    // pnl = 2_000 - 5_000 = -3_000
    assert_eq!(exited[0].pnl_realised, dec!(-3_000));
}

#[test]
fn test_contract_expiry_short_call_otm() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Spot BELOW strike → OTM → settlement = 0 → short writer keeps full premium
    send_spot_price(&mut engine, 1, dec!(45_000));
    open_option_position_side(&mut engine, Side::Sell, dec!(1), dec!(2_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].side, Side::Sell);
    // Sold at 2_000, closed at 0 → profit of 2_000
    assert_eq!(exited[0].pnl_realised, dec!(2_000));
}

// ---------------------------------------------------------------------------
// T3: Hedging mode fill routing
// ---------------------------------------------------------------------------

fn build_hedging_option_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    build_option_spot_engine_with_oms(trading_state, execution_tx, OmsMode::Hedging)
}

/// Sibling of [`build_hedging_option_engine`] that leaves the `OmsMode` to the caller, so a
/// behaviour pinned in `Hedging` can be contrasted against `Netting` on an otherwise identical
/// engine. Named for its instrument set — one option at index 0, one spot at index 1 — since
/// [`build_option_engine_with_oms`] already belongs to the three-instrument fixture above.
fn build_option_spot_engine_with_oms(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
    oms_mode: OmsMode,
) -> TestEngine {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    let instruments = IndexedInstruments::builder()
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_call_50k",
            "BTC-50000-C",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(50_000),
            }),
            None,
        ))
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            None,
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);
    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .oms_mode(oms_mode)
    .balances([(ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT)])
    .build();

    Engine::new(
        clock,
        state,
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default(),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

/// Send an open order request with an explicit PositionId and return the CID used.
fn send_open_order_with_position_id(
    engine: &mut TestEngine,
    cid: ClientOrderId,
    position_id: PositionId,
    side: Side,
    price: Decimal,
    reduce_only: ReduceOnly,
) {
    let request = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(0),
            strategy: strategy_id(),
            cid,
        },
        state: RequestOpen::new(
            side,
            Some(price),
            dec!(1),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        )
        .with_position_id(position_id)
        .with_reduce_only(reduce_only),
    };
    let event = EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(request)));
    engine.process(event);
}

/// Simulate the exchange acknowledging an open order (assigns exchange OrderId).
/// `side` must match the side of the original open request to reflect real exchange behaviour.
fn send_order_ack(
    engine: &mut TestEngine,
    cid: ClientOrderId,
    exchange_order_id: OrderId,
    side: Side,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid,
            },
            side,
            price: Some(dec!(1_000)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(exchange_order_id),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
                filled_quantity: dec!(0),
            }),
        }))),
    }));
    engine.process(event);
}

/// Send a fill for an order identified by its exchange OrderId.
fn send_fill(engine: &mut TestEngine, exchange_order_id: OrderId, side: Side, price: Decimal) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(format!("fill-{}", exchange_order_id.0.as_str())),
            exchange_order_id,
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 2),
            side,
            price,
            dec!(1),
            // BTCUSDT (instrument 0) quote = usdt = AssetIndex(2). Fee is zero here regardless, but
            // use the correct quote asset for the instrument this helper always fills (index 0).
            None,
            asset_fees(0, Decimal::ZERO),
        )),
    }));
    engine.process(event);
}

/// Simulate the exchange confirming that an order was fully filled (terminal snapshot), in the
/// explicit `InactiveOrderState::FullyFilled` encoding.
///
/// This removes the order from `orders.0` (via `Orders::update_from_order_snapshot`).
/// Call this after `send_fill` to mirror real exchange behaviour: exchanges send both a Trade
/// event AND an updated OrderSnapshot once an order is fully filled.
///
/// `exchange_order_id` must be the id the exchange assigned to this order — the same one its
/// ack and its fills carry — since it is what the engine indexes the order's routing entry by.
///
/// See [`send_fully_filled_open_snapshot`] for the other encoding of the same fact.
fn send_fully_filled_snapshot(
    engine: &mut TestEngine,
    cid: ClientOrderId,
    exchange_order_id: OrderId,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid,
            },
            side: Side::Buy, // side is unused by the terminal-state transition
            price: Some(dec!(0)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: OrderState::fully_filled(Filled::new(
                exchange_order_id,
                time_plus_days(STARTING_TIMESTAMP, 2),
                dec!(1),
                None,
            )),
        }))),
    }));
    engine.process(event);
}

#[test]
fn test_hedging_fill_routing_to_correct_position_id() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid_a = ClientOrderId::new("cid-a");
    let pos_id_a = PositionId::new("leg-a");
    let exchange_id_a = OrderId::new("exch-a");

    // Submit order with explicit PositionId → populates position_ids map.
    send_open_order_with_position_id(
        &mut engine,
        cid_a.clone(),
        pos_id_a.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );

    // Verify CID→PositionId was recorded.
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position_ids
            .contains_key(&cid_a)
    );

    // Exchange ack: order now has an exchange OrderId.
    send_order_ack(&mut engine, cid_a.clone(), exchange_id_a.clone(), Side::Buy);

    // Fill arrives with exchange OrderId → routes to pos_id_a.
    send_fill(&mut engine, exchange_id_a, Side::Buy, dec!(1_000));

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.position.positions.contains_key(&pos_id_a),
        "position should exist under the caller-supplied PositionId"
    );
    assert_eq!(instr.position.positions.len(), 1);
}

#[test]
fn test_hedging_fill_routing_fallback_for_unknown_order() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    // Send fill with an OrderId that has no matching entry in orders map.
    let unknown_order_id = OrderId::new("external-order-99");
    send_fill(
        &mut engine,
        unknown_order_id.clone(),
        Side::Buy,
        dec!(1_000),
    );

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    // Fallback: position opened under the raw order ID.
    let expected_pos_id = PositionId::new(unknown_order_id.0.clone());
    assert!(
        instr.position.positions.contains_key(&expected_pos_id),
        "fallback should open position under raw order ID"
    );
}

// ---------------------------------------------------------------------------
// A fill that arrives after its own order's terminal snapshot
// ---------------------------------------------------------------------------

/// Which of the two encodings a venue uses to report that an order is finished.
///
/// They denote the same fact and the engine must treat them alike. Both are emitted in practice:
/// the explicit terminal state is what most in-tree integrations send, while a working-status
/// snapshot carrying `filled == quantity` is IBKR's normal ordering, and is also what REST
/// reconciliation produces for an order that completed mid-request on any venue.
#[derive(Clone, Copy, Debug)]
enum TerminalEncoding {
    /// `ActiveOrderState::Open` with nothing left to fill.
    FullyFilledOpen,
    /// `InactiveOrderState::FullyFilled`.
    Inactive,
}

/// Terminal snapshot in the `Open`-with-nothing-remaining encoding — sibling of
/// [`send_fully_filled_snapshot`], which sends the explicit terminal state.
fn send_fully_filled_open_snapshot(
    engine: &mut TestEngine,
    cid: ClientOrderId,
    exchange_order_id: OrderId,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid,
            },
            side: Side::Buy,
            price: Some(dec!(1_000)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            // filled_quantity == quantity: the order is finished, said without a distinct state.
            state: OrderState::active(Open {
                id: VenueOrderId::Assigned(exchange_order_id),
                time_exchange: time_plus_days(STARTING_TIMESTAMP, 2),
                filled_quantity: dec!(1),
            }),
        }))),
    }));
    engine.process(event);
}

/// Drive the sequence in which a venue reports an order finished *before* it reports the fill,
/// asserting on the way through that the finished order stops being tracked as active.
///
/// `concurrent_in_flight` leaves a second, unacked order on the instrument. It selects *how* an
/// unroutable fill goes wrong, not whether it does: with an `OpenInFlight` order present
/// `update_from_trade` parks the fill in `pending_fills` awaiting an ack that will never name it,
/// and it is lost silently; without one the fill falls back to the raw exchange `OrderId` and
/// opens a position the strategy never asked for.
fn drive_fill_after_terminal_snapshot(
    engine: &mut TestEngine,
    cid: &ClientOrderId,
    pos_id: &PositionId,
    exchange_id: &OrderId,
    terminal: TerminalEncoding,
    concurrent_in_flight: bool,
) {
    // Submitted with an explicit PositionId, then acked — so the order is tracked as `Open` and
    // its exchange OrderId is indexed.
    send_open_order_with_position_id(
        engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_order_ack(engine, cid.clone(), exchange_id.clone(), Side::Buy);

    if concurrent_in_flight {
        send_open_order_with_position_id(
            engine,
            ClientOrderId::new("cid-concurrent"),
            PositionId::new("leg-concurrent"),
            Side::Buy,
            dec!(1_000),
            ReduceOnly::No,
        );
    }

    match terminal {
        TerminalEncoding::FullyFilledOpen => {
            send_fully_filled_open_snapshot(engine, cid.clone(), exchange_id.clone())
        }
        TerminalEncoding::Inactive => {
            send_fully_filled_snapshot(engine, cid.clone(), exchange_id.clone())
        }
    }

    // Whichever encoding the venue used, the order is finished and nothing may still hold it as a
    // working order — otherwise the strategy reads a resting order the exchange no longer has.
    assert!(
        !engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .orders
            .0
            .contains_key(cid),
        "a fully filled order must not remain tracked as active ({terminal:?})"
    );

    // Only now does the fill land.
    send_fill(engine, exchange_id.clone(), Side::Buy, dec!(1_000));
}

/// In `OmsMode::Hedging`, assert the fill opened exactly one position and it is the one the
/// strategy asked for — not the raw-`OrderId` fallback, and not nothing at all.
fn assert_fill_routed_to_position_id(
    engine: &TestEngine,
    pos_id: &PositionId,
    exchange_id: &OrderId,
    label: &str,
) {
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.pending_fills.is_empty(),
        "{label}: the fill must not be parked awaiting an ack that will never name it"
    );
    assert!(
        !instr
            .position
            .positions
            .contains_key(&PositionId::new(exchange_id.0.clone())),
        "{label}: the fill must not open a position under the raw exchange OrderId"
    );
    assert!(
        instr.position.positions.contains_key(pos_id),
        "{label}: the fill must open a position under the caller-supplied PositionId"
    );
    assert_eq!(
        instr.position.positions.len(),
        1,
        "{label}: exactly one position"
    );
}

/// Venue reports a fully-filled `Open` snapshot, then the fill.
///
/// Before the fix the snapshot left the order tracked as a working order, which is what kept its
/// routing entry — and so its fill — alive by accident.
#[test]
fn test_hedging_fill_after_fully_filled_open_snapshot_routes_to_position_id() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-a");
    let pos_id = PositionId::new("leg-a");
    let exchange_id = OrderId::new("exch-a");

    drive_fill_after_terminal_snapshot(
        &mut engine,
        &cid,
        &pos_id,
        &exchange_id,
        TerminalEncoding::FullyFilledOpen,
        false,
    );

    assert_fill_routed_to_position_id(&engine, &pos_id, &exchange_id, "fully-filled Open");
}

/// As above, with another order in flight — which is what turns an unroutable fill from a
/// mis-routed position into a silently discarded one.
#[test]
fn test_hedging_fill_after_fully_filled_open_snapshot_routes_with_another_order_in_flight() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-a");
    let pos_id = PositionId::new("leg-a");
    let exchange_id = OrderId::new("exch-a");

    drive_fill_after_terminal_snapshot(
        &mut engine,
        &cid,
        &pos_id,
        &exchange_id,
        TerminalEncoding::FullyFilledOpen,
        true,
    );

    assert_fill_routed_to_position_id(
        &engine,
        &pos_id,
        &exchange_id,
        "fully-filled Open, concurrent in-flight",
    );
}

/// Venue reports the explicit terminal state, then the fill. This is the encoding every in-tree
/// integration actually emits, and it mis-routed before this fix — the `Open` arm's tracking leak
/// was the only reason the other encoding did not.
#[test]
fn test_hedging_fill_after_terminal_fully_filled_snapshot_routes_to_position_id() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-a");
    let pos_id = PositionId::new("leg-a");
    let exchange_id = OrderId::new("exch-a");

    drive_fill_after_terminal_snapshot(
        &mut engine,
        &cid,
        &pos_id,
        &exchange_id,
        TerminalEncoding::Inactive,
        false,
    );

    assert_fill_routed_to_position_id(&engine, &pos_id, &exchange_id, "terminal FullyFilled");
}

/// As above, with another order in flight — the sequence in which the fill was lost outright
/// rather than mis-routed.
#[test]
fn test_hedging_fill_after_terminal_fully_filled_snapshot_routes_with_another_order_in_flight() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-a");
    let pos_id = PositionId::new("leg-a");
    let exchange_id = OrderId::new("exch-a");

    drive_fill_after_terminal_snapshot(
        &mut engine,
        &cid,
        &pos_id,
        &exchange_id,
        TerminalEncoding::Inactive,
        true,
    );

    assert_fill_routed_to_position_id(
        &engine,
        &pos_id,
        &exchange_id,
        "terminal FullyFilled, concurrent in-flight",
    );
}

/// `OmsMode::Netting` counterpart of the four sequences above.
///
/// Netting resolves every fill to [`PositionId::NETTING`] without consulting either routing
/// table, so neither axis can change where the fill lands and all four cases must agree. What
/// netting does share with hedging is the tracking half of the fix: a fully-filled `Open`
/// snapshot must retire the order in both modes. Asserted inside
/// `drive_fill_after_terminal_snapshot`.
#[test]
fn test_netting_fill_after_terminal_snapshot_opens_one_netting_position() {
    for (terminal, concurrent_in_flight) in [
        (TerminalEncoding::FullyFilledOpen, false),
        (TerminalEncoding::FullyFilledOpen, true),
        (TerminalEncoding::Inactive, false),
        (TerminalEncoding::Inactive, true),
    ] {
        let label = format!("{terminal:?}, concurrent_in_flight={concurrent_in_flight}");
        let (execution_tx, _execution_rx) = mpsc_unbounded();
        let mut engine = build_option_spot_engine_with_oms(
            TradingState::Disabled,
            execution_tx,
            OmsMode::Netting,
        );

        let cid = ClientOrderId::new("cid-a");
        let pos_id = PositionId::new("leg-a");
        let exchange_id = OrderId::new("exch-a");

        drive_fill_after_terminal_snapshot(
            &mut engine,
            &cid,
            &pos_id,
            &exchange_id,
            terminal,
            concurrent_in_flight,
        );

        let instr = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0));
        assert!(
            instr.pending_fills.is_empty(),
            "{label}: netting never parks a fill"
        );
        assert!(
            instr.position.positions.contains_key(&PositionId::NETTING),
            "{label}: the fill opens the netting position"
        );
        assert_eq!(
            instr.position.positions.len(),
            1,
            "{label}: exactly one position"
        );
    }
}

/// How far the window reaches.
///
/// Retiring an order strips the routing a later fill needs from the maps keyed by `orders`.
/// `cleanup_routing_tables` demotes it into `retired_routing` rather than dropping it, so the
/// window spans `MAX_RETIRED_ROUTING` retirements rather than none.
///
/// This previously pinned the opposite: that the fill could not reach the strategy's `PositionId`
/// once a later order pruned the entry. That assertion was written so closing the window would be
/// a visible change rather than a silent one, and this is that change.
///
/// Driven end to end through the engine rather than against `InstrumentState` alone, because the
/// audit replica replays the same events and this file asserts full-state equality between them.
#[test]
fn test_hedging_late_fill_routes_after_a_later_order_prunes_the_live_entry() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid_a = ClientOrderId::new("cid-a");
    let pos_id_a = PositionId::new("leg-a");
    let exchange_id_a = OrderId::new("exch-a");

    send_open_order_with_position_id(
        &mut engine,
        cid_a.clone(),
        pos_id_a.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_a.clone(), exchange_id_a.clone(), Side::Buy);
    send_fully_filled_snapshot(&mut engine, cid_a.clone(), exchange_id_a.clone());

    // A second order: every order snapshot runs `cleanup_routing_tables`, which drops live
    // entries for CIDs no longer tracked.
    let cid_b = ClientOrderId::new("cid-b");
    let exchange_id_b = OrderId::new("exch-b");
    send_open_order_with_position_id(
        &mut engine,
        cid_b.clone(),
        PositionId::new("leg-b"),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_b.clone(), exchange_id_b, Side::Buy);

    // The live entry is gone, but the routing it carried was demoted rather than dropped.
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        !instr.position_ids.contains_key(&cid_a),
        "the live routing entry is pruned, as it always was"
    );
    assert_eq!(
        instr.retired_routing.get(&exchange_id_a),
        Some(&pos_id_a),
        "and is now held by the retired-order routing instead"
    );

    // Only now does the first order's fill arrive.
    send_fill(&mut engine, exchange_id_a.clone(), Side::Buy, dec!(1_000));

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.position.positions.contains_key(&pos_id_a),
        "the fill reaches the PositionId the strategy chose"
    );
    assert!(
        !instr
            .position
            .positions
            .contains_key(&PositionId::new(exchange_id_a.0.clone())),
        "so no second position is opened under the raw exchange OrderId"
    );
}

#[test]
fn test_hedging_position_ids_cleanup_on_position_exit() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid_a = ClientOrderId::new("cid-a");
    let pos_id_a = PositionId::new("leg-a");
    let exchange_id_a = OrderId::new("exch-a");

    // Open a position.
    send_open_order_with_position_id(
        &mut engine,
        cid_a.clone(),
        pos_id_a.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_a.clone(), exchange_id_a.clone(), Side::Buy);
    send_fill(&mut engine, exchange_id_a.clone(), Side::Buy, dec!(1_000));
    // Exchange confirms cid_a is fully filled — removes it from orders.0 and cleans up routing tables.
    send_fully_filled_snapshot(&mut engine, cid_a.clone(), exchange_id_a.clone());

    // Close the same position with a sell fill using a new CID/order.
    let cid_b = ClientOrderId::new("cid-b");
    let pos_id_b_same = pos_id_a.clone(); // deliberately route close to same position
    let exchange_id_b = OrderId::new("exch-b");
    send_open_order_with_position_id(
        &mut engine,
        cid_b.clone(),
        pos_id_b_same,
        Side::Sell,
        dec!(2_000),
        ReduceOnly::Position,
    );
    send_order_ack(
        &mut engine,
        cid_b.clone(),
        exchange_id_b.clone(),
        Side::Sell,
    );
    send_fill(&mut engine, exchange_id_b.clone(), Side::Sell, dec!(2_000));
    // Exchange confirms cid_b is fully filled — removes it from orders.0 and cleans up routing tables.
    send_fully_filled_snapshot(&mut engine, cid_b.clone(), exchange_id_b.clone());

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    // Position exited — no open positions.
    assert!(
        instr.position.positions.is_empty(),
        "position should be closed"
    );
    // The order retired last was acknowledged, so its venue order id was indexed: retiring it
    // moves its routing out of the live maps into `retired_routing`, where a fill arriving after
    // its terminal snapshot still reaches the position the strategy chose.
    assert!(
        !instr.position_ids.contains_key(&cid_b),
        "the live maps hold no retired acknowledged order"
    );
    assert_eq!(
        instr.retired_routing.get(&exchange_id_b),
        Some(&pos_id_a),
        "the retired order's routing is held for a late fill"
    );

    // A later order update leaves the live maps as bounded: they hold only tracked orders.
    let cid_c = ClientOrderId::new("cid-c");
    send_open_order_with_position_id(
        &mut engine,
        cid_c.clone(),
        PositionId::new("leg-c"),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_c, OrderId::new("exch-c"), Side::Buy);

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    // All position_ids entries that routed to the closed position are now cleaned up.
    assert!(
        !instr.position_ids.values().any(|v| *v == pos_id_a),
        "position_ids entries for closed position should be removed"
    );
}

// ---------------------------------------------------------------------------
// T4: Multi-position Hedging expiry
// ---------------------------------------------------------------------------

#[test]
fn test_contract_expiry_hedging_multi_position() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    // Set spot price above strike → ITM, intrinsic = 5_000
    send_spot_price(&mut engine, 1, dec!(55_000));

    // Open two independent long positions (leg-a and leg-b).
    let cid_a = ClientOrderId::new("cid-a");
    let pos_id_a = PositionId::new("leg-a");
    let exchange_id_a = OrderId::new("exch-a");

    let cid_b = ClientOrderId::new("cid-b");
    let pos_id_b = PositionId::new("leg-b");
    let exchange_id_b = OrderId::new("exch-b");

    send_open_order_with_position_id(
        &mut engine,
        cid_a.clone(),
        pos_id_a.clone(),
        Side::Buy,
        dec!(2_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_a, exchange_id_a.clone(), Side::Buy);
    send_fill(&mut engine, exchange_id_a, Side::Buy, dec!(2_000));

    send_open_order_with_position_id(
        &mut engine,
        cid_b.clone(),
        pos_id_b.clone(),
        Side::Buy,
        dec!(3_000),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid_b, exchange_id_b.clone(), Side::Buy);
    send_fill(&mut engine, exchange_id_b, Side::Buy, dec!(3_000));

    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .positions
            .len(),
        2,
        "two open positions before expiry"
    );

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    // Both positions must be settled.
    assert_eq!(
        exited.len(),
        2,
        "both positions should be settled at expiry"
    );

    // Collect pnls regardless of order.
    let mut pnls: Vec<Decimal> = exited.iter().map(|e| e.pnl_realised).collect();
    pnls.sort();
    // leg-a: bought 2_000, settled 5_000 → +3_000
    // leg-b: bought 3_000, settled 5_000 → +2_000
    assert_eq!(pnls, vec![dec!(2_000), dec!(3_000)]);

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(instr.position.positions.is_empty());
    assert!(instr.expiration_processed);
    // position_ids must be cleared post-expiry (H2 fix).
    assert!(instr.position_ids.is_empty());
}

// ---------------------------------------------------------------------------
// T5: FeeModelConfig::PerContract integration through InstrumentState
// ---------------------------------------------------------------------------

#[test]
fn test_fee_model_per_contract_augments_trade_fees() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // Enable PerContract fee model: $0.65 per contract.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
        commission_per_contract: dec!(0.65),
    });

    // Open a position via a fill — fee reported by exchange is 0, but PerContract
    // should augment it with 1 contract × $0.65 = $0.65.
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new("fee-test-trade"),
            gen_order_id(0),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            Side::Buy,
            dec!(1_000),
            dec!(1),
            // Option engine: quote is USD = AssetIndex(1). Exchange reports zero commission.
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }));
    let EngineAudit::Process(audit) = engine.process(event) else {
        panic!("expected EngineAudit::Process");
    };
    let (booked, _) = split_booked(audit.outputs);
    assert_eq!(
        booked[0].trade.fees,
        AssetFees::new(AssetIndex(1), dec!(0.65), Some(dec!(0.65))),
        "booked with the fee the engine added"
    );

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let pos = instr
        .position
        .positions
        .get(&PositionId::NETTING) // Netting mode engine
        .expect("position should be open");

    // fees_enter should reflect the PerContract commission (0.65 per contract × 1 contract).
    assert_eq!(pos.fees_enter.fees, dec!(0.65));
    // pnl_realised starts negative equal to fees paid.
    assert_eq!(pos.pnl_realised, dec!(-0.65));
}

/// A fill whose own fee has no quote equivalent (`fees_quote: None`: a fee in a third asset, or
/// one the indexer zeroed because its asset was unmapped) still gets the fee model's quote fee
/// charged to PnL.
#[test]
fn test_fee_model_charges_a_fill_whose_fee_has_no_quote_equivalent() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .fee_model = FeeModelConfig::PerContract(PerContractFeeModel {
        commission_per_contract: dec!(0.65),
    });

    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new("fee-test-trade"),
            gen_order_id(0),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            Side::Buy,
            dec!(1_000),
            dec!(1),
            None,
            // As the indexer zeroes a fee whose asset is not in its map.
            AssetFees::new(AssetIndex(1), Decimal::ZERO, None),
        )),
    }));
    engine.process(event);

    let pos = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .position
        .positions
        .get(&PositionId::NETTING)
        .expect("position should be open");
    assert_eq!(pos.fees_enter.fees_quote, Some(dec!(0.65)));
    assert_eq!(pos.pnl_realised, dec!(-0.65));
}

#[test]
fn test_fee_model_zero_no_fees_on_trade() {
    let (execution_tx, _) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    // Default fee model is Zero — exchange-reported zero fees stay zero.
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let pos = instr
        .position
        .positions
        .get(&PositionId::NETTING)
        .expect("position should be open");
    assert_eq!(pos.fees_enter.fees, Decimal::ZERO);
}

// ---------------------------------------------------------------------------
// T6: pending_fills mechanism tests
// ---------------------------------------------------------------------------

/// Helper: send a cancel ack for an order (marks it as cancelled via OrderResponseCancel).
fn send_cancel_ack(engine: &mut TestEngine, cid: ClientOrderId, exchange_order_id: OrderId) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderCancelled(OrderResponseCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid,
            },
            state: Ok(Cancelled::new(
                exchange_order_id,
                time_plus_days(STARTING_TIMESTAMP, 1),
                Some(dec!(0)),
            )),
        }),
    }));
    engine.process(event);
}

/// Tests the core pending_fills mechanism: fill arrives before ack, gets buffered,
/// then replayed when ack arrives, creating position under the correct PositionId.
#[test]
fn test_hedging_pending_fill_replayed_on_ack() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-pending");
    let pos_id = PositionId::new("leg-pending");
    let exchange_id = OrderId::new("exch-pending");

    // Step 1: Submit order — creates OpenInFlight state, records position_ids[cid] = pos_id.
    send_open_order_with_position_id(
        &mut engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );

    // Step 2: Fill arrives BEFORE ack — should be buffered in pending_fills.
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(1_000));

    // Verify: no position yet (fill is buffered), pending_fills should have the fill.
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.position.positions.is_empty(),
        "position should NOT be created yet — fill is pending"
    );
    assert_eq!(
        instr.pending_fills.len(),
        1,
        "fill should be buffered in pending_fills"
    );

    // Step 3: Ack arrives — should replay the pending fill and create position.
    send_order_ack(&mut engine, cid.clone(), exchange_id.clone(), Side::Buy);

    // Verify: position now exists under the correct PositionId, pending_fills drained.
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.position.positions.contains_key(&pos_id),
        "position should exist under caller-supplied PositionId after ack"
    );
    assert!(
        instr.pending_fills.is_empty(),
        "pending_fills should be drained after replay"
    );
}

/// Tests that pending_fills is drained safely when cancel ack arrives instead of open ack.
/// This prevents unbounded accumulation of orphaned fills.
#[test]
fn test_hedging_pending_fill_drained_on_cancel_ack() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-cancel-race");
    let pos_id = PositionId::new("leg-cancel-race");
    let exchange_id = OrderId::new("exch-cancel-race");

    // Step 1: Submit order.
    send_open_order_with_position_id(
        &mut engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );

    // Step 2: Fill arrives before any ack — buffered.
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(1_000));

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instr.pending_fills.len(), 1, "fill should be buffered");

    // Step 3: Cancel ack arrives (order was cancelled, not opened).
    // This simulates: user submitted order, exchange filled it, then user cancelled,
    // but the cancel ack arrived before the open ack (race condition).
    send_cancel_ack(&mut engine, cid.clone(), exchange_id.clone());

    // Verify: pending_fills cleared, no position created (the fill is orphaned).
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    // Note: with current logic, pending_fills is only drained when no OpenInFlight orders remain.
    // After cancel ack, the order is removed from orders.0, so no OpenInFlight remains.
    // The drain path in update_from_cancel checks `still_has_in_flight` and clears if false.
    assert!(
        instr.pending_fills.is_empty(),
        "pending_fills should be cleared when no OpenInFlight orders remain"
    );
}

/// Tests that pending_fills is cleared during contract expiry.
/// Orphaned fills from in-progress fill-before-ack races must not accumulate.
#[test]
fn test_contract_expiry_clears_pending_fills() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-expiry-pending");
    let pos_id = PositionId::new("leg-expiry-pending");
    let exchange_id = OrderId::new("exch-expiry-pending");

    // Submit order and send fill before ack — creates pending_fills entry.
    send_open_order_with_position_id(
        &mut engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(1_000));

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instr.pending_fills.len(), 1, "setup: pending fill exists");

    // Set spot price for ITM settlement and trigger expiry.
    send_spot_price(&mut engine, 1, dec!(55_000)); // ITM for strike 50_000

    let expiry_event = EngineEvent::ContractExpiry(InstrumentIndex(0));
    engine.process(expiry_event);

    // Verify: expiry processed to completion (not early-returned due to missing spot price).
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.expiration_processed,
        "expiry should be processed — if this fails, the spot price lookup failed"
    );
    // pending_fills cleared by expiry cleanup at line 601 in engine/mod.rs.
    assert!(
        instr.pending_fills.is_empty(),
        "pending_fills must be cleared during contract expiry"
    );
}

// ---------------------------------------------------------------------------
// CorporateAction — additional audit-path coverage:
//   equity-leg OpenOrdersAtSplit, forward split on a populated spot, the
//   Fractional rounding policy, a post-split unheld-option strike fix, and the
//   hedging routing-table prune on a floor-to-zero reverse split.
// ---------------------------------------------------------------------------

/// Equity/spot path: a resting order on the splitting instrument is rescaled in the engine's view
/// and surfaced via `OpenOrdersAtSplit` with its terms before and after (and left in the book — the
/// venue adjusts or cancels it, the engine never cancels). The option path already asserts this
/// observable; this pins it on the equity leg too.
#[test]
fn test_corporate_action_spot_split_surfaces_open_orders_at_split() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx); // Netting spot

    // Last price for the eager pnl recompute, plus a long position on Spot instrument 0.
    engine.process(market_event_trade(1, 0, dec!(100)));
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(10), "pos");

    // A resting order on the same instrument (cid = gen_cid(0)), left unfilled (0 of 1 filled).
    engine.process(account_event_order_response(0, 1, Side::Buy, 1.0, 0.0));

    // 1:2 reverse split on instrument 0.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-reverse-1-2".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The resting order is surfaced for the equity instrument, with its terms before and after.
    let surfaced = outputs
        .iter()
        .find_map(|o| match o {
            EngineOutput::OpenOrdersAtSplit { instrument, orders }
                if *instrument == InstrumentIndex(0) =>
            {
                Some(orders.clone())
            }
            _ => None,
        })
        .expect("equity split must surface the instrument's resting orders via OpenOrdersAtSplit");
    assert!(
        surfaced.iter().any(|order| order.cid == gen_cid(0)
            && order.pre_split.quantity == dec!(1)
            && order.post_split.quantity == dec!(0.5)),
        "OpenOrdersAtSplit must carry the resting order's quantity before and after the split"
    );

    // The order is NOT cancelled — it still rests in the engine's order book post-split, rescaled,
    // waiting for the venue's word on the split.
    let tracked = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .orders
        .tracked(&gen_cid(0))
        .expect("the resting order must be left in place (surfaced, not cancelled)");
    assert_eq!(tracked.order.quantity, dec!(0.5));
    assert!(tracked.split_unreported());
}

/// Forward split (`ratio > 1`) on a populated spot position via the audit path: contracts scale up,
/// basis scales down, the high-water mark scales (unfloored), and pnl is recomputed from the mark —
/// with NO `SplitRemainder` (an integer ratio on a whole quantity disposes nothing). Existing
/// coverage exercises only reverse (`0.5`) splits on populated spot, or forward on empty spot.
#[test]
fn test_corporate_action_forward_split_populated_spot() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx); // Netting spot

    // Mark 104, long 10 @ 100 on Spot instrument 0.
    engine.process(market_event_trade(1, 0, dec!(104)));
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(10), "pos");

    // 2:1 forward split.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-forward-2-1".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Position scaled: qty 10×2 = 20, avg 100/2 = 50, high-water 10×2 = 20 (unfloored),
    // pnl_unrealised recomputed from the mark 104, restated to 52: (52 - 50) × 20 = 40, as before.
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(instrument_state.position.positions.len(), 1);
    let position = instrument_state.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(20));
    assert_eq!(position.price_entry_average, dec!(50));
    assert_eq!(position.quantity_abs_max, dec!(20));
    assert_eq!(position.pnl_unrealised, dec!(40));

    // A whole-number forward split on a whole quantity disposes no fractional sliver.
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::SplitRemainder { .. })),
        "a forward split on a whole quantity must not emit a SplitRemainder"
    );

    // The split id is recorded on the target.
    assert!(
        instrument_state
            .corporate_actions_processed
            .contains("BTCUSDT-forward-2-1")
    );
}

/// A market event on Spot instrument 0, `time_plus` days in.
fn market_event_kind(time_plus: u64, kind: DataKind) -> EngineEvent<DataKind> {
    EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: time_plus_days(STARTING_TIMESTAMP, time_plus),
        time_received: time_plus_days(STARTING_TIMESTAMP, time_plus),
        exchange: ExchangeId::BinanceSpot,
        instrument: InstrumentIndex(0),
        kind,
    }))
}

/// A split of `ratio` on Spot instrument 0, effective `time_plus` days in.
fn split_event(time_plus: u64, ratio: Decimal) -> EngineEvent<DataKind> {
    EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(ratio).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: time_plus_days(STARTING_TIMESTAMP, time_plus),
    }
}

/// Opens 10 at 102 on day 2, then processes `steps`, giving the position's unrealised PnL after
/// each.
fn unrealised_after_each(side: Side, steps: Vec<EngineEvent<DataKind>>) -> Vec<Decimal> {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    engine.process(market_event_trade(1, 0, dec!(102)));
    open_position_via_trade(&mut engine, 0, 2, side, dec!(102), dec!(10), "pos");
    steps
        .into_iter()
        .map(|event| {
            engine.process(event);
            engine
                .state
                .instruments
                .instrument_index(&InstrumentIndex(0))
                .position
                .positions
                .values()
                .next()
                .expect("the position stays open")
                .pnl_unrealised
        })
        .collect()
}

/// An event that carries no price re-marks the position from the prices held, so correcting only
/// the position's own mark at the split would not last past it.
#[test]
fn test_a_split_keeps_the_unrealised_pnl_until_a_newer_price() {
    use rustrade_data::{books::OrderBook, subscription::book::OrderBookEvent};
    let no_price = |day| {
        market_event_kind(
            day,
            DataKind::OrderBook(OrderBookEvent::Snapshot(OrderBook::default())),
        )
    };

    assert_eq!(
        unrealised_after_each(
            Side::Buy,
            vec![
                market_event_trade(3, 0, dec!(103)),
                split_event(4, dec!(10)),
                no_price(5),
                market_event_trade(6, 0, dec!(10.34)),
            ],
        ),
        [dec!(10), dec!(10), dec!(10), dec!(14)]
    );
    // A reverse split, held short.
    assert_eq!(
        unrealised_after_each(
            Side::Sell,
            vec![
                market_event_trade(3, 0, dec!(103)),
                split_event(4, dec!(0.1)),
                no_price(5),
                market_event_trade(6, 0, dec!(1034)),
            ],
        ),
        [dec!(-10), dec!(-10), dec!(-10), dec!(-14)]
    );
}

/// A book outranks trades, so one held from before the split goes on marking the position after
/// the first post-split trades.
#[test]
fn test_a_book_held_through_a_split_marks_at_the_new_scale() {
    use rustrade_data::{books::Level, subscription::book::OrderBookL1};
    // Days after the epoch, as the empty book a state starts with is stamped at it, and the state
    // keeps only a newer one.
    let epoch = (Timestamp::UNIX_EPOCH
        .duration_since(STARTING_TIMESTAMP)
        .as_hours()
        / 24) as u64
        + 1;
    let book = |day, bid, ask| {
        market_event_kind(
            day,
            DataKind::OrderBookL1(OrderBookL1 {
                last_update_time: time_plus_days(STARTING_TIMESTAMP, day),
                best_bid: Some(Level::new(bid, dec!(1))),
                best_ask: Some(Level::new(ask, dec!(1))),
            }),
        )
    };

    assert_eq!(
        unrealised_after_each(
            Side::Buy,
            vec![
                book(epoch + 3, dec!(102.9), dec!(103.1)),
                split_event(epoch + 4, dec!(10)),
                market_event_trade(epoch + 5, 0, dec!(10.34)),
                book(epoch + 6, dec!(10.39), dec!(10.41)),
            ],
        ),
        [dec!(10), dec!(10), dec!(10), dec!(20)]
    );
}

/// A split that arrives after the first post-split price leaves that price alone.
#[test]
fn test_a_split_that_arrives_late_does_not_restate_a_post_split_price() {
    let unrealised = unrealised_after_each(
        Side::Buy,
        vec![
            market_event_trade(5, 0, dec!(10.34)),
            // Another instrument moves the clock past that price's own time: the split is judged
            // by when it took effect, not by the clock.
            market_event_trade(6, 1, dec!(2_000)),
            split_event(4, dec!(10)),
            market_event_trade(7, 0, dec!(10.35)),
        ],
    );
    assert_eq!(unrealised[2..], [dec!(14), dec!(15)]);
}

/// `SplitRoundingPolicy::Fractional` (fractional-share brokers, e.g. Alpaca) keeps the exact
/// fractional share count: the quantity is NOT floored and NO `SplitRemainder` is emitted, even when
/// the scaled quantity is fractional. Previously only smoke-tested through the audit-disabled
/// backtest path; asserted here on the observable audit path, the `Floor` counterpart's mirror.
#[test]
fn test_corporate_action_fractional_policy_keeps_fractional_quantity() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx); // Netting spot

    // Mark 104, long 21 @ 100 on Spot instrument 0.
    engine.process(market_event_trade(1, 0, dec!(104)));
    open_position_via_trade(&mut engine, 0, 2, Side::Buy, dec!(100), dec!(21), "pos");

    // 1:2 reverse split under Fractional: 21 × 0.5 = 10.5 kept (NOT floored to 10).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-reverse-frac".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Fractional,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The fractional quantity is preserved exactly: qty 10.5, avg 100/0.5 = 200,
    // and at the mark 104, restated to 208, pnl_unrealised = (208 - 200) × 10.5 = 84, as before.
    let instrument_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let position = instrument_state.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(10.5));
    assert_eq!(position.price_entry_average, dec!(200));
    assert_eq!(position.pnl_unrealised, dec!(84));

    // Fractional disposes nothing — no cash-in-lieu observable, and the slot is not floored to zero.
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::SplitRemainder { .. })),
        "Fractional policy must not dispose a remainder (no SplitRemainder)"
    );
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::PositionExit(_))),
        "a Fractional reverse split must not close the position"
    );
}

/// A standard split silently corrects the strike of an UNHELD option on the underlying (a registry
/// fix, no observable), so a position opened on that option AFTER the split settles at expiry against
/// the POST-split strike. Proves the strike adjustment is not gated on holding a position at split
/// time — the instrument set is fixed at construction, so an unheld option can be traded later.
#[test]
fn test_corporate_action_unheld_option_strike_adjusted_then_settles_post_split() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Marks for the option (idx0) and spot underlying (idx1). NO option position is opened — the
    // option is unheld at split time.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // 2:1 standard forward split on the Spot underlying (idx1).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The unheld option's strike was silently halved (50_000 → 25_000) ...
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    // ... its held premium restated, so an order sent on it next is priced at the new scale ...
    assert_eq!(option_state.data.price(), Some(dec!(600)));
    // ... with NO per-position observable (nothing was held to adjust).
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::OptionPositionAdjustedForSplit { .. })),
        "an unheld option's strike fix must be silent (no OptionPositionAdjustedForSplit)"
    );

    // Now open a fresh position on the option (post-split) and settle it at expiry. Spot at 30_000 is
    // ITM against the POST-split strike 25_000 (intrinsic 5_000) but would be OTM against the stale
    // 50_000 strike — so the settlement pnl pins which strike was used.
    open_option_position_via_trade(
        &mut engine,
        11,
        Side::Buy,
        dec!(1_000),
        dec!(1),
        "post-split",
    );
    engine.process(market_event_trade(12, 1, dec!(30_000)));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));
    assert_eq!(exited.len(), 1);
    // Intrinsic 5_000 (= 30_000 − post-split strike 25_000), premium 1_000, 1 contract:
    // pnl = (5_000 − 1_000) × 1 = 4_000. Against the stale 50_000 strike it would be −1_000.
    assert_eq!(exited[0].pnl_realised, dec!(4_000));
}

/// Live engine vs audit-replica parity for a split of an equity whose option is unheld: the replica
/// restates the option's held market too, though it has no position to commit.
#[test]
fn test_corporate_action_unheld_option_replica_parity() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let ca_event = EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());
    let EngineAudit::Process(audit) = &audit_tick.event else {
        panic!("expected EngineAudit::Process");
    };
    replica_manager.update_from_event(ca_event, &audit.outputs);

    for (index, price) in [(0, dec!(600)), (1, dec!(30_000))] {
        let live = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(index));
        assert_eq!(live.data.price(), Some(price));
        assert_eq!(
            replica_manager
                .replica_engine_state()
                .instruments
                .instrument_index(&InstrumentIndex(index)),
            live
        );
    }
}

/// An **unheld** option (zero positions) that carries a **resting order** must still have that order
/// surfaced via `OpenOrdersAtSplit` when its underlying splits — mirroring the equity leg, which
/// snapshots resting orders regardless of position state. A working order to *open* an option
/// position is a realistic pre-split state; the standard split silently corrects the strike, so the
/// resting order is now against the adjusted contract at a stale premium and the wrapper must be told
/// (and a backtest MockExchange would otherwise fill it against the post-split print). Regression: the
/// option loop previously `continue`d on `positions.is_empty()` BEFORE snapshotting orders.
#[test]
fn test_corporate_action_unheld_option_with_resting_order_surfaces_open_orders_at_split() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // Marks for the option (idx0) and spot underlying (idx1). NO option position is opened.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    // A resting order on the UNHELD option (idx0) — a working order to open a position.
    engine.process(account_event_order_response(0, 1, Side::Buy, 1.0, 0.0));

    // 2:1 standard forward split on the Spot underlying (idx1).
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The resting order on the UNHELD option IS surfaced (the fix — equity-leg parity).
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OpenOrdersAtSplit { instrument, orders }
                if *instrument == InstrumentIndex(0) && !orders.is_empty()
        )),
        "an unheld option's resting order must be surfaced via OpenOrdersAtSplit"
    );

    // No per-position observable (nothing was held to adjust) ...
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::OptionPositionAdjustedForSplit { .. })),
        "an unheld option has no position to adjust"
    );

    // ... and the strike was still corrected (the registry fix runs regardless of position state).
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
}

/// A **rejected** CorporateAction still advances the historical clock to its `effective_time` (the
/// clock is processed before the handler validates the action), but this does NOT skew the clock for
/// subsequent in-order events — a later market event still advances it. On the supported backtest
/// path the merge enforces `effective_time == Timed::time` and emits the action only when
/// `effective_time <= the next market event`, so `effective_time` is always ≤ every later event and a
/// rejected action causes no "permanent skew". This locks that behavior in: moving the clock advance
/// to accept-only would flip the second assertion and force a conscious re-decision.
#[test]
fn test_corporate_action_rejected_does_not_skew_clock() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    // idx0 = option, idx1 = spot. Targeting the option rejects with InstrumentKindNotSupported.
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);

    // A pre-split market event establishes the clock near STARTING+1d (< effective_time).
    let m1 = process_with_audit(&mut engine, market_event_trade(1, 1, dec!(60_000)));
    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    assert!(m1.context.time < effective_time);

    // A CorporateAction targeting the OPTION (idx0) → rejected (InstrumentKindNotSupported).
    let ca_event = EngineEvent::CorporateAction {
        id: "reject-me".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let ca_tick = process_with_audit(&mut engine, ca_event);
    let ca_outputs = match &ca_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };
    // Non-vacuous: the action really was rejected (nothing mutated, id not recorded).
    assert!(
        ca_outputs.iter().any(|o| matches!(
            o,
            EngineOutput::UnsupportedCorporateAction {
                reason: UnsupportedCorporateActionReason::InstrumentKindNotSupported,
                ..
            }
        )),
        "targeting the option must be rejected as InstrumentKindNotSupported"
    );
    // Despite the rejection, the clock advanced to effective_time (current, intended behavior).
    assert!(
        ca_tick.context.time >= effective_time,
        "a rejected CorporateAction still advances the clock to effective_time"
    );

    // A later, in-order market event still advances the clock past effective_time — no skew.
    let later_time = time_plus_days(STARTING_TIMESTAMP, 20);
    let m2 = process_with_audit(&mut engine, market_event_trade(20, 1, dec!(70_000)));
    assert!(
        m2.context.time >= later_time,
        "a later market event after a rejected action must still advance the clock (no permanent skew)"
    );
    assert!(
        m2.context.time >= ca_tick.context.time,
        "clock must remain monotonic non-decreasing across a rejected action"
    );
}

/// A reverse split that floors a Hedging position to zero must prune the `position_ids` routing entry
/// by VALUE (the removed `PositionId`), not via the `cleanup_routing_tables` CID-retention path: the
/// split deliberately leaves the position's resting order in place, so its CID is still in `orders`.
/// Without the value-prune a late fill on that order would resolve the dead id and silently REOPEN
/// the floored-out position.
#[test]
fn test_corporate_action_floor_to_zero_prunes_hedging_routing() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);

    // Last price for the eager pnl recompute on Spot instrument 0.
    engine.process(market_event_trade(1, 0, dec!(100)));

    // Open a Hedging position routed through an explicit PositionId, leaving the order RESTING (acked
    // + filled, but with no terminal fully-filled snapshot ⇒ the CID stays in `orders`).
    let cid = ClientOrderId::new("cid-floor");
    let pos_id = PositionId::new("leg-floor");
    let exchange_id = OrderId::new("exch-floor");
    send_open_order_with_position_id(
        &mut engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(100),
        ReduceOnly::No,
    );
    send_order_ack(&mut engine, cid.clone(), exchange_id.clone(), Side::Buy);
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(100));

    // Pre-split sanity: position open, routing entry present, order resting.
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(instr.position.positions.contains_key(&pos_id));
    assert!(instr.position_ids.values().any(|v| *v == pos_id));
    assert!(instr.orders.0.contains_key(&cid));

    // 1:2 reverse split under Floor: qty 1 → floor(0.5) = 0 ⇒ slot removed.
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSDT-floor-to-zero".into(),
        instrument: InstrumentIndex(0),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(0.5)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The floored position exited, and its routing entry was pruned by value ...
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::PositionExit(p) if p.position_id == pos_id)),
        "the floored-to-zero position must emit a PositionExit"
    );
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        !instr.position.positions.contains_key(&pos_id),
        "floored position must be removed"
    );
    assert!(
        !instr.position_ids.values().any(|v| *v == pos_id),
        "the floored position's routing entry must be pruned by value"
    );
    let time_exit = outputs
        .iter()
        .find_map(|o| match o {
            EngineOutput::PositionExit(p) if p.position_id == pos_id => Some(p.time_exit),
            _ => None,
        })
        .expect("asserted above");
    assert_eq!(
        instr.position.time_history_start(),
        Some(time_exit),
        "the removal is where the instrument's position history starts again"
    );
    // ... while the resting order itself is left in place (the split price-adjusts, never cancels).
    assert!(
        instr.orders.0.contains_key(&cid),
        "the split must leave the resting order in the book"
    );

    // A late fill on that still-resting order must NOT resurrect the floored PositionId. With the
    // routing entry pruned, the fill routes via the no-mapping fallback to a position keyed by the
    // raw exchange OrderId — a fresh slot, never the dead `leg-floor`.
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(100));
    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        !instr.position.positions.contains_key(&pos_id),
        "a late fill must not silently reopen the floored-out position"
    );
    assert!(
        instr
            .position
            .positions
            .contains_key(&PositionId::new(exchange_id.0.clone())),
        "the late fill opens a fresh slot under the raw order id (no-mapping fallback)"
    );
}

/// Engine whose instrument set contains **two** split-eligible (`Spot`) instruments on the *same*
/// `(exchange, base, quote)` identity, plus one option written on that underlying.
///
/// Post-sort indices (instruments on one exchange sort by `name_internal`):
/// - `0` — the option `BTC-50000-C`
/// - `1` — spot `BTCUSD`
/// - `2` — spot `BTCUSD.ALT`, the second deliverable on the identical underlying
///
/// This is the registry shape a corporate action cannot be resolved against: either spot is an
/// equally valid trigger for adjusting index 0, and nothing in the state says which one the option
/// is written on.
fn build_ambiguous_underlying_engine(
    trading_state: TradingState,
    execution_tx: UnboundedTx<ExecutionRequest>,
) -> TestEngine {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();

    let instruments = IndexedInstruments::builder()
        .add_instrument(Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_btc_call_50k",
            "BTC-50000-C",
            Underlying::new("btc", "usd"),
            rustrade_instrument::instrument::quote::InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size: dec!(1),
                settlement_asset: "usd".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::European,
                settlement: OptionSettlement::Physical,
                expiry,
                strike: dec!(50_000),
            }),
            None,
        ))
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd",
            "BTCUSD",
            Underlying::new("btc", "usd"),
            None,
        ))
        // Same exchange, same underlying pair, different listing — the ambiguity under test.
        .add_instrument(Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usd_alt",
            "BTCUSD.ALT",
            Underlying::new("btc", "usd"),
            None,
        ))
        .build();

    let clock = HistoricalClock::new(STARTING_TIMESTAMP);

    let state = EngineState::builder(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(STARTING_TIMESTAMP)
    .trading_state(trading_state)
    .oms_mode(OmsMode::Netting)
    .balances([
        (ExchangeId::BinanceSpot, "usd", STARTING_BALANCE_USDT),
        (ExchangeId::BinanceSpot, "btc", STARTING_BALANCE_BTC),
    ])
    .build();

    let execution_txs =
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]);

    Engine::new(
        clock,
        state,
        execution_txs,
        InFlightDeadlines::default(),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    )
}

/// Open a position on an arbitrary instrument index (the option helpers above are pinned to idx0).
fn open_position_on(
    engine: &mut TestEngine,
    instrument: usize,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    tag: &str,
) {
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(tag),
            OrderId::new(tag),
            InstrumentIndex(instrument),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            side,
            price,
            quantity,
            // Quote asset of every instrument in the ambiguous fixture is usd = AssetIndex(1).
            None,
            AssetFees::new(AssetIndex(1), Decimal::ZERO, Some(Decimal::ZERO)),
        )),
    }));
    engine.process(event);
}

/// A split whose target is **not the unique** split-eligible instrument on its
/// `(base, quote, exchange)` is rejected with `AmbiguousSplitTarget` before anything is mutated.
///
/// The option chain a split must adjust is resolved by that identity alone, so a second deliverable
/// listing is an equally valid trigger for adjusting the *same* chain — applying either would divide
/// every strike on it once per trigger, silently for unheld options and recorded only against
/// whichever instrument happened to be named. Rejecting is the only sound answer: nothing in the
/// state can say which listing the options are written on.
#[test]
fn test_corporate_action_ambiguous_split_target_rejected_without_mutating() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);

    // Pin the post-sort layout the assertions below index by.
    assert!(matches!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .instrument
            .kind,
        InstrumentKind::Option(_)
    ));

    // Marks for the option (idx0) and both spot listings (idx1, idx2).
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    engine.process(market_event_trade(1, 2, dec!(60_000)));

    // Held positions on the option and on the targeted spot, so a partial application would show.
    open_position_on(&mut engine, 0, Side::Buy, dec!(1_000), dec!(2), "opt-open");
    open_position_on(
        &mut engine,
        1,
        Side::Buy,
        dec!(50_000),
        dec!(3),
        "spot-open",
    );

    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // Rejected, attributed to the named target, with the ambiguity reason.
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::UnsupportedCorporateAction {
                instrument,
                reason: UnsupportedCorporateActionReason::AmbiguousSplitTarget,
                ..
            } if *instrument == InstrumentIndex(1)
        )),
        "an ambiguous split target must be rejected as AmbiguousSplitTarget"
    );

    // Nothing was mutated — not the targeted equity's position ...
    let spot_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(1));
    let spot_position = spot_state.position.positions.values().next().unwrap();
    assert_eq!(spot_position.quantity_abs, dec!(3));
    assert_eq!(spot_position.price_entry_average, dec!(50_000));

    // ... nor the option chain the ambiguity makes unresolvable.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(50_000));
    let option_position = option_state.position.positions.values().next().unwrap();
    assert_eq!(option_position.quantity_abs, dec!(2));

    // The `id` is recorded nowhere, so the action stays retryable once the registry is corrected.
    for idx in [InstrumentIndex(0), InstrumentIndex(1), InstrumentIndex(2)] {
        assert!(
            !engine
                .state
                .instruments
                .instrument_index(&idx)
                .corporate_actions_processed
                .contains("BTCUSD-2-1-split"),
            "a rejected action must record its id nowhere ({idx:?})"
        );
    }

    // And no mutation observable was emitted alongside the rejection.
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::OptionPositionAdjustedForSplit { .. }
                | EngineOutput::SplitRemainder { .. }
                | EngineOutput::OpenOrdersAtSplit { .. }
                | EngineOutput::OptionPositionsRequireIdentityChange { .. }
        )),
        "a rejected split must emit no mutation observable"
    );

    // The attack the per-option `id` record alone does NOT close: a wrapper emitting a DISTINCT id
    // per held instrument defeats every idempotency guard, because no guard has seen that id before.
    // Naming the *other* listing with a different id is the same ambiguity wearing a different hat,
    // and must be rejected on the same grounds -- the uniqueness check reads only
    // `(base, quote, exchange)`, never the id, which is what makes it immune here.
    let audit_tick = process_with_audit(
        &mut engine,
        EngineEvent::CorporateAction {
            id: "BTCUSD-2-1-split-listing-2".into(),
            instrument: InstrumentIndex(2),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(dec!(2)).unwrap(),
            },
            policy: SplitRoundingPolicy::Floor,
            effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
        },
    );
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::UnsupportedCorporateAction {
                instrument,
                reason: UnsupportedCorporateActionReason::AmbiguousSplitTarget,
                ..
            } if *instrument == InstrumentIndex(2)
        )),
        "a fresh id against the second ambiguous listing must be rejected on the same grounds"
    );

    // Still untouched -- in particular the option chain, which a second silent pass would have
    // adjusted a second time.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(50_000));
}

/// A target that is **both** ambiguous and arithmetically un-rescalable is reported as
/// `AmbiguousSplitTarget`, pinning the order the two guards run in.
///
/// `prepare_corporate_action_split` scans for a second split-eligible listing *before* it walks the
/// equity positions, so the reason a caller receives names the condition it can actually act on:
/// the instrument registry is ambiguous, and no rescaling arithmetic — overflowing or not — was
/// ever reachable. Reversed, the same action would be reported as `ArithmeticOverflow`, sending a
/// caller after a position quantity when the registry is what needs correcting. Every other split
/// fixture triggers exactly one guard, so nothing else distinguishes the two orderings.
#[test]
fn test_corporate_action_ambiguity_is_reported_ahead_of_overflow() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);

    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_position_on(
        &mut engine,
        1,
        Side::Buy,
        dec!(50_000),
        dec!(3),
        "spot-open",
    );

    // Plant the same adversarial quantity as `test_corporate_action_pre_validation_rejects_
    // arithmetic_overflow`, so the equity-position pass would overflow if it were ever reached.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .position
        .positions
        .values_mut()
        .next()
        .expect("spot position should exist")
        .quantity_abs = Decimal::MAX;

    let audit_tick = process_with_audit(
        &mut engine,
        EngineEvent::CorporateAction {
            id: "BTCUSD-2-1-split-ambiguous-and-overflowing".into(),
            instrument: InstrumentIndex(1),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(dec!(2)).unwrap(),
            },
            policy: SplitRoundingPolicy::Floor,
            effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
        },
    );
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    let rejections: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            EngineOutput::UnsupportedCorporateAction {
                instrument, reason, ..
            } => Some((*instrument, *reason)),
            _ => None,
        })
        .collect();
    assert_eq!(rejections.len(), 1, "expected exactly one rejection");
    assert_eq!(rejections[0].0, InstrumentIndex(1));
    assert_eq!(
        rejections[0].1,
        UnsupportedCorporateActionReason::AmbiguousSplitTarget,
        "the ambiguity guard must run before the position arithmetic"
    );

    // Atomic on both counts: the planted quantity is left exactly as planted.
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .position
            .positions
            .values()
            .next()
            .unwrap()
            .quantity_abs,
        Decimal::MAX
    );
}

/// A **held** option adjusted by a standard split records that action's `id` in its **own**
/// `corporate_actions_processed`, and a second delivery of the same `id` therefore leaves it alone.
///
/// The target's set is cleared in between to reproduce the door this closes: a same-`id` replay
/// whose record survived on the options but not on the equity (e.g. state restored from a snapshot
/// taken before the field existed). Without the per-option record the chain is re-adjusted —
/// strike divided twice, contracts doubled twice — with the equity's guard powerless to stop it.
#[test]
fn test_corporate_action_option_already_carrying_the_id_is_not_readjusted() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };

    // First delivery: the option is adjusted in place AND records the id itself.
    process_with_audit(&mut engine, ca_event.clone());
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    assert!(
        option_state
            .corporate_actions_processed
            .contains("BTCUSD-2-1-split"),
        "an adjusted option must record the action id on its own set"
    );

    // Lose the TARGET's record only — its idempotency guard can no longer fire.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();

    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    // The option is untouched by the second pass: strike NOT halved again, contracts NOT doubled.
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    let position = option_state.position.positions.values().next().unwrap();
    assert_eq!(position.quantity_abs, dec!(4));
    assert_eq!(position.price_entry_average, dec!(500));

    // The suppression is observable, not silent — once per skipped option, not once per pass.
    assert_eq!(
        outputs
            .iter()
            .filter(|o| matches!(
                o,
                EngineOutput::CorporateActionAlreadyProcessed { instrument, .. }
                    if *instrument == InstrumentIndex(0)
            ))
            .count(),
        1,
        "a suppressed option re-adjust must be surfaced exactly once, not silently dropped"
    );
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, EngineOutput::OptionPositionAdjustedForSplit { .. })),
        "a suppressed option must emit no adjustment observable"
    );

    // The equity leg still ran (its own guard was cleared) — the option protection is independent
    // of the target's record, which is the whole point of keeping it per-option.
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .corporate_actions_processed
            .contains("BTCUSD-2-1-split")
    );
}

/// The same per-option record protects an **unheld** option — the case the original defect made
/// silent, since an unheld option's strike fix emits no position observable at all. A second
/// delivery of the same `id` must not divide its strike a second time (50_000 → 25_000, never
/// → 12_500), or every position opened on it later mis-settles at expiry.
#[test]
fn test_corporate_action_unheld_option_strike_not_divided_twice_by_the_same_id() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // No option position is opened — the strike fix is the option's whole adjustment.
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));

    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
    };

    process_with_audit(&mut engine, ca_event.clone());
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .corporate_actions_processed
            .contains("BTCUSD-2-1-split"),
        "an unheld option's silent strike fix must still record the action id"
    );

    // Lose the target's record, then re-deliver the same action.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();
    let audit_tick = process_with_audit(&mut engine, ca_event);
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(
        contract.strike,
        dec!(25_000),
        "the unheld option's strike must not be divided a second time"
    );
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            EngineOutput::CorporateActionAlreadyProcessed { instrument, .. }
                if *instrument == InstrumentIndex(0)
        )),
        "the suppressed strike fix must be surfaced"
    );
}

/// A second split-eligible instrument on the same `(base, exchange)` but a **different quote** must
/// not trip the split-target uniqueness guard.
///
/// The guard scans the entire instrument registry, so it is only as narrow as the identity match it
/// applies. `is_on_underlying`'s own doc warns that "without the quote filter a BTC/USDT action
/// would also reach BTC/USDC instruments" — drop that filter and a perfectly resolvable action is
/// rejected as ambiguous, blocking a legitimate corporate action outright. No fixture whose
/// instruments all share one `Underlying` can detect that, since base and quote agree everywhere;
/// this one holds `btc/usd` and `btc/usdc` side by side and asserts the `btc/usd` split still
/// applies in full.
#[test]
fn test_corporate_action_split_is_not_ambiguous_across_a_quote_boundary() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    // `BTCUSDC` (index 2) is `Spot`, so split-eligible, and shares the target's base and exchange.
    // Only its quote differs.
    let usdc_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(2));
    assert_eq!(usdc_state.instrument.underlying.quote, AssetIndex(2));
    assert!(
        matches!(usdc_state.instrument.kind, InstrumentKind::Spot),
        "the near-miss instrument must itself be split-eligible, or this proves nothing"
    );

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    let audit_tick = process_with_audit(
        &mut engine,
        EngineEvent::CorporateAction {
            id: "BTCUSD-2-1-split".into(),
            instrument: InstrumentIndex(1),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(dec!(2)).unwrap(),
            },
            policy: SplitRoundingPolicy::Floor,
            effective_time: time_plus_days(STARTING_TIMESTAMP, 10),
        },
    );
    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => &audit.outputs,
        _ => panic!("expected EngineAudit::Process"),
    };

    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            EngineOutput::UnsupportedCorporateAction {
                reason: UnsupportedCorporateActionReason::AmbiguousSplitTarget,
                ..
            }
        )),
        "a differing quote is a different underlying - the target is still unique"
    );

    // The split applied in full, not merely "was not rejected".
    let option_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let InstrumentKind::Option(contract) = &option_state.instrument.kind else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));

    // ...and the near-miss instrument was left entirely alone by an action on its neighbour.
    let usdc_state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(2));
    assert!(
        usdc_state.corporate_actions_processed.is_empty(),
        "an instrument on a different quote must not record the action"
    );
    assert!(usdc_state.position.positions.is_empty());
}

/// Live engine vs audit-replica parity for the **rejection** path: an ambiguous split target must
/// be refused identically by both, or the replica applies a split the live engine never did. Full
/// `InstrumentState` equality across the whole ambiguous registry.
#[test]
fn test_corporate_action_replica_parity_ambiguous_split_target() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_position_on(&mut engine, 0, Side::Buy, dec!(1_000), dec!(2), "opt-open");
    open_position_on(
        &mut engine,
        1,
        Side::Buy,
        dec!(50_000),
        dec!(3),
        "spot-open",
    );

    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };
    let audit_tick = process_with_audit(&mut engine, ca_event.clone());

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let outputs = match &audit_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &outputs);

    for idx in [InstrumentIndex(0), InstrumentIndex(1), InstrumentIndex(2)] {
        let live = engine.state.instruments.instrument_index(&idx);
        let replica = replica_manager
            .replica_engine_state()
            .instruments
            .instrument_index(&idx);
        assert_eq!(replica, live, "replica/live divergence at {idx:?}");
    }

    // Non-vacuous: the live engine really did reject, leaving the option chain at pre-split terms.
    let InstrumentKind::Option(contract) = &engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .instrument
        .kind
    else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(50_000));
}

/// Live engine vs audit-replica parity for the **per-option idempotency** path. The replica records
/// the action `id` on each option it adjusts, exactly as the live handler does, so a re-delivered
/// action is suppressed on both sides. A replica missing that record would divide the strike twice
/// and diverge — which the strike assertion at the end makes non-vacuous.
#[test]
fn test_corporate_action_option_replica_parity_suppressed_readjust() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    // First delivery, driven through both.
    let first_tick = process_with_audit(&mut engine, ca_event.clone());
    let first_outputs = match &first_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event.clone(), &first_outputs);

    // Lose the TARGET's record on both sides, mirroring a snapshot restored without it.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();
    replica_manager
        .state_replica
        .event
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();

    // Second delivery of the same action.
    let second_tick = process_with_audit(&mut engine, ca_event.clone());
    let second_outputs = match &second_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &second_outputs);

    for idx in [InstrumentIndex(0), InstrumentIndex(1)] {
        let live = engine.state.instruments.instrument_index(&idx);
        let replica = replica_manager
            .replica_engine_state()
            .instruments
            .instrument_index(&idx);
        assert_eq!(replica, live, "replica/live divergence at {idx:?}");
    }

    // Non-vacuous: one adjustment happened, not two.
    let InstrumentKind::Option(contract) = &engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .instrument
        .kind
    else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
}

/// Pins the contract that each `corporate_actions_processed` record guards only its own instrument:
/// with the **target's** record lost, a re-delivered standard split applies to the equity leg
/// again, while an option still carrying the `id` is skipped. The live engine and the audit
/// replica agree on that outcome. A change to either half of this behaviour must be deliberate and
/// fail here first.
#[test]
fn test_corporate_action_equity_leg_depends_solely_on_the_targets_record() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx); // Netting

    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    open_option_position(&mut engine, dec!(2), dec!(1_000));
    open_position_via_trade(
        &mut engine,
        1,
        1,
        Side::Buy,
        dec!(60_000),
        dec!(2),
        "equity-open",
    );

    let pre_split_state = engine.state.clone();

    let effective_time = time_plus_days(STARTING_TIMESTAMP, 10);
    let ca_event = EngineEvent::CorporateAction {
        id: "BTCUSD-2-1-split".into(),
        instrument: InstrumentIndex(1),
        kind: CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        },
        policy: SplitRoundingPolicy::Floor,
        effective_time,
    };

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: pre_split_state,
        context: EngineContext {
            time: effective_time,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let first_tick = process_with_audit(&mut engine, ca_event.clone());
    let first_outputs = match &first_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event.clone(), &first_outputs);

    let equity_position = |state: &EngineState<DefaultGlobalData, DefaultInstrumentMarketData>| {
        let position = state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .position
            .positions
            .values()
            .next()
            .cloned();
        let Some(position) = position else {
            panic!("the equity position must stay open");
        };
        (position.quantity_abs, position.price_entry_average)
    };
    assert_eq!(equity_position(&engine.state), (dec!(4), dec!(30_000)));

    // Lose the TARGET's record only, on both sides, as a snapshot taken before the field existed
    // would. Every option keeps its own record.
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();
    replica_manager
        .state_replica
        .event
        .instruments
        .instrument_index_mut(&InstrumentIndex(1))
        .corporate_actions_processed
        .clear();

    let second_tick = process_with_audit(&mut engine, ca_event.clone());
    let second_outputs = match &second_tick.event {
        EngineAudit::Process(audit) => audit.outputs.clone(),
        _ => panic!("expected EngineAudit::Process"),
    };
    replica_manager.update_from_event(ca_event, &second_outputs);

    // The equity leg applied again: quantity multiplied and basis divided a second time.
    assert_eq!(equity_position(&engine.state), (dec!(8), dec!(15_000)));

    // The option was skipped, and the skip was reported for it alone.
    let InstrumentKind::Option(contract) = &engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .instrument
        .kind
    else {
        panic!("instrument 0 must be an option");
    };
    assert_eq!(contract.strike, dec!(25_000));
    let skipped: Vec<_> = second_outputs
        .iter()
        .filter_map(|output| match output {
            EngineOutput::CorporateActionAlreadyProcessed { instrument, .. } => Some(*instrument),
            _ => None,
        })
        .collect();
    assert_eq!(skipped, vec![InstrumentIndex(0)]);

    // The replica reaches the same, asymmetric, state.
    for idx in [InstrumentIndex(0), InstrumentIndex(1)] {
        let live = engine.state.instruments.instrument_index(&idx);
        let replica = replica_manager
            .replica_engine_state()
            .instruments
            .instrument_index(&idx);
        assert_eq!(replica, live, "replica/live divergence at {idx:?}");
    }
}

/// A market `Item` from an exchange the engine was never built against is **reported**, and its
/// `InstrumentIndex` is never dereferenced.
///
/// This is the ordering `EngineState::update_from_market` exists to enforce: the exchange is
/// resolved, and the result propagated, *before* `instrument_index_mut`. An event from an untracked
/// exchange carries an `InstrumentIndex` from a collection the engine does not share, so the
/// positional lookup would either panic on an out-of-range index or credit the print to whichever
/// instrument occupies that slot — a wrong price on a real position, reported nowhere. Move the `?`
/// below the lookup and only this test fails.
#[test]
fn test_untracked_exchange_market_item_is_reported_without_resolving_its_instrument() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    // The engine tracks two `BinanceSpot` instruments, indices 0 and 1.
    const UNTRACKED: ExchangeId = ExchangeId::Coinbase;
    let out_of_range = InstrumentIndex(99);

    let connectivity_before = engine.state.connectivity.clone();
    let instruments_before = engine.state.instruments.clone();

    let event = EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
        time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
        time_received: time_plus_days(STARTING_TIMESTAMP, 1),
        exchange: UNTRACKED,
        instrument: out_of_range,
        kind: DataKind::Trade(PublicTrade {
            id: "untracked".into(),
            price: dec!(10_000),
            amount: Decimal::ONE,
            side: Some(Side::Buy),
        }),
    }));

    let audit = process_with_audit(&mut engine, event.clone());

    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::UntrackedExchange(UntrackedExchange::new(
                UNTRACKED,
                ConnectivityDimension::MarketData
            ))
        ),
        "the market-data dimension must be named"
    );
    assert_eq!(
        engine.state.connectivity, connectivity_before,
        "an untracked exchange must not mutate connectivity state"
    );
    assert_eq!(
        engine.state.instruments, instruments_before,
        "no instrument state may be read or written for an untrusted InstrumentIndex"
    );
}

/// Live engine vs audit-replica parity across all three `UntrackedExchange` paths.
///
/// The replica arm **discards** each `Result` (`let _untracked = …`), on the reasoning that its
/// `ConnectivityStates` is a clone of the live engine's, so the same lookup against the same map
/// reaches the same verdict from the event alone — and on `Err` neither side mutates. That holds by
/// inspection today, but it is the only conditional replica arm in `update_from_event` with no
/// parity test behind it, and `AuditMode::Enabled` is a live-trading mode `backtest` never
/// exercises (it hardcodes `Disabled`). Without this, someone threading new `on_disconnect`-adjacent
/// state through the replica would ship the divergence and discover it in production rather than in
/// CI.
#[test]
fn test_untracked_exchange_replica_parity_across_all_three_paths() {
    use rustrade::engine::audit::{
        AuditTick, EngineAudit, context::EngineContext, state_replica::StateReplicaManager,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    const UNTRACKED: ExchangeId = ExchangeId::Coinbase;

    // Seed the replica from the engine's own starting state, so the two maps genuinely share a key
    // set — the premise the discard relies on.
    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica_manager = StateReplicaManager::new(seed_tick, dummy_updates);

    let drive = |engine: &mut TestEngine,
                 replica: &mut StateReplicaManager<_, DummyAuditUpdates>,
                 event: EngineEvent<DataKind>| {
        let audit_tick = process_with_audit(engine, event.clone());
        let outputs = match &audit_tick.event {
            EngineAudit::Process(audit) => audit.outputs.clone(),
            _ => panic!("expected EngineAudit::Process"),
        };
        replica.update_from_event(event, &outputs);
    };

    // Non-vacuity first: a TRACKED market event moves connectivity off its default on both sides.
    // Without this the parity assertions below would compare two states neither side ever touched,
    // and would pass even if `update_from_event` ignored connectivity entirely.
    drive(
        &mut engine,
        &mut replica_manager,
        market_event_trade(1, 0, dec!(100)),
    );
    assert_eq!(
        engine
            .state
            .connectivity
            .connectivity(&ExchangeId::BinanceSpot)
            .market_data(),
        Health::Healthy,
        "the tracked event must actually mutate, or the parity asserts below are vacuous"
    );
    assert_eq!(
        replica_manager.replica_engine_state().connectivity,
        engine.state.connectivity,
    );

    let connectivity_before = engine.state.connectivity.clone();

    // All three paths, in the order they appear in `update_from_event`.
    for event in [
        EngineEvent::Account(AccountStreamEvent::Reconnecting(UNTRACKED)),
        EngineEvent::Market(MarketStreamEvent::Reconnecting(UNTRACKED)),
        // The market `Item` carries an `InstrumentIndex` from a collection neither side shares, so
        // this also pins that the replica stops before its own positional lookup.
        EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
            time_exchange: time_plus_days(STARTING_TIMESTAMP, 2),
            time_received: time_plus_days(STARTING_TIMESTAMP, 2),
            exchange: UNTRACKED,
            instrument: InstrumentIndex(99),
            kind: DataKind::Trade(PublicTrade {
                id: "untracked".into(),
                price: dec!(10_000),
                amount: Decimal::ONE,
                side: Some(Side::Buy),
            }),
        })),
    ] {
        drive(&mut engine, &mut replica_manager, event);
    }

    assert_eq!(
        replica_manager.replica_engine_state().connectivity,
        engine.state.connectivity,
        "replica/live connectivity divergence across the untracked paths"
    );
    assert_eq!(
        replica_manager.replica_engine_state().instruments,
        engine.state.instruments,
        "replica/live instrument divergence — the out-of-range index must not be dereferenced \
         on either side"
    );
    assert_eq!(
        engine.state.connectivity, connectivity_before,
        "and none of the three may have mutated anything at all"
    );
}

/// A client that loses its account connection and restores it, with the account stream open: the
/// strategy is told once, of which connection it was, and the health follows the two reports and
/// nothing between them.
#[test]
fn a_connection_the_client_restores_is_shown_by_the_health_and_told_to_the_strategy() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let exchange = ExchangeIndex(0);
    let event = |kind| {
        EngineEvent::<DataKind>::Account(AccountStreamEvent::Item(AccountEvent::new(
            exchange, kind,
        )))
    };
    let snapshot = || {
        event(AccountEventKind::Snapshot(AccountSnapshot {
            exchange,
            balances: vec![],
            instruments: vec![],
        }))
    };
    let balance = || {
        event(AccountEventKind::BalanceSnapshot(Snapshot(AssetBalance {
            asset: AssetIndex(0),
            balance: Balance::new(dec!(1), dec!(1)),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, 1),
        })))
    };
    let lost = || event(AccountEventKind::Connection(AccountConnection::Lost));
    let restored = || event(AccountEventKind::Connection(AccountConnection::Restored));
    let stream_ended =
        || EngineEvent::Account(AccountStreamEvent::Reconnecting(ExchangeId::BinanceSpot));

    use Health::{Healthy, Reconnecting};
    for (step, (event, told, health)) in [
        (snapshot(), None, Healthy),
        (lost(), Some(Disconnect::AccountConnection), Reconnecting),
        (balance(), None, Reconnecting),
        (restored(), None, Healthy),
        // The client gives up on the second one.
        (lost(), Some(Disconnect::AccountConnection), Reconnecting),
        (
            stream_ended(),
            Some(Disconnect::AccountStream),
            Reconnecting,
        ),
        (snapshot(), None, Healthy),
    ]
    .into_iter()
    .enumerate()
    {
        let audit = process_with_audit(&mut engine, event);
        let EngineAudit::Process(process) = audit.event else {
            panic!("step {step}: the feed did not end");
        };
        let disconnects = process
            .outputs
            .iter()
            .filter_map(|output| match output {
                EngineOutput::AccountDisconnect(OnDisconnectOutput(disconnect)) => {
                    Some(*disconnect)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(disconnects, Vec::from_iter(told), "step {step}");
        let state = engine
            .state
            .connectivity
            .connectivity(&ExchangeId::BinanceSpot);
        assert_eq!(state.account(), health, "step {step}");
    }
}

/// A `Reconnecting` event for an exchange the engine was never built against is **reported**, and
/// nothing else happens: no `on_disconnect`, no connectivity mutation, no new tracked exchange.
///
/// `ConnectivityStates` is unit-tested at its own seam; this pins the two layers above it, which are
/// where the decision actually lands. `Engine::update_from_{market,account}_stream` matches on the
/// `Result` to choose between calling `Strategy::on_disconnect` and reporting, and `ProcessAudit`
/// translates that choice into an `EngineOutput`. Swap those arms — fire `on_disconnect` for a venue
/// the strategy has no link to, or drop the report instead of emitting it — and every other test in
/// this suite still passes, because none of them names an exchange the engine does not track.
#[test]
fn test_untracked_exchange_reconnecting_is_reported_without_disconnect_or_mutation() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    // The engine is built from `BinanceSpot` instruments only. Nothing about this event is
    // malformed — it is the shape a misconfigured subscription or execution client produces.
    const UNTRACKED: ExchangeId = ExchangeId::Coinbase;
    let tracked_before = engine.state.connectivity.clone();

    let event = EngineEvent::Market(MarketStreamEvent::Reconnecting(UNTRACKED));
    let audit = process_with_audit(&mut engine, event.clone());

    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::UntrackedExchange(UntrackedExchange::new(
                UNTRACKED,
                ConnectivityDimension::MarketData
            ))
        ),
        "the market-data dimension must be named, and no MarketDisconnect emitted"
    );

    let event = EngineEvent::Account(AccountStreamEvent::Reconnecting(UNTRACKED));
    let audit = process_with_audit(&mut engine, event.clone());

    assert_eq!(
        audit.event,
        EngineAudit::process_with_output(
            event,
            EngineOutput::UntrackedExchange(UntrackedExchange::new(
                UNTRACKED,
                ConnectivityDimension::Account
            ))
        ),
        "the account dimension must be named, and no AccountDisconnect emitted"
    );

    // Reporting is the whole effect: an untracked exchange is not silently adopted into the
    // collection, and the venues the engine does track are left exactly as they were.
    assert_eq!(
        engine.state.connectivity, tracked_before,
        "an untracked exchange must not mutate connectivity state"
    );
    assert!(
        !engine
            .state
            .connectivity
            .exchanges()
            .contains_key(&UNTRACKED),
        "an untracked exchange must not become tracked by reporting it"
    );
}

// ---------------------------------------------------------------------------------------------
// Shutdown semantics
//
// `Shutdown` carries two meanings and the difference between them is only observable when
// something is in flight, so that is what these pin down. The `Immediate` case matters most: it is
// what live trading relies on, and a refactor of the drain could quietly make stopping wait on a
// venue that may be slow or unreachable without any of the backtest tests noticing.
// ---------------------------------------------------------------------------------------------

/// Drives the engine until it has an order in flight, returning it ready for a shutdown event.
fn engine_with_an_order_in_flight() -> TestEngine {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Enabled, execution_tx);

    // The strategy opens on the first priced tick; the request is recorded in flight as it is sent.
    engine.process(market_event_trade(1, 0, dec!(100)));

    assert!(
        engine.state.has_requests_in_flight(),
        "fixture is only meaningful with an order in flight"
    );

    engine
}

#[test]
fn test_shutdown_immediate_is_terminal_even_with_an_order_in_flight() {
    use rustrade::shutdown::Shutdown;
    use rustrade_integration::Terminal;

    let mut engine = engine_with_an_order_in_flight();

    let audit = engine.process(EngineEvent::Shutdown(Shutdown::Immediate));

    assert!(
        audit.is_terminal(),
        "Immediate must stop at once rather than wait on the venue"
    );
    assert!(
        !engine.meta.draining,
        "Immediate must not put the engine into a drain"
    );
}

#[test]
fn test_shutdown_after_drain_waits_while_an_order_is_in_flight() {
    use rustrade::shutdown::Shutdown;
    use rustrade_integration::Terminal;

    let mut engine = engine_with_an_order_in_flight();

    let audit = engine.process(EngineEvent::Shutdown(Shutdown::AfterDrain));

    assert!(
        !audit.is_terminal(),
        "AfterDrain must keep processing while a response is still owed"
    );
    assert!(engine.meta.draining, "the engine should now be draining");
}

/// `AfterDrain` hands the stop to the execution side rather than taking it itself.
///
/// Even with nothing in flight the `Engine` does not terminate here. Request quiescence is the
/// wrong signal: an order's response clears it from flight, but the `Trade` and balance that fill
/// actually consists of travel separately and may not have been read yet. Stopping on quiescence
/// truncated those ledgers by a varying amount each run.
///
/// So the `Engine` only marks itself draining and signals every `ExecutionManager`. Each manager
/// finishes what it owes, forwards the account events that produced, and closes its channel; that
/// is what ends the feed and, with it, the run.
#[test]
fn test_shutdown_after_drain_defers_the_stop_to_execution() {
    use rustrade::shutdown::Shutdown;
    use rustrade_integration::Terminal;

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    assert!(!engine.state.has_requests_in_flight());

    let audit = engine.process(EngineEvent::Shutdown(Shutdown::AfterDrain));

    assert!(
        !audit.is_terminal(),
        "the Engine must keep processing until the execution side ends its feed, even with \
         nothing in flight"
    );
    assert!(engine.meta.draining, "the engine should now be draining");

    // Safe to block on: the drain is expected to have queued this already.
    assert_eq!(
        execution_rx.next().unwrap(),
        ExecutionRequest::Drain,
        "entering a drain must tell the ExecutionManagers to drain too - nothing else does, and \
         without it the run has no way to end. It must be Drain, not Shutdown: Shutdown abandons \
         whatever is in flight, which is the truncation this exists to prevent"
    );
}

/// A fill that arrives before an ack whose terminal state is `FullyFilled` is still replayed.
///
/// Mirrors a venue that answers the REST open with an already-filled order (Binance
/// `newOrderRespType=FULL`, and `MockExchange` for every market order) while the fill
/// itself arrived first on the websocket. `ack_exchange_id` must therefore be set for
/// `Inactive(FullyFilled(_))` as well as `Active(Open(_))`; when it was set only for the
/// latter the replay never ran and the fill was silently lost, leaving the position and
/// balance ledgers disagreeing.
#[test]
fn test_hedging_pending_fill_replayed_on_fully_filled_ack() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);

    let cid = ClientOrderId::new("cid-ff");
    let pos_id = PositionId::new("leg-ff");
    let exchange_id = OrderId::new("exch-ff");

    send_open_order_with_position_id(
        &mut engine,
        cid.clone(),
        pos_id.clone(),
        Side::Buy,
        dec!(1_000),
        ReduceOnly::No,
    );

    // Fill arrives BEFORE the ack — buffered, exactly as the Open-ack test asserts.
    send_fill(&mut engine, exchange_id.clone(), Side::Buy, dec!(1_000));
    {
        let instr = engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0));
        assert_eq!(instr.pending_fills.len(), 1, "fill should be buffered");
    }

    // Ack arrives, but terminal: Inactive(FullyFilled) rather than Active(Open).
    let event = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid: cid.clone(),
            },
            side: Side::Buy,
            price: Some(dec!(1_000)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: OrderState::fully_filled(Filled::new(
                exchange_id.clone(),
                time_plus_days(STARTING_TIMESTAMP, 2),
                dec!(1),
                None,
            )),
        }))),
    }));
    engine.process(event);

    let instr = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(
        instr.position.positions.contains_key(&pos_id),
        "pending fill should be replayed on a FullyFilled ack, opening {pos_id}"
    );
    assert!(
        instr.pending_fills.is_empty(),
        "pending_fills should be drained after replay"
    );
}

fn account_event_positions(reports: Vec<(usize, PositionReport)>) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex(0),
            balances: vec![],
            instruments: reports
                .into_iter()
                .map(|(instrument, position)| {
                    InstrumentAccountSnapshot::new(
                        InstrumentIndex(instrument),
                        vec![],
                        false,
                        position,
                        None,
                    )
                })
                .collect(),
        }),
    }))
}

fn position_drift_outputs(
    engine: &mut TestEngine,
    reports: Vec<(usize, PositionReport)>,
) -> Vec<PositionDrift> {
    let audit = process_with_audit(engine, account_event_positions(reports));
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected a processed event");
    };
    audit
        .outputs
        .into_iter()
        .map(|output| match output {
            EngineOutput::PositionDrift(drift) => drift,
            other => panic!("unexpected output {other:?}"),
        })
        .collect()
}

/// An account snapshot whose reported position differs from the engine's emits
/// `EngineOutput::PositionDrift` and leaves the engine's position alone. An unreported position is
/// not compared, and entry prices are not compared.
#[test]
fn test_account_snapshot_position_drift() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    // Engine holds 1 btc_usdt long @ 10_000.
    process_with_audit(
        &mut engine,
        account_event_trade(0, 1, Side::Buy, 10_000.0, 1.0),
    );
    let venue_position = |quantity, entry_price| {
        PositionReport::from_position(Position::new(
            quantity,
            Some(entry_price),
            None,
            None,
            None,
            None,
            None,
            STARTING_TIMESTAMP,
        ))
    };

    // The venue says flat: drift. eth_btc is unreported: not compared.
    let drift = position_drift_outputs(
        &mut engine,
        vec![(0, PositionReport::Flat), (1, PositionReport::Unreported)],
    );
    assert_eq!(drift.len(), 1);
    assert_eq!(
        (
            drift[0].instrument,
            drift[0].quantity_engine,
            drift[0].quantity_venue,
            drift[0].price_entry_engine,
            drift[0].price_entry_venue,
        ),
        (
            InstrumentIndex(0),
            dec!(1),
            dec!(0),
            Some(dec!(10_000)),
            None
        )
    );

    // Same quantity at a different entry price: no drift.
    assert!(
        position_drift_outputs(
            &mut engine,
            vec![(0, venue_position(dec!(1), dec!(10_100)))]
        )
        .is_empty()
    );

    // The venue is short where the engine is long.
    let drift = position_drift_outputs(
        &mut engine,
        vec![(0, venue_position(dec!(-2), dec!(9_000)))],
    );
    assert_eq!(
        (
            drift[0].quantity_engine,
            drift[0].quantity_venue,
            drift[0].price_entry_venue
        ),
        (dec!(1), dec!(-2), Some(dec!(9_000)))
    );

    // Nothing was corrected.
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .quantity_net(),
        dec!(1)
    );
}

/// A simulated venue's checkpoint is answered with one `EngineOutput::Checkpoint`: the venue's
/// checkpoint as sent, and the engine's positions on that venue once every earlier event is
/// applied. Nothing in the engine changes.
#[test]
fn test_venue_checkpoint_is_answered_with_the_engine_positions() {
    use rustrade::engine::state::position::EngineCheckpoint;
    use rustrade_execution::{client::mock::MockExecutionConfig, exchange::mock::SimulatedVenue};

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    process_with_audit(
        &mut engine,
        account_event_trade(0, 1, Side::Buy, 10_000.0, 1.0),
    );

    let config = MockExecutionConfig::new(
        ExchangeId::BinanceSpot,
        AccountSnapshot {
            exchange: ExchangeId::BinanceSpot,
            balances: vec![],
            instruments: vec![],
        },
        rustrade_execution::client::mock::VenueLatency::ZERO,
    );
    let venue_checkpoint = SimulatedVenue::new(&config, FnvHashMap::default()).checkpoint();
    let before = engine.state.clone();

    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::VenueCheckpoint(Box::new(venue_checkpoint.clone())),
        })),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected a processed event");
    };
    let outputs = audit.outputs.into_iter().collect::<Vec<_>>();
    let positions = engine.state.position_checkpoints(ExchangeIndex(0));
    assert_eq!(positions.len(), 1, "the btc_usdt long");
    assert_eq!(
        outputs,
        vec![EngineOutput::Checkpoint(Box::new(EngineCheckpoint::new(
            venue_checkpoint,
            positions,
            vec![]
        )))]
    );
    assert_eq!(engine.state, before);
}

/// The in-flight deadline outputs among `audit`'s outputs.
fn in_flight_overdue(
    audit: AuditTick<
        EngineAudit<
            EngineEvent<DataKind>,
            EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>,
        >,
    >,
) -> Vec<InFlightOverdue> {
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    audit
        .outputs
        .into_iter()
        .filter_map(|output| match output {
            EngineOutput::InFlightOverdue(overdue) => Some(overdue),
            _ => None,
        })
        .collect()
}

const TWO_DAYS: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// The receiver is returned so the engine's requests are sent, and so recorded in flight.
fn engine_with_two_day_deadline() -> (TestEngine, UnboundedRx<ExecutionRequest>) {
    let (execution_tx, execution_rx) = mpsc_unbounded();
    let engine = build_engine_with_deadlines(
        TradingState::Disabled,
        execution_tx,
        OmsMode::Netting,
        InFlightDeadlines::default().with(ExchangeIndex(0), TWO_DAYS),
    );
    (engine, execution_rx)
}

/// An order left in flight is flagged once its deadline passes, and once only per request: the
/// open is flagged after its deadline, and the cancel sent later after the cancel's own deadline.
/// The engine leaves the order in flight throughout.
#[test]
fn test_in_flight_deadline_flags_each_request_once() {
    let (mut engine, _execution_rx) = engine_with_two_day_deadline();
    let instrument = InstrumentIndex(0);
    let cid = ClientOrderId::new("stranded");

    // Sent at day 0, the clock's time when the command is processed.
    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            instrument, "stranded",
        )))),
    );
    assert!(in_flight_overdue(audit).is_empty());

    let audit = process_with_audit(&mut engine, market_event_trade(1, 0, dec!(50_000)));
    assert!(
        in_flight_overdue(audit).is_empty(),
        "day 1 is before the deadline"
    );

    let audit = process_with_audit(&mut engine, market_event_trade(2, 0, dec!(50_000)));
    let overdue = in_flight_overdue(audit);
    assert_eq!(overdue.len(), 1, "{overdue:?}");
    assert_eq!(overdue[0].key.cid, cid);
    assert_eq!(overdue[0].request, InFlightRequest::Open);
    assert_eq!(overdue[0].time_sent, STARTING_TIMESTAMP);
    assert_eq!(overdue[0].deadline, TWO_DAYS);
    assert_eq!(overdue[0].elapsed, TWO_DAYS);

    let audit = process_with_audit(&mut engine, market_event_trade(3, 0, dec!(50_000)));
    assert!(
        in_flight_overdue(audit).is_empty(),
        "the open was already flagged"
    );

    // A cancel sent at day 3 is a new request, with its own deadline at day 5.
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendCancelRequests(OneOrMany::One(cancel_request(
            instrument, "stranded",
        )))),
    );
    let audit = process_with_audit(&mut engine, market_event_trade(4, 0, dec!(50_000)));
    assert!(
        in_flight_overdue(audit).is_empty(),
        "day 4 is before the cancel's deadline"
    );

    let audit = process_with_audit(&mut engine, market_event_trade(5, 0, dec!(50_000)));
    let overdue = in_flight_overdue(audit);
    assert_eq!(overdue.len(), 1, "{overdue:?}");
    assert_eq!(overdue[0].request, InFlightRequest::Cancel);
    assert_eq!(overdue[0].time_sent, time_plus_days(STARTING_TIMESTAMP, 3));

    let audit = process_with_audit(&mut engine, market_event_trade(9, 0, dec!(50_000)));
    assert!(
        in_flight_overdue(audit).is_empty(),
        "the cancel was already flagged"
    );

    // Flagging settles nothing.
    let order = engine
        .state
        .instruments
        .instrument_index(&instrument)
        .orders
        .get(&cid)
        .expect("the order is still tracked");
    assert!(
        matches!(order.state, ActiveOrderState::CancelInFlight(_)),
        "{order:?}"
    );
}

/// A cancel sent before the order's open was answered leaves the open in flight: the open is
/// flagged at its own deadline while the cancel awaits its answer, and a refused cancel returns the
/// order to awaiting the open with the open's own send time, so it is not flagged again.
#[test]
fn test_in_flight_deadline_flags_an_open_under_its_cancel_once() {
    let (mut engine, _execution_rx) = engine_with_two_day_deadline();
    let instrument = InstrumentIndex(0);
    let cid = ClientOrderId::new("stranded");

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            instrument, "stranded",
        )))),
    );
    // A cancel sent at day 1, before the open is answered.
    process_with_audit(&mut engine, market_event_trade(1, 0, dec!(50_000)));
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendCancelRequests(OneOrMany::One(cancel_request(
            instrument, "stranded",
        )))),
    );

    let audit = process_with_audit(&mut engine, market_event_trade(2, 0, dec!(50_000)));
    let overdue = in_flight_overdue(audit);
    assert_eq!(overdue.len(), 1, "{overdue:?}");
    assert_eq!(overdue[0].key.cid, cid);
    assert_eq!(overdue[0].request, InFlightRequest::Open);
    assert_eq!(overdue[0].time_sent, STARTING_TIMESTAMP);
    assert_eq!(overdue[0].elapsed, TWO_DAYS);

    // The venue refuses the cancel: the order awaits its open's answer, sent at day 0.
    let refused = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderCancelled(OrderResponseCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument,
                strategy: strategy_id(),
                cid: cid.clone(),
            },
            state: Err(OrderError::Rejected(ApiError::OrderRejected("busy".into()))),
        }),
    }));
    process_with_audit(&mut engine, refused);
    assert_eq!(
        tracked_order_state(&engine, &cid),
        Some(ActiveOrderState::OpenInFlight(
            rustrade_execution::order::state::OpenInFlight::new(STARTING_TIMESTAMP)
        ))
    );

    for day in [3, 9] {
        let audit = process_with_audit(&mut engine, market_event_trade(day, 0, dec!(50_000)));
        assert!(
            in_flight_overdue(audit).is_empty(),
            "day {day}: the open was already flagged, and the cancel is answered"
        );
    }
}

/// An order the venue answers before its deadline is never flagged.
#[test]
fn test_in_flight_deadline_ignores_an_answered_order() {
    let (mut engine, _execution_rx) = engine_with_two_day_deadline();
    let mut request = open_request(InstrumentIndex(0), "answered");
    request.key.cid = gen_cid(0);

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(request))),
    );
    process_with_audit(
        &mut engine,
        account_event_order_response(0, 1, Side::Buy, 1.0, 0.0),
    );

    for day in [2, 5, 30] {
        let audit = process_with_audit(&mut engine, market_event_trade(day, 0, dec!(50_000)));
        assert!(in_flight_overdue(audit).is_empty(), "day {day}");
    }
}

/// An answer arriving in the event that also reaches the deadline settles the order before the
/// check, so it is not flagged.
#[test]
fn test_in_flight_deadline_ignores_an_order_answered_at_its_deadline() {
    let (mut engine, _execution_rx) = engine_with_two_day_deadline();
    let mut request = open_request(InstrumentIndex(0), "answered");
    request.key.cid = gen_cid(0);

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(request))),
    );
    let audit = process_with_audit(
        &mut engine,
        account_event_order_response(0, 2, Side::Buy, 1.0, 0.0),
    );
    assert_eq!(
        engine.time(),
        time_plus_days(STARTING_TIMESTAMP, 2),
        "the answer moved the clock to the deadline"
    );
    assert!(in_flight_overdue(audit).is_empty());

    let audit = process_with_audit(&mut engine, market_event_trade(30, 0, dec!(50_000)));
    assert!(in_flight_overdue(audit).is_empty());
}

/// With no deadline for the exchange, nothing is ever flagged.
#[test]
fn test_in_flight_deadline_absent_flags_nothing() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            InstrumentIndex(0),
            "stranded",
        )))),
    );
    let audit = process_with_audit(&mut engine, market_event_trade(365, 0, dec!(50_000)));
    assert!(in_flight_overdue(audit).is_empty());
}

/// A restored engine keeps no record of earlier checks, so it flags an order its state restores
/// already overdue once more, then not again.
#[test]
fn test_in_flight_deadline_reflags_once_after_restore() {
    let (mut engine, _execution_rx) = engine_with_two_day_deadline();
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            InstrumentIndex(0),
            "stranded",
        )))),
    );
    let audit = process_with_audit(&mut engine, market_event_trade(2, 0, dec!(50_000)));
    assert_eq!(in_flight_overdue(audit).len(), 1);

    let (execution_tx, _restored_execution_rx) = mpsc_unbounded();
    let mut restored: TestEngine = Engine::new(
        engine.clock.clone(),
        engine.state.clone(),
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default().with(ExchangeIndex(0), TWO_DAYS),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    );

    let audit = process_with_audit(&mut restored, market_event_trade(3, 0, dec!(50_000)));
    assert_eq!(in_flight_overdue(audit).len(), 1, "flagged once more");
    let audit = process_with_audit(&mut restored, market_event_trade(4, 0, dec!(50_000)));
    assert!(in_flight_overdue(audit).is_empty(), "and only once");
}

/// A live-like clock whose wall time and instant the test sets apart, so its wall time can step
/// the way a host's clock can while its instant moves steadily on.
#[derive(Debug, Clone)]
struct SteppingClock(Arc<Mutex<(Timestamp, EngineInstant)>>);

impl SteppingClock {
    fn set(&self, time: Timestamp, instant_secs: u64) {
        *self.0.lock().unwrap() = (
            time,
            EngineInstant::from_elapsed(Duration::from_secs(instant_secs)),
        );
    }
}

impl EngineClock for SteppingClock {
    fn time(&self) -> Timestamp {
        self.0.lock().unwrap().0
    }

    fn instant(&self) -> EngineInstant {
        self.0.lock().unwrap().1
    }
}

impl<Event> Processor<&Event> for SteppingClock {
    type Audit = ();

    fn process(&mut self, _: &Event) -> Self::Audit {}
}

/// Under a clock whose wall time steps back and then jumps forward, an order is flagged exactly
/// when its deadline passes on the clock's instant, and stamped with the wall time it was sent at.
#[test]
fn test_in_flight_deadline_runs_on_the_instant_through_wall_clock_steps() {
    const DEADLINE: Duration = Duration::from_secs(10);
    let sent = time_plus_days(STARTING_TIMESTAMP, 10);
    let (engine, _execution_rx) = engine_with_two_day_deadline();
    let clock = SteppingClock(Arc::new(Mutex::new((
        sent,
        EngineInstant::from_elapsed(Duration::ZERO),
    ))));
    let (execution_tx, _stepping_execution_rx) = mpsc_unbounded();
    let mut engine = Engine::new(
        clock.clone(),
        engine.state,
        MultiExchangeTxMap::from_iter([(ExchangeId::BinanceSpot, Some(execution_tx))]),
        InFlightDeadlines::default().with(ExchangeIndex(0), DEADLINE),
        TestBuyAndHoldStrategy { id: strategy_id() },
        DefaultRiskManager::default(),
    );

    let audit = process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(open_request(
            InstrumentIndex(0),
            "stranded",
        )))),
    );
    assert!(in_flight_overdue(audit).is_empty());

    // The wall clock steps back an hour, five seconds on: a wall-time deadline would be an hour
    // and ten seconds away.
    clock.set(sent - SignedDuration::from_hours(1), 5);
    let audit = process_with_audit(&mut engine, market_event_trade(0, 0, dec!(50_000)));
    assert!(in_flight_overdue(audit).is_empty());

    // It jumps forward a day, nine seconds on: a wall-time deadline would have passed.
    clock.set(time_plus_days(sent, 1), 9);
    let audit = process_with_audit(&mut engine, market_event_trade(0, 0, dec!(50_000)));
    assert!(
        in_flight_overdue(audit).is_empty(),
        "nine seconds in flight"
    );

    clock.set(time_plus_days(sent, 1), 10);
    let audit = process_with_audit(&mut engine, market_event_trade(0, 0, dec!(50_000)));
    let overdue = in_flight_overdue(audit);
    assert_eq!(overdue.len(), 1, "{overdue:?}");
    assert_eq!(overdue[0].time_sent, sent);
    assert_eq!(overdue[0].elapsed, DEADLINE);

    clock.set(time_plus_days(sent, 9), 11);
    let audit = process_with_audit(&mut engine, market_event_trade(0, 0, dec!(50_000)));
    assert!(in_flight_overdue(audit).is_empty(), "flagged once");
}

/// An open the `ExecutionManager` timed out may still have reached the venue. The engine keeps it
/// in flight, and when the venue reports it open, tracks it: routes its fills, ignores a lookup's
/// late conclusion that the venue does not know it, and cancels it on command.
#[test]
fn test_open_timed_out_by_the_manager_is_tracked_when_the_venue_reports_it() {
    use rustrade_execution::error::{ConnectivityError, NotPlacedReason, OrderError};

    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let instrument = InstrumentIndex(0);
    let cid = gen_cid(0);
    let mut request = open_request(instrument, "unused");
    request.key.cid = cid.clone();
    let tracked = |engine: &TestEngine| {
        engine
            .state
            .instruments
            .instrument_index(&instrument)
            .orders
            .get(&cid)
            .map(|order| order.state.clone())
    };

    let snapshot = account_event_snapshot(&engine.state.assets);
    process_with_audit(&mut engine, snapshot);
    process_with_audit(&mut engine, market_event_trade(0, 0, dec!(45_000)));
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(request.clone()))),
    );
    assert!(matches!(
        execution_rx.rx.try_recv(),
        Ok(ExecutionRequest::Open(_))
    ));

    // What `ExecutionManager::process_open_timeout` sends when no answer came in time.
    let timeout = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: request.key.clone(),
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state: OrderState::inactive(OrderError::Connectivity(ConnectivityError::Timeout)),
        }))),
    }));
    process_with_audit(&mut engine, timeout);
    assert!(
        matches!(tracked(&engine), Some(ActiveOrderState::OpenInFlight(_))),
        "the outcome is unknown, so the order stays in flight: {:?}",
        tracked(&engine)
    );
    assert!(engine.state.has_requests_in_flight());

    // The venue did place it, and reports it open, then a partial fill.
    process_with_audit(
        &mut engine,
        account_event_order_response(0, 1, Side::Buy, 1.0, 0.0),
    );
    assert!(
        matches!(tracked(&engine), Some(ActiveOrderState::Open(_))),
        "{:?}",
        tracked(&engine)
    );

    process_with_audit(
        &mut engine,
        account_event_trade(0, 2, Side::Buy, 45_000.0, 0.5),
    );
    let position = engine
        .state
        .instruments
        .instrument_index(&instrument)
        .position
        .positions
        .get(&PositionId::NETTING)
        .map(|position| position.quantity_abs);
    assert_eq!(position, Some(dec!(0.5)));

    // The manager's lookup concluded the order unknown to the venue, but too late: the venue has
    // reported it working since, so the order stays tracked and no rejection is counted.
    let never_placed = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: request.key.clone(),
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state: OrderState::inactive(OrderError::NotPlaced(NotPlacedReason::UnknownToVenue)),
        }))),
    }));
    process_with_audit(&mut engine, never_placed);
    assert!(
        matches!(tracked(&engine), Some(ActiveOrderState::Open(_))),
        "{:?}",
        tracked(&engine)
    );
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&instrument)
            .tear_sheet
            .orders_rejected,
        0
    );

    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::CancelOrders(InstrumentFilter::None)),
    );
    match execution_rx.rx.try_recv() {
        Ok(ExecutionRequest::Cancel(cancel)) => assert_eq!(cancel.key.cid, cid),
        other => panic!("expected a cancel of the live order, got {other:?}"),
    }
}

/// A reduce-only order's fill larger than the short it closes is cut, and the engine emits the
/// cut before the exit it causes. The audit replica, which never records the order request, cuts
/// the same fill from that output, so its positions and PnL stay the engine's. An order sent to
/// trade free base past the position is cut the same, and both count it as free base traded.
#[test]
fn test_reduce_only_fill_is_cut_and_the_replica_cuts_it_too() {
    for reduce_only in [ReduceOnly::Position, ReduceOnly::PositionAndFreeBase] {
        reduce_only_fill_is_cut_and_the_replica_cuts_it_too(reduce_only);
    }
}

fn reduce_only_fill_is_cut_and_the_replica_cuts_it_too(reduce_only: ReduceOnly) {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let instrument = InstrumentIndex(0);
    // A short of 1, opened by no order of the engine's.
    process_with_audit(
        &mut engine,
        account_event_trade(0, 1, Side::Sell, 20_000.0, 1.0),
    );

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);

    let mut repay = open_request(instrument, "repay");
    repay.state.reduce_only = reduce_only;
    repay.state.quantity = dec!(1.5);
    process_live_and_replica!(
        &mut engine,
        replica,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(repay)))
    );

    let fill = Trade::new(
        gen_trade_id(0),
        gen_order_id(0),
        instrument,
        strategy_id(),
        time_plus_days(STARTING_TIMESTAMP, 2),
        Side::Buy,
        dec!(20_000),
        dec!(1.5),
        None,
        asset_fees(0, dec!(30)),
    )
    .with_client_order_id(ClientOrderId::new("repay"));
    let outputs = process_live_and_replica!(
        &mut engine,
        replica,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::Trade(fill),
        }))
    );

    let outputs: Vec<_> = outputs.into_iter().collect();
    let [
        EngineOutput::ReduceOnlyCapped(capped),
        EngineOutput::FillBooked(booked),
        EngineOutput::PositionExit(exited),
    ] = outputs.as_slice()
    else {
        panic!("expected the cut, the fill booked, then the exit; got {outputs:?}");
    };
    // Booked as cut: 1 of the 1.5, with its share of the fee of 30.
    assert_eq!(booked.trade.quantity, dec!(1));
    assert_eq!(booked.trade.fees.fees_quote, Some(dec!(20)));
    assert_eq!(
        (booked.quantity_before, booked.quantity_after),
        (dec!(-1), dec!(0))
    );
    assert_eq!(capped.client_order_id, Some(ClientOrderId::new("repay")));
    let trades_free_base = reduce_only == ReduceOnly::PositionAndFreeBase;
    assert_eq!(
        (capped.reduce_only, capped.trades_free_base),
        (reduce_only, trades_free_base)
    );
    assert_eq!(
        (capped.held, capped.excess, capped.excess_value),
        (dec!(-1), dec!(0.5), dec!(10_000))
    );
    // The fee of 30 is split by the move of 1 out of 1.5.
    assert_eq!(capped.fees_unattributed, dec!(10));
    assert_eq!(exited.fees_exit.fees_quote, Some(dec!(20)));

    let live = engine.state.instruments.instrument_index(&instrument);
    assert!(live.position.positions.is_empty());
    let mirrored = replica
        .replica_engine_state()
        .instruments
        .instrument_index(&instrument);
    assert_eq!(mirrored.position, live.position);
    assert_eq!(mirrored.tear_sheet.pnl_returns, live.tear_sheet.pnl_returns);
    let (cut, free_base) = if trades_free_base {
        ((0, Decimal::ZERO), (1, dec!(10_000)))
    } else {
        ((1, dec!(10_000)), (0, Decimal::ZERO))
    };
    for sheet in [&live.tear_sheet, &mirrored.tear_sheet] {
        assert_eq!(
            (sheet.fills_reduce_only_capped, sheet.reduce_only_excess),
            cut,
            "{reduce_only:?}"
        );
        assert_eq!(
            (sheet.fills_free_base_traded, sheet.free_base_traded),
            free_base,
            "{reduce_only:?}"
        );
    }
}

/// A fill on `ETHBTC` whose fee is charged in USDT, a third asset there.
fn ethbtc_fill_with_usdt_fee(
    id: &str,
    order_id: &str,
    time_plus: u64,
    side: Side,
    price: Decimal,
) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            TradeId::new(id),
            OrderId::new(order_id),
            InstrumentIndex(1),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, time_plus),
            side,
            price,
            dec!(1),
            None,
            AssetFees::new(quote_asset_index(0), dec!(10), None),
        )),
    }))
}

/// A USDT fee on an `ETHBTC` fill is valued at the reciprocal of `BTCUSDT`'s price, reported
/// before the exit it reaches, and the audit replica, which replays the fill against the same
/// market data, values it the same.
#[test]
fn test_third_asset_fee_is_valued_reported_and_mirrored_by_the_replica() {
    use rustrade::engine::{
        audit::{context::EngineContext, state_replica::StateReplicaManager},
        state::fee::FeeConversionOutcome,
    };

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);

    process_live_and_replica!(&mut engine, replica, market_event_trade(1, 0, dec!(50_000)));
    let outputs: Vec<_> = process_live_and_replica!(
        &mut engine,
        replica,
        ethbtc_fill_with_usdt_fee("enter", "enter", 2, Side::Buy, dec!(0.05))
    )
    .into_iter()
    .collect();
    let [
        EngineOutput::FeeConversion(entered),
        EngineOutput::FillBooked(booked),
    ] = outputs.as_slice()
    else {
        panic!("expected the fee conversion, then the fill booked; got {outputs:?}");
    };
    // Booked with the value the engine gave its fee, which the trade reported did not have.
    assert_eq!(booked.trade.fees.fees_quote, Some(dec!(0.0002)));
    assert_eq!(
        entered.outcome,
        FeeConversionOutcome::Converted {
            pricing_instrument: InstrumentIndex(0),
            price: dec!(0.00002),
            fees_quote: dec!(0.0002),
        }
    );

    let outputs: Vec<_> = process_live_and_replica!(
        &mut engine,
        replica,
        ethbtc_fill_with_usdt_fee("exit", "exit", 3, Side::Sell, dec!(0.06))
    )
    .into_iter()
    .collect();
    let [
        EngineOutput::FeeConversion(exit_fee),
        EngineOutput::FillBooked(_),
        EngineOutput::PositionExit(exited),
    ] = outputs.as_slice()
    else {
        panic!("expected the fee conversion, the fill booked, then the exit; got {outputs:?}");
    };
    assert_eq!(exit_fee.trade_id, TradeId::new("exit"));
    // 0.01 BTC gained, less two fees of 10 USDT at 0.00002 BTC each.
    assert_eq!(exited.pnl_realised, dec!(0.0096));

    let live = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(1));
    let mirrored = replica
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(1));
    assert_eq!(mirrored, live);
}

/// A fill that arrives before its order's ack is valued on arrival and reported then, and keeps
/// that value when the ack replays it, though the price has moved since.
#[test]
fn test_hedging_pending_fill_keeps_the_fee_value_it_arrived_with() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine_with_oms(TradingState::Disabled, execution_tx, OmsMode::Hedging);
    let cid = ClientOrderId::new("cid-pending");
    let position_id = PositionId::new("leg-pending");
    let mut request = open_request(InstrumentIndex(1), "cid-pending");
    request.state.price = Some(dec!(0.05));
    request.state.position_id = Some(position_id.clone());
    engine.process(EngineEvent::Command(Command::SendOpenRequests(
        OneOrMany::One(request),
    )));

    process_with_audit(&mut engine, market_event_trade(1, 0, dec!(50_000)));
    let audit = process_with_audit(
        &mut engine,
        ethbtc_fill_with_usdt_fee("fill", "exch-pending", 2, Side::Buy, dec!(0.05)),
    );
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    let outputs: Vec<_> = audit.outputs.into_iter().collect();
    let [EngineOutput::FeeConversion(conversion)] = outputs.as_slice() else {
        panic!("expected the fee conversion on arrival; got {outputs:?}");
    };
    assert_eq!(conversion.outcome.fees_quote(), Some(dec!(0.0002)));
    assert_eq!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(1))
            .pending_fills
            .len(),
        1,
        "the fill waits for its ack"
    );

    process_with_audit(&mut engine, market_event_trade(3, 0, dec!(40_000)));
    let acked = process_with_audit(
        &mut engine,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                key: OrderKey {
                    exchange: ExchangeIndex(0),
                    instrument: InstrumentIndex(1),
                    strategy: strategy_id(),
                    cid,
                },
                side: Side::Buy,
                price: Some(dec!(0.05)),
                quantity: dec!(1),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                state: OrderState::active(Open {
                    id: VenueOrderId::Assigned(OrderId::new("exch-pending")),
                    time_exchange: time_plus_days(STARTING_TIMESTAMP, 3),
                    filled_quantity: dec!(0),
                }),
            }))),
        })),
    );

    let position = &engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(1))
        .position
        .positions[&position_id];
    assert_eq!(position.fees_enter.fees_quote, Some(dec!(0.0002)));

    // Booked by the ack, not on arrival, and still stamped with when it happened.
    let EngineAudit::Process(acked) = acked.event else {
        panic!("expected EngineAudit::Process");
    };
    let (booked, rest) = split_booked(acked.outputs);
    let [booked] = booked.as_slice() else {
        panic!("expected one booked fill, got {booked:?}");
    };
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(booked.position_id, position_id);
    assert_eq!(
        booked.trade.time_exchange,
        time_plus_days(STARTING_TIMESTAMP, 2)
    );
    assert_eq!(booked.trade.fees.fees_quote, Some(dec!(0.0002)));
}

/// Fills waiting for their order's venue id are booked when an account snapshot is what names it,
/// on the live engine and on its replica alike. A reduce-only one is cut on both, though the
/// replica never learns what its order was sent as.
#[test]
fn test_hedging_pending_fills_booked_by_an_account_snapshot_are_reported_and_mirrored() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let position_id = PositionId::new("leg");
    let close = OrderId::new("exch-close");
    // A long of 1, and an order closing it that awaits its ack, sent as `reduce_only` says.
    let holding_a_long_and_closing_it = |reduce_only| {
        let (execution_tx, execution_rx) = mpsc_unbounded();
        let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);
        let open = OrderId::new("exch-open");
        send_open_order_with_position_id(
            &mut engine,
            ClientOrderId::new("open"),
            position_id.clone(),
            Side::Buy,
            dec!(1_000),
            ReduceOnly::No,
        );
        send_order_ack(
            &mut engine,
            ClientOrderId::new("open"),
            open.clone(),
            Side::Buy,
        );
        send_fill(&mut engine, open, Side::Buy, dec!(1_000));
        send_open_order_with_position_id(
            &mut engine,
            ClientOrderId::new("close"),
            position_id.clone(),
            Side::Sell,
            dec!(1_200),
            reduce_only,
        );
        (engine, execution_rx)
    };
    let (mut engine, _execution_rx) = holding_a_long_and_closing_it(ReduceOnly::Position);
    // Seeded from a twin whose order was not reduce-only, so what the replica cuts, it learns from
    // the live engine's outputs alone.
    let (twin, _twin_rx) = holding_a_long_and_closing_it(ReduceOnly::No);
    let mut replica = StateReplicaManager::new(
        AuditTick {
            event: twin.state,
            context: EngineContext {
                time: STARTING_TIMESTAMP,
                sequence: Sequence(0),
            },
        },
        DummyAuditUpdates::default(),
    );

    // The close's fills, 1.5 in all against the long of 1, arrive before its ack.
    let part = |id: &str, quantity| {
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::Trade(Trade::new(
                TradeId::new(id),
                close.clone(),
                InstrumentIndex(0),
                strategy_id(),
                time_plus_days(STARTING_TIMESTAMP, 3),
                Side::Sell,
                dec!(1_200),
                quantity,
                None,
                asset_fees(0, Decimal::ZERO),
            )),
        }))
    };
    for fill in [part("first", dec!(0.4)), part("second", dec!(1.1))] {
        let outputs = process_live_and_replica!(&mut engine, replica, fill);
        assert!(outputs.is_empty(), "parked, not booked: {outputs:?}");
    }

    let listed = OrderReport::state_only(Order {
        key: OrderKey {
            exchange: ExchangeIndex(0),
            instrument: InstrumentIndex(0),
            strategy: strategy_id(),
            cid: ClientOrderId::new("close"),
        },
        side: Side::Sell,
        price: Some(dec!(1_200)),
        quantity: dec!(1),
        kind: OrderKind::Limit,
        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
        state: OrderState::active(Open {
            id: VenueOrderId::Assigned(close.clone()),
            time_exchange: time_plus_days(STARTING_TIMESTAMP, 3),
            filled_quantity: dec!(0),
        }),
    });
    let outputs = process_live_and_replica!(
        &mut engine,
        replica,
        EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::Snapshot(AccountSnapshot {
                exchange: ExchangeIndex(0),
                balances: vec![],
                instruments: vec![InstrumentAccountSnapshot::new(
                    InstrumentIndex(0),
                    vec![listed],
                    false,
                    PositionReport::Unreported,
                    None,
                )],
            }),
        }))
    );

    let (booked, rest) = split_booked(outputs);
    let moves: Vec<_> = booked
        .iter()
        .map(|fill| {
            assert_eq!(fill.position_id, position_id);
            (
                fill.trade.id.0.as_str(),
                fill.trade.quantity,
                fill.quantity_before,
                fill.quantity_after,
            )
        })
        .collect();
    assert_eq!(
        moves,
        [
            ("first", dec!(0.4), dec!(1), dec!(0.6)),
            ("second", dec!(0.6), dec!(0.6), dec!(0)),
        ]
    );
    let [
        EngineOutput::ReduceOnlyCapped(capped),
        EngineOutput::PositionExit(exited),
    ] = rest.as_slice()
    else {
        panic!("expected the second fill's cut and the exit; got {rest:?}");
    };
    assert_eq!(capped.trade_id, TradeId::new("second"));
    assert_eq!(exited.pnl_realised, dec!(200));

    let live = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    let mirrored = replica
        .replica_engine_state()
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(live.position.positions.is_empty());
    assert_eq!(mirrored.position, live.position);
    assert_eq!(mirrored.tear_sheet, live.tear_sheet);
}

// ---------------------------------------------------------------------------
// ExpiryHandling::Engine(LongOptionExpiry::Lapse)
// ---------------------------------------------------------------------------

/// Make the engine settle instrument index 0 with long options lapsing.
fn lapse_long_options<Strategy>(engine: &mut TestEngine<Strategy>) {
    engine
        .state
        .instruments
        .instrument_index_mut(&InstrumentIndex(0))
        .expiry_handling = ExpiryHandling::Engine(LongOptionExpiry::Lapse);
}

/// Open a position with its own `position_id` in a Hedging engine, filled at `price`.
fn open_hedged_option_position(engine: &mut TestEngine, leg: &str, side: Side, price: Decimal) {
    let cid = ClientOrderId::new(format!("cid-{leg}"));
    let exchange_order_id = OrderId::new(format!("exch-{leg}"));
    send_open_order_with_position_id(
        engine,
        cid.clone(),
        PositionId::new(leg),
        side,
        price,
        ReduceOnly::No,
    );
    send_order_ack(engine, cid, exchange_order_id.clone(), side);
    send_fill(engine, exchange_order_id, side, price);
}

/// A long call in the money lapses: it settles at zero, not at its intrinsic value, losing the
/// premium paid.
#[test]
fn test_contract_expiry_lapse_long_itm_call_settles_at_zero() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    // Intrinsic would be 55_000 - 50_000 = 5_000.
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_option_position(&mut engine, dec!(2), dec!(1_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].side, Side::Buy);
    assert_eq!(exited[0].price_exit, Some(Decimal::ZERO));
    assert_eq!(exited[0].pnl_realised, dec!(-2_000));
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(state.position.positions.is_empty());
    assert!(state.expiration_processed);
}

/// A lapsing long needs no underlying price, so it settles even when none has arrived.
#[test]
fn test_contract_expiry_lapse_long_needs_no_underlying_price() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    // No spot price is sent.
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].price_exit, Some(Decimal::ZERO));
    assert_eq!(exited[0].pnl_realised, dec!(-1_000));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

/// A short call in the money still settles at its intrinsic value when longs lapse: the short
/// stands in for assignment.
#[test]
fn test_contract_expiry_lapse_short_itm_call_settles_at_intrinsic() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_option_position_side(&mut engine, Side::Sell, dec!(1), dec!(2_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].side, Side::Sell);
    assert_eq!(exited[0].price_exit, Some(dec!(5_000)));
    // Sold at 2_000, bought back at the 5_000 intrinsic.
    assert_eq!(exited[0].pnl_realised, dec!(-3_000));
}

/// A short still needs the underlying price when longs lapse. Without it nothing settles, and the
/// expiry stays retryable.
#[test]
fn test_contract_expiry_lapse_short_without_price_is_not_settled() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    open_option_position_side(&mut engine, Side::Sell, dec!(1), dec!(2_000));

    let outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
        engine.process_contract_expiry(&InstrumentIndex(0));

    assert_eq!(
        outputs,
        vec![EngineOutput::ContractExpiryNotSettled {
            instrument: InstrumentIndex(0),
            reason: ContractExpiryNotSettledReason::SettlementPriceUnavailable,
        }]
    );
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(state.position.positions.len(), 1);
    assert!(!state.expiration_processed);
}

/// In Hedging mode each position settles by its own side: the long lapses at zero and the short
/// settles at intrinsic.
#[test]
fn test_contract_expiry_lapse_hedging_long_and_short() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    send_spot_price(&mut engine, 1, dec!(55_000));
    open_hedged_option_position(&mut engine, "long-leg", Side::Buy, dec!(2_000));
    open_hedged_option_position(&mut engine, "short-leg", Side::Sell, dec!(3_000));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 2);
    let exit = |leg: &str| {
        exited
            .iter()
            .find(|exit| exit.position_id == PositionId::new(leg))
            .unwrap()
    };
    assert_eq!(exit("long-leg").price_exit, Some(Decimal::ZERO));
    assert_eq!(exit("long-leg").pnl_realised, dec!(-2_000));
    assert_eq!(exit("short-leg").price_exit, Some(dec!(5_000)));
    assert_eq!(exit("short-leg").pnl_realised, dec!(-2_000));
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert!(state.position.positions.is_empty());
    assert!(state.expiration_processed);
}

/// With a long and a short open and no underlying price, neither settles: the expiry is not
/// settled in part.
#[test]
fn test_contract_expiry_lapse_hedging_without_price_settles_nothing() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_hedging_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    open_hedged_option_position(&mut engine, "long-leg", Side::Buy, dec!(2_000));
    open_hedged_option_position(&mut engine, "short-leg", Side::Sell, dec!(3_000));

    let outputs: Vec<EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>> =
        engine.process_contract_expiry(&InstrumentIndex(0));

    assert_eq!(
        outputs,
        vec![EngineOutput::ContractExpiryNotSettled {
            instrument: InstrumentIndex(0),
            reason: ContractExpiryNotSettledReason::SettlementPriceUnavailable,
        }]
    );
    let state = engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0));
    assert_eq!(state.position.positions.len(), 2);
    assert!(!state.expiration_processed);
}

/// `Lapse` concerns options only: a long future still settles at its own last price.
#[test]
fn test_contract_expiry_lapse_leaves_a_future_at_its_last_price() {
    let expiry = "2030-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_single_kind_engine(
        InstrumentKind::Future(FutureContract {
            contract_size: dec!(1),
            settlement_asset: Asset::from("usd"),
            expiry,
        }),
        execution_tx,
    );
    lapse_long_options(&mut engine);
    open_option_position(&mut engine, dec!(2), dec!(1_000));
    send_spot_price(&mut engine, 0, dec!(1_100));

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].price_exit, Some(dec!(1_100)));
    assert_eq!(exited[0].pnl_realised, dec!(200));
}

/// The audit replica follows a lapse settled with no underlying price: the position is removed
/// and the instrument marked processed on both sides.
#[test]
fn test_contract_expiry_replica_parity_lapse_without_price() {
    use rustrade::engine::audit::{context::EngineContext, state_replica::StateReplicaManager};

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_option_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    open_option_position(&mut engine, dec!(1), dec!(1_000));

    let seed_tick: AuditTick<_, EngineContext> = AuditTick {
        event: engine.state.clone(),
        context: EngineContext {
            time: STARTING_TIMESTAMP,
            sequence: Sequence(0),
        },
    };
    let dummy_updates: DummyAuditUpdates = std::iter::empty();
    let mut replica = StateReplicaManager::new(seed_tick, dummy_updates);
    let option = InstrumentIndex(0);

    process_live_and_replica!(&mut engine, replica, EngineEvent::ContractExpiry(option));

    let live = engine.state.instruments.instrument_index(&option);
    assert!(live.position.positions.is_empty());
    assert!(live.expiration_processed);
    assert_eq!(
        replica
            .replica_engine_state()
            .instruments
            .instrument_index(&option),
        live
    );
}

/// Lapsing longs need no underlying price, so an ambiguous underlying does not stop them settling.
/// A short on the same underlying would still be refused as `AmbiguousUnderlying`.
#[test]
fn test_contract_expiry_lapse_long_ignores_an_ambiguous_underlying() {
    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_ambiguous_underlying_engine(TradingState::Disabled, execution_tx);
    lapse_long_options(&mut engine);
    engine.process(market_event_trade(1, 0, dec!(1200)));
    engine.process(market_event_trade(1, 1, dec!(60_000)));
    engine.process(market_event_trade(1, 2, dec!(55_000)));
    open_position_on(&mut engine, 0, Side::Buy, dec!(1_000), dec!(2), "opt-open");

    let exited = expiry_exits(engine.process_contract_expiry(&InstrumentIndex(0)));

    assert_eq!(exited.len(), 1);
    assert_eq!(exited[0].price_exit, Some(Decimal::ZERO));
    assert!(
        engine
            .state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .expiration_processed
    );
}

// ---------------------------------------------------------------------------
// Order deadlines: `RequestOpen::cancel_after` running out
// ---------------------------------------------------------------------------

/// The account event a driver sends when the `cancel_after` of the order `cid` on btc_usdt runs
/// out at day `day`.
fn order_deadline_event(cid: ClientOrderId, day: u64) -> EngineEvent<DataKind> {
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderDeadline(
            rustrade_execution::order::deadline::OrderDeadline::new(
                OrderKey {
                    exchange: ExchangeIndex(0),
                    instrument: InstrumentIndex(0),
                    strategy: strategy_id(),
                    cid,
                },
                time_plus_days(STARTING_TIMESTAMP, day),
            ),
        ),
    }))
}

/// The order deadline outputs among `audit`'s outputs.
fn order_deadline_outputs(
    audit: AuditTick<
        EngineAudit<
            EngineEvent<DataKind>,
            EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>,
        >,
    >,
) -> Vec<rustrade::engine::order_deadline::OrderDeadlineOutput> {
    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    audit
        .outputs
        .into_iter()
        .filter_map(|output| match output {
            EngineOutput::OrderDeadline(output) => Some(output),
            _ => None,
        })
        .collect()
}

/// The cancels the engine has sent since this was last called.
fn cancels_sent(execution_rx: &mut UnboundedRx<ExecutionRequest>) -> Vec<OrderRequestCancel> {
    std::iter::from_fn(|| execution_rx.rx.try_recv().ok())
        .filter_map(|request| match request {
            ExecutionRequest::Cancel(cancel) => Some(cancel),
            _ => None,
        })
        .collect()
}

/// An engine holding the btc_usdt limit buy `gen_cid(0)`, sent at day 0 and, when `acknowledged`,
/// open at the venue since day 1 under `gen_order_id(0)`. Its open request has been read off the
/// returned receiver.
fn engine_with_working_order(acknowledged: bool) -> (TestEngine, UnboundedRx<ExecutionRequest>) {
    let (execution_tx, mut execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let mut request = open_request(InstrumentIndex(0), "unused");
    request.key.cid = gen_cid(0);
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendOpenRequests(OneOrMany::One(request))),
    );
    if acknowledged {
        process_with_audit(
            &mut engine,
            account_event_order_response(0, 1, Side::Buy, 1.0, 0.0),
        );
    }
    assert!(cancels_sent(&mut execution_rx).is_empty());
    (engine, execution_rx)
}

fn tracked_order_state(engine: &TestEngine, cid: &ClientOrderId) -> Option<ActiveOrderState> {
    engine
        .state
        .instruments
        .instrument_index(&InstrumentIndex(0))
        .orders
        .get(cid)
        .map(|order| order.state.clone())
}

/// A deadline on a working order sends one ordinary cancel, by the venue's order id, with trading
/// disabled, and reports it. The deadline moves the engine's clock to it.
#[test]
fn test_order_deadline_cancels_a_working_order() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(true);

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 2));

    assert_eq!(engine.time(), time_plus_days(STARTING_TIMESTAMP, 2));
    let outputs = order_deadline_outputs(audit);
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    let OrderDeadlineOutput::Cancel(cancel) = &outputs[0] else {
        panic!("expected a cancel: {outputs:?}");
    };
    assert!(cancel.errors.is_none(), "{cancel:?}");
    let sent = cancels_sent(&mut execution_rx);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].key.cid, gen_cid(0));
    assert_eq!(
        sent[0].state.id,
        Some(VenueOrderId::Assigned(gen_order_id(0)))
    );
    assert_eq!(cancel.sent_iter().cloned().collect::<Vec<_>>(), sent);
    assert!(matches!(
        tracked_order_state(&engine, &gen_cid(0)),
        Some(ActiveOrderState::CancelInFlight(_))
    ));
}

/// A deadline's cancel that cannot reach the execution link reports that unrecoverable error in
/// the audit's errors, as a strategy's cancel does, so the engine stops.
#[test]
fn test_order_deadline_cancel_on_a_closed_execution_link_is_an_audit_error() {
    let (mut engine, execution_rx) = engine_with_working_order(true);
    drop(execution_rx);

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 2));

    let EngineAudit::Process(audit) = audit.event else {
        panic!("expected EngineAudit::Process");
    };
    let errors = audit.errors.into_iter().collect::<Vec<_>>();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        matches!(
            errors[0],
            UnrecoverableEngineError::ExecutionChannelTerminated(_)
        ),
        "{errors:?}"
    );
}

/// A deadline reached before the venue acknowledged the open sends nothing then, and cancels the
/// order on the event that acknowledges it, once.
#[test]
fn test_order_deadline_on_an_unacknowledged_open_cancels_it_on_the_ack() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(false);

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 1));
    assert!(matches!(
        order_deadline_outputs(audit).as_slice(),
        [OrderDeadlineOutput::AwaitingAck(key)] if key.cid == gen_cid(0)
    ));
    assert!(cancels_sent(&mut execution_rx).is_empty());

    let audit = process_with_audit(
        &mut engine,
        account_event_order_response(0, 2, Side::Buy, 1.0, 0.0),
    );
    let outputs = order_deadline_outputs(audit);
    assert!(
        matches!(outputs.as_slice(), [OrderDeadlineOutput::Cancel(cancel)] if !cancel.sent.is_none()),
        "{outputs:?}"
    );
    let sent = cancels_sent(&mut execution_rx);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        sent[0].state.id,
        Some(VenueOrderId::Assigned(gen_order_id(0)))
    );

    let audit = process_with_audit(&mut engine, market_event_trade(3, 0, dec!(50_000)));
    assert!(order_deadline_outputs(audit).is_empty());
    assert!(cancels_sent(&mut execution_rx).is_empty());
}

/// An unacknowledged open the venue then refuses is dropped: nothing is ever cancelled.
#[test]
fn test_order_deadline_on_an_open_the_venue_refuses_sends_nothing() {
    let (mut engine, mut execution_rx) = engine_with_working_order(false);
    process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 1));

    let refused = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid: gen_cid(0),
            },
            side: Side::Buy,
            price: Some(dec!(45_000)),
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                ApiError::OrderRejected("refused".into()),
            ))),
        }))),
    }));
    let audit = process_with_audit(&mut engine, refused);
    assert!(order_deadline_outputs(audit).is_empty());
    assert_eq!(tracked_order_state(&engine, &gen_cid(0)), None);

    let audit = process_with_audit(&mut engine, market_event_trade(3, 0, dec!(50_000)));
    assert!(order_deadline_outputs(audit).is_empty());
    assert!(cancels_sent(&mut execution_rx).is_empty());
}

/// A deadline on an order already being cancelled sends nothing, and if that cancel fails the
/// order is left working: a deadline sends at most one cancel. One on an order the engine does
/// not track sends nothing either. Each is reported.
#[test]
fn test_order_deadline_leaves_a_cancelling_or_untracked_order_alone() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(true);
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendCancelRequests(OneOrMany::One(cancel_request(
            InstrumentIndex(0),
            gen_cid(0).0.as_str(),
        )))),
    );
    assert_eq!(cancels_sent(&mut execution_rx).len(), 1);

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 2));
    let outputs = order_deadline_outputs(audit);
    assert!(
        matches!(
            outputs.as_slice(),
            [OrderDeadlineOutput::AlreadyCancelling(key)] if key.cid == gen_cid(0)
        ),
        "{outputs:?} {:?}",
        tracked_order_state(&engine, &gen_cid(0))
    );

    // The strategy's cancel fails, so the order is working again.
    let failed = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::OrderCancelled(OrderResponseCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: strategy_id(),
                cid: gen_cid(0),
            },
            state: Err(OrderError::Rejected(ApiError::OrderRejected("busy".into()))),
        }),
    }));
    process_with_audit(&mut engine, failed);
    assert!(matches!(
        tracked_order_state(&engine, &gen_cid(0)),
        Some(ActiveOrderState::Open(_))
    ));
    let audit = process_with_audit(&mut engine, market_event_trade(3, 0, dec!(50_000)));
    assert!(order_deadline_outputs(audit).is_empty());
    assert!(cancels_sent(&mut execution_rx).is_empty());

    let audit = process_with_audit(
        &mut engine,
        order_deadline_event(ClientOrderId::new("unknown"), 4),
    );
    assert!(matches!(
        order_deadline_outputs(audit).as_slice(),
        [OrderDeadlineOutput::NotTracked(key)] if key.cid == ClientOrderId::new("unknown")
    ));
    assert!(cancels_sent(&mut execution_rx).is_empty());
}

/// Start a drain on `engine`, and read the drain request off `execution_rx`.
fn start_drain(engine: &mut TestEngine, execution_rx: &mut UnboundedRx<ExecutionRequest>) {
    process_with_audit(
        engine,
        EngineEvent::Shutdown(rustrade::shutdown::Shutdown::AfterDrain),
    );
    let drained = std::iter::from_fn(|| execution_rx.rx.try_recv().ok()).collect::<Vec<_>>();
    assert!(
        matches!(drained.as_slice(), [ExecutionRequest::Drain]),
        "{drained:?}"
    );
}

/// A deadline that reaches a draining engine is reported and sends nothing: the driver accepts no
/// more requests, so a cancel could not reach the venue.
#[test]
fn test_order_deadline_during_a_drain_sends_nothing() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(true);
    start_drain(&mut engine, &mut execution_rx);

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 2));

    assert!(matches!(
        order_deadline_outputs(audit).as_slice(),
        [OrderDeadlineOutput::Draining(key)] if key.cid == gen_cid(0)
    ));
    assert!(cancels_sent(&mut execution_rx).is_empty());
    assert!(matches!(
        tracked_order_state(&engine, &gen_cid(0)),
        Some(ActiveOrderState::Open(_))
    ));
}

/// A drain drops an open held for its acknowledgement: acknowledged during the drain, it is not
/// cancelled.
#[test]
fn test_order_deadline_awaiting_ack_is_dropped_by_a_drain() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(false);
    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 1));
    assert!(matches!(
        order_deadline_outputs(audit).as_slice(),
        [OrderDeadlineOutput::AwaitingAck(_)]
    ));
    start_drain(&mut engine, &mut execution_rx);

    let audit = process_with_audit(
        &mut engine,
        account_event_order_response(0, 1, Side::Buy, 1.0, 0.0),
    );

    assert!(order_deadline_outputs(audit).is_empty());
    assert!(cancels_sent(&mut execution_rx).is_empty());
    assert!(matches!(
        tracked_order_state(&engine, &gen_cid(0)),
        Some(ActiveOrderState::Open(_))
    ));
}

/// A deadline comes from the driver's own timer, an order's answer does not travel on the account
/// stream, and missed fills are read before it is back in step. None shows that the stream is up,
/// and neither does a balance. Only a snapshot does.
#[test]
fn test_only_a_snapshot_marks_the_account_link_healthy() {
    for event in [
        order_deadline_event(gen_cid(0), 1),
        account_event_order_response(0, 1, Side::Buy, 1.0, 0.0),
        account_event_trade(0, 1, Side::Buy, 100.0, 1.0),
        account_event_balance(0, 1, 10.0, 10.0),
    ] {
        let (execution_tx, _execution_rx) = mpsc_unbounded();
        let mut engine = build_engine(TradingState::Disabled, execution_tx);
        let account = |engine: &TestEngine| {
            engine
                .state
                .connectivity
                .connectivity(&ExchangeId::BinanceSpot)
                .account()
        };
        assert_eq!(account(&engine), Health::Reconnecting);

        process_with_audit(&mut engine, event.clone());
        assert_eq!(account(&engine), Health::Reconnecting, "{event:?}");

        let snapshot = account_event_snapshot(&engine.state.assets);
        process_with_audit(&mut engine, snapshot);
        assert_eq!(account(&engine), Health::Healthy);
    }
}

/// A deadline on an order with an amend in flight cancels it at once, by the id the venue last
/// gave it.
#[test]
fn test_order_deadline_cancels_an_order_being_amended() {
    use rustrade::engine::order_deadline::OrderDeadlineOutput;
    let (mut engine, mut execution_rx) = engine_with_working_order(true);
    let key = OrderKey {
        exchange: ExchangeIndex(0),
        instrument: InstrumentIndex(0),
        strategy: strategy_id(),
        cid: gen_cid(0),
    };
    process_with_audit(
        &mut engine,
        EngineEvent::Command(Command::SendAmendRequests(OneOrMany::One(OrderAmend {
            key,
            state: AmendPatch::default().with_price(dec!(44_000)),
        }))),
    );
    assert!(matches!(
        tracked_order_state(&engine, &gen_cid(0)),
        Some(ActiveOrderState::AmendInFlight(_))
    ));

    let audit = process_with_audit(&mut engine, order_deadline_event(gen_cid(0), 2));

    assert!(matches!(
        order_deadline_outputs(audit).as_slice(),
        [OrderDeadlineOutput::Cancel(_)]
    ));
    let sent = cancels_sent(&mut execution_rx);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        sent[0].state.id,
        Some(VenueOrderId::Assigned(gen_order_id(0)))
    );
}

/// Counts the WARNs `rustrade::engine::state::fee` logs that reach it.
struct FeeWarnings(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for FeeWarnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let metadata = event.metadata();
        if *metadata.level() == tracing::Level::WARN
            && metadata.module_path() == Some("rustrade::engine::state::fee")
        {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// How the replica is given the engine's audit.
#[derive(Clone, Copy, Debug)]
enum Replay {
    /// Through `StateReplicaManager::run`.
    Run,
    /// By calling `StateReplicaManager::update_from_event` directly.
    Direct,
}

/// The fee WARNs that reach the subscriber while the engine applies a fill whose ETH fee nothing
/// values (ETH pairs only with BTC, the fill is on BTCUSDT), and then while a
/// `StateReplicaManager` replays it. `env_filter` is an `EnvFilter` directive placed in front, and
/// `dedup` adds the `ReplicaLogFilter`.
fn fee_warnings_with_a_replica(env_filter: Option<&str>, dedup: bool, replay: Replay) -> usize {
    use rustrade::engine::audit::{Auditor, ProcessAudit, state_replica::StateReplicaManager};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tracing_subscriber::Layer;

    let (execution_tx, _execution_rx) = mpsc_unbounded();
    let mut engine = build_engine(TradingState::Disabled, execution_tx);
    let seed = <TestEngine as Auditor<
        EngineAudit<
            EngineEvent<DataKind>,
            EngineOutput<OnTradingDisabledOutput, OnDisconnectOutput>,
        >,
    >>::audit_snapshot(&mut engine);
    let fill = EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex(0),
        kind: AccountEventKind::Trade(Trade::new(
            gen_trade_id(0),
            gen_order_id(0),
            InstrumentIndex(0),
            strategy_id(),
            time_plus_days(STARTING_TIMESTAMP, 1),
            Side::Buy,
            dec!(50000),
            dec!(0.1),
            None,
            AssetFees::new(AssetIndex(1), dec!(0.001), None),
        )),
    }));

    let count = Arc::new(AtomicUsize::new(0));
    // `Layer::and_then` by path: `Option`'s own `and_then` would shadow it.
    let layer = Layer::and_then(
        Layer::and_then(
            env_filter.map(tracing_subscriber::EnvFilter::new),
            dedup.then_some(rustrade::logging::ReplicaLogFilter),
        ),
        FeeWarnings(Arc::clone(&count)),
    );
    rustrade_instrument::test_utils::logs::with_layer(layer, || {
        let audit = process_with_audit(&mut engine, fill);
        match replay {
            Replay::Run => {
                StateReplicaManager::new(seed, std::iter::once(audit))
                    .run()
                    .unwrap();
            }
            Replay::Direct => {
                let EngineAudit::Process(ProcessAudit { event, outputs, .. }) = audit.event else {
                    panic!("the fill should be audited as processed");
                };
                let no_updates: DummyAuditUpdates = std::iter::empty();
                StateReplicaManager::new(seed, no_updates).update_from_event(event, &outputs);
            }
        }
    });
    count.load(Ordering::Relaxed)
}

/// A `StateReplicaManager` applies each fill through the same path as the engine, so it logs the
/// engine's fee WARN again; the `ReplicaLogFilter` drops its copy. It does so under a level filter
/// that excludes the replica's INFO span and under a filter naming only another target, both of
/// which disable that span, and when the replica is updated directly rather than through `run`.
#[test]
fn test_state_replica_fee_warning_is_written_once_behind_the_replica_log_filter() {
    for replay in [Replay::Run, Replay::Direct] {
        assert_eq!(
            fee_warnings_with_a_replica(None, false, replay),
            2,
            "{replay:?}"
        );
        for env_filter in [None, Some("warn"), Some("rustrade::engine::state=debug")] {
            assert_eq!(
                fee_warnings_with_a_replica(env_filter, true, replay),
                1,
                "{replay:?} {env_filter:?}"
            );
        }
    }
}
