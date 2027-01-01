#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! A paper venue books what a backtest of the same venue books.
//!
//! One scripted session runs twice. The paper run goes through everything a live setup uses: a
//! market stream wrapped by `PaperMarketFeed::tap`, a venue added with
//! `ExecutionBuilder::add_paper`, its `ExecutionManager`, and requests sent on the execution
//! channel, all on tokio's paused clock with a `TokioClock`. The reference run steps the
//! market-driven `SimulatedVenue` a backtest uses through the same script by hand, booking each
//! request its `to_venue` leg after it was sent, as `SimRunner` does.
//!
//! The script covers a limit order resting and then filled by the market, a market order whose
//! price moves while it is on its way to the venue, and an order expiring at its deadline with no
//! market event or request to move the clock. Both runs must book the same fills and the same
//! expiry, at the same instants.

use futures::StreamExt;
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    EngineEvent,
    engine::{
        Processor,
        clock::{EngineClock, TokioClock},
        execution_tx::ExecutionTxMap,
        state::{
            EngineState,
            global::DefaultGlobalData,
            instrument::data::DefaultInstrumentMarketData,
            position::{EngineCheckpoint, PositionSeed},
        },
    },
    execution::{
        Execution,
        builder::{ExecutionBuild, ExecutionBuilder},
        paper::{PaperMarketFeed, PaperOptions, PaperVenue},
        request::ExecutionRequest,
        sim::VenueMarketUpdate,
    },
    risk::DefaultRiskManager,
    shutdown::AsyncShutdown,
    strategy::DefaultStrategy,
    system::builder::{SystemArgs, SystemBuilder},
};
use rustrade_data::{
    books::Level,
    event::{DataKind, MarketEvent},
    streams::reconnect,
    subscription::{book::OrderBookL1, candle::Candle, trade::PublicTrade},
};
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot,
    balance::{AssetBalance, Balance},
    client::mock::{MockExecutionConfig, SplitConfig},
    corporate_action::VenueCorporateAction,
    error::{ApiError, ClientError, ConnectivityError, UnindexedClientError},
    exchange::mock::{CorporateActionResponse, SimulatedVenue},
    fee::{FeeModelConfig, PercentageFeeModel},
    margin::{MarginEffect, SpotMarginConfig},
    market::MarketObservation,
    order::{
        OrderEvent, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::RequestOpen,
        state::{InactiveOrderState, OrderState},
    },
};
use rustrade_instrument::{
    Side, Underlying,
    asset::{
        AssetIndex,
        name::{AssetNameExchange, AssetNameInternal},
    },
    corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::{
            InstrumentKind,
            option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
        },
        name::InstrumentNameExchange,
        quote::InstrumentQuoteAsset,
    },
    test_utils::instrument,
};
use rustrade_integration::channel::Tx;
use std::time::Duration;

const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;
const LATENCY_MS: u64 = 100;

/// The session's start. Everything in the script is an offset from it, in milliseconds, late
/// enough that the manager has finished opening the account before the first event.
fn start() -> Timestamp {
    Timestamp::from_second(1_700_000_000).unwrap()
}

fn at(offset_ms: i64) -> Timestamp {
    start() + SignedDuration::from_millis(offset_ms)
}

/// One scripted input, at its offset from the start.
enum Step {
    /// A trade printed at this price.
    Trade(Decimal),
    /// The client sends this order. Boxed: a request is several times a price's size.
    Order(Box<RequestOpen>, &'static str),
}

fn script() -> Vec<(i64, Step)> {
    let expiry = at(6_000);
    vec![
        (1_000, Step::Trade(dec!(100))),
        // Rests below the market, then fills when the market trades through it.
        (
            1_500,
            Step::Order(Box::new(limit(Side::Buy, dec!(1), dec!(97), gtc())), "rest"),
        ),
        (2_000, Step::Trade(dec!(98))),
        (3_000, Step::Trade(dec!(95))),
        // Sent at 95, reaches the venue at 3_550, after the market has moved to 96.
        (
            3_500,
            Step::Order(Box::new(market(Side::Buy, dec!(1))), "market"),
        ),
        (3_520, Step::Trade(dec!(96))),
        (4_000, Step::Trade(dec!(101))),
        // Rests above the market until its deadline, with nothing arriving after it.
        (
            4_500,
            Step::Order(
                Box::new(limit(
                    Side::Sell,
                    dec!(1),
                    dec!(110),
                    TimeInForce::GoodTillDate { expiry },
                )),
                "expires",
            ),
        ),
    ]
}

fn gtc() -> TimeInForce {
    TimeInForce::GoodUntilCancelled { post_only: false }
}

fn limit(side: Side, quantity: Decimal, price: Decimal, time_in_force: TimeInForce) -> RequestOpen {
    RequestOpen::new(side, Some(price), quantity, OrderKind::Limit, time_in_force)
}

fn market(side: Side, quantity: Decimal) -> RequestOpen {
    RequestOpen::new(
        side,
        None,
        quantity,
        OrderKind::Market,
        TimeInForce::ImmediateOrCancel,
    )
}

fn trade_event(offset_ms: i64, price: Decimal) -> MarketEvent<InstrumentIndex, DataKind> {
    MarketEvent {
        time_exchange: at(offset_ms),
        time_received: at(offset_ms),
        exchange: EXCHANGE,
        instrument: InstrumentIndex(0),
        kind: DataKind::Trade(PublicTrade {
            id: offset_ms.to_string().into(),
            price,
            amount: dec!(1),
            side: None,
        }),
    }
}

fn instruments() -> IndexedInstruments {
    IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")])
}

fn funded(asset: &str, amount: Decimal) -> AssetBalance<AssetNameExchange> {
    AssetBalance {
        asset: AssetNameExchange::new(asset),
        balance: Balance::new(amount, amount),
        time_exchange: start(),
    }
}

fn config() -> MockExecutionConfig {
    MockExecutionConfig::new(
        EXCHANGE,
        AccountSnapshot {
            exchange: EXCHANGE,
            balances: vec![funded("btc", dec!(10)), funded("usdt", dec!(100_000))],
            instruments: vec![],
        },
        rustrade_execution::client::mock::VenueLatency::round_trip(
            std::time::Duration::from_millis(LATENCY_MS),
        ),
    )
    .with_fee_model(FeeModelConfig::Percentage(PercentageFeeModel::new(dec!(
        0.001
    ))))
}

/// What both runs must agree on: each fill, and each expiry, with its instant.
#[derive(Debug, PartialEq)]
enum Booked {
    Fill {
        order: OrderId,
        time: Timestamp,
        side: Side,
        price: Decimal,
        quantity: Decimal,
        fee: Decimal,
    },
    Expired {
        cid: ClientOrderId,
        time: Timestamp,
    },
}

fn booked<Exchange, Asset, Instrument>(
    kind: AccountEventKind<Exchange, Asset, Instrument>,
) -> Option<Booked> {
    match kind {
        AccountEventKind::Trade(trade) => Some(Booked::Fill {
            order: trade.order_id,
            time: trade.time_exchange,
            side: trade.side,
            price: trade.price,
            quantity: trade.quantity,
            fee: trade.fees.fees,
        }),
        AccountEventKind::OrderSnapshot(order) => match order.0.order.state {
            OrderState::Inactive(InactiveOrderState::Expired(expired)) => Some(Booked::Expired {
                cid: order.0.order.key.cid,
                time: expired.time_exchange,
            }),
            _ => None,
        },
        _ => None,
    }
}

/// The paper run: tap, `add_paper`, manager, and the execution channel, on tokio's paused clock.
async fn paper_run() -> Vec<Booked> {
    let instruments = instruments();
    let anchor = tokio::time::Instant::now();
    let clock = TokioClock::starting_at(start());

    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let (tap, feed) = PaperMarketFeed::tap(market_rx);
    // Stands in for the `Engine`'s market feed, which is what polls the tap in a live system.
    tokio::spawn(tap.for_each(|_| std::future::ready(())));

    let execution = ExecutionBuilder::new(&instruments)
        .add_paper(config(), PaperOptions::default(), clock, &feed)
        .unwrap()
        .build()
        .init()
        .await
        .unwrap();
    let execution_tx = execution
        .execution_txs
        .find(&ExchangeIndex(0))
        .unwrap()
        .clone();

    for (offset_ms, step) in script() {
        tokio::time::sleep_until(anchor + Duration::from_millis(offset_ms as u64)).await;
        match step {
            Step::Trade(price) => market_tx
                .unbounded_send(reconnect::Event::Item(trade_event(offset_ms, price)))
                .unwrap(),
            Step::Order(request, cid) => execution_tx
                .send(ExecutionRequest::Open(OrderEvent {
                    key: OrderKey {
                        exchange: ExchangeIndex(0),
                        instrument: InstrumentIndex(0),
                        strategy: StrategyId::new("paper"),
                        cid: ClientOrderId::new(cid),
                    },
                    state: *request,
                }))
                .unwrap(),
        }
    }
    tokio::time::sleep_until(anchor + Duration::from_millis(8_000)).await;
    assert_eq!(clock.time(), at(8_000), "the clock moves with tokio's");

    let mut account = execution.account_channel.rx;
    std::iter::from_fn(|| account.rx.try_recv().ok())
        .filter_map(|event| match event {
            reconnect::Event::Item(event) => booked(event.kind),
            reconnect::Event::Reconnecting(_) => None,
        })
        .collect()
}

/// The reference run: the backtest's market-driven venue, stepped through the same script by
/// hand, each request booked its `to_venue` leg after it was sent.
fn backtest_run() -> Vec<Booked> {
    let config = config();
    let to_venue_ms = i64::try_from(config.latency.to_venue.as_millis()).unwrap();
    let (name, mut venue) = backtest_venue(&config);

    // What the venue owes, in the order it falls due.
    enum Input {
        Market(MarketObservation),
        Book(RequestOpen, &'static str),
    }
    let mut state = <DataKind as VenueMarketUpdate>::State::default();
    let mut inputs = script()
        .into_iter()
        .map(|(offset_ms, step)| match step {
            Step::Trade(price) => (
                offset_ms,
                Input::Market(observe(&mut state, &trade_event(offset_ms, price))),
            ),
            Step::Order(request, cid) => (offset_ms + to_venue_ms, Input::Book(*request, cid)),
        })
        .collect::<Vec<_>>();
    inputs.sort_by_key(|(offset_ms, _)| *offset_ms);

    let mut events = venue.advance_time(start());
    for (offset_ms, input) in inputs {
        // Each deadline before this input falls at its own instant, as the driver wakes for it.
        while let Some(deadline) = venue
            .next_deadline()
            .filter(|deadline| *deadline < at(offset_ms))
        {
            events.extend(venue.advance_time(deadline));
        }
        match input {
            Input::Market(observation) => {
                events.extend(venue.apply_market(&name, observation, at(offset_ms)));
            }
            Input::Book(request, cid) => {
                events.extend(venue.advance_time(at(offset_ms)));
                let outcome = venue.open_order(OrderEvent {
                    key: OrderKey {
                        exchange: EXCHANGE,
                        instrument: name.clone(),
                        strategy: StrategyId::new("paper"),
                        cid: ClientOrderId::new(cid),
                    },
                    state: request,
                });
                events.extend(outcome.events);
            }
        }
    }
    while let Some(deadline) = venue
        .next_deadline()
        .filter(|deadline| *deadline <= at(8_000))
    {
        events.extend(venue.advance_time(deadline));
    }

    events
        .into_iter()
        .filter_map(|event| booked(event.kind))
        .collect()
}

/// The backtest's market-driven venue of `config`, trading the one spot instrument, and its name.
fn backtest_venue(config: &MockExecutionConfig) -> (InstrumentNameExchange, SimulatedVenue) {
    let spot = Instrument {
        exchange: EXCHANGE,
        name_internal: instrument(EXCHANGE, "btc", "usdt").name_internal,
        name_exchange: InstrumentNameExchange::new("btc_usdt"),
        underlying: Underlying::new(
            AssetNameExchange::new("btc"),
            AssetNameExchange::new("usdt"),
        ),
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: InstrumentKind::Spot,
        spec: None,
        data_venue: None,
    };
    let name = spot.name_exchange.clone();
    let venue =
        SimulatedVenue::new_market_driven(config, [(name.clone(), spot)].into_iter().collect());
    (name, venue)
}

/// What a venue observes of `event`, folded into `state` as a paper venue's feed folds it.
fn observe(
    state: &mut <DataKind as VenueMarketUpdate>::State,
    event: &MarketEvent<InstrumentIndex, DataKind>,
) -> MarketObservation {
    let bar = DataKind::bar(state, event);
    let fresh = DataKind::fresh(state, event);
    DataKind::apply(state, event);
    MarketObservation::new(DataKind::snapshot(state))
        .with_depth(DataKind::depth(state))
        .with_bar(bar)
        .with_fresh(fresh)
        .with_as_of(Some(event.time_exchange))
}

/// `config()` on a margin account, lending up to three times its value in usdt.
fn margin_config() -> MockExecutionConfig {
    config().with_spot_margin(
        SpotMarginConfig::new(
            AssetNameExchange::new("usdt"),
            dec!(3),
            MarginEffect::Borrow,
        )
        .unwrap(),
    )
}

/// Feeds a paper venue's market.
type MarketTx = futures::channel::mpsc::UnboundedSender<
    reconnect::Event<ExchangeId, MarketEvent<InstrumentIndex, DataKind>>,
>;

/// A paper venue of `config`, built on tokio's paused clock and fed by the returned sender, with
/// its handle, before it is started.
fn paper_build(
    instruments: &IndexedInstruments,
    config: MockExecutionConfig,
) -> (ExecutionBuild, PaperVenue, MarketTx) {
    paper_build_with(instruments, config, PaperOptions::default(), start())
}

/// [`paper_build`], with `options`, its clock starting at `clock_start`.
fn paper_build_with(
    instruments: &IndexedInstruments,
    config: MockExecutionConfig,
    options: PaperOptions,
    clock_start: Timestamp,
) -> (ExecutionBuild, PaperVenue, MarketTx) {
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let (tap, feed) = PaperMarketFeed::tap(market_rx);
    // Stands in for the `Engine`'s market feed, which is what polls the tap in a live system.
    tokio::spawn(tap.for_each(|_| std::future::ready(())));
    let build = ExecutionBuilder::new(instruments)
        .add_paper(config, options, TokioClock::starting_at(clock_start), &feed)
        .unwrap()
        .build();
    let venue = build.paper_venues.get(&EXCHANGE).unwrap().clone();
    (build, venue, market_tx)
}

/// The minute bar from the start to 60 s reaches the venue at 60.8 s. The order came 0.55 s into
/// it, so the bar's low may have traded before that and fills nothing. The next bar began after the
/// order came, and fills it when it is delivered.
#[tokio::test(start_paused = true)]
async fn a_bar_delivered_late_fills_no_order_sent_after_the_bar_began() {
    let instruments = instruments();
    let anchor = tokio::time::Instant::now();
    let (build, _venue, market_tx) = paper_build(&instruments, config());
    let mut execution = build.init().await.unwrap();
    let execution_tx = execution
        .execution_txs
        .find(&ExchangeIndex(0))
        .unwrap()
        .clone();
    let until = |offset_ms| tokio::time::sleep_until(anchor + Duration::from_millis(offset_ms));

    until(500).await;
    execution_tx
        .send(ExecutionRequest::Open(OrderEvent {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("paper"),
                cid: ClientOrderId::new("resting"),
            },
            state: limit(Side::Buy, dec!(1), dec!(96), gtc()),
        }))
        .unwrap();

    let mut fills = Vec::new();
    for ended_ms in [60_000, 120_000] {
        until(ended_ms + 800).await;
        let closed = at(i64::try_from(ended_ms).unwrap());
        market_tx
            .unbounded_send(reconnect::Event::Item(MarketEvent {
                time_exchange: closed,
                time_received: closed,
                exchange: EXCHANGE,
                instrument: InstrumentIndex(0),
                kind: DataKind::Candle(
                    Candle::new(closed, dec!(100), dec!(101), dec!(95), dec!(100))
                        .with_period(Some(Duration::from_secs(60))),
                ),
            }))
            .unwrap();
        until(ended_ms + 1_000).await;
        fills.extend(delivered(&mut execution).into_iter().filter_map(|event| {
            match booked(event.kind)? {
                Booked::Fill { time, price, .. } => Some((time, price)),
                Booked::Expired { .. } => None,
            }
        }));
    }
    assert_eq!(fills, [(at(120_800), dec!(96))]);
}

/// A paper venue's handle answers how much the account can borrow as the backtest's venue does
/// on the same market, on either side.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_s_handle_answers_borrow_capacity_as_the_backtest_venue_does() {
    let instruments = instruments();
    let anchor = tokio::time::Instant::now();
    let (build, venue, market_tx) = paper_build(&instruments, margin_config());
    assert_eq!(venue.exchange(), EXCHANGE);
    let execution = build.init().await.unwrap();
    assert_eq!(
        execution.paper_venues.keys().collect::<Vec<_>>(),
        [&EXCHANGE],
        "init carries the handles on"
    );

    tokio::time::sleep_until(anchor + Duration::from_millis(1_000)).await;
    let trade = trade_event(1_000, dec!(100));
    market_tx
        .unbounded_send(reconnect::Event::Item(trade.clone()))
        .unwrap();
    tokio::time::sleep_until(anchor + Duration::from_millis(1_500)).await;

    let (name, mut reference) = backtest_venue(&margin_config());
    // What the reference venue reports is not compared: only what it then answers.
    let _restated = reference.advance_time(start());
    let _observed =
        reference.apply_market(&name, observe(&mut Default::default(), &trade), at(1_000));
    for side in [Side::Sell, Side::Buy] {
        let paper = venue.fetch_borrow_capacity(&name, side).await.unwrap();
        assert_eq!(
            paper,
            reference.borrow_capacity(&name, side).unwrap(),
            "{side:?}"
        );
        assert!(
            paper
                .borrowable_now
                .is_some_and(|amount| amount > Decimal::ZERO),
            "the account can borrow on {side:?}: {paper:?}"
        );
    }
}

/// A paper venue without spot margin lends against nothing, so its handle answers that the
/// instrument cannot be borrowed against, as a live venue's client does.
#[tokio::test(start_paused = true)]
async fn a_cash_paper_venue_s_handle_answers_that_it_lends_against_no_instrument() {
    let instruments = instruments();
    let (build, venue, _market_tx) = paper_build(&instruments, config());
    let _execution = build.init().await.unwrap();

    let answer = venue
        .fetch_borrow_capacity(&InstrumentNameExchange::new("btc_usdt"), Side::Sell)
        .await;

    assert!(
        matches!(
            answer,
            Err(ClientError::Api(ApiError::InstrumentInvalid(..)))
        ),
        "{answer:?}"
    );
}

/// An exercise instruction sent through the handle reaches the venue, which refuses one for an
/// instrument that is not an option, as a live venue's client does; and finds a stopped venue
/// offline.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_s_handle_sends_an_exercise_instruction() {
    use rustrade_execution::exercise::{ExerciseInstruction, ExerciseQuantity};

    let instruments = instruments();
    let name = InstrumentNameExchange::new("btc_usdt");
    let lapse = ExerciseInstruction::Lapse {
        contracts: ExerciseQuantity::WholePosition,
    };
    let (build, venue, _market_tx) = paper_build(&instruments, config());
    let _execution = build.init().await.unwrap();

    let answer = venue.instruct_exercise(&name, lapse).await;

    assert!(
        matches!(
            &answer,
            Err(ClientError::Api(ApiError::InstrumentInvalid(instrument, _))) if *instrument == name
        ),
        "{answer:?}"
    );

    let (build, venue, _market_tx) = paper_build(&instruments, config());
    drop(build);
    let answer = venue.instruct_exercise(&name, lapse).await;
    assert!(
        matches!(
            answer,
            Err(ClientError::Connectivity(
                ConnectivityError::ExchangeOffline(EXCHANGE)
            ))
        ),
        "{answer:?}"
    );
}

/// A query sent through the handle before the venue starts waits for it, and is answered once it
/// runs.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_s_handle_queried_before_the_venue_starts_is_answered_once_it_runs() {
    let instruments = instruments();
    let (build, venue, _market_tx) = paper_build(&instruments, config());
    let query = tokio::spawn(async move {
        venue
            .fetch_borrow_capacity(&InstrumentNameExchange::new("btc_usdt"), Side::Sell)
            .await
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(!query.is_finished(), "the venue has not started");

    let _execution = build.init().await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(60), query)
        .await
        .expect("answered once the venue runs")
        .unwrap();

    assert!(
        matches!(
            answer,
            Err(ClientError::Api(ApiError::InstrumentInvalid(..)))
        ),
        "{answer:?}"
    );
}

/// The handle keeps no venue running: a system shuts down while one is held, and a query then
/// finds the venue offline, as it does for a build dropped without being started.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_s_handle_keeps_no_venue_running() {
    let instruments = instruments();
    let name = InstrumentNameExchange::new("btc_usdt");
    let offline = |answer: Result<_, UnindexedClientError>| {
        matches!(
            answer,
            Err(ClientError::Connectivity(
                ConnectivityError::ExchangeOffline(EXCHANGE)
            ))
        )
    };

    let (build, venue, _market_tx) = paper_build(&instruments, margin_config());
    drop(build);
    assert!(offline(
        venue.fetch_borrow_capacity(&name, Side::Sell).await
    ));

    let (build, venue, _market_tx) = paper_build(&instruments, margin_config());
    let Execution {
        execution_txs,
        mut handles,
        ..
    } = build.init().await.unwrap();
    drop(execution_txs);
    tokio::time::timeout(Duration::from_secs(60), handles.shutdown())
        .await
        .expect("the venue stops with its manager, though a handle to it is held")
        .unwrap();
    assert!(offline(
        venue.fetch_borrow_capacity(&name, Side::Sell).await
    ));
}

#[tokio::test(start_paused = true)]
async fn a_paper_venue_books_what_a_backtest_of_the_same_venue_books() {
    let backtest = backtest_run();
    assert_eq!(
        backtest
            .iter()
            .filter(|booked| matches!(booked, Booked::Fill { .. }))
            .count(),
        2,
        "the script fills the resting buy and the market buy: {backtest:#?}"
    );
    assert!(
        backtest.contains(&Booked::Expired {
            cid: ClientOrderId::new("expires"),
            time: at(6_000),
        }),
        "the script expires the sell at its deadline: {backtest:#?}"
    );
    assert!(
        backtest.iter().any(|booked| matches!(
            booked,
            Booked::Fill { time, price, .. } if *time == at(3_550) && *price == dec!(96)
        )),
        "the market buy fills at the market as it arrived, not as it was sent: {backtest:#?}"
    );

    assert_eq!(paper_run().await, backtest);
}

/// Every account event the execution has delivered so far.
fn delivered(execution: &mut Execution) -> Vec<rustrade_execution::AccountEvent> {
    std::iter::from_fn(|| execution.account_channel.rx.rx.try_recv().ok())
        .filter_map(|event| match event {
            reconnect::Event::Item(event) => Some(event),
            reconnect::Event::Reconnecting(_) => None,
        })
        .collect()
}

/// The btc balance an account event restates, if it does.
fn btc_balance(event: &rustrade_execution::AccountEvent, btc: AssetIndex) -> Option<Balance> {
    match &event.kind {
        AccountEventKind::Snapshot(snapshot) => snapshot
            .balances
            .iter()
            .find(|balance| balance.asset == btc)
            .map(|balance| balance.balance),
        AccountEventKind::BalanceSnapshot(balance) if balance.0.asset == btc => {
            Some(balance.0.balance)
        }
        _ => None,
    }
}

/// A paper venue's checkpoint follows every account event the venue sent before it, and a paper
/// venue restored from it opens with the account it had, loan included, and numbers its next
/// checkpoint on from it.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_restored_from_its_checkpoint_carries_on_where_it_stopped() {
    let instruments = instruments();
    let btc = instruments
        .find_asset_index(EXCHANGE, &AssetNameInternal::new("btc"))
        .unwrap();
    let anchor = tokio::time::Instant::now();
    let (build, venue, market_tx) = paper_build(&instruments, margin_config());
    let mut execution = build.init().await.unwrap();
    let execution_tx = execution
        .execution_txs
        .find(&ExchangeIndex(0))
        .unwrap()
        .clone();

    tokio::time::sleep_until(anchor + Duration::from_millis(1_000)).await;
    market_tx
        .unbounded_send(reconnect::Event::Item(trade_event(1_000, dec!(100))))
        .unwrap();
    tokio::time::sleep_until(anchor + Duration::from_millis(1_500)).await;
    // Selling 15 btc holding 10 borrows the other 5.
    execution_tx
        .send(ExecutionRequest::Open(OrderEvent {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("paper"),
                cid: ClientOrderId::new("short"),
            },
            state: market(Side::Sell, dec!(15)),
        }))
        .unwrap();
    tokio::time::sleep_until(anchor + Duration::from_millis(1_520)).await;
    // Asked while the short is still on its way to the venue: the checkpoint queues behind it.
    assert_eq!(venue.checkpoint().await.unwrap(), 1);
    tokio::time::sleep_until(anchor + Duration::from_millis(3_000)).await;

    let events = delivered(&mut execution);
    let traded = events
        .iter()
        .position(|event| matches!(event.kind, AccountEventKind::Trade(_)))
        .expect("the short filled");
    let Some(AccountEventKind::VenueCheckpoint(checkpoint)) = events.last().map(|e| &e.kind) else {
        panic!("the checkpoint is the last event sent: {events:#?}");
    };
    assert!(traded < events.len() - 1);
    assert_eq!(checkpoint.id, 1);
    let btc_before = events
        .iter()
        .rev()
        .find_map(|event| btc_balance(event, btc))
        .unwrap();
    assert_eq!(btc_before.margin.unwrap().borrowed, dec!(5));
    let checkpoint = EngineCheckpoint::new((**checkpoint).clone(), vec![], vec![]);

    // The process restarts later, on a fresh clock.
    let (build, venue, _market_tx) = paper_build_with(
        &instruments,
        margin_config(),
        PaperOptions::default().with_checkpoint(checkpoint),
        at(3_000),
    );
    let mut restored = build.init().await.unwrap();
    tokio::time::sleep_until(anchor + Duration::from_millis(3_500)).await;
    let opened = delivered(&mut restored);
    let btc_after = opened
        .iter()
        .find_map(|event| btc_balance(event, btc))
        .expect("the restored venue's opening account");
    assert_eq!(btc_after, btc_before);

    assert_eq!(venue.checkpoint().await.unwrap(), 2);
}

/// A split applied to a venue and an engine, a checkpoint of both, and each half restored from it:
/// the engine by a `SystemBuilder`, the venue as `add_paper` restores it. Both hold the adjusted
/// strike, skip the split delivered again, and undo it to the same holdings.
#[tokio::test(start_paused = true)]
async fn both_halves_restored_after_a_split_agree_on_it() {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
    const BTC: InstrumentIndex = InstrumentIndex(0);
    let (contract_size, expiry, strike) = (dec!(1), at(100_000_000), dec!(238));
    let instruments = IndexedInstruments::new([
        instrument(EXCHANGE, "btc", "usdt"),
        Instrument::new(
            EXCHANGE,
            "btc_call",
            "btc_call",
            Underlying::new("btc", "usdt"),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Option(OptionContract {
                contract_size,
                settlement_asset: "usdt".into(),
                kind: OptionKind::Call,
                exercise: OptionExercise::American,
                settlement: OptionSettlement::Physical,
                expiry,
                strike,
            }),
            None,
        ),
    ]);
    let call_name = InstrumentNameExchange::new("btc_call");
    let btc_name = instruments.instruments()[BTC.0].value.name_exchange.clone();
    // The venue's own copy of the two, naming assets as the exchange does.
    let venue_instruments = || {
        let named = instruments.instruments().iter().map(|listed| {
            let listed = listed.value.clone();
            let kind = match listed.kind {
                InstrumentKind::Option(contract) => InstrumentKind::Option(OptionContract {
                    contract_size: contract.contract_size,
                    settlement_asset: AssetNameExchange::new("usdt"),
                    kind: contract.kind,
                    exercise: contract.exercise,
                    settlement: contract.settlement,
                    expiry: contract.expiry,
                    strike: contract.strike,
                }),
                _ => InstrumentKind::Spot,
            };
            let named = Instrument {
                exchange: EXCHANGE,
                name_internal: listed.name_internal,
                name_exchange: listed.name_exchange.clone(),
                underlying: Underlying::new(
                    AssetNameExchange::new("btc"),
                    AssetNameExchange::new("usdt"),
                ),
                quote: InstrumentQuoteAsset::UnderlyingQuote,
                kind,
                spec: None,
                data_venue: None,
            };
            (listed.name_exchange, named)
        });
        named.collect()
    };
    let system = |options: PaperOptions, positions: Vec<PositionSeed>| {
        let (_market_tx, market_rx) = futures::channel::mpsc::unbounded::<
            reconnect::Event<ExchangeId, MarketEvent<InstrumentIndex, DataKind>>,
        >();
        let (tap, feed) = PaperMarketFeed::tap(market_rx);
        SystemBuilder::new(SystemArgs::new(
            &instruments,
            vec![],
            TokioClock::starting_at(start()),
            DefaultStrategy::<State>::default(),
            DefaultRiskManager::<State>::default(),
            tap,
            DefaultGlobalData,
            |_| DefaultInstrumentMarketData::default(),
        ))
        .positions(positions)
        .paper_venue(config(), options, &feed)
        .build::<EngineEvent, _>()
        .unwrap()
        .engine
    };
    let action = |id: &str, kind: &CorporateActionKind| EngineEvent::<DataKind>::CorporateAction {
        id: id.into(),
        instrument: BTC,
        kind: kind.clone(),
        policy: SplitRoundingPolicy::Floor,
        effective_time: at(1),
    };
    let venue_action = |id: &str, kind: &CorporateActionKind| {
        let policy = SplitRoundingPolicy::Floor;
        VenueCorporateAction::new(id.into(), btc_name.clone(), kind.clone(), policy, at(1))
    };
    let split = CorporateActionKind::StockSplit {
        ratio: SplitRatio::new(dec!(3)).unwrap(),
    };
    let undo = CorporateActionKind::UndoStockSplit { id: "wrong".into() };
    // The shares and the strike, in the engine and in the venue.
    let engine_holds = |state: &State| {
        let held = state.instruments.instrument_index(&BTC);
        let shares = held
            .position
            .positions
            .values()
            .next()
            .unwrap()
            .quantity_abs;
        let call = state.instruments.instrument_index(&InstrumentIndex(1));
        let InstrumentKind::Option(contract) = &call.instrument.kind else {
            panic!("the call is an option");
        };
        (shares, contract.strike)
    };
    let venue_holds = |venue: &SimulatedVenue| {
        let btc = AssetNameExchange::new("btc");
        let mut balances = venue.account.balances();
        let shares = balances.find(|balance| balance.asset == btc);
        let InstrumentKind::Option(contract) = &venue.instrument(&call_name).unwrap().kind else {
            panic!("the call is an option");
        };
        (shares.unwrap().balance.total, contract.strike)
    };

    let name = instruments.instruments()[BTC.0].value.name_internal.clone();
    let seed = PositionSeed::new(name, Side::Buy, dec!(10), dec!(100), start());
    let mut engine = system(PaperOptions::default(), vec![seed]);
    let mut venue = SimulatedVenue::new_market_driven(&config(), venue_instruments());
    let applied = venue.apply_corporate_action(&venue_action("wrong", &split), at(1));
    assert_eq!(applied.response, CorporateActionResponse::Applied);
    engine.process(action("wrong", &split));
    let after_split = (dec!(30), strike / dec!(3));
    assert_eq!(engine_holds(&engine.state), after_split);
    assert_eq!(venue_holds(&venue), after_split);

    let checkpoint = EngineCheckpoint::new(
        venue.checkpoint(),
        engine.state.position_checkpoints(ExchangeIndex(0)),
        engine.state.corporate_action_checkpoints(ExchangeIndex(0)),
    );
    let options = PaperOptions::default().with_checkpoint(checkpoint.clone());
    let mut engine = system(options, vec![]);
    let mut venue =
        SimulatedVenue::from_snapshot(&config(), venue_instruments(), checkpoint.venue.snapshot)
            .unwrap();
    assert_eq!(engine_holds(&engine.state), after_split);
    assert_eq!(venue_holds(&venue), after_split);

    let again = venue.apply_corporate_action(&venue_action("wrong", &split), at(2));
    assert_eq!(again.response, CorporateActionResponse::AlreadyApplied);
    engine.process(action("wrong", &split));
    assert_eq!(engine_holds(&engine.state), after_split);
    assert_eq!(venue_holds(&venue), after_split);

    let undone = venue.apply_corporate_action(&venue_action("undo", &undo), at(3));
    assert_eq!(undone.response, CorporateActionResponse::Applied);
    engine.process(action("undo", &undo));
    assert_eq!(engine_holds(&engine.state), (dec!(10), strike));
    assert_eq!(venue_holds(&venue), (dec!(10), strike));
}

/// The caller gives a split to the paper venue alone. The engine applies it from the venue's
/// stream, between the fill and order from before it and the order the venue adjusted for it, so it
/// holds what the venue does. Fed to the engine as well, after the answer, it changes nothing.
/// Given to the venue again, it is announced again, for an engine whose stream lost it.
#[tokio::test(start_paused = true)]
async fn an_engine_applies_a_split_from_the_paper_venue_s_stream() {
    type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
    const BTC: InstrumentIndex = InstrumentIndex(0);
    let instruments = instruments();
    let engine = || {
        let (_market_tx, market_rx) = futures::channel::mpsc::unbounded::<
            reconnect::Event<ExchangeId, MarketEvent<InstrumentIndex, DataKind>>,
        >();
        let (tap, feed) = PaperMarketFeed::tap(market_rx);
        SystemBuilder::new(SystemArgs::new(
            &instruments,
            vec![],
            TokioClock::starting_at(start()),
            DefaultStrategy::<State>::default(),
            DefaultRiskManager::<State>::default(),
            tap,
            DefaultGlobalData,
            |_| DefaultInstrumentMarketData::default(),
        ))
        .paper_venue(config(), PaperOptions::default(), &feed)
        .build::<EngineEvent, _>()
        .unwrap()
        .engine
    };
    let account = |event: &AccountEvent| {
        EngineEvent::<DataKind>::Account(reconnect::Event::Item(event.clone()))
    };
    // The shares held, and the resting order's price and quantity.
    let holds = |state: &State| {
        let held = state.instruments.instrument_index(&BTC);
        let shares = held.position.positions.values().next().unwrap();
        let resting = held.orders.0.get(&ClientOrderId::new("resting"));
        let resting = resting.map(|order| (order.order.price, order.order.quantity));
        (shares.quantity_abs, resting)
    };

    let anchor = tokio::time::Instant::now();
    let until = |offset_ms| tokio::time::sleep_until(anchor + Duration::from_millis(offset_ms));
    let adjusting = config().with_split(SplitConfig::ADJUST_FORWARD);
    let (build, venue, market_tx) = paper_build(&instruments, adjusting);
    let mut execution = build.init().await.unwrap();
    let execution_tx = execution
        .execution_txs
        .find(&ExchangeIndex(0))
        .unwrap()
        .clone();
    until(1_000).await;
    market_tx
        .unbounded_send(reconnect::Event::Item(trade_event(1_000, dec!(100))))
        .unwrap();
    until(1_500).await;
    let orders = [
        ("resting", limit(Side::Buy, dec!(10), dec!(95), gtc())),
        ("filled", market(Side::Buy, dec!(2))),
    ];
    for (cid, state) in orders {
        execution_tx
            .send(ExecutionRequest::Open(OrderEvent {
                key: OrderKey {
                    exchange: ExchangeIndex(0),
                    instrument: BTC,
                    strategy: StrategyId::new("paper"),
                    cid: ClientOrderId::new(cid),
                },
                state,
            }))
            .unwrap();
    }
    until(3_000).await;
    let split = CorporateActionKind::StockSplit {
        ratio: SplitRatio::new(dec!(2)).unwrap(),
    };
    let give = || {
        venue.apply_corporate_action(
            "split".into(),
            instruments.instruments()[BTC.0].value.name_exchange.clone(),
            split.clone(),
            SplitRoundingPolicy::Floor,
            at(3_000),
        )
    };
    assert_eq!(give().await.unwrap(), CorporateActionResponse::Applied);
    until(4_000).await;
    let stream = delivered(&mut execution);
    let is_split =
        |event: &AccountEvent| matches!(event.kind, AccountEventKind::CorporateAction(_));
    assert_eq!(stream.iter().filter(|event| is_split(event)).count(), 1);

    let mut told = engine();
    for event in &stream {
        if is_split(event) {
            assert_eq!(
                holds(&told.state),
                (dec!(2), Some((Some(dec!(95)), dec!(10))))
            );
        }
        told.process(account(event));
    }
    let after = (dec!(4), Some((Some(dec!(47.5)), dec!(20))));
    assert_eq!(holds(&told.state), after);
    told.process(EngineEvent::CorporateAction {
        id: "split".into(),
        instrument: BTC,
        kind: split.clone(),
        policy: SplitRoundingPolicy::Floor,
        effective_time: at(3_000),
    });
    assert_eq!(holds(&told.state), after);

    let mut untold = engine();
    for event in stream.iter().filter(|event| !is_split(event)) {
        untold.process(account(event));
    }
    assert_eq!(holds(&untold.state).0, dec!(2));
    assert_eq!(
        give().await.unwrap(),
        CorporateActionResponse::AlreadyApplied
    );
    until(5_000).await;
    let again = delivered(&mut execution);
    // It has the order as the venue adjusted it, rescales that too, and is told it once more.
    assert_eq!(holds(&untold.state).1, after.1);
    assert!(is_split(&again[0]), "{again:#?}");
    for event in &again {
        untold.process(account(event));
    }
    assert_eq!(holds(&untold.state), after);
}

/// A checkpoint of another exchange, or whose halves hold different positions, fails the build.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_refuses_a_checkpoint_of_another_venue() {
    let instruments = instruments();
    let mut venue = backtest_venue(&margin_config()).1;
    let checkpoint = EngineCheckpoint::new(venue.checkpoint(), vec![], vec![]);
    let (_market_tx, market_rx) = futures::channel::mpsc::unbounded::<
        reconnect::Event<ExchangeId, MarketEvent<InstrumentIndex, DataKind>>,
    >();
    let (_tap, feed) = PaperMarketFeed::tap(market_rx);

    let mut other_exchange = margin_config();
    other_exchange.mocked_exchange = ExchangeId::Kraken;
    let kraken = IndexedInstruments::new([instrument(ExchangeId::Kraken, "btc", "usdt")]);
    let refused = ExecutionBuilder::new(&kraken).add_paper(
        other_exchange.clone(),
        PaperOptions::default().with_checkpoint(checkpoint.clone()),
        TokioClock::starting_at(start()),
        &feed,
    );
    let Err(error) = refused else {
        panic!("a checkpoint of another exchange is refused");
    };
    assert!(
        error.to_string().contains("given a checkpoint of"),
        "{error}"
    );

    let mut cash = margin_config();
    cash.spot_margin = None;
    let checkpoint_v1 = checkpoint.clone();
    let refused = ExecutionBuilder::new(&instruments).add_paper(
        cash,
        PaperOptions::default().with_checkpoint(checkpoint),
        TokioClock::starting_at(start()),
        &feed,
    );
    let Err(error) = refused else {
        panic!("a margin checkpoint restored as a cash venue is refused");
    };
    assert!(error.to_string().contains("cannot be restored"), "{error}");

    // A checkpoint written in another format version, whose shape still reads in this one. Its
    // version is checked first, so it is refused for that even on another exchange.
    let json = serde_json::to_value(&checkpoint_v1).unwrap();
    let mut other_version = json.clone();
    other_version["version"] = serde_json::json!(EngineCheckpoint::VERSION + 1);
    let other_version: EngineCheckpoint = serde_json::from_value(other_version).unwrap();
    let refused = ExecutionBuilder::new(&kraken).add_paper(
        other_exchange,
        PaperOptions::default().with_checkpoint(other_version),
        TokioClock::starting_at(start()),
        &feed,
    );
    let Err(error) = refused else {
        panic!("a checkpoint of another format version is refused");
    };
    assert!(error.to_string().contains("in format version 2"), "{error}");

    // A venue snapshot of another format version inside a checkpoint of this one is refused by
    // the venue's restore.
    let mut other_snapshot = json;
    other_snapshot["venue"]["snapshot"]["version"] = serde_json::json!(2);
    let other_snapshot: EngineCheckpoint = serde_json::from_value(other_snapshot).unwrap();
    let refused = ExecutionBuilder::new(&instruments).add_paper(
        margin_config(),
        PaperOptions::default().with_checkpoint(other_snapshot),
        TokioClock::starting_at(start()),
        &feed,
    );
    let Err(error) = refused else {
        panic!("a venue snapshot of another format version is refused");
    };
    assert!(
        error
            .to_string()
            .contains("venue snapshot is format version 2"),
        "{error}"
    );
}

/// After a split a paper venue prices the equity, and an option on it, from the last book at the
/// new scale: the one it held, restated, or one that came before the split was sent, left as it is.
/// The first fails where the tap is not told of the split, the second where the tap restates a
/// book by when the split arrives rather than by when it took effect. The trade that follows is
/// what the venue does not price from.
///
/// Undone, the venue prices from the book as it was before the split, or from the one since, which
/// was never restated.
#[tokio::test(start_paused = true)]
async fn a_paper_venue_prices_from_the_last_book_at_the_new_scale_after_a_split() {
    let call = InstrumentKind::Option(OptionContract {
        contract_size: dec!(1),
        settlement_asset: "usdt".into(),
        kind: OptionKind::Call,
        exercise: OptionExercise::American,
        settlement: OptionSettlement::Physical,
        expiry: at(100_000_000),
        strike: dec!(100),
    });
    let instruments = IndexedInstruments::new([
        instrument(EXCHANGE, "btc", "usdt"),
        Instrument::new(
            EXCHANGE,
            "btc_call",
            "btc_call",
            Underlying::new("btc", "usdt"),
            InstrumentQuoteAsset::UnderlyingQuote,
            call,
            None,
        ),
    ]);
    let book = |offset_ms, instrument, bid, ask| {
        let kind = DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: at(offset_ms),
            best_bid: Some(Level::new(bid, dec!(1))),
            best_ask: Some(Level::new(ask, dec!(1))),
        });
        reconnect::Event::Item(MarketEvent {
            instrument,
            kind,
            ..trade_event(offset_ms, dec!(1))
        })
    };
    let equity = InstrumentNameExchange::new("btc_usdt");

    let cases = instruments.instruments().iter().flat_map(|listed| {
        [false, true]
            .into_iter()
            .flat_map(move |late| [(listed, late, false), (listed, late, true)])
    });
    for (listed, late, undone) in cases {
        let case = format!(
            "{}, late: {late}, undone: {undone}",
            listed.value.name_exchange
        );
        let traded = listed.key;
        let anchor = tokio::time::Instant::now();
        let until = |ms| tokio::time::sleep_until(anchor + Duration::from_millis(ms));
        let (build, venue, market_tx) = paper_build(&instruments, config());
        let mut execution = build.init().await.unwrap();

        until(1_000).await;
        market_tx
            .unbounded_send(book(1_000, traded, dec!(99), dec!(101)))
            .unwrap();
        if late {
            until(2_100).await;
            market_tx
                .unbounded_send(book(2_100, traded, dec!(9.9), dec!(10.1)))
                .unwrap();
        }
        until(2_200).await;
        let kind = CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(10)).unwrap(),
        };
        let answer = venue
            .apply_corporate_action(
                "split".into(),
                equity.clone(),
                kind,
                SplitRoundingPolicy::Fractional,
                at(2_000),
            )
            .await;
        assert_eq!(answer.unwrap(), CorporateActionResponse::Applied, "{case}");
        if undone {
            let answer = venue
                .apply_corporate_action(
                    "undo".into(),
                    equity.clone(),
                    CorporateActionKind::UndoStockSplit { id: "split".into() },
                    SplitRoundingPolicy::Fractional,
                    at(2_200),
                )
                .await;
            assert_eq!(answer.unwrap(), CorporateActionResponse::Applied, "{case}");
        }

        until(3_000).await;
        market_tx
            .unbounded_send(reconnect::Event::Item(MarketEvent {
                instrument: traded,
                ..trade_event(3_000, dec!(12))
            }))
            .unwrap();
        until(3_100).await;
        execution
            .execution_txs
            .find(&ExchangeIndex(0))
            .unwrap()
            .send(ExecutionRequest::Open(OrderEvent {
                key: OrderKey {
                    exchange: ExchangeIndex(0),
                    instrument: traded,
                    strategy: StrategyId::new("paper"),
                    cid: ClientOrderId::new("after"),
                },
                state: market(Side::Buy, dec!(1)),
            }))
            .unwrap();
        until(4_000).await;

        let prices = delivered(&mut execution)
            .into_iter()
            .filter_map(|event| match booked(event.kind)? {
                Booked::Fill { price, .. } => Some(price),
                Booked::Expired { .. } => None,
            })
            .collect::<Vec<_>>();
        let expected = match undone && !late {
            true => dec!(100),
            false => dec!(10),
        };
        assert_eq!(prices, [expected], "{case}");
    }
}
