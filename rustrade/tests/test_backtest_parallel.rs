#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable

//! What [`run_backtests_parallel`] promises beyond [`run_backtests`]: a result for each run, in the
//! order given, a limit on runs at once, and that dropping it stops the runs.

use futures::{FutureExt, Stream, StreamExt, future::BoxFuture, stream::BoxStream};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade::{
    backtest::{
        BacktestArgsConstant, BacktestArgsDynamic,
        market_data::{BacktestMarketData, MarketDataInMemory},
        run_backtests, run_backtests_parallel,
        summary::ParallelBacktestSummary,
    },
    engine::{
        Engine,
        state::{
            EngineState,
            builder::EngineStateBuilder,
            global::DefaultGlobalData,
            instrument::{
                data::{DefaultInstrumentMarketData, InstrumentDataState},
                filter::InstrumentFilter,
            },
            trading::TradingState,
        },
    },
    error::RustradeError,
    risk::DefaultRiskManager,
    statistic::time::Daily,
    strategy::{
        DefaultStrategy, algo::AlgoStrategy, cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy, on_disconnect::OnDisconnectStrategy,
        on_trading_disabled::OnTradingDisabled,
    },
    system::config::SystemConfig,
};
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
    subscription::trade::PublicTrade,
};
use rustrade_execution::{
    cash_flow::CashFlow,
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, RequestOpen},
    },
};
use rustrade_instrument::{
    Side,
    asset::AssetIndex,
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::InstrumentIndex,
};
use std::{
    fs::File,
    io::BufReader,
    num::NonZeroUsize,
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tracing::Instrument;

const CONFIG_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/config/backtest_config.json"
);
/// Bounds a wait that only a failing test reaches.
const LONG: Duration = Duration::from_secs(30);

type State = EngineState<DefaultGlobalData, DefaultInstrumentMarketData>;
type Dynamic = BacktestArgsDynamic<DefaultStrategy<State>, DefaultRiskManager<State>>;
type Event = Result<MarketStreamEvent<InstrumentIndex, DataKind>, RustradeError>;

#[derive(serde::Deserialize)]
struct Config {
    system: SystemConfig,
}

fn start() -> Timestamp {
    "2025-03-24T22:00:00Z".parse().unwrap()
}

/// A BTCUSDT trade `seconds` after the start.
fn trade(seconds: i64) -> MarketStreamEvent<InstrumentIndex, DataKind> {
    let time = start() + SignedDuration::from_secs(seconds);
    MarketStreamEvent::Item(MarketEvent {
        time_exchange: time,
        time_received: time,
        exchange: ExchangeId::BinanceSpot,
        instrument: InstrumentIndex::new(0),
        kind: DataKind::Trade(PublicTrade {
            id: "trade".into(),
            price: dec!(60_000) + Decimal::from(seconds % 10),
            amount: dec!(0.01),
            side: None,
        }),
    })
}

fn trades() -> BoxStream<'static, Event> {
    futures::stream::iter((0..20).map(trade).map(Ok)).boxed()
}

/// Market data that gives each run what `open` returns for it: runs are numbered from 0 in the
/// order they open it.
struct PerRun<Open> {
    opened: AtomicUsize,
    open: Open,
}

impl<Open> PerRun<Open>
where
    Open: Fn(usize) -> BoxFuture<'static, BoxStream<'static, Event>>,
{
    fn new(open: Open) -> Self {
        Self {
            opened: AtomicUsize::new(0),
            open,
        }
    }
}

impl<Open> BacktestMarketData for PerRun<Open>
where
    Open: Fn(usize) -> BoxFuture<'static, BoxStream<'static, Event>>,
{
    type Kind = DataKind;

    async fn time_first_event(&self) -> Result<Timestamp, RustradeError> {
        Ok(start())
    }

    async fn stream(&self) -> Result<impl Stream<Item = Event> + Send + 'static, RustradeError> {
        Ok((self.open)(self.opened.fetch_add(1, Ordering::SeqCst)).await)
    }
}

fn constant<Data>(market_data: Data) -> Arc<BacktestArgsConstant<Data, Daily, State>> {
    let reader = BufReader::new(File::open(CONFIG_PATH).unwrap());
    let Config {
        system: SystemConfig {
            instruments,
            executions,
        },
    } = serde_json::from_reader(reader).unwrap();
    let instruments = IndexedInstruments::new(instruments);
    let engine_state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
        DefaultInstrumentMarketData::default()
    })
    .time_engine_start(start())
    .trading_state(TradingState::Enabled)
    .build();
    Arc::new(BacktestArgsConstant::new(
        instruments,
        executions,
        market_data,
        Daily,
        engine_state,
    ))
}

/// A configuration told apart by its id and its risk-free return.
fn dynamic(index: usize) -> Dynamic {
    BacktestArgsDynamic {
        id: index.to_string().into(),
        risk_free_return: Decimal::from(index),
        strategy: DefaultStrategy::default(),
        risk: DefaultRiskManager::default(),
    }
}

fn limit(runs: usize) -> Option<NonZeroUsize> {
    Some(NonZeroUsize::new(runs).unwrap())
}

fn ids(summary: &ParallelBacktestSummary<Daily>) -> Vec<&str> {
    summary.runs.iter().map(|run| run.id.as_str()).collect()
}

fn succeeded(summary: &ParallelBacktestSummary<Daily>) -> Vec<bool> {
    summary.runs.iter().map(|run| run.result.is_ok()).collect()
}

/// Waits until `done`, and fails the test if that takes [`LONG`].
async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + LONG;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Buys `quantity` of BTC while it holds none and sells it again while it does, so runs of
/// different quantities give different results.
#[derive(Debug, Clone)]
struct BuyThenSell {
    id: StrategyId,
    quantity: Decimal,
}

impl AlgoStrategy for BuyThenSell {
    type State = State;

    fn generate_algo_orders(
        &self,
        state: &State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let btc = state.instruments.instrument_index(&InstrumentIndex::new(0));
        let idle = btc.data.price().is_some() && btc.orders.values().next().is_none();
        let side = if btc.position.positions.is_empty() {
            Side::Buy
        } else {
            Side::Sell
        };
        let open = idle.then(|| OrderRequestOpen {
            key: OrderKey {
                exchange: btc.instrument.exchange,
                instrument: btc.key,
                strategy: self.id.clone(),
                cid: ClientOrderId::random(),
            },
            state: RequestOpen::new(
                side,
                None,
                self.quantity,
                OrderKind::Market,
                TimeInForce::ImmediateOrCancel,
            ),
        });
        (std::iter::empty(), open)
    }
}

impl ClosePositionsStrategy for BuyThenSell {
    type State = State;

    fn close_positions_requests<'a>(
        &'a self,
        _: &'a State,
        _: &'a InstrumentFilter,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        (std::iter::empty(), std::iter::empty())
    }
}

impl CashFlowAttributionStrategy for BuyThenSell {
    type State = State;

    fn attribute_cash_flow(
        &mut self,
        _: &State,
        _: ExchangeIndex,
        _: &CashFlow<AssetIndex, InstrumentIndex>,
    ) -> Option<InstrumentIndex> {
        None
    }
}

impl<Clock, Txs, Risk> OnDisconnectStrategy<Clock, State, Txs, Risk> for BuyThenSell {
    type OnDisconnect = ();
    fn on_disconnect(_: &mut Engine<Clock, State, Txs, Self, Risk>, _: ExchangeId) {}
}

impl<Clock, Txs, Risk> OnTradingDisabled<Clock, State, Txs, Risk> for BuyThenSell {
    type OnTradingDisabled = ();
    fn on_trading_disabled(_: &mut Engine<Clock, State, Txs, Self, Risk>) {}
}

/// On a current-thread runtime, which the runs do not need to be anything more.
#[tokio::test]
async fn each_run_gives_what_it_gives_in_run_backtests() {
    let constant = constant(MarketDataInMemory::new(Arc::new(
        (0..200).map(trade).collect(),
    )));
    let trading = |index: usize| BacktestArgsDynamic {
        id: index.to_string().into(),
        risk_free_return: Decimal::from(index),
        strategy: BuyThenSell {
            id: StrategyId::new("buy-then-sell"),
            quantity: Decimal::new(i64::try_from(index).unwrap() + 1, 4),
        },
        risk: DefaultRiskManager::<State>::default(),
    };

    let expected = run_backtests(Arc::clone(&constant), (0..7).map(trading))
        .await
        .unwrap();
    let parallel = run_backtests_parallel(constant, (0..7).map(trading), limit(3)).await;

    // The runs trade, and differ, or the comparison below would say little.
    let mut pnls = expected
        .summaries
        .iter()
        .map(|run| run.trading_summary.instruments[0].pnl)
        .collect::<Vec<_>>();
    pnls.dedup();
    assert_eq!(pnls.len(), 7);
    assert!(pnls.iter().all(|pnl| !pnl.is_zero()));

    assert_eq!(ids(&parallel), ["0", "1", "2", "3", "4", "5", "6"]);
    for (run, expected) in parallel.runs.iter().zip(&expected.summaries) {
        let summary = run.result.as_ref().unwrap();
        assert_eq!(summary.id, expected.id);
        assert_eq!(summary.risk_free_return, expected.risk_free_return);
        assert_eq!(
            summary.trading_summary.instruments,
            expected.trading_summary.instruments
        );
        assert_eq!(
            summary.trading_summary.assets,
            expected.trading_summary.assets
        );
    }
}

#[tokio::test]
async fn no_configurations_give_no_runs() {
    let constant = constant(PerRun::new(|_| std::future::ready(trades()).boxed()));
    let summary = run_backtests_parallel(constant, std::iter::empty::<Dynamic>(), None).await;
    assert!(summary.runs.is_empty());
}

/// The first run to open its data waits until every other has ended, so the runs end out of order.
/// A slow run also must not hold up those behind it, or the wait would never end.
#[tokio::test]
async fn results_come_in_the_order_given_whichever_run_ends_first() {
    let others = Arc::new(Semaphore::new(0));
    let constant = constant(PerRun::new({
        let others = Arc::clone(&others);
        move |run| {
            let others = Arc::clone(&others);
            async move {
                if run == 0 {
                    let _ended = others.acquire_many(5).await.unwrap();
                    return trades();
                }
                trades()
                    .chain(
                        futures::stream::once(async move {
                            others.add_permits(1);
                            futures::stream::empty()
                        })
                        .flatten(),
                    )
                    .boxed()
            }
            .boxed()
        }
    }));

    let sweep = run_backtests_parallel(constant, (0..6).map(dynamic), limit(2));
    let summary = tokio::time::timeout(LONG, sweep).await.unwrap();

    assert_eq!(ids(&summary), ["0", "1", "2", "3", "4", "5"]);
    for (index, run) in summary.runs.iter().enumerate() {
        let risk_free_return = run.result.as_ref().unwrap().risk_free_return;
        assert_eq!(risk_free_return, Decimal::from(index));
    }
}

/// Each run blocks its thread until three are running, which only threads of their own allow, and
/// no fourth starts while they do.
#[tokio::test]
async fn as_many_runs_at_once_as_the_limit_and_no_more() {
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let together = Arc::new(Barrier::new(3));
    let constant = constant(PerRun::new({
        let (running, most) = (Arc::clone(&running), Arc::clone(&most));
        move |_| {
            let (running, together) = (Arc::clone(&running), Arc::clone(&together));
            most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            together.wait();
            let last = futures::stream::once(async move {
                // Long enough for a fourth run to start, were it allowed to.
                tokio::time::sleep(Duration::from_millis(50)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                futures::stream::empty()
            });
            std::future::ready(trades().chain(last.flatten()).boxed()).boxed()
        }
    }));

    let sweep = run_backtests_parallel(constant, (0..9).map(dynamic), limit(3));
    let summary = tokio::time::timeout(LONG, sweep).await.unwrap();

    assert_eq!(succeeded(&summary), [true; 9]);
    assert_eq!(most.load(Ordering::SeqCst), 3);
}

/// The iterator is asked for a configuration only once a run can start with it.
#[tokio::test]
async fn configurations_are_taken_as_runs_can_start() {
    let taken = Arc::new(AtomicUsize::new(0));
    let taken_at_open = Arc::new(std::sync::Mutex::new(vec![]));
    let constant = constant(PerRun::new({
        let (taken, taken_at_open) = (Arc::clone(&taken), Arc::clone(&taken_at_open));
        move |_| {
            let taken = taken.load(Ordering::SeqCst);
            taken_at_open.lock().unwrap().push(taken);
            std::future::ready(trades()).boxed()
        }
    }));

    let configurations = (0..4).map(|index| {
        taken.fetch_add(1, Ordering::SeqCst);
        dynamic(index)
    });
    run_backtests_parallel(constant, configurations, limit(1)).await;

    assert_eq!(*taken_at_open.lock().unwrap(), [1, 2, 3, 4]);
}

/// One run at a time, so the second to open its data is the second configuration.
#[tokio::test]
async fn a_failed_run_keeps_its_error_and_the_others_go_on() {
    let failure = || RustradeError::BacktestMarketData("page 3 fetch failed".to_owned());
    let constant = constant(PerRun::new(move |run| {
        let end = if run == 1 {
            vec![Err(failure())]
        } else {
            vec![]
        };
        std::future::ready(trades().chain(futures::stream::iter(end)).boxed()).boxed()
    }));

    let summary = run_backtests_parallel(constant, (0..4).map(dynamic), limit(1)).await;

    assert_eq!(succeeded(&summary), [true, false, true, true]);
    assert_eq!(summary.runs[1].id, "1");
    assert_eq!(summary.runs[1].result, Err(failure()));
}

#[tokio::test]
async fn a_run_that_panics_gives_an_error_with_its_message() {
    let constant = constant(PerRun::new(|run| {
        let events = trades().inspect(move |_| match run {
            0 => panic!("a literal message"),
            1 => panic!("run {run} has a formatted one"),
            2 => std::panic::panic_any(run),
            _ => {}
        });
        std::future::ready(events.boxed()).boxed()
    }));

    let summary = run_backtests_parallel(constant, (0..4).map(dynamic), limit(1)).await;

    let errors = summary.runs[..3]
        .iter()
        .map(|run| run.result.as_ref().unwrap_err().to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        errors,
        [
            "JoinError: backtest panicked: a literal message",
            "JoinError: backtest panicked: run 1 has a formatted one",
            "JoinError: backtest panicked: no message",
        ]
    );
    assert!(summary.runs[3].result.is_ok());
}

/// Counts the streams alive, so a test can see that a stopped run let go of its data.
struct Alive(Arc<AtomicUsize>);

impl Alive {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(count))
    }
}

impl Drop for Alive {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Data that is always ready never makes a run wait, and this has no end, so only a run that looks
/// for the stop lets go of it.
#[tokio::test]
async fn dropping_the_sweep_stops_runs_whose_data_is_always_ready() {
    let (alive, drawn) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
    let constant = constant(PerRun::new({
        let (alive, drawn) = (Arc::clone(&alive), Arc::clone(&drawn));
        move |_| {
            let (held, drawn) = (Alive::new(&alive), Arc::clone(&drawn));
            let endless = futures::stream::iter((0..).map(move |second| {
                let _held = &held;
                drawn.fetch_add(1, Ordering::SeqCst);
                Ok(trade(second))
            }));
            std::future::ready(endless.boxed()).boxed()
        }
    }));

    let mut sweep = Box::pin(run_backtests_parallel(
        constant,
        (0..3).map(dynamic),
        limit(2),
    ));
    assert!((&mut sweep).now_or_never().is_none());
    until("both runs are under way", || {
        alive.load(Ordering::SeqCst) == 2 && drawn.load(Ordering::SeqCst) > 100
    })
    .await;
    drop(sweep);

    until("both runs let go of their data", || {
        alive.load(Ordering::SeqCst) == 0
    })
    .await;
}

/// Never ready. Adds one to `waiting` when it is first polled, so a test can tell that a run waits.
fn never(waiting: Arc<AtomicUsize>) -> impl Future<Output = ()> + Send + 'static {
    let mut polled = false;
    std::future::poll_fn(move |_| {
        if !std::mem::replace(&mut polled, true) {
            waiting.fetch_add(1, Ordering::SeqCst);
        }
        std::task::Poll::Pending
    })
}

/// A run waiting for data that never comes, one while it opens its source and one after a first
/// event, is woken to stop.
#[tokio::test]
async fn dropping_the_sweep_stops_runs_waiting_for_data() {
    let (alive, waiting) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
    let constant = constant(PerRun::new({
        let (alive, waiting) = (Arc::clone(&alive), Arc::clone(&waiting));
        move |run| {
            let (held, never) = (Alive::new(&alive), never(Arc::clone(&waiting)));
            async move {
                if run == 0 {
                    never.await;
                    return trades();
                }
                let no_event = never.map(|()| futures::stream::empty());
                futures::stream::iter([Ok(trade(0))])
                    .chain(futures::stream::once(no_event).flatten())
                    .inspect(move |_| {
                        let _held = &held;
                    })
                    .boxed()
            }
            .boxed()
        }
    }));

    let mut sweep = Box::pin(run_backtests_parallel(
        constant,
        (0..2).map(dynamic),
        limit(2),
    ));
    assert!((&mut sweep).now_or_never().is_none());
    until("both runs are waiting", || {
        waiting.load(Ordering::SeqCst) == 2
    })
    .await;
    assert_eq!(alive.load(Ordering::SeqCst), 2);
    drop(sweep);

    until("both runs let go of their data", || {
        alive.load(Ordering::SeqCst) == 0
    })
    .await;
}

/// A venue feed is read between two market events, so a long stretch of it can keep a run from its
/// market data: the stop is looked for there too.
#[tokio::test]
async fn dropping_the_sweep_stops_a_run_reading_its_venue_feed() {
    let (alive, drawn) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
    let venue_feed = PerRun::new({
        let (alive, drawn) = (Arc::clone(&alive), Arc::clone(&drawn));
        move |_| {
            let (held, drawn) = (Alive::new(&alive), Arc::clone(&drawn));
            let endless = futures::stream::iter((0..).map(move |second| {
                let _held = &held;
                drawn.fetch_add(1, Ordering::SeqCst);
                Ok(trade(second))
            }));
            std::future::ready(endless.boxed()).boxed()
        }
    });
    // The second event is over 30 years after the first, which the feed does not reach.
    let market_data = MarketDataInMemory::new(Arc::new(vec![trade(0), trade(1_000_000_000)]));
    let constant = Arc::unwrap_or_clone(constant(market_data)).with_venue_feed(venue_feed);

    let mut sweep = Box::pin(run_backtests_parallel(
        Arc::new(constant),
        [dynamic(0)],
        None,
    ));
    assert!((&mut sweep).now_or_never().is_none());
    until("the run is reading its feed", || {
        drawn.load(Ordering::SeqCst) > 100
    })
    .await;
    drop(sweep);

    until("the run let go of its feed", || {
        alive.load(Ordering::SeqCst) == 0
    })
    .await;
}

/// Keeps what is logged, so a test can read it back.
#[derive(Clone, Default)]
struct Logged(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logged {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The only test that sets the process's subscriber, which the other tests then log to as well.
#[tokio::test]
async fn what_a_run_logs_names_the_run() {
    let logged = Logged::default();
    let writer = logged.clone();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();
    let constant = constant(PerRun::new(|_| {
        tracing::info!("opened by the run of this test");
        std::future::ready(trades()).boxed()
    }));

    let sweep = run_backtests_parallel(constant, [dynamic(41), dynamic(42)], limit(1));
    sweep.instrument(tracing::info_span!("my_sweep")).await;

    let logged = String::from_utf8(logged.0.lock().unwrap().clone()).unwrap();
    let lines = logged
        .lines()
        .filter(|line| line.contains("opened by the run of this test"))
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 2, "{logged}");
    assert!(
        lines[0].contains("my_sweep:backtest{id=41}"),
        "{}",
        lines[0]
    );
    assert!(
        lines[1].contains("my_sweep:backtest{id=42}"),
        "{}",
        lines[1]
    );
}
