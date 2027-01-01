//! Running a sweep's backtests on threads of their own.

use super::{
    BacktestArgsConstant, BacktestArgsDynamic,
    aux_events::AuxEventSource,
    backtest_stoppable,
    market_data::BacktestMarketData,
    summary::{ParallelBacktestSummary, ParallelRun},
    venue_feed::BacktestVenueFeed,
};
use crate::{
    engine::{
        Processor,
        clock::HistoricalClock,
        execution_tx::MultiExchangeTxMap,
        state::{EngineState, instrument::data::InstrumentDataState},
    },
    error::RustradeError,
    execution::sim::VenueMarketUpdate,
    risk::RiskManager,
    statistic::time::TimeInterval,
    strategy::{
        algo::AlgoStrategy, cash_flow_attribution::CashFlowAttributionStrategy,
        close_positions::ClosePositionsStrategy, on_disconnect::OnDisconnectStrategy,
        on_trading_disabled::OnTradingDisabled,
    },
};
use futures::{
    Stream, StreamExt,
    channel::oneshot,
    future::{AbortHandle, Abortable},
};
use rustrade_data::event::MarketEvent;
use rustrade_execution::AccountEvent;
use rustrade_instrument::{
    asset::AssetIndex, exchange::ExchangeIndex, instrument::InstrumentIndex,
};
use std::{
    any::Any,
    fmt::Debug,
    num::NonZeroUsize,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    thread,
};
use tokio::runtime::Handle;
use tracing::error_span;

/// Run multiple backtests on several cores, each with different strategy parameters.
///
/// Where [`run_backtests`](super::run_backtests) runs them all on the calling task and fails with
/// the first that does, this gives each run a thread of its own, and a result of its own, so one
/// that fails leaves the others running. Each gives the result it gives alone. The results come
/// back in the order of `args_dynamic_iter`, whichever run ends first.
///
/// # How many run at once
/// At most `max_at_once`, or as many as [`thread::available_parallelism`] gives when `None`. The
/// next configuration is taken from `args_dynamic_iter` only when a run can start, so the iterator
/// can build a long sweep's strategies as they are needed.
///
/// Each run in progress holds its own engine state and open data source. Data in memory, as in
/// [`MarketDataInMemory`](super::market_data::MarketDataInMemory), is shared by them all. A source
/// that reads a file or a provider is read once by each, so runs at once multiply open files,
/// read-ahead memory and requests: choose a limit that suits it.
///
/// # A run that fails
/// Its error is its [`ParallelRun::result`], and the others go on. A run that panics gives a
/// [`RustradeError::JoinError`] with the panic's message, and so does one whose thread the system
/// would not start, with the reason. A failure every run shares, such as a source that cannot be
/// read, is met by each in turn: to stop at the first instead, use
/// [`run_backtests`](super::run_backtests).
///
/// # Stopping the sweep
/// Dropping the returned future stops it. No further run starts, and each run in progress ends
/// before the next event of its market data or venue feed, or at once while it waits for one. Its
/// thread ends shortly after the drop, not before the drop returns.
///
/// # The Tokio runtime
/// The runs do not use the runtime's worker threads, so they use several cores on a current-thread
/// runtime too. The runtime drives the timers and sockets a data source may use, and runs any task
/// it spawns. A current-thread one does that only while a thread is in
/// [`Runtime::block_on`](tokio::runtime::Runtime::block_on), so await the sweep from there, as
/// `#[tokio::main]` and `#[tokio::test]` do, or such a source waits for ever.
///
/// # Logging
/// What a run logs is in a span named `backtest` with its `id`, within the span the sweep is
/// awaited in. It logs from its own thread, so a subscriber set for the current thread alone does
/// not see it.
///
/// # Panics
/// The future panics when first polled outside a Tokio runtime.
pub async fn run_backtests_parallel<
    MarketData,
    SummaryInterval,
    Strategy,
    Risk,
    GlobalData,
    InstrumentData,
    Aux,
    VenueFeed,
>(
    args_constant: Arc<
        BacktestArgsConstant<
            MarketData,
            SummaryInterval,
            EngineState<GlobalData, InstrumentData>,
            Aux,
            VenueFeed,
        >,
    >,
    args_dynamic_iter: impl IntoIterator<Item = BacktestArgsDynamic<Strategy, Risk>>,
    max_at_once: Option<NonZeroUsize>,
) -> ParallelBacktestSummary<SummaryInterval>
where
    MarketData: BacktestMarketData<Kind = InstrumentData::MarketEventKind> + Send + Sync + 'static,
    // The simulated venues are fed each market event before the `Engine` sees it, which needs
    // a way to read a market out of this kind. Satisfied by `DataKind`.
    InstrumentData::MarketEventKind: VenueMarketUpdate,
    SummaryInterval: TimeInterval + Send + Sync + 'static,
    Strategy: AlgoStrategy<State = EngineState<GlobalData, InstrumentData>>
        + ClosePositionsStrategy<State = EngineState<GlobalData, InstrumentData>>
        + CashFlowAttributionStrategy<State = EngineState<GlobalData, InstrumentData>>
        + OnTradingDisabled<
            HistoricalClock,
            EngineState<GlobalData, InstrumentData>,
            MultiExchangeTxMap,
            Risk,
        > + OnDisconnectStrategy<
            HistoricalClock,
            EngineState<GlobalData, InstrumentData>,
            MultiExchangeTxMap,
            Risk,
        > + Send
        + 'static,
    <Strategy as OnTradingDisabled<
        HistoricalClock,
        EngineState<GlobalData, InstrumentData>,
        MultiExchangeTxMap,
        Risk,
    >>::OnTradingDisabled: Debug + Clone + Send,
    <Strategy as OnDisconnectStrategy<
        HistoricalClock,
        EngineState<GlobalData, InstrumentData>,
        MultiExchangeTxMap,
        Risk,
    >>::OnDisconnect: Debug + Clone + Send,
    Risk: RiskManager<State = EngineState<GlobalData, InstrumentData>> + Send + 'static,
    GlobalData: for<'a> Processor<&'a MarketEvent<InstrumentIndex, InstrumentData::MarketEventKind>>
        + for<'a> Processor<&'a AccountEvent>
        + Debug
        + Clone
        + Default
        + Send
        + Sync
        + 'static,
    InstrumentData: InstrumentDataState + Send + Sync + 'static,
    Aux: AuxEventSource<InstrumentData::MarketEventKind, ExchangeIndex, AssetIndex, InstrumentIndex>
        + Send
        + Sync
        + 'static,
    VenueFeed: BacktestVenueFeed<InstrumentData::MarketEventKind> + Send + Sync + 'static,
{
    let time_start = std::time::Instant::now();
    let runtime = Handle::current();
    let max_at_once = max_at_once
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);

    // `buffer_unordered` takes the next configuration only once a run has ended, and a run that is
    // slow does not hold up the ones behind it, as `buffered` would.
    let mut runs = futures::stream::iter(args_dynamic_iter.into_iter().enumerate())
        .map(|(index, args_dynamic)| {
            let id = args_dynamic.id.clone();
            let (stop, stopped) = AbortHandle::new_pair();
            let args_constant = Arc::clone(&args_constant);
            let runtime = runtime.clone();
            // At `error`, or a filter for warnings only would drop the span, and the caller's with
            // it, from the warnings it keeps.
            let span = error_span!("backtest", %id);
            let result = on_own_thread({
                let stop = stop.clone();
                move || {
                    let _in_span = span.entered();
                    // Built on the run's own thread: a data source's futures need not be `Send`.
                    runtime
                        .block_on(Abortable::new(
                            backtest_stoppable(args_constant, args_dynamic, Some(stop)),
                            stopped,
                        ))
                        // The terminal `EngineState` is dropped here, not when the sweep ends.
                        .map(|run| run.map(|result| result.summary))
                }
            });
            let stop = StopOnDrop(stop);
            async move {
                let result = match result.await {
                    Ok(Ok(result)) => result,
                    // Only `stop` aborts the run, and this future holds it.
                    Ok(Err(aborted)) => Err(RustradeError::JoinError(aborted.to_string())),
                    Err(error) => Err(error),
                };
                drop(stop);
                (index, ParallelRun { id, result })
            }
        })
        .buffer_unordered(max_at_once)
        .collect::<Vec<_>>()
        .await;

    runs.sort_unstable_by_key(|(index, _)| *index);
    ParallelBacktestSummary {
        duration: time_start.elapsed(),
        runs: runs.into_iter().map(|(_, run)| run).collect(),
    }
}

/// Run `work` on a new thread, started now, and give its output, or a
/// [`RustradeError::JoinError`] if it panicked or the thread could not be started.
fn on_own_thread<Output>(
    work: impl FnOnce() -> Output + Send + 'static,
) -> impl Future<Output = Result<Output, RustradeError>>
where
    Output: Send + 'static,
{
    let (output_tx, output_rx) = oneshot::channel();
    let started = thread::Builder::new()
        .name("backtest".to_owned())
        .spawn(move || {
            // Unwind safe: `work` is consumed, and its output is not used if it panicked.
            let output = std::panic::catch_unwind(AssertUnwindSafe(work));
            // The receiver is gone only when the sweep was dropped, which wants no output.
            let _ = output_tx.send(output);
        });

    async move {
        started.map_err(|error| {
            RustradeError::JoinError(format!("backtest thread could not be started: {error}"))
        })?;
        match output_rx.await {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(panic)) => Err(RustradeError::JoinError(format!(
                "backtest panicked: {}",
                panic_message(panic.as_ref())
            ))),
            Err(oneshot::Canceled) => Err(RustradeError::JoinError(
                "backtest thread ended without a result".to_owned(),
            )),
        }
    }
}

/// The message a thread panicked with. A panic raised with [`std::panic::panic_any`] may have none.
fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// Stops a run when dropped.
struct StopOnDrop(AbortHandle);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A stream that is never ready again once its run is stopped.
///
/// [`Abortable`] sees that a run was stopped only when the run is polled, and a run over data in
/// memory is polled once: its stream is always ready, so the run never gives way. Answering
/// [`Poll::Pending`] instead gives way at the next event. Nothing has to wake the run, because the
/// [`Abortable`] that polls it finds it stopped as soon as it gives way, and drops it.
#[pin_project::pin_project]
pub(super) struct Stoppable<St> {
    #[pin]
    stream: St,
    stop: Option<AbortHandle>,
}

impl<St> Stoppable<St> {
    /// `stream`, until `stop` is aborted. `None` is `stream` as it is.
    ///
    /// A `stop` must belong to an [`Abortable`] around the run that polls this, or the run hangs
    /// once stopped.
    pub(super) fn new(stream: St, stop: Option<AbortHandle>) -> Self {
        Self { stream, stop }
    }
}

impl<St> Stream for Stoppable<St>
where
    St: Stream,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if this.stop.as_ref().is_some_and(AbortHandle::is_aborted) {
            return Poll::Pending;
        }
        this.stream.poll_next(cx)
    }
}
