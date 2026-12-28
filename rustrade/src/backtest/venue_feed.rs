use super::market_data::BacktestMarketData;
use crate::error::RustradeError;
use futures::Stream;
use rustrade_data::streams::consumer::MarketStreamEvent;
use rustrade_instrument::instrument::InstrumentIndex;

/// Market data for a backtest's simulated venues alone, which its strategy is never shown.
///
/// Set with [`BacktestArgsConstant::with_venue_feed`](super::BacktestArgsConstant::with_venue_feed),
/// so that orders are matched against finer data than the strategy decides on. What the venues do
/// with it is documented under `# A venue feed` on [`SimRunner`](crate::execution::sim::SimRunner).
///
/// Every [`BacktestMarketData`] is one, so [`MarketDataInMemory`](super::market_data::MarketDataInMemory)
/// and [`MarketDataStreamed`](super::market_data::MarketDataStreamed) both serve. `Kind` is the
/// kind of the strategy's own market data: the venues keep one market per instrument, folded from
/// both.
///
/// # Caller obligations
/// The stream must be ascending by `time_exchange`. One that is not aborts the backtest, unless
/// the disorder is before the session start, where events are read only to be left out.
///
/// # Failure model
/// An `Err` item aborts the backtest, as one from the market data does: carrying on without the
/// rest of the feed would match the orders after it against coarser data than those before.
pub trait BacktestVenueFeed<Kind> {
    /// Return the feed's events, or `None` if there is no feed.
    ///
    /// `None` is not an empty stream: a feed that gives the venues nothing fails the backtest with
    /// [`VenueFeedError::ReachedNoVenue`](crate::execution::sim::VenueFeedError::ReachedNoVenue).
    fn venue_stream(
        &self,
    ) -> impl Future<
        Output = Result<
            Option<
                impl Stream<Item = Result<MarketStreamEvent<InstrumentIndex, Kind>, RustradeError>>
                + Send
                + 'static,
            >,
            RustradeError,
        >,
    >;
}

impl<MarketData> BacktestVenueFeed<MarketData::Kind> for MarketData
where
    MarketData: BacktestMarketData,
{
    async fn venue_stream(
        &self,
    ) -> Result<
        Option<
            impl Stream<
                Item = Result<MarketStreamEvent<InstrumentIndex, MarketData::Kind>, RustradeError>,
            > + Send
            + 'static,
        >,
        RustradeError,
    > {
        self.stream().await.map(Some)
    }
}

/// No venue feed: the simulated venues see the strategy's market data only. The default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoVenueFeed;

impl<Kind> BacktestVenueFeed<Kind> for NoVenueFeed
where
    Kind: Send + 'static,
{
    async fn venue_stream(
        &self,
    ) -> Result<
        Option<
            impl Stream<Item = Result<MarketStreamEvent<InstrumentIndex, Kind>, RustradeError>>
            + Send
            + 'static,
        >,
        RustradeError,
    > {
        Ok(None::<futures::stream::Empty<_>>)
    }
}
