//! The London Strategic Edge stream transformer.
//!
//! Decoding is delegated wholesale to [`StatelessTransformer`] — one provider frame maps to one
//! event and nothing about it needs state. What this type adds is, on the options dataset, the
//! count of prints for contracts nobody registered.

use super::{live::subscribes_per_underlying, tick::LseMessage};
use crate::exchange::osi;
use crate::{
    Identifier,
    error::DataError,
    event::{MarketEvent, MarketIter},
    exchange::Connector,
    subscription::{Map, SubscriptionKind},
    transformer::{ExchangeTransformer, stateless::StatelessTransformer},
};
use fnv::FnvHashSet;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Transformer, protocol::websocket::WsMessage, subscription::SubscriptionId,
};
use serde::Deserialize;
use smol_str::SmolStr;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tracing::{info, warn};

/// How often the options dataset reports the prints it dropped for unregistered contracts.
///
/// A minute keeps a busy connection to one line per underlying per minute — at one registered
/// contract on a busy index ETF, that line stands in for thousands of dropped prints.
pub const UNREGISTERED_REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// Transformer for every London Strategic Edge subscription kind: a pass-through to
/// [`StatelessTransformer`], save for the options dataset's count of unregistered contracts.
#[derive(Debug)]
pub struct LseTransformer<Exchange, InstrumentKey, Kind> {
    inner: StatelessTransformer<Exchange, InstrumentKey, Kind, LseMessage>,

    /// Present on the options dataset only, where most of what arrives was never registered.
    unregistered: Option<UnregisteredContracts>,
}

/// The options dataset's count of prints for contracts nobody registered.
///
/// # Why a count and not an error per print
/// One subscribe delivers an underlying's whole chain, so a stream registering a handful of
/// contracts receives prints for thousands it did not — measured at around 45 a second on one busy
/// underlying. Resolved like any other frame, each would become an "unidentifiable" error, drowning
/// every real one. They are expected, so they are dropped; but silently dropping them would hide
/// the one case that is a mistake — a registered contract spelled differently from the one that
/// trades, whose prints would all land here — so they are counted per underlying and reported
/// every [`UNREGISTERED_REPORT_INTERVAL`].
#[derive(Debug)]
struct UnregisteredContracts {
    exchange: ExchangeId,
    registered: FnvHashSet<SubscriptionId>,

    /// Ordered so the report lists underlyings in the same order every time.
    tally: BTreeMap<SmolStr, UnregisteredTally>,
    window_start: Instant,
}

/// What one underlying delivered for unregistered contracts since the last report.
#[derive(Debug, Default)]
struct UnregisteredTally {
    prints: u64,
    contracts: FnvHashSet<SubscriptionId>,
}

impl<Exchange, InstrumentKey, Kind> LseTransformer<Exchange, InstrumentKey, Kind>
where
    Exchange: Connector + Send,
    InstrumentKey: Clone + Send + Sync,
    Kind: SubscriptionKind + Send,
    Kind::Event: Sync,
    MarketIter<InstrumentKey, Kind::Event>: From<(ExchangeId, InstrumentKey, LseMessage)>,
{
    /// Construct a transformer, counting unregistered contracts on the options dataset.
    pub(super) async fn new(
        instrument_map: Map<InstrumentKey>,
        initial_snapshots: &[MarketEvent<InstrumentKey, Kind::Event>],
        ws_sink_tx: mpsc::UnboundedSender<WsMessage>,
    ) -> Result<Self, DataError> {
        let unregistered = subscribes_per_underlying(Exchange::ID).then(|| {
            UnregisteredContracts::new(Exchange::ID, instrument_map.0.keys().cloned().collect())
        });

        let inner =
            StatelessTransformer::init(instrument_map, initial_snapshots, ws_sink_tx).await?;

        Ok(Self {
            inner,
            unregistered,
        })
    }
}

impl<Exchange, InstrumentKey, Kind> ExchangeTransformer<Exchange, InstrumentKey, Kind>
    for LseTransformer<Exchange, InstrumentKey, Kind>
where
    Exchange: Connector + Send,
    InstrumentKey: Clone + Send + Sync,
    Kind: SubscriptionKind + Send,
    Kind::Event: Sync,
    MarketIter<InstrumentKey, Kind::Event>: From<(ExchangeId, InstrumentKey, LseMessage)>,
{
    /// Initialise.
    ///
    /// Initial snapshots are forwarded rather than dropped here, so this layer stops being the
    /// place they are lost. That is as far as forwarding reaches: the inner
    /// [`StatelessTransformer`]'s own `init` discards the argument unconditionally, as every
    /// stateless connector's does, and this provider's streams fetch no snapshot for it to
    /// discard. A future LSE kind that does fetch one would
    /// need a transformer not backed by `StatelessTransformer` before the snapshot reached it —
    /// forwarding is what makes that a visible gap rather than one hidden behind a `&[]` at the
    /// call site.
    async fn init(
        instrument_map: Map<InstrumentKey>,
        initial_snapshots: &[MarketEvent<InstrumentKey, Kind::Event>],
        ws_sink_tx: mpsc::UnboundedSender<WsMessage>,
    ) -> Result<Self, DataError> {
        Self::new(instrument_map, initial_snapshots, ws_sink_tx).await
    }
}

impl<Exchange, InstrumentKey, Kind> Transformer for LseTransformer<Exchange, InstrumentKey, Kind>
where
    Exchange: Connector,
    InstrumentKey: Clone,
    Kind: SubscriptionKind,
    MarketIter<InstrumentKey, Kind::Event>: From<(ExchangeId, InstrumentKey, LseMessage)>,
{
    type Error = DataError;
    type Input = LseMessage;
    type Output = MarketEvent<InstrumentKey, Kind::Event>;
    type OutputIter = Vec<Result<Self::Output, Self::Error>>;

    fn transform(&mut self, input: Self::Input) -> Self::OutputIter {
        // A rejection. The shared connection consumes these rather than routing them -- one names
        // no symbol, so there is no stream to route it to -- but one arriving here by any other
        // route must still be reported: nothing downstream can act on it, and the stream simply
        // stops producing events for whatever was dropped, so a rejection is the last thing that
        // may reach the consumer as silence.
        if let LseMessage::Error { code, message } = &input {
            warn!(
                exchange = %Exchange::ID,
                code = code.as_deref().unwrap_or("unknown"),
                message = message.as_deref().unwrap_or("no message"),
                "London Strategic Edge rejected something after the handshake completed; the \
                 rejection does not name a symbol, so check whether a subscription has gone quiet",
            );

            return vec![];
        }

        // A print for an option contract nobody registered: counted, not converted into an error.
        // The report is checked on every option tick, registered or not, so it keeps its cadence
        // however few unregistered prints arrive.
        if let Some(unregistered) = self.unregistered.as_mut()
            && let LseMessage::Tick(tick) = &input
        {
            let dropped = unregistered.absorb(&tick.subscription_id);
            unregistered.report_if_due(Instant::now());

            if dropped {
                return vec![];
            }
        }

        self.inner.transform(input)
    }
}

impl UnregisteredContracts {
    fn new(exchange: ExchangeId, registered: FnvHashSet<SubscriptionId>) -> Self {
        Self {
            exchange,
            registered,
            tally: BTreeMap::new(),
            window_start: Instant::now(),
        }
    }

    /// Count a print if nobody registered its contract. `true` means it was counted and must be
    /// dropped; `false` means it is registered and passes through.
    fn absorb(&mut self, subscription_id: &SubscriptionId) -> bool {
        if self.registered.contains(subscription_id) {
            return false;
        }

        // A subscription identifier is the symbol, and every symbol on this channel is an OSI
        // contract, so the root is always found; were one not, it is tallied under itself rather
        // than lost.
        let symbol = subscription_id.as_ref();
        let underlying = osi::root(symbol).unwrap_or(symbol);

        // Looked up before inserting so the common case -- an underlying already tallied this
        // window -- builds no owned key.
        let tally = match self.tally.get_mut(underlying) {
            Some(tally) => tally,
            None => self.tally.entry(SmolStr::new(underlying)).or_default(),
        };
        tally.prints += 1;
        tally.contracts.insert(subscription_id.clone());

        true
    }

    /// Report what was counted and start a new window, if the current one has run its course.
    fn report_if_due(&mut self, now: Instant) {
        let window = now.saturating_duration_since(self.window_start);
        if window < UNREGISTERED_REPORT_INTERVAL {
            return;
        }

        for (underlying, tally) in std::mem::take(&mut self.tally) {
            info!(
                exchange = %self.exchange,
                %underlying,
                prints = tally.prints,
                contracts = tally.contracts.len(),
                window_secs = window.as_secs(),
                "London Strategic Edge delivered option prints for contracts nobody registered, \
                 and dropped them; register a contract to receive it, and if one you registered on \
                 this underlying is silent, check its OSI spelling, since a misspelled contract's \
                 prints are counted here",
            );
        }

        self.window_start = now;
    }
}

/// Bound required by [`StatelessTransformer`]'s decode path, restated here so this module's own
/// bounds stay legible.
const _: fn() = || {
    fn assert_identifiable<T: Identifier<Option<SubscriptionId>> + for<'de> Deserialize<'de>>() {}
    assert_identifiable::<LseMessage>();
};

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{exchange::lse::LseCrypto, subscription::trade::PublicTrades};
    use fnv::FnvHashMap;
    use rustrade_integration::subscription::SubscriptionId;

    type Subject = LseTransformer<LseCrypto, u8, PublicTrades>;

    fn id() -> SubscriptionId {
        super::super::mapper::subscription_id("BTC/USD")
    }

    fn tick(ts: &str, price: &str) -> LseMessage {
        serde_json::from_str(&format!(
            r#"{{"type":"tick","symbol":"BTC/USD","ts":"{ts}","price":{price},
                "bid":{price},"ask":42001.0,"volume":0.00155}}"#
        ))
        .unwrap()
    }

    async fn subject() -> Subject {
        let map = Map([(id(), 1_u8)]
            .into_iter()
            .collect::<FnvHashMap<SubscriptionId, u8>>());
        let (tx, _rx) = mpsc::unbounded_channel();

        Subject::new(map, &[], tx).await.unwrap()
    }

    #[tokio::test]
    async fn every_tick_is_emitted() {
        let mut subject = subject().await;

        for (ts, price) in [
            ("2026-01-02T09:00:00.000001Z", "1.0"),
            ("2026-01-02T09:00:00.000002Z", "2.0"),
        ] {
            let output = subject.transform(tick(ts, price));
            assert_eq!(output.len(), 1);
            assert!(output[0].is_ok());
        }
    }

    /// Identical repeats are genuine distinct prints, and must never be de-duplicated.
    #[tokio::test]
    async fn identical_live_ticks_are_never_deduplicated() {
        let mut subject = subject().await;

        let first = subject.transform(tick("2026-01-02T09:00:00.000001Z", "1.0"));
        let second = subject.transform(tick("2026-01-02T09:00:00.000001Z", "1.0"));

        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1, "an identical repeat is a distinct print");
    }

    /// A rejection raised after the handshake stopped reading carries no instrument and no instant.
    /// It is consumed for its `warn!` and must not reach a decoder.
    #[tokio::test]
    async fn a_rejection_yields_no_market_event() {
        let mut subject = subject().await;

        let rejection: LseMessage =
            serde_json::from_str(r#"{"type":"error","code":"RATE_LIMITED","message":"slow down"}"#)
                .unwrap();

        assert!(subject.transform(rejection).is_empty());
    }

    mod unregistered_contracts {
        use super::*;
        use crate::exchange::lse::LseOptions;

        type OptionsSubject = LseTransformer<LseOptions, u8, PublicTrades>;

        const REGISTERED: &str = "SPY260930C00700000";

        fn option_tick(symbol: &str) -> LseMessage {
            serde_json::from_str(&format!(
                r#"{{"type":"tick","symbol":"{symbol}","ts":"2026-01-02T15:00:00+00:00",
                    "price":1.25,"bid":null,"ask":null,"volume":3,"name":"label"}}"#
            ))
            .unwrap()
        }

        async fn options_subject() -> OptionsSubject {
            let map = Map([(
                super::super::super::mapper::subscription_id(REGISTERED),
                1_u8,
            )]
            .into_iter()
            .collect::<FnvHashMap<SubscriptionId, u8>>());
            let (tx, _rx) = mpsc::unbounded_channel();

            OptionsSubject::new(map, &[], tx).await.unwrap()
        }

        fn tally(subject: &OptionsSubject) -> Vec<(String, u64, usize)> {
            subject
                .unregistered
                .as_ref()
                .unwrap()
                .tally
                .iter()
                .map(|(underlying, tally)| {
                    (underlying.to_string(), tally.prints, tally.contracts.len())
                })
                .collect()
        }

        #[tokio::test]
        async fn a_registered_contract_is_emitted() {
            let mut subject = options_subject().await;

            let output = subject.transform(option_tick(REGISTERED));
            assert_eq!(output.len(), 1);
            assert!(output[0].is_ok());
            assert!(tally(&subject).is_empty());
        }

        /// The chain delivers thousands of contracts nobody asked for. Each one surfaced as an
        /// error would bury every real error on the stream.
        #[tokio::test]
        async fn an_unregistered_contract_is_counted_rather_than_raised() {
            let mut subject = options_subject().await;

            assert!(
                subject
                    .transform(option_tick("SPY260930C00701000"))
                    .is_empty()
            );
            assert!(
                subject
                    .transform(option_tick("SPY260930C00701000"))
                    .is_empty()
            );
            assert!(
                subject
                    .transform(option_tick("SPY260930P00650000"))
                    .is_empty()
            );
            assert!(
                subject
                    .transform(option_tick("QQQ260930C00500000"))
                    .is_empty()
            );

            assert_eq!(
                tally(&subject),
                [("QQQ".to_owned(), 1, 1), ("SPY".to_owned(), 3, 2)]
            );
        }

        #[tokio::test]
        async fn the_count_is_kept_until_the_interval_has_run() {
            let mut subject = options_subject().await;
            subject.transform(option_tick("SPY260930C00701000"));

            let unregistered = subject.unregistered.as_mut().unwrap();
            let opened = unregistered.window_start;

            unregistered.report_if_due(opened + UNREGISTERED_REPORT_INTERVAL / 2);
            assert_eq!(tally(&subject).len(), 1);
        }

        #[tokio::test]
        async fn a_report_starts_a_new_window() {
            let mut subject = options_subject().await;
            subject.transform(option_tick("SPY260930C00701000"));

            let unregistered = subject.unregistered.as_mut().unwrap();
            let due = unregistered.window_start + UNREGISTERED_REPORT_INTERVAL;

            unregistered.report_if_due(due);
            assert!(tally(&subject).is_empty());
            assert_eq!(subject.unregistered.as_ref().unwrap().window_start, due);
        }

        /// Only the options dataset fans out, so only it counts. Elsewhere an unregistered symbol
        /// is a genuine mismatch and stays an error.
        #[tokio::test]
        async fn other_datasets_keep_no_count() {
            assert!(subject().await.unregistered.is_none());
        }
    }
}
