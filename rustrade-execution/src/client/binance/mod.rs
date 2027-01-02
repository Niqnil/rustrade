//! Binance execution clients.
//!
//! - [`BinanceSpot`] — Binance Spot `ExecutionClient` (REST + signed WebSocket API).
//! - [`BinanceMargin`] — Binance Margin (cross and isolated) `ExecutionClient` (REST
//!   orders/queries + the margin user-data stream, read with a listen key). Configured via
//!   [`BinanceMarginConfig`] and [`MarginEffect`](crate::margin::MarginEffect).
//!
//! Both clients share exchange-agnostic infrastructure (reconnect/backoff,
//! rate-limit tracking, event deduplication, error parsing, and the
//! Binance-string parsers) from the `shared` module, so resilience behaviour is
//! implemented once and reused rather than duplicated per client.
//!
//! # Orders are checked against the symbol's rules before they are sent
//!
//! Each client reads the symbol's tick, lot, notional and trailing-offset rules from Binance's
//! spot `exchangeInfo` on the symbol's first order, and refuses an order that breaks them without
//! sending it: a price or quantity off its grid as [`OrderError::InvalidPrecision`](crate::error::OrderError::InvalidPrecision)
//! with [`NotOnGrid`](crate::error::PrecisionLimit::NotOnGrid), and one outside its range as
//! [`OrderError::OutOfBounds`](crate::error::OrderError::OutOfBounds). Nothing is rounded.
//!
//! - **What is checked** is in [`OrderRules::check`](crate::rules::OrderRules::check). A pass is
//!   not a guarantee: the filters that need a reference price or account state stay the venue's.
//! - **Loading.** The first order on a symbol waits for its rules, up to 5 s. An order that finds
//!   them over an hour old uses them and starts a refresh, which it does not wait for. So an order
//!   can be checked against rules Binance has since changed, until the refresh lands: one that
//!   passes wrongly is refused by Binance, but one that fails wrongly is refused unsent. Rules
//!   older than 24 hours are not used, and the order waits as a first one does. A symbol whose
//!   rules did not load is sent unchecked, with a warning. `load_rules` on each client
//!   loads a set of symbols ahead of their first order, and `load_specs` loads them the same way
//!   and returns each as an `InstrumentSpec` for the symbol's
//!   [`Instrument`](rustrade_instrument::instrument::Instrument), counted in
//!   [`OrderQuantityUnits::Base`](rustrade_instrument::instrument::spec::OrderQuantityUnits::Base)
//!   (see [`OrderRules::instrument_spec`](crate::rules::OrderRules::instrument_spec)).
//! - **Margin** has no rules endpoint of its own, so [`BinanceMargin`] uses the pair's spot
//!   rules, which a margin order obeys.
//! - **Turning it off.** `pre_send_rules` on each config takes
//!   [`PreSendRules::Off`](crate::rules::PreSendRules::Off) to send every order and leave the
//!   rules to Binance, for when the loaded rules could be out of date.
//!
//! # Time in force
//! [`BinanceSpot`] and [`BinanceMargin`] take `GoodUntilCancelled` and `ImmediateOrCancel` on
//! every order kind, `post_only` on a limit order alone, which goes out as `LIMIT_MAKER`, and
//! `FillOrKill` on a limit-priced order alone ([`BinanceSpot::TIME_IN_FORCE`]). They refuse any
//! other unsent with
//! [`OrderError::UnsupportedTimeInForce`](crate::error::OrderError::UnsupportedTimeInForce),
//! rather than drop it: a market, stop, take-profit or trailing order carries no `timeInForce` to
//! Binance and works as a market order, which fills what it can and expires the rest. So
//! `GoodUntilEndOfDay`, `GoodTillDate`, `AtOpen` or `AtClose` would otherwise be lost, and
//! `post_only` or `FillOrKill` broken.
//!
//! # Every fill on the account is delivered
//!
//! Both clients' account streams report every fill on the account, whoever placed the order:
//! this client, another API client, another program, or the venue's own app. Binance marks none
//! of them as another client's, so each arrives as [`TradeOrigin::Order`](crate::trade::TradeOrigin::Order).
//! Fill recovery after a reconnect and `fetch_trades` read the account's fills the same way.
//!
//! A consumer that trades the account outside the engine it feeds therefore filters those fills
//! out itself. [`Trade::client_order_id`](crate::trade::Trade::client_order_id) carries the client
//! order id each fill's order was placed with, so orders placed outside the engine under ids
//! of their own, such as with a prefix, can be recognised by their fills.
//!
//! # Account stream reconnection
//!
//! Both clients' account streams reconnect by themselves, with the same budget, when the
//! connection drops or goes silent. The heartbeat is checked every 30 s: a check that finds no
//! frame or ping since the last one reconnects, except the first check on each connection, which
//! is a grace. Silence is therefore noticed after 30 to 60 s. Each reconnect recovers the fills
//! and order endings the stream missed (see each client's `account_stream`), then restates its
//! balances (see [below](#balance-restatement-after-a-reconnect)).
//!
//! The span of fills a reconnect recovers is placed on Binance's clock, as the times Binance
//! stamped on the stream's events show it (each event's `E`), counted on from their arrival on a
//! monotonic clock. So a host clock ahead of Binance's does not start the span after fills Binance
//! stamped during the outage, and one stepped back before the reconnect does not end it early.
//! Before the stream's first event the span starts from this host's time.
//!
//! - **Reports.** The stream reports a dropped connection as
//!   [`AccountConnection::Lost`](crate::AccountConnection::Lost), once per outage, and
//!   [`AccountConnection::Restored`](crate::AccountConnection::Restored) once a new connection is
//!   up and the missed fills and ended orders are recovered or given up on. The [restated
//!   balances](#balance-restatement-after-a-reconnect) come before it, unless their first read
//!   fails or has to wait.
//! - **Attempts.** A dropped connection, and each reconnect that fails after it, spends one
//!   attempt: a wait, then a reconnect. A reconnect fails when its connect, its user-data
//!   subscribe, or for [`BinanceMargin`] its listen-key request fails. The waits double from 1 s
//!   up to 30 s: 1, 2, 4, 8, 16, then 30 s.
//! - **Reset.** A heartbeat check that finds a frame or ping clears the attempts spent before it,
//!   so only failures in a row count. A connection the venue accepts and then drops or leaves
//!   silent before such a check counts as a failed reconnect. The answer to the subscribe is not
//!   a frame for this purpose.
//! - **Giving up.** Once 10 reconnects in a row have failed, after about three minutes of waiting
//!   in all, the stream ends with
//!   [`AccountEventKind::StreamTerminated`](crate::AccountEventKind::StreamTerminated) carrying
//!   [`ReconnectBudgetExhausted`](crate::error::StreamTerminationReason::ReconnectBudgetExhausted)
//!   and the last failure.
//! - **Rate limits.** A reconnect is never attempted during a rate-limit cooldown. A cooldown of
//!   10 s or less is waited out without spending an attempt. A longer one ends the stream at once
//!   with [`RateLimited`](crate::error::StreamTerminationReason::RateLimited), carrying the time
//!   left. See each client's "Rate limits" docs.
//! - **Opening is not retried.** A failed `account_stream` call returns its error. Whether and
//!   when to try again is the caller's decision, as it is after the stream ends.
//!
//! [`BinanceMargin`] also reconnects with a new listen key when Binance says the old one has
//! expired, which spends an attempt like any other failure. Its key is kept alive as each
//! connection opens and every 30 minutes after, which Binance documents as enough to keep it
//! valid.
//!
//! # Balance restatement after a reconnect
//!
//! A balance or debt event the venue sends while an account stream is down is lost, so each
//! reconnect restates the account's balances. Once the gap's fills have been read, the stream
//! reads the balances over REST and delivers each of the `assets` it was opened for (all of them
//! when empty) as a [`BalanceSnapshot`](crate::AccountEventKind::BalanceSnapshot), debt included.
//! An isolated margin stream delivers its pairs' base and quote as
//! [`InstrumentBalanceSnapshot`](crate::AccountEventKind::InstrumentBalanceSnapshot)s instead:
//! each pair's base, then its quote, the pairs in no particular order.
//!
//! - **Stamp.** The earlier of this host's time and the venue's time when the read's request was
//!   sent, as the stream's own events and the server-time reads show the venue's clock (see
//!   below), less 5 s for Binance's REST view trailing its stream. A stream event newer than the
//!   state the read shows then still applies over it. The read starts no sooner than 5 s, on the
//!   venue's clock, after the latest balance or debt event the stream delivered, and its stamp is
//!   never earlier than that event's: an earlier one would leave the engine keeping that event's
//!   state.
//! - **Failure.** A read that fails, or does not finish within 30 s (waits for rate limits
//!   included), is logged at `warn` and retried while connected, after 5 s and then twice as long
//!   each time, up to 2 minutes. It is never given up. A later reconnect replaces it with a read
//!   due at once.
//! - **Fills not yet recovered.** A gap whose fill read failed does not hold the restatement
//!   back, so the balances can include fills the stream has yet to deliver. They follow when the
//!   gap's retry reads them, or never if it is given up (see
//!   [`FillRecoveryGaveUp`](crate::AccountEventKind::FillRecoveryGaveUp)).
//! - **Retries wait on it.** The restatement, the gaps' fill reads and the order checks are retried
//!   one at a time, so a restatement read can delay a retry due meanwhile by up to its 30 s.
//! - **Cost.** One account read per reconnect: weight 20 on spot, 10 on cross margin, and 10 per
//!   five isolated pairs.
//!
//! # Amending an order
//!
//! [`BinanceSpot`] amends an order through Binance's keep-priority amend: it lowers the order's
//! total quantity in place, and the order keeps its venue order id, its client order id and its
//! place in the queue. Nothing else can be amended, and [`BinanceMargin`] amends nothing: margin
//! has no amend. An amend Binance would refuse is refused unsent, the symbol's rules included
//! (see `amend_order` on [`BinanceSpot`]).
//!
//! # Orders amended outside the client
//!
//! A spot keep-priority amend made outside this client, such as in Binance's interface or by
//! another program, keeps the order's venue order id and lowers its quantity. [`BinanceSpot`]'s
//! account stream reports it as the order's new state. Margin has no amend.
//!
//! - **A new client order id.** An amend that names a new client order id, or names none, so that
//!   Binance gives the order a random one, renames the order. The stream reports it under the new
//!   id, linked to the order it renames
//!   ([`OrderReport::replaces`](crate::order::report::OrderReport::replaces): the same venue order
//!   id and the old client order id), and a reader follows the order to its new id. Only the
//!   amend's own report links the two ids, and Binance no longer finds the order by the old one.
//! - **An amend down to the filled quantity or below** ends the order, in the amend's own report:
//!   it is reported ended as [`Expired`](crate::order::state::Expired), with what filled.
//! - **A rename made while the stream was disconnected** is followed by the reconnect's check of
//!   the orders held as live, which reports the order under its new id, linked to the order held,
//!   as the stream would have:
//!   - **listed open** under a new client order id, with the venue order id held for the order:
//!     from the open-order listing, with no further request;
//!   - **not listed**, live or ended: Binance answers the client order id held with `-2013`, so the
//!     order is looked up by the venue order id held (weight 4 more), and found there under its
//!     new client order id.
//!
//!   An order held without its venue order id, as one whose placement the stream never confirmed,
//!   cannot be found so, and is dropped as one Binance does not know, with a warning.
//!   [`OrderStatusClient::fetch_ended_orders`](crate::client::OrderStatusClient::fetch_ended_orders)
//!   leaves such a renamed order out (see [`BinanceSpot`]'s implementation).
//! - **A client order id a rename left can be reused.** Binance accepts a new order under it,
//!   even while the renamed order is open, and a lookup by it then finds the new order. So a
//!   lookup by client order id that finds an order under another venue order id than the one held
//!   is not taken for the order held, which is looked up by its venue order id instead.
//!
//! # Signed requests are stamped on Binance's clock
//!
//! Binance refuses a signed request stamped 1 s or more ahead of its clock, or more than
//! `recvWindow` (5 s) behind it, with `-1021`. So both clients stamp their signed requests with
//! Binance's clock as read from `GET /api/v3/time` (weight 1), rather than with this host's: the
//! earliest Binance's clock can read, counted on from the read on a monotonic clock. A stamp is
//! then never ahead of Binance's clock, trails it by about the time the read's answer took to
//! arrive, and does not move when this host's wall clock steps. [`BinanceMargin`] reads the time
//! from the spot API, as margin has no endpoint for it.
//!
//! - **First request.** Each client's first request waits for one read. If the read fails, it is
//!   logged at `warn`, and requests are stamped with this host's clock until a read succeeds.
//! - **Refresh.** A request that finds the last read 5 minutes old starts another in the
//!   background, and is sent without waiting for it.
//! - **Suspend.** The monotonic clock does not advance while the host is suspended. A request
//!   that finds this host's wall clock gone more than 1 s further than it since the last read
//!   waits for a new read.
//! - **`-1021`.** The client reads again before it returns the error, and the answer replaces its
//!   reading, so a retry is stamped on the new one. Until the answer arrives, or if the read
//!   fails, the reading held stays. No read is made during a rate-limit cooldown. The error is
//!   unchanged: a transient connectivity error for a query, a rejection for an order. Whether to
//!   retry stays the caller's decision.
//! - **Observing it.** `host_clock_lead` on each client reports how far this host's clock leads
//!   Binance's, negative when it trails. A read that finds the clocks 1 s or more apart logs at
//!   `warn`.
//! - **Account streams.** The reads also bound Binance's clock for the account streams, which place
//!   fill recovery and balance restatement on Binance's time (see above), before a stream's first
//!   event as well as after.
//! - **Balance reads.** `fetch_balances` and `account_snapshot` stamp each balance with the
//!   earlier of this host's time and Binance's, as the reads bound it, when the request was sent,
//!   less 5 s. A host clock ahead of Binance's then does not carry into the stamp: a stamp ahead
//!   of Binance's time would have the engine drop the stream's balance and debt events until
//!   Binance's clock caught up with it. While no read has succeeded, as after a failed first
//!   read, the stamp is taken from this host's time.
//! - **Turning it off.** `server_time_sync` on each config, `true` by default, set to `false`
//!   stamps signed requests with this host's clock, and balance reads from it alone: a host clock
//!   ahead of Binance's then carries into their stamps, and keeping the two within bounds is the
//!   caller's obligation.
//!
//! # TLS: a post-quantum key exchange where Binance offers one
//!
//! binance-sdk is built without its default system OpenSSL, on its `rustls-tls-aws-lc-rs` feature.
//! Its REST client and its WS-API WebSocket connect over rustls with the aws-lc-rs provider and
//! offer the hybrid `X25519MLKEM768` key exchange first. A host that does not support it, or speaks
//! only TLS 1.2, gets a classical exchange without an extra round trip. Binance's production spot
//! WS-API endpoint speaks TLS 1.2 only, so that connection stays classical, on P-384, until Binance
//! moves it to TLS 1.3. A TLS configuration given through a client's `with_network` replaces this
//! one, its key exchange groups included.
//!
//! - **No P-256.** The classical groups offered are X25519 and P-384. P-256 (`SECP256R1`) is left
//!   out, because Binance's production spot WS-API endpoint chooses it whenever it is offered. A
//!   host or proxy that supports only P-256 is refused at the handshake. So is one that speaks only
//!   TLS 1.2 and presents an ECDSA P-256 certificate, whatever groups it supports, because in
//!   TLS 1.2 the groups offered also limit the certificate's curve. A configuration that offers
//!   P-256, given through `with_network`, connects to either.
//! - **Trust store.** Certificates are verified against the system's trust store. On Linux these
//!   are the usual CA bundle paths, or `SSL_CERT_FILE` / `SSL_CERT_DIR` where set; OpenSSL's own
//!   configuration is not read. On Linux they are read once per process, when the first client
//!   is constructed (blocking it while it reads them), so a CA installed later is trusted only
//!   after a restart; on macOS and Windows the operating system's store is asked at each
//!   handshake.
//! - **No CA certificate.** Where none can be read, the clients keep the SDK's default TLS (rustls
//!   with the process's default provider; a compiled-in root bundle for REST, and the system's
//!   roots plus that bundle for the WebSocket) and log one `error!`. That holds for the process's
//!   life. Unless the application installed another provider, that TLS still offers P-256.
//! - **HTTP/1.1.** REST offers only `http/1.1`, with either TLS.
//! - **The process's default rustls provider.** Each time binance-sdk builds a configuration (as
//!   a client is constructed), it installs aws-lc-rs as the process's default
//!   [`CryptoProvider`](rustls::crypto::CryptoProvider) if none is installed. An application that
//!   installs its own default must do so before constructing a Binance client: afterwards
//!   `install_default` returns `Err`, and an application that unwraps it panics. The clients' own
//!   TLS (above) uses aws-lc-rs whatever the default is; the default governs only the SDK's TLS
//!   used where no CA certificate can be read, and is aws-lc-rs unless the application installed
//!   another first.
//! - **Depending on binance-sdk directly.** An application that also depends on binance-sdk must
//!   take it with `default-features = false` and the `rustls-tls-aws-lc-rs` feature: the SDK
//!   fails the build when its `openssl-tls` or `rustls-tls` is on beside that one.
//! - **Not covered.** [`BinanceMargin`]'s account stream connects through this workspace's own
//!   WebSocket stack, not binance-sdk's, so it takes rustls's default order, which puts
//!   `X25519MLKEM768` first from rustls 0.23.48 and still offers P-256.
//!
//! # Logging: `binance_sdk` writes request credentials at `DEBUG`
//!
//! Both clients run on the `binance-sdk` crate, whose WebSocket API client logs every outgoing
//! request at `DEBUG`, after it has been signed. [`BinanceSpot`] places and cancels orders and
//! subscribes to its user-data stream with signed requests, so each of those log lines carries
//! the account's **API key** and the request's **signature**.
//!
//! [`BinanceMargin`] uses only the SDK's REST client, which logs no requests. Its user-data
//! stream sends the listen key in a subscribe frame, which is not logged, and this client masks
//! the key in the warnings it writes.
//!
//! The API secret and private key are never logged. The SDK logs these lines with `tracing`
//! under the `binance_sdk` target.
//!
//! This library installs no subscriber, so what reaches your logs is decided by the filter your
//! application builds. A bare `RUST_LOG=debug` enables these lines. To keep them out by default,
//! seed a `binance_sdk=info` directive **before** your own:
//!
//! ```
//! use tracing_subscriber::EnvFilter;
//!
//! let user = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_owned());
//! let filter = EnvFilter::try_new(format!("binance_sdk=info,{user}"))?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! `EnvFilter` applies the most specific matching directive, and a later directive for the same
//! target replaces an earlier one. So a bare `debug` cannot lift the seeded `binance_sdk=info`,
//! while an explicit `RUST_LOG=binance_sdk=debug` still can when you need the SDK's traffic.
//! Adding the directive *after* reading the environment, as in
//! `EnvFilter::from_default_env().add_directive(..)`, gets this backwards: it silently overrides
//! an explicit request.

mod amend;
mod cancel_replace;
mod commission;
mod margin;
mod network;
mod restatement;
mod rules;
#[cfg(test)]
#[allow(clippy::expect_used)] // Test helpers: a failure to set up the canned answer should panic.
mod sdk_errors;
mod server_time;
mod shared;
mod spot;
mod tls;

pub use commission::{CommissionDiscount, CommissionPart, CommissionRates};
pub use margin::{
    ApplyCollateralRatiosError, BinanceMargin, BinanceMarginConfig, CollateralRatioSet,
    CollateralRatioTier, CollateralRatios, MarginForcedLiquidation, apply_collateral_ratios,
};
pub use shared::{DEFAULT_REST_TIMEOUT, OrderRequestBudget, sapi_weight_pool, spot_weight_pool};
pub use spot::{BinanceSpot, BinanceSpotConfig, BinanceSpotConfigError};
