//! Amending a working order at Alpaca: the replace it is made by, the client order id it travels
//! under, and the proof that the replace happened.
//!
//! Alpaca changes a working order with `PATCH /v2/orders/{id}`, which replaces it: the old order
//! ends `replaced` and a new order, under a new order id, takes its place. The request is answered
//! 200 with the replacement, but the answer is not proof: Alpaca documents that a success "does NOT
//! guarantee the existing open order has been replaced", as the old order may fill before the
//! replacement reaches the exchange, in which case the replacement is rejected. So the client
//! answers an amend only on what the account stream, or failing that a read of the orders, shows.
//!
//! # Client order ids
//!
//! An order keeps one client order id for its life, whatever Alpaca does underneath. Each
//! replacement is sent with a client order id derived from the order's own, `<id>~<token>`, since
//! Alpaca refuses a client order id any earlier order used. Every report the client makes maps
//! the derived id back with [`logical_cid`], so the replacement is reported under the order's own
//! id with only its venue order id changed.
//!
//! # Registry
//!
//! [`Amends`] is shared by the request path and every account stream. An amend is registered
//! before its request is sent, as the stream's proof can arrive before the request's answer.

use super::{
    AlpacaClient, AlpacaOrderResponse, OrderAssetClass, convert_representable_open_order,
    map_order_kind, order_post_error, order_state_time, order_status_is_live, read_order,
    rest_with_retry,
};
use crate::{
    error::{
        AmendRefusal, ApiError, ConnectivityError, OrderError, UnindexedApiError,
        UnindexedOrderError,
    },
    order::{
        OrderKind, UnindexedOrderKey,
        amend::{AmendTarget, Amended, RequestAmend},
        id::{ClientOrderId, OrderId, VenueOrderId},
        state::Open,
    },
};
use fnv::FnvHashMap;
use jiff::Timestamp;
use lru::LruCache;
use rust_decimal::Decimal;
use rustrade_instrument::instrument::name::InstrumentNameExchange;
use serde::Serialize;
use smol_str::SmolStr;
use std::{
    num::NonZeroUsize,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;
use tracing::{debug, warn};

/// How long an amend waits, after Alpaca has taken its request, for the account stream to show
/// whether the replace happened, before it reads the orders instead.
pub(super) const AMEND_PROOF_WAIT: Duration = Duration::from_secs(10);

/// The most characters Alpaca takes in a client order id.
pub(super) const MAX_CLIENT_ORDER_ID_LEN: usize = 128;

/// How many order ids [`Amends`] remembers an amend was sent for, once it is answered, before it
/// forgets the least recently used. Each is needed only for the few events after an answer, so
/// the bound is far above what a stream needs at once.
const AMENDS_REMEMBERED: NonZeroUsize = match NonZeroUsize::new(1_024) {
    Some(capacity) => capacity,
    None => panic!("a non-zero literal"),
};

/// What separates an order's own client order id from the token of a replacement's.
const TOKEN_SEPARATOR: char = '~';

/// The most digits a token has: a `u64` in base 36.
const MAX_TOKEN_DIGITS: usize = 13;

// ---------------------------------------------------------------------------
// Client order ids
// ---------------------------------------------------------------------------

/// `n` in base 36, in lower case.
fn base36(mut n: u64) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(
            u32::try_from(n % 36)
                .ok()
                .and_then(|digit| char::from_digit(digit, 36))
                .unwrap_or('0'),
        );
        n /= 36;
        if n == 0 {
            break;
        }
    }
    digits.iter().rev().collect()
}

/// The client order id sent for a replacement of the order whose own is `logical`: `logical`, a
/// `~`, and `token` in base 36.
///
/// It is always derived from the order's own id, never from the id of an earlier replacement, so
/// however many times an order is amended the id stays one `~` and token longer than its own.
pub(super) fn derive_cid(logical: &str, token: u64) -> String {
    format!("{logical}{TOKEN_SEPARATOR}{}", base36(token))
}

/// Whether `token` is one [`derive_cid`] writes: one to [`MAX_TOKEN_DIGITS`] base-36 digits in
/// lower case.
fn is_token(token: &str) -> bool {
    (1..=MAX_TOKEN_DIGITS).contains(&token.len())
        && token
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_lowercase())
}

/// The client order id an order sent as `wire` is reported under, where `replaces` says whether
/// Alpaca names an order it replaces.
///
/// Only a replacement has a derived id, so only one is read back: its last `~` and token are
/// taken off when what follows the `~` is a [token](derive_cid). An order that replaces none keeps
/// its id whole, so an order placed with a client order id of the form `a~b` is not misread, and
/// so does a replacement whose id is not one this client derived, such as the id Alpaca gives one
/// replaced elsewhere. A replacement placed elsewhere under an id of the form `a~b` is read as a
/// replacement of an order `a`: a client order id ending in `~` and base-36 digits is therefore
/// not safe for an order replaced by another session.
pub(super) fn logical_cid(wire: &str, replaces: bool) -> &str {
    if !replaces {
        return wire;
    }
    match wire.rsplit_once(TOKEN_SEPARATOR) {
        Some((logical, token)) if !logical.is_empty() && is_token(token) => logical,
        _ => wire,
    }
}

/// Whether `wire` is a client order id [`derive_cid`] wrote, going by its shape.
pub(super) fn is_derived_cid(wire: &str) -> bool {
    logical_cid(wire, true).len() != wire.len()
}

// ---------------------------------------------------------------------------
// What the account stream shows
// ---------------------------------------------------------------------------

/// What a `trade_updates` event says that bears on an amend, read before it is converted.
#[derive(Debug, Clone, Copy)]
pub(super) struct AmendFacts<'a> {
    /// The event's name: `replaced`, `order_replace_rejected`, `accepted`, and so on.
    pub(super) event: &'a str,
    /// The order id of the event's order.
    pub(super) id: &'a str,
    /// The status of the event's order.
    pub(super) status: &'a str,
    /// The order id of the order the event's order replaces, if it replaces one.
    pub(super) replaces: Option<&'a str>,
    /// The order id of the order replacing the event's order, if one does.
    pub(super) replaced_by: Option<&'a str>,
    /// What the event's order has filled, if it says, as Alpaca writes it: parsed only for the one
    /// event that uses it, a `replaced` proof, so every other event skips the parse.
    pub(super) filled: Option<&'a str>,
    /// When Alpaca says the event happened.
    pub(super) time: Timestamp,
}

/// What the stream shows of an amend that settles it.
///
/// Only the end of the replace settles it as made: Alpaca refuses to cancel either order of a
/// replace it has not finished, so an answer before then would have the caller send a cancel
/// that is refused. The replacement's first event, which comes before the end, settles nothing,
/// though it is reported as usual.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Proof {
    /// The replace happened and has finished: `replaced` on the old order.
    Made(Made),
    /// The replace did not happen, or did not leave an order working: see [`Refusal`].
    Refused(Refusal),
}

/// What a replace that happened says of the order after it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Made {
    /// When Alpaca says it happened.
    pub(super) time: Timestamp,
    /// What the order had filled then, if the proof says.
    pub(super) filled: Option<Decimal>,
}

/// Why a replace did not happen, or left no order working.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// `order_replace_rejected` on the old order: Alpaca refused the replace.
    ReplaceRejected,
    /// The replacement was `rejected`, as it is when the old order filled before it arrived.
    ReplacementRejected,
    /// The old order filled before the replace reached the exchange.
    OldFilled,
    /// The old order ended some other way first.
    OldEnded(&'static str),
}

impl Refusal {
    /// The answer an amend refused for this reason gives.
    fn into_error(self) -> UnindexedApiError {
        match self {
            Self::ReplaceRejected => ApiError::OrderRejected(
                "Alpaca rejected the replace (order_replace_rejected)".into(),
            ),
            Self::ReplacementRejected => ApiError::OrderRejected(
                "Alpaca rejected the replacing order, so the order is unchanged".into(),
            ),
            Self::OldFilled => ApiError::OrderAlreadyFullyFilled,
            Self::OldEnded("canceled") => ApiError::OrderAlreadyCancelled,
            Self::OldEnded("expired") => ApiError::OrderAlreadyExpired,
            Self::OldEnded(status) => ApiError::OrderNotLive(format!(
                "the order ended as {status} before the replace took effect"
            )),
        }
    }
}

/// The proof an event of the order being amended, `facts`, gives.
fn proof_from_old(facts: &AmendFacts<'_>) -> Option<Proof> {
    match facts.event {
        "replaced" => Some(Proof::Made(Made {
            time: facts.time,
            filled: facts
                .filled
                .and_then(|filled| Decimal::from_str(filled).ok()),
        })),
        "order_replace_rejected" => Some(Proof::Refused(Refusal::ReplaceRejected)),
        // `fill` is the event that ends an order filled; a `partial_fill` of the old order while
        // the replace is pending decides nothing.
        "fill" if facts.status == "filled" => Some(Proof::Refused(Refusal::OldFilled)),
        "canceled" => Some(Proof::Refused(Refusal::OldEnded("canceled"))),
        "expired" => Some(Proof::Refused(Refusal::OldEnded("expired"))),
        "rejected" => Some(Proof::Refused(Refusal::OldEnded("rejected"))),
        _ => None,
    }
}

/// The proof an event of the order replacing the order being amended, `facts`, gives: only that
/// it was `rejected`, which shows it never worked. Any other event shows the replace has begun,
/// not that it has finished.
fn proof_from_replacement(facts: &AmendFacts<'_>) -> Option<Proof> {
    (facts.event == "rejected").then_some(Proof::Refused(Refusal::ReplacementRejected))
}

/// How a replace Alpaca had not finished ended, for a cancel Alpaca refused while it was pending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Finish {
    /// The old order was replaced, by the order named when the event names one.
    Replaced(Option<SmolStr>),
    /// The replace did not happen: the old order is as it was.
    Unchanged,
}

/// How an amend ended, as the cancel waiting for it needs to know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Settled {
    /// The order id of the replacement, when the replace happened.
    pub(super) replacement: Option<SmolStr>,
}

/// An amend sent and not yet settled.
#[derive(Debug)]
struct Slot {
    /// What the stream has shown, once it has: the first proof stands.
    proof: watch::Sender<Option<Proof>>,
    /// How the amend ended, once it has.
    settled: watch::Sender<Option<Settled>>,
}

#[derive(Debug)]
struct State {
    /// The amends in flight, by the order id of the order amended. Held by a guard each, which
    /// removes it however the amend ends, so it holds no more than the amends being awaited.
    in_flight: FnvHashMap<SmolStr, Slot>,
    /// The orders an amend was sent for that may have been replaced: every amend whose request
    /// Alpaca did not refuse. A `replaced` of one is not reported (see [`Amends::is_ours`]).
    sent: LruCache<SmolStr, ()>,
    /// How the replaces the stream has seen finish ended, by the order id of the order replaced,
    /// for those of an order in `in_flight` or `sent`.
    finished: LruCache<SmolStr, Finish>,
    /// The order each replacement named by an amend's answer replaces, by its order id.
    replacements: LruCache<SmolStr, SmolStr>,
}

#[derive(Debug)]
struct Shared {
    state: parking_lot::Mutex<State>,
    /// Counts the replaces seen to finish, so a wait for one can sleep until the next.
    finishes: watch::Sender<u64>,
    /// The last token [`Amends::next_token`] issued.
    last_token: AtomicU64,
}

/// The amends this client has sent, and what the account stream has shown of them. Shared by every
/// clone of the client and every account stream.
///
/// - **In flight.** An amend is [registered](Self::register) under the order id of the order it
///   amends before its request is sent, and stays until its guard is dropped, which it is however
///   the amend ends, the caller dropping the future included.
/// - **Sent.** Once an amend is answered, the order id stays in a bounded memory of
///   [`AMENDS_REMEMBERED`] orders, least recently used forgotten first, unless Alpaca refused the
///   request: the `replaced` of an order that was amended is Alpaca's word that the order went on
///   as its replacement, and is not reported as an end (see [`is_ours`](Self::is_ours)). An amend
///   refused after its request was taken, on the stream's word or a read's, stays remembered, as a
///   replace Alpaca had begun may still finish, and its rejected replacement still arrive, later.
///   So an amend whose request's outcome was unknown, and which never reached Alpaca, keeps the
///   order remembered too: a replace of it made later by another session is then not reported as
///   its end, though its replacement is.
#[derive(Debug, Clone)]
pub(super) struct Amends(Arc<Shared>);

impl Default for Amends {
    fn default() -> Self {
        Self(Arc::new(Shared {
            state: parking_lot::Mutex::new(State {
                in_flight: FnvHashMap::default(),
                sent: LruCache::new(AMENDS_REMEMBERED),
                finished: LruCache::new(AMENDS_REMEMBERED),
                replacements: LruCache::new(AMENDS_REMEMBERED),
            }),
            finishes: watch::channel(0).0,
            last_token: AtomicU64::new(0),
        }))
    }
}

impl Amends {
    /// A token for a replacement's client order id, given the time `now_ms`, in milliseconds since
    /// the Unix epoch.
    ///
    /// The time makes the token differ from every earlier replacement of the same order, as
    /// Alpaca refuses a client order id used before, and an order has one amend in flight at a time
    /// that takes a round trip, so two never share a millisecond. It is also never below an
    /// earlier token this client issued, so a clock stepped back, or a refused amend followed at
    /// once by another, cannot repeat one. Tokens issued by another process, or before a restart,
    /// are not known: Alpaca then refuses the id as one used, and the amend is refused unchanged.
    pub(super) fn next_token(&self, now_ms: u64) -> u64 {
        let mut issued = now_ms;
        // Relaxed: only the value matters, and the read-modify-write is atomic.
        let _ = self
            .0
            .last_token
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                issued = now_ms.max(last.saturating_add(1));
                Some(issued)
            });
        issued
    }

    /// Register an amend of the order `id`, before its request is sent. `None` when one is in
    /// flight for the order already: an order has one amend at a time.
    pub(super) fn register(&self, id: SmolStr) -> Option<AmendGuard> {
        let (proof, proof_rx) = watch::channel(None);
        let (settled, _) = watch::channel(None);
        let mut state = self.0.state.lock();
        if state.in_flight.contains_key(&id) {
            return None;
        }
        state.in_flight.insert(id.clone(), Slot { proof, settled });
        // An earlier amend's end of this order, such as a refused replace, is not this one's.
        state.finished.pop(&id);
        drop(state);
        Some(AmendGuard {
            amends: self.clone(),
            id,
            proof: proof_rx,
            stands: true,
            replacement: None,
        })
    }

    /// Read what `facts`, of an event, shows of an amend: the proof it gives of one in flight,
    /// of the order amended or of the order replacing it, the first of which stands, and how a
    /// replace of an order amended finished, for a cancel waiting on it.
    pub(super) fn observe(&self, facts: &AmendFacts<'_>) {
        // Only these events can prove an amend or finish a replace (see `proof_from_old`,
        // `proof_from_replacement` and the match below): every other event, most of the stream,
        // skips the lock.
        if !matches!(
            facts.event,
            "replaced" | "order_replace_rejected" | "rejected" | "fill" | "canceled" | "expired"
        ) {
            return;
        }
        let mut state = self.0.state.lock();
        let known =
            |state: &State, id: &str| state.in_flight.contains_key(id) || state.sent.contains(id);
        let finish = match (facts.event, facts.replaces) {
            ("replaced", _) if known(&state, facts.id) => Some((
                facts.id,
                Finish::Replaced(facts.replaced_by.map(SmolStr::new)),
            )),
            ("order_replace_rejected", _) if known(&state, facts.id) => {
                Some((facts.id, Finish::Unchanged))
            }
            ("rejected", Some(old)) if known(&state, old) => Some((old, Finish::Unchanged)),
            _ => None,
        };
        if let Some((old, how)) = finish {
            state.finished.put(SmolStr::new(old), how);
            self.0
                .finishes
                .send_modify(|finishes| *finishes = finishes.wrapping_add(1));
        }
        if state.in_flight.is_empty() {
            return;
        }
        let mut offered = Vec::new();
        if let Some(slot) = state.in_flight.get(facts.id)
            && let Some(proof) = proof_from_old(facts)
        {
            offered.push((slot.offer(proof.clone()), proof));
        }
        if let Some(old) = facts.replaces
            && let Some(slot) = state.in_flight.get(old)
            && let Some(proof) = proof_from_replacement(facts)
        {
            offered.push((slot.offer(proof.clone()), proof));
        }
        // Logged once the lock is released, which every other event's `observe` waits on.
        drop(state);
        for (taken, proof) in offered {
            debug!(
                event = facts.event,
                order_id = facts.id,
                taken,
                ?proof,
                "Alpaca WS: an event bears on an amend in flight"
            );
        }
    }

    /// Whether this client sent an amend of the order `id` that Alpaca may have carried out: one
    /// in flight, or answered and whose request Alpaca did not refuse.
    ///
    /// The `replaced` of such an order is not reported as the order ending: its replacement goes
    /// on under the same client order id.
    pub(super) fn is_ours(&self, id: &str) -> bool {
        let state = self.0.state.lock();
        state.in_flight.contains_key(id) || state.sent.contains(id)
    }

    /// The order replaced, when `id` is that of an order an amend of this client was sent for, or
    /// of the replacement its answer named.
    pub(super) fn replaced_order(&self, id: &str) -> Option<SmolStr> {
        let mut state = self.0.state.lock();
        if state.in_flight.contains_key(id) || state.sent.contains(id) {
            return Some(SmolStr::new(id));
        }
        state.replacements.get(id).cloned()
    }

    /// How the replace of the order `old` finished, waiting up to `wait` for the account stream to
    /// show it, or `None` if it has not by then. Safe to drop at the await.
    pub(super) async fn finish_of(&self, old: &str, wait: Duration) -> Option<Finish> {
        // Subscribed before the first look, so a finish seen between the two is not missed.
        let mut finishes = self.0.finishes.subscribe();
        let seen = async {
            loop {
                let found = self.0.state.lock().finished.get(old).cloned();
                if let Some(finish) = found {
                    return finish;
                }
                if finishes.changed().await.is_err() {
                    return std::future::pending().await;
                }
            }
        };
        tokio::time::timeout(wait, seen).await.ok()
    }

    /// A watch on how the amend in flight of the order `id` ends, if one is in flight.
    pub(super) fn settling(&self, id: &str) -> Option<watch::Receiver<Option<Settled>>> {
        let state = self.0.state.lock();
        state.in_flight.get(id).map(|slot| slot.settled.subscribe())
    }
}

impl Slot {
    /// Record `proof` unless the amend has one already, and say whether it was recorded.
    fn offer(&self, proof: Proof) -> bool {
        self.proof.send_if_modified(|held| {
            if held.is_none() {
                *held = Some(proof);
                true
            } else {
                false
            }
        })
    }
}

/// An amend registered with [`Amends`], and the way to wait for its proof. Made by
/// [`Amends::register`].
///
/// Dropping it ends the amend's registration, settling any cancel waiting for it, and leaves the
/// order remembered as one an amend was sent for, unless
/// [`request_refused`](Self::request_refused) was called: a future dropped before its answer has
/// sent a request Alpaca may have carried out.
#[derive(Debug)]
#[must_use = "the amend is unregistered when this is dropped"]
pub(super) struct AmendGuard {
    amends: Amends,
    id: SmolStr,
    proof: watch::Receiver<Option<Proof>>,
    stands: bool,
    replacement: Option<SmolStr>,
}

impl AmendGuard {
    /// The proof of the amend, once the stream shows one, or `None` after `wait`. The stream's
    /// proof may have arrived already. Safe to drop at the await: nothing is consumed.
    pub(super) async fn proof(&mut self, wait: Duration) -> Option<Proof> {
        match tokio::time::timeout(wait, self.proof.wait_for(Option::is_some)).await {
            Ok(Ok(proof)) => proof.clone(),
            // The slot outlives its guard, so the channel does not close; a timeout is no proof.
            Ok(Err(_)) | Err(_) => None,
        }
    }

    /// Alpaca refused the amend's request, so no replace was begun: the order is not remembered as
    /// one an amend was sent for. Not for an amend refused after its request was taken, whose
    /// replace may still end later (see [`Amends`]).
    pub(super) fn request_refused(&mut self) {
        self.stands = false;
    }

    /// Alpaca's answer to the request names the order replacing the one amended, which a cancel
    /// of it, refused while the replace is pending, then waits on the replace for.
    pub(super) fn replacement_named(&self, replacement: SmolStr) {
        self.amends
            .0
            .state
            .lock()
            .replacements
            .put(replacement, self.id.clone());
    }

    /// The amend happened, and the order is now the one with the order id `replacement`.
    pub(super) fn made(&mut self, replacement: SmolStr) {
        self.replacement = Some(replacement);
    }
}

impl Drop for AmendGuard {
    fn drop(&mut self) {
        let mut state = self.amends.0.state.lock();
        if let Some(slot) = state.in_flight.remove(&self.id) {
            slot.settled.send_replace(Some(Settled {
                replacement: self.replacement.take(),
            }));
        }
        if self.stands {
            state.sent.put(self.id.clone(), ());
        }
    }
}

// ---------------------------------------------------------------------------
// The request
// ---------------------------------------------------------------------------

/// The body of `PATCH /v2/orders/{id}`: only what the amend changes, and the replacement's client
/// order id. The time in force is never sent: a replace without it keeps the order's own.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub(super) struct ReplaceBody {
    #[serde(skip_serializing_if = "Option::is_none")]
    qty: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_price: Option<String>,
    client_order_id: String,
}

/// A checked amend, ready to send.
#[derive(Debug, PartialEq)]
pub(super) struct ReplacePlan {
    pub(super) body: ReplaceBody,
    /// The order as the amend leaves it.
    pub(super) amended: AmendTarget,
}

/// Whether `refusal`, a replace request's error answer, is Alpaca refusing to replace an order
/// it has not yet accepted for execution: `cannot replace order in pending_new status` or
/// `cannot replace order in accepted status` (a 422, code 42210000). Alpaca replaces the order
/// once it has accepted it, so the amend is answered [`AmendRefusal::NotYetAccepted`].
fn is_not_yet_accepted(refusal: &UnindexedApiError) -> bool {
    let ApiError::OrderRejected(text) = refusal else {
        return false;
    };
    let text = text.to_ascii_lowercase();
    [
        "cannot replace order in pending_new status",
        "cannot replace order in accepted status",
    ]
    .iter()
    .any(|phrase| text.contains(phrase))
}

fn venue_refusal(reason: impl Into<String>) -> AmendRefusal {
    AmendRefusal::Venue(reason.into())
}

/// Check `request`, an amend of the order under the client order id `logical` on `instrument`,
/// and build what is sent for it, with `token` in the replacement's client order id.
///
/// # Errors
/// [`AmendRefusal`] for an amend that [`RequestAmend::amended`] refuses, and, as
/// [`AmendRefusal::Venue`], for what Alpaca cannot amend and
/// [`amend_support`](crate::client::ExecutionClient::amend_support) cannot declare:
/// - a trailing stop, whose trail is all Alpaca changes, and a kind Alpaca does not place;
/// - a change of quantity of an equity order whose old or new quantity is fractional, as Alpaca
///   does not change the quantity of a fractional equity order (crypto may change any quantity);
/// - a replacement whose client order id would run past Alpaca's limit of 128 characters.
pub(super) fn plan_replace(
    request: &RequestAmend,
    instrument: &InstrumentNameExchange,
    logical: &ClientOrderId,
    token: u64,
) -> Result<ReplacePlan, AmendRefusal> {
    let amended = request.amended()?;
    let kind = request.current.kind;
    if matches!(
        kind,
        OrderKind::TrailingStop { .. }
            | OrderKind::TrailingStopLimit { .. }
            | OrderKind::TrailingStopFixedLimit { .. }
    ) {
        return Err(venue_refusal(
            "Alpaca changes only the trail of a trailing stop, which this client does not amend",
        ));
    }
    if map_order_kind(kind).is_none() {
        return Err(venue_refusal(format!(
            "Alpaca does not place an order of kind {kind:?}"
        )));
    }
    if request.patch.quantity.is_some()
        && OrderAssetClass::of(instrument.name().as_str()) == OrderAssetClass::Equity
        && (!request.current.quantity.fract().is_zero() || !amended.quantity.fract().is_zero())
    {
        return Err(venue_refusal(
            "Alpaca does not change the quantity of a fractional equity order",
        ));
    }

    let client_order_id = derive_cid(&logical.0, token);
    let length = client_order_id.chars().count();
    if length > MAX_CLIENT_ORDER_ID_LEN {
        return Err(venue_refusal(format!(
            "the client order id sent for the replacement would be {length} characters, over \
             Alpaca's limit of {MAX_CLIENT_ORDER_ID_LEN}: the order's own is {}",
            logical.0.chars().count()
        )));
    }

    // Written as the open path writes them.
    let body = ReplaceBody {
        qty: request.patch.quantity.map(|_| amended.quantity.to_string()),
        limit_price: request
            .patch
            .price
            .and(amended.price)
            .map(|price| price.to_string()),
        stop_price: request
            .patch
            .trigger_price
            .and_then(|_| trigger_of(&amended.kind))
            .map(|trigger| trigger.to_string()),
        client_order_id,
    };
    Ok(ReplacePlan { body, amended })
}

/// The trigger price of a kind Alpaca places with one.
fn trigger_of(kind: &OrderKind) -> Option<Decimal> {
    match kind {
        OrderKind::Stop { trigger_price } | OrderKind::StopLimit { trigger_price } => {
            Some(*trigger_price)
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Settling without the stream
// ---------------------------------------------------------------------------

/// What an amend came to.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Settlement {
    /// The replace happened.
    Made(Made),
    /// The replace did not happen, or left no order working.
    Refused(UnindexedApiError),
    /// What the stream and the reads showed does not say, and why.
    Unknown(String),
}

impl From<Proof> for Settlement {
    fn from(proof: Proof) -> Self {
        match proof {
            Proof::Made(made) => Self::Made(made),
            Proof::Refused(refusal) => Self::Refused(refusal.into_error()),
        }
    }
}

/// What the read of the order amended says.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum OldRead {
    /// It settles the amend.
    Settled(Settlement),
    /// The order was replaced: read its replacement, with this order id.
    ReadReplacement(SmolStr),
}

/// What a `GET /v2/orders/{id}` of the order amended, read `old`, says of the amend.
///
/// An order `replaced` leads to its replacement. One still working, and not `pending_replace`, was
/// not replaced: Alpaca did not carry the replace out. `pending_replace` does not say. One ended
/// otherwise was lost to the replace.
pub(super) fn read_old(old: &AlpacaOrderResponse) -> OldRead {
    let settled = |settlement| OldRead::Settled(settlement);
    match old.status.as_deref() {
        Some("replaced") => match &old.replaced_by {
            Some(replacement) => OldRead::ReadReplacement(SmolStr::new(replacement)),
            None => settled(Settlement::Unknown(
                "Alpaca reports the order replaced without naming its replacement".into(),
            )),
        },
        Some("filled") => settled(Settlement::Refused(ApiError::OrderAlreadyFullyFilled)),
        Some("canceled") => settled(Settlement::Refused(ApiError::OrderAlreadyCancelled)),
        Some("expired") => settled(Settlement::Refused(ApiError::OrderAlreadyExpired)),
        Some(status @ "rejected") => settled(Settlement::Refused(ApiError::OrderNotLive(format!(
            "the order ended as {status} before the replace took effect"
        )))),
        Some("pending_replace") => settled(Settlement::Unknown(
            "the order is still pending_replace".into(),
        )),
        Some(status) if order_status_is_live(status) => {
            settled(Settlement::Refused(ApiError::OrderRejected(format!(
                "Alpaca did not carry out the replace: the order is still {status}"
            ))))
        }
        status => settled(Settlement::Unknown(format!(
            "the order's status, {status:?}, does not say whether it was replaced"
        ))),
    }
}

/// What a read of the replacement, `replacement`, says of the amend: it is made if the replacement
/// works or has filled, refused if it was rejected, and unknown if it has ended another way.
pub(super) fn read_replacement(replacement: &AlpacaOrderResponse) -> Settlement {
    match replacement.status.as_deref() {
        Some("rejected") => Settlement::Refused(Refusal::ReplacementRejected.into_error()),
        Some(status) if status == "filled" || order_status_is_live(status) => {
            Settlement::Made(Made {
                time: order_state_time(replacement).0,
                filled: Decimal::from_str(&replacement.filled_qty).ok(),
            })
        }
        status => Settlement::Unknown(format!(
            "the replacement's status, {status:?}, does not say whether the order goes on"
        )),
    }
}

/// The answer to an amend that happened: the replacement `body`, as Alpaca stated it in its answer
/// to the request, with what `made` shows of it after, replacing the order `previous`.
///
/// Its price, quantity and kind are the replacement's own where it states them, and `target`'s,
/// the order as the amend leaves it, where it does not. It has filled what the order replaced had
/// filled at least, as Alpaca counts the fills of the order replaced in its replacement, and as
/// much as the later of the answer and the proof says.
pub(super) fn amended_from(
    body: &AlpacaOrderResponse,
    target: &AmendTarget,
    made: &Made,
    previous: VenueOrderId,
) -> Amended {
    let stated = convert_representable_open_order(body);
    let (price, quantity, kind) = match &stated {
        Some(listed) => (listed.order.price, listed.order.quantity, listed.order.kind),
        None => (target.price, target.quantity, target.kind),
    };
    let filled = Decimal::from_str(&body.filled_qty)
        .ok()
        .into_iter()
        .chain(made.filled)
        .max()
        .unwrap_or(Decimal::ZERO);
    let open = Open::new(
        VenueOrderId::Assigned(OrderId(SmolStr::new(&body.id))),
        made.time,
        filled,
    );
    Amended::new(open, price, quantity, kind, Some(previous))
}

// ---------------------------------------------------------------------------
// The client's side
// ---------------------------------------------------------------------------

impl AlpacaClient {
    /// Amend the order under `key`: see [`ExecutionClient::amend_order`] on this client. The
    /// stream's proof is waited for up to `proof_wait`.
    ///
    /// [`ExecutionClient::amend_order`]: crate::client::ExecutionClient::amend_order
    pub(super) async fn amend(
        &self,
        key: &UnindexedOrderKey,
        request: &RequestAmend,
        proof_wait: Duration,
    ) -> Result<Amended, UnindexedOrderError> {
        let Some(old_id) = request.id.assigned().map(|id| id.0.clone()) else {
            return Err(OrderError::AmendRefused(venue_refusal(
                "Alpaca amends an order by its order id, which it has not given yet",
            )));
        };
        let now_ms = u64::try_from(Timestamp::now().as_millisecond()).unwrap_or(0);
        let token = self.amends.next_token(now_ms);
        let plan = plan_replace(request, &key.instrument, &key.cid, token)
            .map_err(OrderError::AmendRefused)?;
        let Some(mut guard) = self.amends.register(old_id.clone()) else {
            return Err(OrderError::AmendRefused(AmendRefusal::RequestInFlight));
        };

        let url = format!("{}/v2/orders/{old_id}", self.base_url());
        let http = self.http.clone();
        // Never sent again: Alpaca may have taken a request whose answer was lost, and a second
        // would be refused for the order's replaced state, or replace the replacement.
        let sent: Result<AlpacaOrderResponse, _> =
            rest_with_retry(&self.rate_limiter, || http.patch(&url).json(&plan.body)).await;
        let replacement = match sent {
            Ok(replacement) => replacement,
            Err(error) => {
                let error = order_post_error(error);
                // A refusal shows the replace was not carried out; any other failure leaves it
                // unknown, and the order remembered as one an amend was sent for.
                if let OrderError::Rejected(refusal) = &error {
                    guard.request_refused();
                    if is_not_yet_accepted(refusal) {
                        return Err(OrderError::AmendRefused(AmendRefusal::NotYetAccepted));
                    }
                }
                return Err(error);
            }
        };

        guard.replacement_named(SmolStr::new(&replacement.id));
        let settlement = match guard.proof(proof_wait).await {
            Some(proof) => proof.into(),
            None => {
                debug!(
                    order_id = %old_id,
                    wait = ?proof_wait,
                    "Alpaca amend: the stream showed no proof of the replace in time - reading the orders"
                );
                self.settle_by_reading(&old_id).await
            }
        };
        match settlement {
            Settlement::Made(made) => {
                let amended = amended_from(&replacement, &plan.amended, &made, request.id.clone());
                guard.made(SmolStr::new(&replacement.id));
                self.known_live
                    .lock()
                    .live(key, amended.quantity, amended.kind, &amended.open);
                self.placed.insert([replacement.id.as_str()]);
                Ok(amended)
            }
            // The request was taken, so the order stays remembered: a replace Alpaca had begun can
            // still end, and its rejected replacement still arrive, after this answer.
            Settlement::Refused(error) => Err(OrderError::Rejected(error)),
            Settlement::Unknown(why) => {
                warn!(
                    order_id = %old_id,
                    replacement_id = %replacement.id,
                    why,
                    "Alpaca amend: accepted, but whether the order was replaced is not known"
                );
                Err(OrderError::Connectivity(ConnectivityError::Socket(
                    format!(
                        "Alpaca accepted the replace, but whether it happened is not known: {why}"
                    ),
                )))
            }
        }
    }

    /// What the orders say of the amend of `old_id`, when the stream showed nothing: the old
    /// order, and when it was replaced its replacement, each read once.
    async fn settle_by_reading(&self, old_id: &str) -> Settlement {
        let read = |id: SmolStr| {
            read_order(
                self.http.clone(),
                self.rate_limiter.clone(),
                self.config.clone(),
                id,
            )
        };
        let old = match read(SmolStr::new(old_id)).await.1 {
            Ok(Some(old)) => old,
            Ok(None) => return Settlement::Unknown("Alpaca does not know the order".into()),
            Err(error) => {
                return Settlement::Unknown(format!("the order could not be read: {error}"));
            }
        };
        let replacement_id = match read_old(&old) {
            OldRead::Settled(settlement) => return settlement,
            OldRead::ReadReplacement(id) => id,
        };
        match read(replacement_id).await.1 {
            Ok(Some(replacement)) => read_replacement(&replacement),
            Ok(None) => Settlement::Unknown("Alpaca does not know the replacing order".into()),
            Err(error) => {
                Settlement::Unknown(format!("the replacing order could not be read: {error}"))
            }
        }
    }

    /// How long a cancel waits for an amend in flight to settle: the request, the proof wait, and
    /// the two reads that follow it, each bounded as a REST read is.
    pub(super) fn amend_settle_wait(&self) -> Duration {
        self.config.request_timeout + AMEND_PROOF_WAIT + 2 * super::ORDER_READ_TIMEOUT
    }

    /// The answer to a cancel of `id` that Alpaca refused with `message`, a replace of the order
    /// being unfinished, and the order id the answer is for.
    ///
    /// When the replace is one of this client's amends (the order, or the replacement an amend's
    /// answer named), the cancel waits up to `wait` for the account stream to show how the replace
    /// finished, then is sent once more, to the order now live: the replacement, or the order
    /// itself if the replace did not happen. Otherwise, or if it has not finished by then, the
    /// answer is [`ApiError::OrderRejected`]. A refusal, not [`ApiError::OrderNotLive`]: the engine
    /// reads a cancel refused that way as the order having left the book, where this order is still
    /// working, and as a refusal it returns the order to working (open, or awaiting its amend while
    /// that is unanswered), to be cancelled again once the replace has finished. It is the one
    /// variant that says the order is unchanged and still live without proving anything about how
    /// it ended.
    pub(super) async fn cancel_after_pending_replace(
        &self,
        id: SmolStr,
        message: &str,
        wait: Duration,
    ) -> (Result<(), UnindexedOrderError>, SmolStr) {
        let still_pending = |id: SmolStr, message: &str| {
            let refusal = ApiError::OrderRejected(format!(
                "Alpaca refuses to cancel an order while its replace is pending; the order is \
                 unchanged and still working, so cancel it again once the replace has finished \
                 ({message})"
            ));
            (Err(OrderError::Rejected(refusal)), id)
        };
        let Some(old) = self.amends.replaced_order(&id) else {
            return still_pending(id, message);
        };
        let target = match self.amends.finish_of(&old, wait).await {
            Some(Finish::Replaced(Some(replacement))) => replacement,
            Some(Finish::Replaced(None)) => match self.live_replacement(&old).await {
                Ok(Some(replacement))
                    if replacement
                        .status
                        .as_deref()
                        .is_some_and(order_status_is_live) =>
                {
                    SmolStr::new(&replacement.id)
                }
                _ => return still_pending(id, message),
            },
            Some(Finish::Unchanged) => old,
            None => return still_pending(id, message),
        };
        debug!(
            order_id = %id,
            cancelling = %target,
            "Alpaca cancel: the replace has finished - cancelling the order now live"
        );
        match self.delete_order(&target).await {
            Err(OrderError::Rejected(ApiError::OrderNotLive(again)))
                if super::is_pending_replacement(&again) =>
            {
                still_pending(target, &again)
            }
            result => (result, target),
        }
    }

    /// The order id to cancel for a cancel of `id`: when an amend of `id` is in flight, wait for
    /// it to settle, up to `wait`, and take its replacement if the replace happened; otherwise
    /// `id`.
    ///
    /// A cancel is refused while its order is `pending_replace`, and a cancel of the order replaced
    /// would miss its replacement, so it waits for the amend's answer.
    pub(super) async fn after_amend(&self, id: SmolStr, wait: Duration) -> SmolStr {
        let Some(mut settling) = self.amends.settling(&id) else {
            return id;
        };
        match tokio::time::timeout(wait, settling.wait_for(Option::is_some)).await {
            Ok(Ok(settled)) => match &settled.as_ref().and_then(|s| s.replacement.clone()) {
                Some(replacement) => {
                    debug!(order_id = %id, replacement_id = %replacement, "Alpaca cancel: the order was amended first - cancelling its replacement");
                    replacement.clone()
                }
                None => id,
            },
            // The guard sends how the amend settled before its slot, and the sender, go, so the
            // channel never closes unsettled; were it to, the order asked for is cancelled.
            Ok(Err(_)) => id,
            Err(_elapsed) => {
                warn!(
                    order_id = %id,
                    ?wait,
                    "Alpaca cancel: an amend of the order did not settle in time - cancelling the order as asked"
                );
                id
            }
        }
    }

    /// The order now standing for `id`, which a cancel was refused as replaced: along each
    /// `replaced_by`, with `GET /v2/orders/{id}`, until an order not `replaced`, for at most
    /// [`REPLACE_HOPS`](super::REPLACE_HOPS) reads. `None` when the chain leads nowhere: an order
    /// not known, `replaced` without a replacement, or too long. An order that is not live, such
    /// as one filled, is returned as it is read.
    pub(super) async fn live_replacement(
        &self,
        id: &str,
    ) -> Result<Option<AlpacaOrderResponse>, crate::error::UnindexedClientError> {
        let read = |next: SmolStr| async move {
            read_order(
                self.http.clone(),
                self.rate_limiter.clone(),
                self.config.clone(),
                next,
            )
            .await
            .1
        };
        Ok(match super::walk_replaces(SmolStr::new(id), read).await? {
            // The order asked about was not replaced: nothing stands for it.
            super::ChainEnd::Order { hops: 0, .. } => None,
            super::ChainEnd::Order { order, .. } => Some(*order),
            super::ChainEnd::Unknown(_)
            | super::ChainEnd::Unnamed(_)
            | super::ChainEnd::TooLong => None,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::order::{TimeInForce, request::ReduceOnly};
    use rust_decimal_macros::dec;
    use rustrade_instrument::Side;

    fn t() -> Timestamp {
        "2026-12-13T01:00:00Z".parse().unwrap()
    }

    fn facts<'a>(event: &'a str, id: &'a str, status: &'a str) -> AmendFacts<'a> {
        AmendFacts {
            event,
            id,
            status,
            replaces: None,
            replaced_by: None,
            filled: None,
            time: t(),
        }
    }

    // --- client order ids ---

    #[test]
    fn a_token_is_base_36_in_lower_case() {
        assert_eq!(base36(0), "0");
        assert_eq!(base36(35), "z");
        assert_eq!(base36(36), "10");
        assert_eq!(base36(1_786_000_000_000), "msh6abr4");
        assert_eq!(base36(u64::MAX).len(), MAX_TOKEN_DIGITS);
    }

    #[test]
    fn a_derived_client_order_id_is_read_back_whole_for_a_replacement_only() {
        for logical in ["order-1", "a~b", "a~b~c", "x".repeat(100).as_str()] {
            let wire = derive_cid(logical, 1_786_000_000_000);
            assert_eq!(logical_cid(&wire, true), logical, "{logical}");
            assert_eq!(
                logical_cid(&wire, false),
                wire,
                "{logical}: not a replacement"
            );
            assert!(is_derived_cid(&wire));
            // However many times an order is amended its id is derived from its own: one `~` and
            // token longer.
            assert_eq!(wire.len(), logical.len() + 1 + 8);
        }
    }

    /// An order that replaces none keeps its id whole, even one of the shape of a derived id, and
    /// so does a replacement whose id is not one this client derived.
    #[test]
    fn only_a_replacement_with_a_derived_shape_is_read_back() {
        assert_eq!(logical_cid("a~b", false), "a~b");
        for wire in [
            "7c1f6f5e-2f0a-4c71-9b53-0a1b2c3d4e5f",
            "order~",
            "order~UPPER",
            "order~with-dash",
            "order~12345678901234",
            "~abc",
            "",
        ] {
            assert_eq!(logical_cid(wire, true), wire, "{wire:?}");
            assert!(!is_derived_cid(wire), "{wire:?}");
        }
        assert_eq!(logical_cid("order~a", true), "order");
        assert_eq!(logical_cid("order~1234567890123", true), "order");
    }

    #[test]
    fn a_token_never_repeats_or_goes_back() {
        let amends = Amends::default();
        let first = amends.next_token(1_000);
        assert_eq!(first, 1_000);
        assert_eq!(amends.next_token(1_000), 1_001, "the same millisecond");
        assert_eq!(amends.next_token(500), 1_002, "the clock stepped back");
        assert_eq!(amends.next_token(2_000), 2_000);
    }

    // --- the registry ---

    fn observe(amends: &Amends, facts: AmendFacts<'_>) {
        amends.observe(&facts);
    }

    async fn proof_of(guard: &mut AmendGuard) -> Option<Proof> {
        guard.proof(Duration::from_millis(50)).await
    }

    fn made() -> Proof {
        Proof::Made(Made {
            time: t(),
            filled: None,
        })
    }

    /// Each event that proves an amend, of the old order or of its replacement, and each that
    /// does not.
    #[tokio::test]
    async fn the_stream_events_that_prove_an_amend() {
        let old_events = [
            ("replaced", "replaced", Some(made())),
            (
                "order_replace_rejected",
                "pending_replace",
                Some(Proof::Refused(Refusal::ReplaceRejected)),
            ),
            ("fill", "filled", Some(Proof::Refused(Refusal::OldFilled))),
            (
                "canceled",
                "canceled",
                Some(Proof::Refused(Refusal::OldEnded("canceled"))),
            ),
            (
                "expired",
                "expired",
                Some(Proof::Refused(Refusal::OldEnded("expired"))),
            ),
            (
                "rejected",
                "rejected",
                Some(Proof::Refused(Refusal::OldEnded("rejected"))),
            ),
            // Decide nothing: the replace is pending, or the old order only partly filled.
            ("pending_replace", "pending_replace", None),
            ("partial_fill", "partially_filled", None),
            ("new", "new", None),
            // A `fill` event whose order is not filled does not end it.
            ("fill", "partially_filled", None),
        ];
        for (event, status, expected) in old_events {
            let amends = Amends::default();
            let mut guard = amends.register("old".into()).unwrap();
            observe(&amends, facts(event, "old", status));
            assert_eq!(proof_of(&mut guard).await, expected, "{event}");
        }

        let replacement_events = [
            // The replacement's first event shows the replace has begun, not that it has finished.
            ("accepted", None),
            ("new", None),
            ("pending_new", None),
            ("fill", None),
            ("partial_fill", None),
            (
                "rejected",
                Some(Proof::Refused(Refusal::ReplacementRejected)),
            ),
        ];
        for (event, expected) in replacement_events {
            let amends = Amends::default();
            let mut guard = amends.register("old".into()).unwrap();
            observe(
                &amends,
                AmendFacts {
                    replaces: Some("old"),
                    ..facts(event, "new", "new")
                },
            );
            assert_eq!(proof_of(&mut guard).await, expected, "{event}");
        }
    }

    #[tokio::test]
    async fn the_first_proof_stands_and_another_order_is_not_a_proof() {
        let amends = Amends::default();
        let mut guard = amends.register("old".into()).unwrap();
        observe(&amends, facts("replaced", "someone-else", "replaced"));
        observe(
            &amends,
            AmendFacts {
                replaces: Some("someone-else"),
                ..facts("accepted", "new", "new")
            },
        );
        assert_eq!(proof_of(&mut guard).await, None);

        observe(&amends, facts("order_replace_rejected", "old", "new"));
        observe(&amends, facts("replaced", "old", "replaced"));
        assert_eq!(
            proof_of(&mut guard).await,
            Some(Proof::Refused(Refusal::ReplaceRejected))
        );
    }

    #[tokio::test]
    async fn the_proof_carries_the_time_and_fill_of_its_event() {
        let amends = Amends::default();
        let mut guard = amends.register("old".into()).unwrap();
        observe(
            &amends,
            AmendFacts {
                filled: Some("0.5"),
                ..facts("replaced", "old", "replaced")
            },
        );
        assert_eq!(
            proof_of(&mut guard).await,
            Some(Proof::Made(Made {
                time: t(),
                filled: Some(dec!(0.5))
            }))
        );
    }

    /// A proof that arrived before the wait began is read at once, and one that arrives during it
    /// ends it.
    #[tokio::test]
    async fn a_proof_is_read_whether_it_came_before_the_wait_or_during_it() {
        let amends = Amends::default();
        let mut guard = amends.register("old".into()).unwrap();
        observe(&amends, facts("replaced", "old", "replaced"));
        let started = tokio::time::Instant::now();
        assert!(guard.proof(Duration::from_secs(30)).await.is_some());
        assert!(started.elapsed() < Duration::from_secs(5));

        let amends = Amends::default();
        let mut guard = amends.register("old".into()).unwrap();
        let feeder = amends.clone();
        let (proof, ()) = tokio::join!(guard.proof(Duration::from_secs(30)), async move {
            tokio::task::yield_now().await;
            observe(&feeder, facts("replaced", "old", "replaced"));
        });
        assert!(proof.is_some());
    }

    #[test]
    fn an_order_has_one_amend_in_flight_and_its_guard_unregisters_it() {
        let amends = Amends::default();
        let guard = amends.register("old".into()).unwrap();
        assert!(amends.register("old".into()).is_none());
        assert!(amends.register("other".into()).is_some());
        assert!(amends.is_ours("old"), "in flight");
        drop(guard);
        assert!(amends.register("old".into()).is_some(), "free again");
    }

    /// An amend is remembered once answered, and so is one whose future was dropped; one whose
    /// request Alpaca refused is not.
    #[test]
    fn an_amend_not_refused_is_remembered_as_sent() {
        let amends = Amends::default();
        drop(amends.register("dropped".into()).unwrap());
        assert!(amends.is_ours("dropped"));

        let mut guard = amends.register("made".into()).unwrap();
        guard.made("new".into());
        drop(guard);
        assert!(amends.is_ours("made"));

        let mut guard = amends.register("refused".into()).unwrap();
        guard.request_refused();
        drop(guard);
        assert!(!amends.is_ours("refused"));
        assert!(!amends.is_ours("never"));
    }

    #[test]
    fn the_memory_of_sent_amends_is_bounded() {
        let amends = Amends::default();
        drop(amends.register("first".into()).unwrap());
        for n in 0..AMENDS_REMEMBERED.get() {
            drop(amends.register(format!("filler-{n}").into()).unwrap());
        }
        assert!(!amends.is_ours("first"), "forgotten past the bound");
        assert!(amends.is_ours("filler-0"));
    }

    #[tokio::test]
    async fn a_cancel_waits_for_the_settlement_and_reads_the_replacement() {
        let amends = Amends::default();
        assert!(amends.settling("old").is_none());
        let mut guard = amends.register("old".into()).unwrap();
        let mut settling = amends.settling("old").unwrap();
        guard.made("new".into());
        assert!(
            settling.borrow().is_none(),
            "not settled until the guard drops"
        );
        drop(guard);
        let settled = settling.wait_for(Option::is_some).await.unwrap().clone();
        assert_eq!(
            settled,
            Some(Settled {
                replacement: Some("new".into())
            })
        );

        let mut guard = amends.register("again".into()).unwrap();
        let mut settling = amends.settling("again").unwrap();
        guard.request_refused();
        drop(guard);
        let settled = settling.wait_for(Option::is_some).await.unwrap().clone();
        assert_eq!(settled, Some(Settled { replacement: None }));
    }

    // --- the plan ---

    const SYMBOL: &str = "BTC/USD";

    fn target(kind: OrderKind, price: Option<Decimal>, quantity: Decimal) -> AmendTarget {
        AmendTarget {
            side: Side::Buy,
            price,
            quantity,
            kind,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            reduce_only: Some(ReduceOnly::No),
        }
    }

    fn amend(
        patch: crate::order::amend::AmendPatch,
        current: AmendTarget,
        filled: Decimal,
    ) -> RequestAmend {
        RequestAmend::new(
            VenueOrderId::Assigned(OrderId::new("old")),
            patch,
            current,
            filled,
        )
    }

    fn plan(symbol: &str, request: &RequestAmend, cid: &str) -> Result<ReplacePlan, AmendRefusal> {
        plan_replace(
            request,
            &InstrumentNameExchange::new(symbol),
            &ClientOrderId::new(cid),
            1_786_000_000_000,
        )
    }

    fn body_json(plan: &ReplacePlan) -> serde_json::Value {
        serde_json::to_value(&plan.body).unwrap()
    }

    /// Only the fields the patch sets are sent, with the replacement's client order id, and never
    /// the time in force.
    #[test]
    fn the_request_sends_only_what_the_amend_changes() {
        use crate::order::amend::AmendPatch;
        let limit = target(OrderKind::Limit, Some(dec!(1000)), dec!(0.02));
        let price = plan(
            SYMBOL,
            &amend(
                AmendPatch::default().with_price(dec!(1001)),
                limit.clone(),
                dec!(0),
            ),
            "c-1",
        )
        .unwrap();
        assert_eq!(
            body_json(&price),
            serde_json::json!({"limit_price": "1001", "client_order_id": "c-1~msh6abr4"})
        );
        assert_eq!(price.amended.price, Some(dec!(1001)));

        let quantity = plan(
            SYMBOL,
            &amend(
                AmendPatch::default().with_quantity(dec!(0.03)),
                limit.clone(),
                dec!(0),
            ),
            "c-1",
        )
        .unwrap();
        assert_eq!(
            body_json(&quantity),
            serde_json::json!({"qty": "0.03", "client_order_id": "c-1~msh6abr4"})
        );

        let stop_limit = target(
            OrderKind::StopLimit {
                trigger_price: dec!(990),
            },
            Some(dec!(985)),
            dec!(0.02),
        );
        let all = plan(
            SYMBOL,
            &amend(
                AmendPatch::default()
                    .with_price(dec!(986))
                    .with_quantity(dec!(0.04))
                    .with_trigger_price(dec!(991)),
                stop_limit,
                dec!(0),
            ),
            "c-1",
        )
        .unwrap();
        assert_eq!(
            body_json(&all),
            serde_json::json!({
                "qty": "0.04",
                "limit_price": "986",
                "stop_price": "991",
                "client_order_id": "c-1~msh6abr4"
            })
        );

        let stop = target(
            OrderKind::Stop {
                trigger_price: dec!(990),
            },
            None,
            dec!(2),
        );
        let trigger = plan(
            "AAPL",
            &amend(
                AmendPatch::default().with_trigger_price(dec!(991)),
                stop,
                dec!(0),
            ),
            "c-1",
        )
        .unwrap();
        assert_eq!(
            body_json(&trigger),
            serde_json::json!({"stop_price": "991", "client_order_id": "c-1~msh6abr4"})
        );
        assert!(!body_json(&trigger).to_string().contains("time_in_force"));
    }

    fn venue_refusal_text(result: Result<ReplacePlan, AmendRefusal>) -> String {
        match result {
            Err(AmendRefusal::Venue(text)) => text,
            other => panic!("a venue refusal, got {other:?}"),
        }
    }

    #[test]
    fn what_alpaca_cannot_amend_is_refused_unsent() {
        use crate::order::amend::AmendPatch;
        // A trailing stop of each kind.
        let offset_type = crate::order::TrailingOffsetType::Absolute;
        for kind in [
            OrderKind::TrailingStop {
                offset: dec!(1),
                offset_type,
                activation_price: None,
            },
            OrderKind::TrailingStopLimit {
                offset: dec!(1),
                offset_type,
                stop_price: dec!(9),
                limit_offset: dec!(1),
            },
            OrderKind::TrailingStopFixedLimit {
                offset: dec!(1),
                offset_type,
                activation_price: None,
            },
        ] {
            let order = target(kind, None, dec!(2));
            let text = venue_refusal_text(plan(
                "AAPL",
                &amend(AmendPatch::default().with_quantity(dec!(3)), order, dec!(0)),
                "c",
            ));
            assert!(text.contains("trailing stop"), "{kind:?}: {text}");
        }
        // A kind Alpaca does not place.
        let take_profit = target(
            OrderKind::TakeProfit {
                trigger_price: dec!(9),
            },
            None,
            dec!(2),
        );
        let text = venue_refusal_text(plan(
            "AAPL",
            &amend(
                AmendPatch::default().with_quantity(dec!(3)),
                take_profit,
                dec!(0),
            ),
            "c",
        ));
        assert!(text.contains("does not place"), "{text}");

        // A fractional equity: the old quantity, or the new, whichever is fractional.
        for (old, new) in [(dec!(1.5), dec!(2)), (dec!(2), dec!(2.5))] {
            let order = target(OrderKind::Limit, Some(dec!(10)), old);
            let text = venue_refusal_text(plan(
                "AAPL",
                &amend(AmendPatch::default().with_quantity(new), order, dec!(0)),
                "c",
            ));
            assert!(text.contains("fractional equity"), "{text}");
        }
        // A fractional equity's price is amended, and crypto's quantity changes freely, and so
        // does an equity's in whole shares.
        let fractional = target(OrderKind::Limit, Some(dec!(10)), dec!(1.5));
        assert!(
            plan(
                "AAPL",
                &amend(
                    AmendPatch::default().with_price(dec!(11)),
                    fractional,
                    dec!(0)
                ),
                "c"
            )
            .is_ok()
        );
        let crypto = target(OrderKind::Limit, Some(dec!(10)), dec!(1.5));
        assert!(
            plan(
                SYMBOL,
                &amend(
                    AmendPatch::default().with_quantity(dec!(2.25)),
                    crypto,
                    dec!(0)
                ),
                "c"
            )
            .is_ok()
        );
        let whole = target(OrderKind::Limit, Some(dec!(10)), dec!(2));
        assert!(
            plan(
                "AAPL",
                &amend(AmendPatch::default().with_quantity(dec!(3)), whole, dec!(0)),
                "c"
            )
            .is_ok()
        );
    }

    /// A derived client order id of 128 characters is sent; one of 129 is refused.
    #[test]
    fn a_client_order_id_over_the_limit_is_refused_at_129_not_128() {
        use crate::order::amend::AmendPatch;
        let suffix = 1 + base36(1_786_000_000_000).len();
        let fits = "x".repeat(MAX_CLIENT_ORDER_ID_LEN - suffix);
        let order = target(OrderKind::Limit, Some(dec!(10)), dec!(1));
        let request = amend(AmendPatch::default().with_price(dec!(11)), order, dec!(0));
        let plan_ok = plan(SYMBOL, &request, &fits).unwrap();
        assert_eq!(plan_ok.body.client_order_id.chars().count(), 128);

        let over = "x".repeat(MAX_CLIENT_ORDER_ID_LEN - suffix + 1);
        let text = venue_refusal_text(plan(SYMBOL, &request, &over));
        assert!(text.contains("129 characters"), "{text}");
    }

    #[test]
    fn an_amend_the_patch_refuses_is_refused_with_its_own_reason() {
        use crate::order::amend::AmendPatch;
        let order = target(OrderKind::Limit, Some(dec!(10)), dec!(2));
        assert_eq!(
            plan(
                SYMBOL,
                &amend(
                    AmendPatch::default().with_quantity(dec!(1)),
                    order.clone(),
                    dec!(1)
                ),
                "c"
            )
            .unwrap_err(),
            AmendRefusal::QuantityNotAboveFilled { filled: dec!(1) }
        );
        assert_eq!(
            plan(SYMBOL, &amend(AmendPatch::default(), order, dec!(0)), "c").unwrap_err(),
            AmendRefusal::NoChange
        );
    }

    // --- settling by reading ---

    fn order(status: &str, extra: serde_json::Value) -> AlpacaOrderResponse {
        serde_json::from_value(order_json(status, extra)).unwrap()
    }

    fn order_json(status: &str, extra: serde_json::Value) -> serde_json::Value {
        let mut value = serde_json::json!({
            "id": "id",
            "client_order_id": "c",
            "symbol": SYMBOL,
            "qty": "0.02",
            "filled_qty": "0",
            "side": "buy",
            "type": "limit",
            "time_in_force": "gtc",
            "limit_price": "1001",
            "status": status,
            "created_at": "2026-12-13T01:00:00Z",
            "updated_at": "2026-12-13T01:00:01Z",
        });
        if let (Some(base), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
            base.extend(extra.clone());
        }
        value
    }

    fn made_at(filled: Option<Decimal>) -> Settlement {
        Settlement::Made(Made {
            time: "2026-12-13T01:00:01Z".parse().unwrap(),
            filled,
        })
    }

    /// Each status the old order can be read in, and what it says of the amend.
    #[test]
    fn the_old_order_read_settles_the_amend_or_leads_to_its_replacement() {
        let replaced = order("replaced", serde_json::json!({"replaced_by": "new"}));
        assert_eq!(read_old(&replaced), OldRead::ReadReplacement("new".into()));

        let unnamed = order("replaced", serde_json::json!({}));
        assert!(matches!(
            read_old(&unnamed),
            OldRead::Settled(Settlement::Unknown(_))
        ));

        let refused = |status: &str| match read_old(&order(status, serde_json::json!({}))) {
            OldRead::Settled(Settlement::Refused(error)) => error,
            other => panic!("{status}: refused, got {other:?}"),
        };
        assert_eq!(refused("filled"), ApiError::OrderAlreadyFullyFilled);
        assert_eq!(refused("canceled"), ApiError::OrderAlreadyCancelled);
        assert_eq!(refused("expired"), ApiError::OrderAlreadyExpired);
        assert!(matches!(refused("rejected"), ApiError::OrderNotLive(_)));
        // Still working, and not pending a replace: the replace did not happen.
        for status in [
            "new",
            "partially_filled",
            "accepted",
            "pending_new",
            "done_for_day",
        ] {
            let ApiError::OrderRejected(text) = refused(status) else {
                panic!("{status}: rejected");
            };
            assert!(text.contains(status), "{text}");
        }

        // Pending, or a status this version cannot read: not known.
        for status in ["pending_replace", "something_new"] {
            assert!(
                matches!(
                    read_old(&order(status, serde_json::json!({}))),
                    OldRead::Settled(Settlement::Unknown(_))
                ),
                "{status}"
            );
        }
        let no_status: AlpacaOrderResponse = serde_json::from_value(serde_json::json!({
            "id": "id", "symbol": SYMBOL, "filled_qty": "0", "side": "buy", "type": "limit",
            "time_in_force": "gtc", "created_at": "2026-12-13T01:00:00Z"
        }))
        .unwrap();
        assert!(matches!(
            read_old(&no_status),
            OldRead::Settled(Settlement::Unknown(_))
        ));
    }

    #[test]
    fn the_replacement_read_settles_the_amend() {
        for status in [
            "new",
            "accepted",
            "partially_filled",
            "pending_replace",
            "filled",
        ] {
            assert_eq!(
                read_replacement(&order(status, serde_json::json!({"filled_qty": "0.01"}))),
                made_at(Some(dec!(0.01))),
                "{status}"
            );
        }
        assert_eq!(
            read_replacement(&order("rejected", serde_json::json!({}))),
            Settlement::Refused(Refusal::ReplacementRejected.into_error())
        );
        for status in ["canceled", "expired", "replaced", "something_new"] {
            assert!(
                matches!(
                    read_replacement(&order(status, serde_json::json!({}))),
                    Settlement::Unknown(_)
                ),
                "{status}"
            );
        }
    }

    // --- the answer ---

    #[test]
    fn the_answer_is_the_replacement_as_alpaca_states_it() {
        let body = order(
            "new",
            serde_json::json!({
                "id": "new",
                "client_order_id": "c~msh6abr4",
                "limit_price": "1001.5",
                "qty": "0.03",
                "filled_qty": "0.01",
                "replaces": "old"
            }),
        );
        let current = target(OrderKind::Limit, Some(dec!(1000)), dec!(0.02));
        let made = Made {
            time: t(),
            filled: Some(dec!(0.015)),
        };
        let previous = VenueOrderId::Assigned(OrderId::new("old"));
        let amended = amended_from(&body, &current, &made, previous.clone());
        assert_eq!(
            amended.open,
            Open::new(
                VenueOrderId::Assigned(OrderId::new("new")),
                t(),
                dec!(0.015)
            ),
            "the later fill, and the proof's time"
        );
        assert_eq!(amended.price, Some(dec!(1001.5)));
        assert_eq!(amended.quantity, dec!(0.03));
        assert_eq!(amended.kind, OrderKind::Limit);
        assert_eq!(amended.previous_id, Some(previous.clone()));

        // The answer's own fill is the later one.
        let made = Made {
            time: t(),
            filled: Some(dec!(0.005)),
        };
        let amended = amended_from(&body, &current, &made, previous.clone());
        assert_eq!(amended.open.filled_quantity, dec!(0.01));

        // An answer that states no terms leaves the amend's own.
        let notional = order("new", serde_json::json!({"id": "new", "qty": null}));
        let amended = amended_from(&notional, &current, &made, previous);
        assert_eq!(amended.price, Some(dec!(1000)));
        assert_eq!(amended.quantity, dec!(0.02));
    }

    // --- the amend, end to end against a stub of Alpaca ---

    use crate::order::report::Replaces;
    use crate::{
        client::{ExecutionClient as _, alpaca::AlpacaConfig},
        order::{
            OrderEvent, OrderKey,
            id::StrategyId,
            request::{OrderRequestAmend, OrderRequestCancel, RequestCancel},
            state::Cancelled,
        },
    };
    use rustrade_instrument::exchange::ExchangeId;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    const LOGICAL: &str = "c-1";

    fn client_for(server: &MockServer) -> AlpacaClient {
        AlpacaClient::new(AlpacaConfig::with_base_url(
            "test-key".into(),
            "test-secret".into(),
            server.uri(),
        ))
    }

    fn key() -> UnindexedOrderKey {
        OrderKey::new(
            ExchangeId::AlpacaBroker,
            InstrumentNameExchange::new(SYMBOL),
            StrategyId::unknown(),
            ClientOrderId::new(LOGICAL),
        )
    }

    /// An amend of the resting limit buy of 0.02 at 1000 to a price of 1001.
    fn price_amend(
        instrument: &InstrumentNameExchange,
    ) -> OrderRequestAmend<ExchangeId, &InstrumentNameExchange> {
        use crate::order::amend::AmendPatch;
        OrderEvent {
            key: OrderKey::new(
                ExchangeId::AlpacaBroker,
                instrument,
                StrategyId::unknown(),
                ClientOrderId::new(LOGICAL),
            ),
            state: amend(
                AmendPatch::default().with_price(dec!(1001)),
                target(OrderKind::Limit, Some(dec!(1000)), dec!(0.02)),
                dec!(0),
            ),
        }
    }

    /// What the PATCH answers: the replacement, as Alpaca stated it on paper.
    fn patched() -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(order_json(
            "new",
            serde_json::json!({
                "id": "new",
                "client_order_id": "c-1~msh6abr4",
                "replaces": "old",
                "limit_price": "1001",
            }),
        ))
    }

    async fn mount_patch(server: &MockServer, answer: ResponseTemplate) {
        Mock::given(method("PATCH"))
            .and(path("/v2/orders/old"))
            .respond_with(answer)
            .mount(server)
            .await;
    }

    async fn mount_read(server: &MockServer, id: &str, answer: ResponseTemplate) {
        Mock::given(method("GET"))
            .and(path(format!("/v2/orders/{id}")))
            .respond_with(answer)
            .mount(server)
            .await;
    }

    fn json(value: serde_json::Value) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(value)
    }

    fn requests_to(requests: &[wiremock::Request], method: &str, path: &str) -> usize {
        requests
            .iter()
            .filter(|request| request.method.as_str() == method && request.url.path() == path)
            .count()
    }

    /// Run `amend_order` on `client` for `wait`, while `during` runs beside it once the PATCH has
    /// reached `server`: where a test feeds the stream's events.
    async fn amend_while<F, Fut>(
        client: &AlpacaClient,
        server: &MockServer,
        wait: Duration,
        during: F,
    ) -> Result<Amended, UnindexedOrderError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);
        let key = key();
        let (answer, ()) = tokio::join!(client.amend(&key, &request.state, wait), async {
            for _ in 0..200 {
                let seen = server.received_requests().await.unwrap_or_default();
                if requests_to(&seen, "PATCH", "/v2/orders/old") > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            during().await;
        });
        answer
    }

    fn feed(client: &AlpacaClient, facts: AmendFacts<'_>) {
        client.amends.observe(&facts);
    }

    fn assert_made(answer: &Result<Amended, UnindexedOrderError>) {
        let amended = answer.as_ref().expect("a made amend");
        assert_eq!(amended.open.id, VenueOrderId::Assigned(OrderId::new("new")));
        assert_eq!(
            amended.previous_id,
            Some(VenueOrderId::Assigned(OrderId::new("old")))
        );
        assert_eq!(amended.price, Some(dec!(1001)));
        assert_eq!(amended.quantity, dec!(0.02));
        assert_eq!(amended.kind, OrderKind::Limit);
    }

    #[test]
    fn alpaca_declares_a_replace() {
        use crate::order::amend::{AmendAllowed, AmendPriority};
        let support = AlpacaClient::new(AlpacaConfig::new("k".into(), "s".into())).amend_support();
        assert_eq!(support.price, AmendAllowed::Any);
        assert_eq!(support.quantity, AmendAllowed::Any);
        assert_eq!(support.trigger_price, AmendAllowed::Any);
        assert!(support.multi_field);
        assert!(!support.keeps_id);
        assert_eq!(support.priority, AmendPriority::Lost);
    }

    /// The stream's `replaced` is the proof: the order is answered as its replacement, under the
    /// new id with the old one named, and what is sent is the derived client order id and the price,
    /// no time in force. Nothing is read: the stream said it.
    #[tokio::test]
    async fn an_amend_is_made_on_the_streams_replaced() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        let client = client_for(&server);

        let answer = amend_while(&client, &server, Duration::from_secs(5), || async {
            feed(
                &client,
                AmendFacts {
                    filled: Some("0"),
                    ..facts("replaced", "old", "replaced")
                },
            );
        })
        .await;

        assert_made(&answer);
        let seen = server.received_requests().await.unwrap();
        assert_eq!(seen.len(), 1, "no read: {seen:?}");
        let body: serde_json::Value = seen[0].body_json().unwrap();
        let cid = body["client_order_id"].as_str().unwrap();
        assert_eq!(logical_cid(cid, true), LOGICAL);
        assert_eq!(body["limit_price"], "1001");
        assert_eq!(body.as_object().unwrap().len(), 2, "{body}");
        // Settled: nothing in flight, and the order remembered as one an amend was sent for.
        assert!(client.amends.settling("old").is_none());
        assert!(client.amends.is_ours("old"));
    }

    /// The replacement's first event settles nothing, as Alpaca refuses to cancel either order
    /// until the replace has finished: the amend is answered when the old order is `replaced`, and
    /// not before. A fill the old order's end states counts in the answer.
    #[tokio::test]
    async fn an_amend_is_not_made_on_the_replacements_first_event_but_on_replaced() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        let client = client_for(&server);
        let done = AtomicBool::new(false);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);
        let key = key();

        let (answer, ()) = tokio::join!(
            async {
                let answer = client
                    .amend(&key, &request.state, Duration::from_secs(5))
                    .await;
                done.store(true, Ordering::SeqCst);
                answer
            },
            async {
                while server.received_requests().await.unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                feed(
                    &client,
                    AmendFacts {
                        replaces: Some("old"),
                        ..facts("accepted", "new", "new")
                    },
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert!(
                    !done.load(Ordering::SeqCst),
                    "the replacement's first event does not settle the amend"
                );
                feed(
                    &client,
                    AmendFacts {
                        filled: Some("0.005"),
                        ..facts("replaced", "old", "replaced")
                    },
                );
            }
        );

        assert_made(&answer);
        assert_eq!(answer.unwrap().open.filled_quantity, dec!(0.005));
    }

    /// The stream's proof can arrive before the request's answer.
    #[tokio::test]
    async fn a_proof_before_the_requests_answer_is_kept() {
        let server = MockServer::start().await;
        mount_patch(&server, patched().set_delay(Duration::from_millis(150))).await;
        let client = client_for(&server);
        let feeder = client.clone();
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);

        let key = key();
        let (answer, ()) = tokio::join!(
            client.amend(&key, &request.state, Duration::from_secs(5)),
            async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                feed(&feeder, facts("replaced", "old", "replaced"));
            }
        );

        assert_made(&answer);
    }

    /// Each way the stream shows the replace did not happen: the old order is unchanged and the
    /// answer a refusal, whose reason says which, and the amend stays remembered as sent, as a
    /// replace Alpaca had begun may still end.
    #[tokio::test]
    async fn an_amend_is_refused_on_the_streams_word() {
        type Event = (
            &'static str,
            &'static str,
            &'static str,
            Option<&'static str>,
        );
        let cases: [(Event, UnindexedApiError); 6] = [
            (
                ("order_replace_rejected", "old", "pending_replace", None),
                Refusal::ReplaceRejected.into_error(),
            ),
            (
                ("rejected", "new", "rejected", Some("old")),
                Refusal::ReplacementRejected.into_error(),
            ),
            (
                ("fill", "old", "filled", None),
                ApiError::OrderAlreadyFullyFilled,
            ),
            (
                ("canceled", "old", "canceled", None),
                ApiError::OrderAlreadyCancelled,
            ),
            (
                ("expired", "old", "expired", None),
                ApiError::OrderAlreadyExpired,
            ),
            (
                ("rejected", "old", "rejected", None),
                Refusal::OldEnded("rejected").into_error(),
            ),
        ];
        for ((event, id, status, replaces), expected) in cases {
            let server = MockServer::start().await;
            mount_patch(&server, patched()).await;
            let client = client_for(&server);

            let answer = amend_while(&client, &server, Duration::from_secs(5), || async {
                feed(
                    &client,
                    AmendFacts {
                        replaces,
                        ..facts(event, id, status)
                    },
                );
            })
            .await;

            assert_eq!(answer, Err(OrderError::Rejected(expected)), "{event}");
            assert!(client.amends.settling("old").is_none(), "{event}");
            assert!(
                client.amends.is_ours("old"),
                "{event}: refused after the request was taken, so a late end of the replace is still ours"
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1,
                "{event}"
            );
        }
    }

    /// With no proof within the wait, the orders are read once: the old order replaced, and its
    /// replacement working, is a made amend, with what the replacement states.
    #[tokio::test]
    async fn an_amend_with_no_proof_is_made_on_the_orders_read() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        mount_read(
            &server,
            "old",
            json(order_json(
                "replaced",
                serde_json::json!({"id": "old", "replaced_by": "new"}),
            )),
        )
        .await;
        mount_read(
            &server,
            "new",
            json(order_json(
                "new",
                serde_json::json!({"id": "new", "replaces": "old", "filled_qty": "0.004", "limit_price": "1001"}),
            )),
        )
        .await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);

        let answer = client
            .amend(&key(), &request.state, Duration::from_millis(50))
            .await;

        assert_made(&answer);
        assert_eq!(answer.unwrap().open.filled_quantity, dec!(0.004));
        let seen = server.received_requests().await.unwrap();
        assert_eq!(requests_to(&seen, "GET", "/v2/orders/old"), 1);
        assert_eq!(requests_to(&seen, "GET", "/v2/orders/new"), 1);
    }

    /// What the read says when the old order was not replaced, was replaced by an order that was
    /// rejected, or says nothing.
    #[tokio::test]
    async fn an_amend_with_no_proof_is_settled_by_what_the_read_finds() {
        let old = |status: &str| {
            json(order_json(
                status,
                serde_json::json!({"id": "old", "replaced_by": "new"}),
            ))
        };
        let new = |status: &str| {
            json(order_json(
                status,
                serde_json::json!({"id": "new", "replaces": "old"}),
            ))
        };
        // (old order's read, replacement's read, expected: Ok / Rejected / Connectivity)
        enum Expect {
            Rejected,
            Unknown,
        }
        let cases: Vec<(&str, ResponseTemplate, Option<ResponseTemplate>, Expect)> = vec![
            ("still working", old("new"), None, Expect::Rejected),
            ("filled", old("filled"), None, Expect::Rejected),
            (
                "pending_replace",
                old("pending_replace"),
                None,
                Expect::Unknown,
            ),
            (
                "read fails",
                ResponseTemplate::new(500).set_body_string("down"),
                None,
                Expect::Unknown,
            ),
            (
                "replaced, replacement rejected",
                old("replaced"),
                Some(new("rejected")),
                Expect::Rejected,
            ),
            (
                "replaced, replacement read fails",
                old("replaced"),
                Some(ResponseTemplate::new(500).set_body_string("down")),
                Expect::Unknown,
            ),
            (
                "replaced, replacement ended",
                old("replaced"),
                Some(new("canceled")),
                Expect::Unknown,
            ),
        ];
        for (name, old_read, new_read, expect) in cases {
            let server = MockServer::start().await;
            mount_patch(&server, patched()).await;
            mount_read(&server, "old", old_read).await;
            if let Some(new_read) = new_read {
                mount_read(&server, "new", new_read).await;
            }
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new(SYMBOL);
            let request = price_amend(&instrument);

            let answer = client
                .amend(&key(), &request.state, Duration::from_millis(30))
                .await;

            match (expect, answer) {
                (Expect::Rejected, Err(OrderError::Rejected(_))) => {
                    assert!(
                        client.amends.is_ours("old"),
                        "{name}: refused on a read, so a late end of the replace is still ours"
                    );
                }
                (Expect::Unknown, Err(OrderError::Connectivity(_))) => {
                    assert!(client.amends.is_ours("old"), "{name}: may have happened");
                }
                (_, other) => panic!("{name}: {other:?}"),
            }
            assert!(client.amends.settling("old").is_none(), "{name}");
        }
    }

    /// A refusal of the request, a 422, is a rejection with Alpaca's message, nothing is read, the
    /// request is not sent again, and the amend is not remembered.
    #[tokio::test]
    async fn a_422_is_a_rejection_and_the_request_is_not_repeated() {
        for message in [
            "order parameters are not changed",
            "order already replaced",
            "client_order_id must be unique",
        ] {
            let server = MockServer::start().await;
            mount_patch(
                &server,
                ResponseTemplate::new(422)
                    .set_body_json(serde_json::json!({"code": 42210000, "message": message})),
            )
            .await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new(SYMBOL);
            let request = price_amend(&instrument);

            let answer = client
                .amend(&key(), &request.state, Duration::from_millis(30))
                .await;

            let Err(OrderError::Rejected(ApiError::OrderRejected(text))) = answer else {
                panic!("{message}: {answer:?}");
            };
            assert!(text.contains(message), "{text}");
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
            assert!(!client.amends.is_ours("old"));
            assert!(client.amends.settling("old").is_none());
        }
    }

    /// A 422 for an order Alpaca has not yet accepted (`pending_new`, or an equity `accepted` and
    /// queued for the open) is the typed refusal the caller may send again, once: the request is
    /// not repeated, and the amend is not remembered.
    #[tokio::test]
    async fn a_422_for_an_order_not_yet_accepted_is_its_own_refusal() {
        for status in ["pending_new", "accepted"] {
            let server = MockServer::start().await;
            let message = format!("cannot replace order in {status} status");
            mount_patch(
                &server,
                ResponseTemplate::new(422)
                    .set_body_json(serde_json::json!({"code": 42210000, "message": message})),
            )
            .await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new(SYMBOL);
            let request = price_amend(&instrument);

            let answer = client
                .amend(&key(), &request.state, Duration::from_millis(30))
                .await;

            assert!(
                matches!(
                    answer,
                    Err(OrderError::AmendRefused(AmendRefusal::NotYetAccepted))
                ),
                "{status}: {answer:?}"
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
            assert!(!client.amends.is_ours("old"));
            assert!(client.amends.settling("old").is_none());
        }
    }

    /// Only those two statuses: a replace refused for another status stays Alpaca's refusal.
    #[test]
    fn only_an_order_not_yet_accepted_is_read_as_one() {
        let rejected = |text: &str| ApiError::OrderRejected(format!("42210000 {text}"));
        assert!(is_not_yet_accepted(&rejected(
            "cannot replace order in pending_new status"
        )));
        assert!(is_not_yet_accepted(&rejected(
            "Cannot replace order in Accepted status"
        )));
        for text in [
            "cannot replace order in pending_cancel status",
            "order parameters are not changed",
            "order is not open",
        ] {
            assert!(!is_not_yet_accepted(&rejected(text)), "{text}");
        }
        assert!(!is_not_yet_accepted(&ApiError::OrderNotLive(
            "cannot replace order in pending_new status".into()
        )));
    }

    /// An answer that was lost, a 5xx or a timeout, leaves the outcome unknown: the amend is
    /// remembered as sent, and the request is sent once.
    #[tokio::test]
    async fn a_lost_answer_is_unknown_and_the_request_is_not_repeated() {
        let server = MockServer::start().await;
        mount_patch(
            &server,
            ResponseTemplate::new(503).set_body_string("unavailable"),
        )
        .await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);

        let answer = client
            .amend(&key(), &request.state, Duration::from_millis(30))
            .await;

        assert!(
            matches!(answer, Err(OrderError::Connectivity(_))),
            "{answer:?}"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert!(client.amends.is_ours("old"));

        // A timeout.
        let server = MockServer::start().await;
        mount_patch(&server, patched().set_delay(Duration::from_millis(500))).await;
        let client = AlpacaClient::new(
            AlpacaConfig::with_base_url("k".into(), "s".into(), server.uri())
                .with_request_timeout(Duration::from_millis(100)),
        );
        let answer = client
            .amend(&key(), &request.state, Duration::from_millis(30))
            .await;
        assert_eq!(
            answer,
            Err(OrderError::Connectivity(ConnectivityError::Timeout))
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert!(client.amends.is_ours("old"));
    }

    /// What is refused is not sent: the server hears nothing, and nothing is registered.
    #[tokio::test]
    async fn what_is_refused_unsent_reaches_no_one() {
        use crate::order::amend::AmendPatch;
        let server = MockServer::start().await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let long = "x".repeat(MAX_CLIENT_ORDER_ID_LEN);
        let key_with = |cid: &str| {
            OrderKey::new(
                ExchangeId::AlpacaBroker,
                InstrumentNameExchange::new(SYMBOL),
                StrategyId::unknown(),
                ClientOrderId::new(cid),
            )
        };

        // An over-long derived client order id, and an order with no venue order id.
        let request = price_amend(&instrument);
        let answer = client
            .amend(&key_with(&long), &request.state, Duration::from_millis(30))
            .await;
        assert!(
            matches!(
                answer,
                Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
            ),
            "{answer:?}"
        );
        let mut unnamed = request.state.clone();
        unnamed.id = VenueOrderId::ClientAssigned;
        let answer = client
            .amend(&key(), &unnamed, Duration::from_millis(30))
            .await;
        assert!(
            matches!(
                answer,
                Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
            ),
            "{answer:?}"
        );

        // A trailing stop, and a fractional equity's quantity.
        let trailing = amend(
            AmendPatch::default().with_quantity(dec!(3)),
            target(
                OrderKind::TrailingStop {
                    offset: dec!(1),
                    offset_type: crate::order::TrailingOffsetType::Absolute,
                    activation_price: None,
                },
                None,
                dec!(2),
            ),
            dec!(0),
        );
        let answer = client
            .amend(&key(), &trailing, Duration::from_millis(30))
            .await;
        assert!(
            matches!(
                answer,
                Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
            ),
            "{answer:?}"
        );
        let fractional = amend(
            AmendPatch::default().with_quantity(dec!(3)),
            target(OrderKind::Limit, Some(dec!(10)), dec!(1.5)),
            dec!(0),
        );
        let equity = OrderKey::new(
            ExchangeId::AlpacaBroker,
            InstrumentNameExchange::new("AAPL"),
            StrategyId::unknown(),
            ClientOrderId::new(LOGICAL),
        );
        let answer = client
            .amend(&equity, &fractional, Duration::from_millis(30))
            .await;
        assert!(
            matches!(
                answer,
                Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
            ),
            "{answer:?}"
        );

        assert!(server.received_requests().await.unwrap().is_empty());
        assert!(!client.amends.is_ours("old"));
    }

    /// A second amend of an order whose first has not settled is refused unsent.
    #[tokio::test]
    async fn a_second_amend_of_an_order_in_flight_is_refused() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        let client = client_for(&server);
        let _first = client.amends.register("old".into()).unwrap();
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);

        let answer = client
            .amend(&key(), &request.state, Duration::from_millis(30))
            .await;

        assert_eq!(
            answer,
            Err(OrderError::AmendRefused(AmendRefusal::RequestInFlight))
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// A caller that drops the future leaves nothing registered in flight, and the order
    /// remembered as one an amend was sent for, as Alpaca may have taken the request.
    #[tokio::test]
    async fn dropping_an_amend_unregisters_it_and_remembers_it() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);

        let waited = tokio::time::timeout(
            Duration::from_millis(300),
            client.amend(&key(), &request.state, Duration::from_secs(30)),
        )
        .await;

        assert!(waited.is_err(), "still waiting for proof");
        assert!(client.amends.settling("old").is_none());
        assert!(client.amends.is_ours("old"));
    }

    // --- a cancel and an amend ---

    fn cancel_request<'a>(
        instrument: &'a InstrumentNameExchange,
        id: &str,
    ) -> OrderRequestCancel<ExchangeId, &'a InstrumentNameExchange> {
        OrderEvent {
            key: OrderKey::new(
                ExchangeId::AlpacaBroker,
                instrument,
                StrategyId::unknown(),
                ClientOrderId::new(LOGICAL),
            ),
            state: RequestCancel::new(Some(VenueOrderId::Assigned(OrderId::new(id)))),
        }
    }

    async fn mount_delete(server: &MockServer, id: &str, answer: ResponseTemplate) {
        Mock::given(method("DELETE"))
            .and(path(format!("/v2/orders/{id}")))
            .respond_with(answer)
            .mount(server)
            .await;
    }

    fn cancelled_id(response: &crate::order::request::UnindexedOrderResponseCancel) -> OrderId {
        let Ok(Cancelled { id, .. }) = &response.state else {
            panic!("a cancel: {response:?}");
        };
        id.clone()
    }

    /// A cancel of an order whose amend is in flight waits for it, then cancels the replacement,
    /// and reports it under the order's client order id.
    #[tokio::test]
    async fn a_cancel_waits_for_an_amend_in_flight_and_cancels_its_replacement() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        mount_delete(&server, "new", ResponseTemplate::new(204)).await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);
        let cancel = cancel_request(&instrument, "old");

        let key = key();
        let (answer, cancelled, ()) = tokio::join!(
            client.amend(&key, &request.state, Duration::from_secs(5)),
            async {
                // Once the amend is in flight.
                while client.amends.settling("old").is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                client.cancel_order(cancel).await
            },
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                feed(&client, facts("replaced", "old", "replaced"));
            }
        );

        assert_made(&answer);
        assert_eq!(cancelled.key.cid, ClientOrderId::new(LOGICAL));
        assert_eq!(cancelled_id(&cancelled), OrderId::new("new"));
        let seen = server.received_requests().await.unwrap();
        assert_eq!(requests_to(&seen, "DELETE", "/v2/orders/old"), 0);
        assert_eq!(requests_to(&seen, "DELETE", "/v2/orders/new"), 1);
        // Sent after the proof, not before.
        assert!(
            client.cancels.contains("new") && !client.cancels.contains("old"),
            "the cancel is recorded against the order cancelled"
        );
    }

    /// An amend that is refused leaves the order cancelled as asked.
    #[tokio::test]
    async fn a_cancel_after_a_refused_amend_cancels_the_order_asked_for() {
        let server = MockServer::start().await;
        mount_patch(&server, patched()).await;
        mount_delete(&server, "old", ResponseTemplate::new(204)).await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let request = price_amend(&instrument);
        let cancel = cancel_request(&instrument, "old");

        let key = key();
        let (answer, cancelled, ()) = tokio::join!(
            client.amend(&key, &request.state, Duration::from_secs(5)),
            async {
                while client.amends.settling("old").is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                client.cancel_order(cancel).await
            },
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                feed(&client, facts("order_replace_rejected", "old", "new"));
            }
        );

        assert!(matches!(answer, Err(OrderError::Rejected(_))));
        assert_eq!(cancelled_id(&cancelled), OrderId::new("old"));
    }

    // --- a cancel of an order whose replace is unfinished ---

    fn pending(message: &str) -> ResponseTemplate {
        ResponseTemplate::new(422)
            .set_body_json(serde_json::json!({"code": 42210000, "message": message}))
    }

    /// How a replace finishes, as the registry learns it from the stream's events, and what each
    /// event concerns.
    #[tokio::test]
    async fn the_registry_learns_how_a_replace_finished() {
        let wait = Duration::from_millis(30);
        // An order an amend was sent for.
        let amends = Amends::default();
        drop(amends.register("old".into()).unwrap());
        assert_eq!(amends.finish_of("old", wait).await, None);
        feed_to(
            &amends,
            AmendFacts {
                replaced_by: Some("new"),
                ..facts("replaced", "old", "replaced")
            },
        );
        assert_eq!(
            amends.finish_of("old", wait).await,
            Some(Finish::Replaced(Some("new".into())))
        );
        // Not named.
        let amends = Amends::default();
        drop(amends.register("old".into()).unwrap());
        feed_to(&amends, facts("replaced", "old", "replaced"));
        assert_eq!(
            amends.finish_of("old", wait).await,
            Some(Finish::Replaced(None))
        );
        // Not carried out, said of the old order or of its replacement.
        for (event, id, replaces) in [
            ("order_replace_rejected", "old", None),
            ("rejected", "new", Some("old")),
        ] {
            let amends = Amends::default();
            drop(amends.register("old".into()).unwrap());
            feed_to(
                &amends,
                AmendFacts {
                    replaces,
                    ..facts(event, id, "rejected")
                },
            );
            assert_eq!(
                amends.finish_of("old", wait).await,
                Some(Finish::Unchanged),
                "{event}"
            );
        }
        // An order no amend of this client was sent for is not tracked, and a new amend of an
        // order forgets how an earlier one finished.
        let amends = Amends::default();
        feed_to(&amends, facts("replaced", "stranger", "replaced"));
        assert_eq!(amends.finish_of("stranger", wait).await, None);
        drop(amends.register("old".into()).unwrap());
        feed_to(&amends, facts("order_replace_rejected", "old", "new"));
        drop(amends.register("old".into()).unwrap());
        assert_eq!(amends.finish_of("old", wait).await, None);
    }

    fn feed_to(amends: &Amends, facts: AmendFacts<'_>) {
        amends.observe(&facts);
    }

    #[tokio::test]
    async fn waiting_for_a_finish_ends_when_it_is_seen() {
        let amends = Amends::default();
        drop(amends.register("old".into()).unwrap());
        let feeder = amends.clone();
        let (finish, ()) = tokio::join!(
            amends.finish_of("old", Duration::from_secs(30)),
            async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                feed_to(&feeder, facts("order_replace_rejected", "old", "new"));
            }
        );
        assert_eq!(finish, Some(Finish::Unchanged));
    }

    /// A replace refused is remembered only of an order an amend of this client was sent for, as
    /// a replace is: a refusal the stream shows of another session's order is not its own.
    #[tokio::test]
    async fn the_registry_does_not_remember_a_refused_replace_of_an_order_it_did_not_amend() {
        let wait = Duration::from_millis(30);
        let amends = Amends::default();
        feed_to(&amends, facts("order_replace_rejected", "stranger", "new"));
        feed_to(
            &amends,
            AmendFacts {
                replaces: Some("other"),
                ..facts("rejected", "replacement", "rejected")
            },
        );
        assert_eq!(amends.finish_of("stranger", wait).await, None);
        assert_eq!(amends.finish_of("other", wait).await, None);
    }

    #[test]
    fn the_replace_an_order_is_part_of_is_known_by_either_order() {
        let amends = Amends::default();
        let mut guard = amends.register("old".into()).unwrap();
        guard.replacement_named("new".into());
        assert_eq!(amends.replaced_order("old"), Some("old".into()));
        assert_eq!(amends.replaced_order("new"), Some("old".into()));
        assert_eq!(amends.replaced_order("other"), None);
        guard.request_refused();
    }

    /// Alpaca refuses a cancel of an order whose replace is unfinished; of this client's amend,
    /// the cancel waits for the replace to finish and goes to the order then live, whether it was
    /// asked of the order replaced or of the replacement, and whichever way Alpaca words it.
    #[tokio::test]
    async fn a_cancel_refused_while_our_replace_is_pending_waits_and_goes_to_the_live_order() {
        for (asked, message) in [
            ("old", "order pending replacement"),
            ("new", "original order pending replacement"),
        ] {
            let server = MockServer::start().await;
            // The first cancel is refused, whichever order it names.
            Mock::given(method("DELETE"))
                .and(path(format!("/v2/orders/{asked}")))
                .respond_with(pending(message))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            mount_delete(&server, "new", ResponseTemplate::new(204)).await;
            let client = client_for(&server);
            // The amend answered unknown, as it does when the replace outlasts the proof wait.
            let guard = client.amends.register("old".into()).unwrap();
            guard.replacement_named("new".into());
            drop(guard);
            let instrument = InstrumentNameExchange::new(SYMBOL);
            let feeder = client.clone();

            let (cancelled, ()) = tokio::join!(
                client.cancel_within(cancel_request(&instrument, asked), Duration::from_secs(5)),
                async {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    feed(
                        &feeder,
                        AmendFacts {
                            replaced_by: Some("new"),
                            ..facts("replaced", "old", "replaced")
                        },
                    );
                }
            );

            assert_eq!(cancelled_id(&cancelled), OrderId::new("new"), "{asked}");
            assert_eq!(cancelled.key.cid, ClientOrderId::new(LOGICAL));
            let seen = server.received_requests().await.unwrap();
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/new"),
                if asked == "new" { 2 } else { 1 },
                "{asked}: refused, then sent again to the order now live"
            );
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/old"),
                usize::from(asked == "old"),
                "{asked}"
            );
        }
    }

    /// A replace that did not happen leaves the order as it was, which takes the cancel.
    #[tokio::test]
    async fn a_cancel_refused_while_our_replace_is_pending_goes_to_the_order_if_it_is_refused() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/v2/orders/old"))
            .respond_with(pending("order pending replacement"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        mount_delete(&server, "old", ResponseTemplate::new(204)).await;
        let client = client_for(&server);
        drop(client.amends.register("old".into()).unwrap());
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let feeder = client.clone();

        let (cancelled, ()) = tokio::join!(
            client.cancel_within(cancel_request(&instrument, "old"), Duration::from_secs(5)),
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                feed(&feeder, facts("order_replace_rejected", "old", "new"));
            }
        );

        assert_eq!(cancelled_id(&cancelled), OrderId::new("old"));
        let seen = server.received_requests().await.unwrap();
        assert_eq!(requests_to(&seen, "DELETE", "/v2/orders/old"), 2);
    }

    /// A replace that is not this client's amend, or that has not finished within the wait, is
    /// answered as a refusal that leaves the order working, and the cancel is sent once: never as
    /// an order no longer live, which the engine reads as the order having left the book.
    #[tokio::test]
    async fn a_cancel_refused_while_a_replace_is_pending_is_otherwise_a_refusal_not_order_not_live()
    {
        let unchanged = |cancelled: &crate::order::request::UnindexedOrderResponseCancel| {
            let Err(error) = &cancelled.state else {
                panic!("a refusal: {cancelled:?}");
            };
            assert!(
                matches!(error, OrderError::Rejected(ApiError::OrderRejected(text)) if text.contains("unchanged and still working")),
                "{error:?}"
            );
            assert!(!error.is_cancel_outcome_unknown(), "{error:?}");
            assert!(!error.proves_order_ended(), "{error:?}");
        };
        let instrument = InstrumentNameExchange::new(SYMBOL);

        // Another session's replace: nothing to wait for.
        let server = MockServer::start().await;
        mount_delete(&server, "old", pending("order pending replacement")).await;
        let client = client_for(&server);
        let cancelled = client
            .cancel_within(cancel_request(&instrument, "old"), Duration::from_secs(5))
            .await;
        unchanged(&cancelled);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        // This client's, unfinished within the wait.
        let server = MockServer::start().await;
        mount_delete(&server, "old", pending("order pending replacement")).await;
        let client = client_for(&server);
        drop(client.amends.register("old".into()).unwrap());
        let cancelled = client
            .cancel_within(
                cancel_request(&instrument, "old"),
                Duration::from_millis(60),
            )
            .await;
        unchanged(&cancelled);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        // This client's, finished, but the order then live is refused as pending again.
        let server = MockServer::start().await;
        mount_delete(&server, "old", pending("order pending replacement")).await;
        mount_delete(
            &server,
            "new",
            pending("original order pending replacement"),
        )
        .await;
        let client = client_for(&server);
        drop(client.amends.register("old".into()).unwrap());
        let feeder = client.clone();
        let (cancelled, ()) = tokio::join!(
            client.cancel_within(cancel_request(&instrument, "old"), Duration::from_secs(5)),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                feed(
                    &feeder,
                    AmendFacts {
                        replaced_by: Some("new"),
                        ..facts("replaced", "old", "replaced")
                    },
                );
            }
        );
        unchanged(&cancelled);
        let seen = server.received_requests().await.unwrap();
        assert_eq!(
            requests_to(&seen, "DELETE", "/v2/orders/new"),
            1,
            "once more only"
        );
    }

    /// The stream's `replaced` of an order of ours that names no replacement has the cancel read
    /// the chain: a replacement found working takes the cancel again, and one found no longer
    /// working is not cancelled, as the answer is the refusal that leaves the order working.
    #[tokio::test]
    async fn a_cancel_after_a_replace_naming_no_replacement_goes_to_it_only_if_it_is_live() {
        for (replacement_status, cancels_it) in [("new", true), ("filled", false)] {
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/old"))
                .respond_with(pending("order pending replacement"))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            mount_read(
                &server,
                "old",
                json(order_json(
                    "replaced",
                    serde_json::json!({"id": "old", "replaced_by": "new"}),
                )),
            )
            .await;
            mount_read(
                &server,
                "new",
                json(order_json(
                    replacement_status,
                    serde_json::json!({"id": "new"}),
                )),
            )
            .await;
            mount_delete(&server, "new", ResponseTemplate::new(204)).await;
            let client = client_for(&server);
            drop(client.amends.register("old".into()).unwrap());
            let instrument = InstrumentNameExchange::new(SYMBOL);
            let feeder = client.clone();

            let (cancelled, ()) = tokio::join!(
                client.cancel_within(cancel_request(&instrument, "old"), Duration::from_secs(5)),
                async {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    // The replace finished, and the event names no replacement.
                    feed(&feeder, facts("replaced", "old", "replaced"));
                }
            );

            let seen = server.received_requests().await.unwrap();
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/new"),
                usize::from(cancels_it),
                "{replacement_status}"
            );
            if cancels_it {
                assert_eq!(
                    cancelled_id(&cancelled),
                    OrderId::new("new"),
                    "{replacement_status}"
                );
            } else {
                assert!(
                    matches!(
                        &cancelled.state,
                        Err(OrderError::Rejected(ApiError::OrderRejected(text)))
                            if text.contains("unchanged and still working")
                    ),
                    "{replacement_status}: {cancelled:?}"
                );
            }
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/old"),
                1,
                "{replacement_status}"
            );
        }
    }

    /// The cancel sent again once the replace has finished is answered as Alpaca answers it: a
    /// refusal that is not about a replace pending is not turned into the refusal for one.
    #[tokio::test]
    async fn a_cancel_sent_again_after_the_replace_finished_keeps_an_answer_not_about_a_replace() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/v2/orders/old"))
            .respond_with(pending("order pending replacement"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        // Any 422 of a cancel that names no status is an order not live.
        mount_delete(&server, "old", pending("order is not cancelable")).await;
        let client = client_for(&server);
        drop(client.amends.register("old".into()).unwrap());
        let instrument = InstrumentNameExchange::new(SYMBOL);
        let feeder = client.clone();

        let (cancelled, ()) = tokio::join!(
            client.cancel_within(cancel_request(&instrument, "old"), Duration::from_secs(5)),
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                feed(&feeder, facts("order_replace_rejected", "old", "new"));
            }
        );

        assert!(
            matches!(
                &cancelled.state,
                Err(OrderError::Rejected(ApiError::OrderNotLive(text)))
                    if text.contains("not cancelable")
            ),
            "{cancelled:?}"
        );
        let seen = server.received_requests().await.unwrap();
        assert_eq!(requests_to(&seen, "DELETE", "/v2/orders/old"), 2);
    }

    /// A cancel does not wait for ever: past the bound it cancels the order it was asked to.
    #[tokio::test]
    async fn a_cancel_does_not_wait_past_the_bound() {
        let server = MockServer::start().await;
        mount_delete(&server, "old", ResponseTemplate::new(204)).await;
        let client = client_for(&server);
        let _in_flight = client.amends.register("old".into()).unwrap();

        let id = client
            .after_amend(SmolStr::new("old"), Duration::from_millis(50))
            .await;

        assert_eq!(id, "old");
    }

    /// A cancel refused because the order was replaced, with no amend of ours in flight, cancels
    /// the replacement, once, and a replacement that is not live is not cancelled.
    #[tokio::test]
    async fn a_cancel_refused_as_replaced_follows_the_replacement_once() {
        let replaced_state = ResponseTemplate::new(422).set_body_json(serde_json::json!({
            "code": 42210000,
            "message": "order is already in \"replaced\" state"
        }));
        for (replacement_status, cancels_it) in
            [("new", true), ("filled", false), ("canceled", false)]
        {
            let server = MockServer::start().await;
            mount_delete(&server, "old", replaced_state.clone()).await;
            mount_read(
                &server,
                "old",
                json(order_json(
                    "replaced",
                    serde_json::json!({"id": "old", "replaced_by": "mid"}),
                )),
            )
            .await;
            mount_read(
                &server,
                "mid",
                json(order_json(
                    "replaced",
                    serde_json::json!({"id": "mid", "replaced_by": "new"}),
                )),
            )
            .await;
            mount_read(
                &server,
                "new",
                json(order_json(
                    replacement_status,
                    serde_json::json!({"id": "new"}),
                )),
            )
            .await;
            mount_delete(&server, "new", ResponseTemplate::new(204)).await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new(SYMBOL);

            let cancelled = client
                .cancel_order(cancel_request(&instrument, "old"))
                .await;

            let seen = server.received_requests().await.unwrap();
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/old"),
                1,
                "{replacement_status}"
            );
            assert_eq!(
                requests_to(&seen, "DELETE", "/v2/orders/new"),
                usize::from(cancels_it),
                "{replacement_status}"
            );
            if cancels_it {
                assert_eq!(cancelled_id(&cancelled), OrderId::new("new"));
                assert_eq!(cancelled.key.cid, ClientOrderId::new(LOGICAL));
            } else {
                assert!(
                    matches!(
                        cancelled.state,
                        Err(OrderError::Rejected(ApiError::OrderNotLive(_)))
                    ),
                    "{replacement_status}: {cancelled:?}"
                );
            }
        }
    }

    /// Another refusal of a cancel is not followed.
    #[tokio::test]
    async fn a_cancel_refused_for_another_reason_is_not_followed() {
        let server = MockServer::start().await;
        mount_delete(
            &server,
            "old",
            ResponseTemplate::new(422).set_body_json(serde_json::json!({
                "code": 42210000,
                "message": "order is already in \"pending_cancel\" state"
            })),
        )
        .await;
        let client = client_for(&server);
        let instrument = InstrumentNameExchange::new(SYMBOL);

        let cancelled = client
            .cancel_order(cancel_request(&instrument, "old"))
            .await;

        assert!(matches!(
            cancelled.state,
            Err(OrderError::Rejected(ApiError::OrderNotLive(_)))
        ));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    /// The order standing for an order replaced is the one the chain of `replaced_by` ends at, if
    /// it ends at an order: a chain that ends at an order replaced with no replacement, or an
    /// order that was not replaced to begin with, leads nowhere.
    #[tokio::test]
    async fn the_order_standing_for_an_order_replaced_is_where_its_chain_ends() {
        let standing = |orders: Vec<(&'static str, &'static str, Option<&'static str>)>, from| async move {
            let server = MockServer::start().await;
            for (id, status, replaced_by) in orders {
                let mut order = serde_json::json!({"id": id});
                if let Some(replaced_by) = replaced_by {
                    order["replaced_by"] = replaced_by.into();
                }
                mount_read(&server, id, json(order_json(status, order))).await;
            }
            let client = client_for(&server);
            client.live_replacement(from).await.unwrap().map(|o| o.id)
        };

        // Followed to the order that ends it, live or not.
        let chain = vec![("a", "replaced", Some("b")), ("b", "new", None)];
        assert_eq!(standing(chain, "a").await.as_deref(), Some("b"));
        let chain = vec![("a", "replaced", Some("b")), ("b", "filled", None)];
        assert_eq!(standing(chain, "a").await.as_deref(), Some("b"));
        // Ending at an order replaced that names no replacement.
        let chain = vec![("a", "replaced", Some("b")), ("b", "replaced", None)];
        assert_eq!(standing(chain, "a").await, None);
        // An order not replaced is not a replacement of anything.
        let chain = vec![("a", "new", None)];
        assert_eq!(standing(chain, "a").await, None);
    }

    // --- a lookup of an order amended ---

    /// The reconnect's check follows an order replaced to its replacement, and names the link by
    /// the old venue order id alone when the client order id is unchanged, as an amend leaves it:
    /// and by the old client order id too when another session's replace changed it.
    #[tokio::test]
    async fn the_reconnects_lookup_links_an_amends_replacement_without_a_client_order_id() {
        use crate::client::order_recovery::OrderLookup;
        for (replacement_cid, link) in [
            ("c-1~msh6abr4", Replaces::new(OrderId::new("old"))),
            (
                "elsewhere",
                Replaces::new(OrderId::new("old")).with_cid(ClientOrderId::new(LOGICAL)),
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders:by_client_order_id"))
                .respond_with(json(order_json(
                    "replaced",
                    serde_json::json!({"id": "old", "client_order_id": LOGICAL, "replaced_by": "new"}),
                )))
                .mount(&server)
                .await;
            mount_read(
                &server,
                "new",
                json(order_json(
                    "new",
                    serde_json::json!({"id": "new", "client_order_id": replacement_cid, "replaces": "old"}),
                )),
            )
            .await;
            let client = client_for(&server);

            let found = crate::client::alpaca::fetch_order_lookup_following_replaces(
                client.http.clone(),
                client.rate_limiter.clone(),
                client.config.clone(),
                client.cancels.clone(),
                key(),
            )
            .await
            .unwrap();

            let OrderLookup::Replaced(report) = found else {
                panic!("replaced: {found:?}");
            };
            assert_eq!(report.replaces, Some(link), "{replacement_cid}");
            let expected_cid = if replacement_cid == "elsewhere" {
                replacement_cid
            } else {
                LOGICAL
            };
            assert_eq!(report.order.key.cid, ClientOrderId::new(expected_cid));
        }
    }

    /// The lookup the manager makes of an order whose amend's answer was lost: an order found
    /// replaced is followed when its replacement's client order id maps back to the one asked
    /// about, with nothing remembered of the amend, so one whose replacement is working has not
    /// ended, and one whose replacement filled ended filled, under the order's client order id.
    #[tokio::test]
    async fn a_lookup_follows_a_replacement_under_the_same_client_order_id_without_memory() {
        use crate::client::OrderStatusClient as _;
        let lookup = |replacement: serde_json::Value| async move {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders:by_client_order_id"))
                .respond_with(json(order_json(
                    "replaced",
                    serde_json::json!({"id": "old", "client_order_id": LOGICAL, "replaced_by": "new"}),
                )))
                .mount(&server)
                .await;
            mount_read(&server, "new", json(replacement)).await;
            // A client that has sent no amend, as one restarted: nothing is remembered.
            let client = client_for(&server);
            assert!(!client.amends.is_ours("old"));
            client.fetch_ended_orders(&[key()]).await.unwrap()
        };

        let live = lookup(order_json(
            "new",
            serde_json::json!({"id": "new", "client_order_id": "c-1~msh6abr4", "replaces": "old"}),
        ))
        .await;
        assert!(live.is_empty(), "{live:?}");

        let filled = lookup(order_json(
            "filled",
            serde_json::json!({"id": "new", "client_order_id": "c-1~msh6abr4", "replaces": "old", "filled_qty": "0.02"}),
        ))
        .await;
        let [order] = filled.as_slice() else {
            panic!("one ended order: {filled:?}");
        };
        assert_eq!(order.key.cid, ClientOrderId::new(LOGICAL));
        assert!(
            matches!(&order.state, crate::order::state::InactiveOrderState::FullyFilled(f) if f.id == OrderId::new("new")),
            "{order:?}"
        );

        // A replacement under another client order id, such as the id Alpaca gives one replaced
        // by another session, is another order's: the order asked about is read as cancelled.
        for other in ["elsewhere", "7c1f6f5e-2f0a-4c71-9b53-0a1b2c3d4e5f"] {
            let renamed = lookup(order_json(
                "new",
                serde_json::json!({"id": "new", "client_order_id": other, "replaces": "old"}),
            ))
            .await;
            let [order] = renamed.as_slice() else {
                panic!("one ended order: {renamed:?}");
            };
            assert_eq!(order.key.cid, ClientOrderId::new(LOGICAL));
            assert!(
                matches!(&order.state, crate::order::state::InactiveOrderState::Cancelled(c) if c.id == OrderId::new("old")),
                "{other}: {order:?}"
            );
        }
    }
}
