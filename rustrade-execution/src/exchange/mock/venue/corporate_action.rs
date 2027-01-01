//! A corporate action applied to the venue. See [`SimulatedVenue::apply_corporate_action`].

use super::{
    NetPosition, Part, Reentry, Release, SimulatedVenue, VenueInstrumentMarket, VenueOutcome,
    booked_report, mid_or_last,
};
use crate::{
    AccountEventKind, UnindexedAccountEvent,
    balance::{Balance, MarginDetails},
    client::mock::SplitAction,
    corporate_action::VenueCorporateAction,
    exchange::mock::{
        account::Delivery,
        orders::{NotQueued, OpenOrder, Rank, RestingOrder},
    },
    margin::MarginEffect,
    market::{MarketBar, MarketDepth, MarketSnapshot, VenuePriceBand},
    order::{
        Order, OrderKind,
        id::ClientOrderId,
        state::{EndReason, Open, OrderState},
    },
};
use fnv::FnvHashSet;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    corporate_action::{CorporateActionKind, SplitAdjustmentKind, SplitRatio, SplitRoundingPolicy},
    instrument::{
        kind::{InstrumentKind, option::OptionKind},
        name::InstrumentNameExchange,
        round_toward_zero_to_step,
    },
};
use rustrade_integration::collection::snapshot::Snapshot;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;

/// Response type of [`SimulatedVenue::apply_corporate_action`].
pub type CorporateActionOutcome = VenueOutcome<CorporateActionResponse>;

/// What [`SimulatedVenue::apply_corporate_action`] did with an action.
///
/// `#[non_exhaustive]`, so an outcome can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorporateActionResponse {
    /// The venue applied the action and recorded its id.
    Applied,
    /// The venue had already applied an action under this id to the instrument, so it changed
    /// nothing.
    AlreadyApplied,
    /// The venue did not apply the action. It changed nothing and did not record the id, so the
    /// same action can be applied once the reason is fixed.
    Refused(CorporateActionRefusal),
}

/// Why [`SimulatedVenue::apply_corporate_action`] refused an action.
///
/// `#[non_exhaustive]`, so a reason can be added without breaking a caller. Add it at the end:
/// `Ord`, and a serializer that writes a variant by its index, follow the order of declaration.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Error,
)]
pub enum CorporateActionRefusal {
    /// The venue does not trade the instrument.
    #[error("the venue does not trade the instrument")]
    UnknownInstrument,
    /// The instrument is not the deliverable equity: see
    /// [`InstrumentKind::is_split_eligible`](rustrade_instrument::instrument::kind::InstrumentKind::is_split_eligible).
    #[error("the instrument is not the deliverable equity")]
    InstrumentKindNotSupported,
    /// The venue does not model this kind of action.
    #[error("the venue does not model this kind of action")]
    KindNotSupported,
    /// The venue lists another split-eligible instrument on the same pair. A split of either would
    /// adjust the options on that pair, and nothing says which of the two those are written on.
    /// Refused whatever the ratio, and whether or not the venue lists such an option. The engine
    /// refuses the split for the same reason.
    ///
    /// Applying the action again does not help, as a venue's instruments are fixed when it is
    /// built. Build it with one split-eligible instrument for each pair.
    #[error(
        "the venue lists another equity on the same pair, so nothing says which one the \
         pair's options are written on"
    )]
    AmbiguousSplitTarget,
    /// An order on another instrument holds the equity, as a sell of it against another quote
    /// asset does. The venue would have to restate that order's hold with the split, which it
    /// does not model. Cancel the order, then apply the action again.
    #[error("an order on another instrument holds the equity")]
    HeldByAnotherInstrument,
    /// Under [`SplitRoundingPolicy::Floor`], the split leaves fractional what the account owes of
    /// the equity, or a holding below zero. How a whole-share broker settles a fractional short is
    /// not modelled.
    #[error("under Floor, the split leaves a short or a loan of the equity fractional")]
    FractionalShortUnderFloor,
    /// Under [`SplitRoundingPolicy::Floor`], the split leaves a fractional share to pay out as
    /// cash in lieu, and the venue holds no market for the equity to price it at. Feed the venue
    /// a market for it with [`apply_market`](SimulatedVenue::apply_market), then apply the action
    /// again. A [`RequestPriced`](super::VenueRegime::RequestPriced) venue is fed
    /// no market, so it applies such a split only under
    /// [`Fractional`](SplitRoundingPolicy::Fractional), or for a holding the split leaves whole.
    #[error(
        "under Floor, the split leaves cash in lieu to pay and the venue holds no market to \
         price it"
    )]
    NoPriceForCashInLieu,
    /// A holding or a price the split restates does not fit a [`Decimal`].
    #[error("a restated holding or price overflows")]
    Overflow,
    /// A [non-standard](SplitAdjustmentKind::NonStandard) split (a reverse split, or a forward
    /// split by a ratio that is not a whole number), while the account holds a position in, or
    /// has an order on, an option on the equity. Such a split changes what each option contract
    /// delivers rather than its strike and contract count, and listed options then trade under a
    /// new symbol, closing only. The venue does not model that. Close the positions and cancel
    /// the orders, then apply the action again.
    #[error("a non-standard split would change what the account's options on the equity deliver")]
    OptionExposureAtNonStandardSplit,
    /// A [standard](SplitAdjustmentKind::Standard) split restates a short put the account holds,
    /// and the collateral its restated strike and position call for exceeds what it holds by more
    /// than the account has free of the quote asset. Dividing the strike exactly can round the
    /// collateral up by a step of the last decimal place. Free some of the quote asset, then
    /// apply the action again.
    #[error("a restated short put calls for more collateral than the account has free")]
    OptionCollateralShortfall,
    /// The action undoes a split, and names an id no action on the instrument was applied under.
    #[error("no action was applied to the instrument under the id of the split to undo")]
    SplitNotApplied,
    /// The action undoes a split that is not the last one applied to the instrument: another was
    /// applied after it, or it was already undone. Also a split applied by a release that kept no
    /// record of what it changed, in a venue restored from its snapshot.
    #[error("the split to undo is not the last one applied to the instrument, or is undone")]
    SplitNotLast,
    /// The action undoes a split that paid out a fraction of a share as cash in lieu, under
    /// [`SplitRoundingPolicy::Floor`].
    #[error("the split to undo paid out a fraction of a share in cash")]
    SplitPaidOutFraction,
    /// The action undoes a split since which the equity, or an option the split adjusted, has
    /// traded, or the account's holding of one has changed otherwise, as by a delivery at an
    /// expiry or by interest on a loan of the equity. Such a change is on the market's own scale
    /// and the holding is not, so undoing the split would not put it right.
    #[error("the equity, or an option on it, has traded since the split to undo")]
    TradedSinceSplit,
}

impl SimulatedVenue {
    /// Applies `action` at `time_exchange`, as the venue that lists its instrument would, rounding
    /// a share count it leaves fractional as its `policy` says.
    ///
    /// The venue only passes the action's `effective_time` on, in the event below: it restates what
    /// it holds as it applies the action, whichever of the two instants is earlier.
    ///
    /// # It announces the action on its account stream
    /// The first event the action causes is an
    /// [`AccountEventKind::CorporateAction`] carrying it.
    /// So a consumer of the stream has every fill and order report from before the action when it
    /// learns of it, and gets what the action did to the orders after it. One refused is not
    /// announced.
    ///
    /// An action already applied is announced again, for a consumer that lost the first, with the
    /// values given this time: **repeat an action with the values it was first given**, as the
    /// venue does not check them. A report of each open order on the instrument, and on each option
    /// on it, follows. Such a consumer may have been told an order's terms since the action and
    /// rescale them on hearing of it, and the report gives it the venue's own.
    ///
    /// # What a stock split does
    /// Below, `instrument` is the action's. A split of `ratio` multiplies every quantity of the
    /// equity by `ratio` and divides every price of it by `ratio`. In order:
    /// - **Orders:** under the venue's [`SplitAction`] for the split (see
    ///   [`MockExecutionConfig::split`](crate::client::mock::MockExecutionConfig::split)), each
    ///   order on `instrument` is cancelled, releasing what it held, or, under
    ///   [`Adjust`](SplitAction::Adjust), a resting buy limit order is adjusted. A cancel is
    ///   reported as for a client's cancel: `[balance, cash flow.., order]`, the order an ended
    ///   [`Cancelled`](crate::order::state::Cancelled) snapshot stamped at the split, or `[order]`
    ///   alone for one that held nothing. Every order on an option on `instrument` (see below) is
    ///   cancelled the same way, whatever the [`SplitAction`]: options exchanges cancel the resting
    ///   orders in options a split adjusts. These cancels come first, by client order id.
    /// - **Holdings:** the balance of the equity, with what the account owes of it, is restated:
    ///   `total`, `free`, the loan's principal and its interest are each multiplied by `ratio`.
    ///   Under [`SplitRoundingPolicy::Floor`], `total` is then rounded down to a whole share, and
    ///   the fraction taken off `total` and `free` is paid out as cash in lieu, into the quote
    ///   asset's free balance, at the mid (else the last price) of the market the venue holds for
    ///   `instrument`, divided by `ratio`. That price is an approximation: a broker pays at a price
    ///   of its own, often the next day's. Reported as a balance snapshot of the equity, then one
    ///   of the quote asset for cash in lieu. A loan of the equity that changed is reported as
    ///   [`MarginDebt`](crate::AccountEventKind::MarginDebt), after everything else.
    /// - **Market:** the market the venue holds for `instrument` is restated, prices divided by
    ///   `ratio` and sizes multiplied by it, as is its borrow price window, so it values the
    ///   restated holdings. It trades nothing until the next [`apply_market`](Self::apply_market)
    ///   on `instrument`: see [`VenueInstrumentMarket::split_at`]. Until then a market order on
    ///   `instrument` is refused as unpriced and a limit order rests uncrossed, as on an instrument
    ///   the venue was never fed.
    /// - **Adjusted orders:** each buy limit order the action adjusts takes the terms
    ///   [`SplitAction::Adjust`] describes, and the venue recommits its hold for them, releasing
    ///   what the new hold no longer needs, as an amend does. It is reported as an amend is:
    ///   the restated balances, then the order's [`Open`] snapshot stamped at the split, with its
    ///   venue order id kept. The adjusted orders keep their order among themselves, best price
    ///   first, but go behind any order that later joins their price, as if they had arrived at
    ///   the split. An order seeded through
    ///   [`MockExecutionConfig::initial_state`](crate::client::mock::MockExecutionConfig::initial_state)
    ///   holds nothing, so only its terms change. One whose hold the account can no longer afford
    ///   (a fee schedule raised since it rested, a free balance charged below zero, or on a
    ///   reverse split the venue adjusts, a hold that grew) is cancelled instead, with a warning,
    ///   reported in its turn among the adjusted orders. That cancel releases only the quote
    ///   asset the buy order held, so it leaves the restated holding as it is.
    ///
    /// # What a split does to the options on the equity
    /// The options on `instrument` are the ones the venue lists whose underlying is
    /// `instrument`'s pair. What happens to them depends on the split's
    /// [`SplitAdjustmentKind`]:
    /// - **[`Standard`](SplitAdjustmentKind::Standard)** (a whole-number forward split): each
    ///   option is adjusted as listed options are. Its strike is divided by `ratio`, with its
    ///   contract size unchanged. The account's position in it is multiplied by `ratio`, and the
    ///   position's entry price divided by it. The market the venue holds for it is restated and
    ///   trades nothing until observed again, as the equity's is. The strike is divided exactly.
    ///   A clearing house rounds an adjusted strike to an increment of its own, which the venue
    ///   does not model. The venue reports no event for these changes, as it reports none for a
    ///   position: an engine applying the same action restates its own positions in the options,
    ///   and a consumer keeping positions without one applies the same restatement. The restated
    ///   strikes are part of the venue's [`snapshot`](Self::snapshot), and
    ///   [`instruments`](Self::instruments) reports them.
    ///
    ///   The collateral a short holds follows from the restated position and strike. A call holds
    ///   the restated shares. A put holds the restated strike times the restated contracts, which
    ///   is the same cash unless the exact division rounded the strike in its last decimal place.
    ///   The venue then holds or releases the difference in the quote asset, so the cash held
    ///   stays what the position calls for, reported as a balance snapshot of the quote asset
    ///   after the restated holdings and cash in lieu, and before the adjusted orders' events.
    ///   If the account has too little of it free, once the split's cancels and cash in lieu are
    ///   counted, the action is refused with [`OptionCollateralShortfall`].
    /// - **[`NonStandard`](SplitAdjustmentKind::NonStandard)** (a reverse split, or a forward
    ///   split by a ratio that is not a whole number), or a kind this venue does not know:
    ///   refused with [`OptionExposureAtNonStandardSplit`] while the account holds a position in,
    ///   or has an order on, an option on `instrument`. Such a split changes what each contract
    ///   delivers, and the options then trade under a new symbol, closing only. With no such
    ///   position or order the split is applied and the options are left as they are, so an
    ///   order on one later trades it on its old terms. Stop trading them at the split.
    ///
    /// [`OptionExposureAtNonStandardSplit`]: CorporateActionRefusal::OptionExposureAtNonStandardSplit
    /// [`OptionCollateralShortfall`]: CorporateActionRefusal::OptionCollateralShortfall
    ///
    /// # What it does not do yet
    /// - **No minimum price or size:** an adjusted order is rounded to the tick and the quantity
    ///   step, but not checked against the instrument's minimums.
    ///
    /// # Idempotent by `id`
    /// The venue records the id of each action it applies to an instrument, and changes nothing for
    /// an id it has already applied to it, answering
    /// [`AlreadyApplied`](CorporateActionResponse::AlreadyApplied) and announcing it again. The
    /// record is part of the venue's [`snapshot`](Self::snapshot). An id restored from a snapshot
    /// of a release that did not record the instrument counts as applied to every one. Give each
    /// action, the undoing of a split included, an id of its own.
    ///
    /// # Undoing a split
    /// A [`CorporateActionKind::UndoStockSplit`] undoes the last split applied to `instrument`,
    /// named by its id, by putting back what the venue recorded at it:
    /// - **Orders:** every order on `instrument`, and on each option the split adjusted, is
    ///   cancelled, whatever the [`SplitAction`], as each was sent or adjusted at the split's
    ///   scale.
    /// - **Holdings:** the balance of the equity, with what is owed of it, and the strike, position
    ///   and collateral of each option the split adjusted.
    /// - **Market:** what the venue holds from before the split. What it observed since is left as
    ///   it is. An instrument not observed since trades nothing until it is, as after a split.
    ///
    /// Shares located for a short are given up at the split and at its undoing. `policy` is not
    /// used.
    ///
    /// It is refused once the equity, or an option the split adjusted, has traded, or the holding
    /// of one has changed otherwise
    /// ([`TradedSinceSplit`](CorporateActionRefusal::TradedSinceSplit)), if the split paid cash in
    /// lieu ([`SplitPaidOutFraction`](CorporateActionRefusal::SplitPaidOutFraction)), if another
    /// was applied since ([`SplitNotLast`](CorporateActionRefusal::SplitNotLast)), and for an id it
    /// does not know ([`SplitNotApplied`](CorporateActionRefusal::SplitNotApplied)). As for a
    /// split, an order on another instrument that holds the equity refuses it, and so does a short
    /// put whose collateral the account can no longer hold.
    ///
    /// # Refused
    /// Each [`CorporateActionRefusal`] is refused with a warning, before anything changes: nothing
    /// changes and the id is not recorded, so the same action can be applied once its reason is
    /// fixed.
    ///
    /// # Returns what the action caused, which a driver must deliver
    /// The clock is first moved to `time_exchange`, as by [`advance_time`](Self::advance_time),
    /// whatever the answer, and the events that move causes come first. An order whose deadline
    /// falls at the split therefore expires rather than being cancelled by it. The announcement and
    /// what the split causes follow. `time_exchange` is clamped as `advance_time` clamps it, and
    /// everything the split reports is stamped at the clamped instant.
    ///
    /// # Panics
    /// As [`advance_time`](Self::advance_time).
    #[must_use]
    pub fn apply_corporate_action(
        &mut self,
        action: &VenueCorporateAction<InstrumentNameExchange>,
        time_exchange: Timestamp,
    ) -> CorporateActionOutcome {
        let VenueCorporateAction {
            id,
            instrument,
            kind,
            policy,
            effective_time: _,
        } = action;
        let mut events = self.advance_time(time_exchange);
        let time_exchange = self.time_exchange();
        let announcement = UnindexedAccountEvent {
            exchange: self.exchange,
            kind: AccountEventKind::CorporateAction(action.clone()),
        };

        let response = match self.corporate_action_refusal(id, instrument, kind) {
            Some(response) => {
                if response == CorporateActionResponse::AlreadyApplied {
                    events.push(announcement);
                    self.report_orders_again(instrument, &mut events);
                }
                response
            }
            None => {
                let applied = match kind {
                    CorporateActionKind::StockSplit { ratio } => {
                        // A kind this venue does not know yet is taken as non-standard, as the
                        // engine takes it: it touches no option.
                        let options = match kind.split_kind() {
                            Some(SplitAdjustmentKind::Standard) => OptionSplit::Restate,
                            _ => OptionSplit::RefuseIfHeld,
                        };
                        self.plan_split(instrument, *ratio, *policy, options)
                            .map(|plan| {
                                events.push(announcement);
                                self.record_split(id, instrument, *ratio, &plan);
                                self.commit_split(instrument, plan, time_exchange, &mut events);
                            })
                    }
                    CorporateActionKind::UndoStockSplit { id: undone } => {
                        self.plan_split_undo(instrument, undone).map(|plan| {
                            events.push(announcement);
                            self.commit_split_undo(id, instrument, plan, time_exchange, &mut events)
                        })
                    }
                    _ => unreachable!("corporate_action_refusal refuses every other kind"),
                };
                match applied {
                    Ok(()) => CorporateActionResponse::Applied,
                    Err(reason) => self.refuse_corporate_action(id, instrument, kind, reason),
                }
            }
        };

        VenueOutcome { events, response }
    }

    /// The answer to an action this venue does not apply, with the warning it gives, or `None` for
    /// one it applies. Checked in the engine's order: the instrument, then the id, then the
    /// instrument's kind, then the action's, then whether the instrument is the only equity on its
    /// pair.
    fn corporate_action_refusal(
        &self,
        id: &str,
        instrument: &InstrumentNameExchange,
        kind: &CorporateActionKind,
    ) -> Option<CorporateActionResponse> {
        let refuse = |reason| Some(self.refuse_corporate_action(id, instrument, kind, reason));

        let Some(traded) = self.instruments.get(instrument) else {
            return refuse(CorporateActionRefusal::UnknownInstrument);
        };
        if self.actions.contains(instrument, id) {
            warn!(
                exchange = %self.exchange,
                %id,
                %instrument,
                "SimulatedVenue already applied a corporate action to this instrument under this \
                 id, so it changed nothing. Give each action, the undoing of a split included, an \
                 id of its own"
            );
            return Some(CorporateActionResponse::AlreadyApplied);
        }
        if !traded.kind.is_split_eligible() {
            return refuse(CorporateActionRefusal::InstrumentKindNotSupported);
        }
        match kind {
            CorporateActionKind::StockSplit { .. } => {}
            // Whether the equity is the only one on its pair was checked at the split.
            CorporateActionKind::UndoStockSplit { .. } => return None,
            _ => return refuse(CorporateActionRefusal::KindNotSupported),
        }
        // The underlying is compared by spelling, as `options_on` compares it.
        let ambiguous = self.instruments.iter().any(|(name, listed)| {
            name != instrument
                && listed.kind.is_split_eligible()
                && listed.underlying == traded.underlying
        });
        if ambiguous {
            return refuse(CorporateActionRefusal::AmbiguousSplitTarget);
        }
        None
    }

    /// Pushes a report of each open order on `instrument` and on each option on it onto `events`,
    /// by client order id.
    fn report_orders_again(
        &self,
        instrument: &InstrumentNameExchange,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        let options = self.options_on(instrument);
        let mut orders = self
            .account
            .orders_open()
            .filter(|order| {
                let listed = &order.key.instrument;
                listed == instrument || options.binary_search(&listed).is_ok()
            })
            .collect::<Vec<_>>();
        orders.sort_unstable_by(|a, b| a.key.cid.cmp(&b.key.cid));
        events.extend(orders.into_iter().map(|order| {
            let report = booked_report(order.clone().map_state(OrderState::active));
            self.build_account_event(Snapshot(report))
        }));
    }

    /// Refuses an action for `reason`, with a warning saying why.
    fn refuse_corporate_action(
        &self,
        id: &str,
        instrument: &InstrumentNameExchange,
        kind: &CorporateActionKind,
        reason: CorporateActionRefusal,
    ) -> CorporateActionResponse {
        warn!(
            exchange = %self.exchange,
            %id,
            %instrument,
            ?kind,
            ?reason,
            "SimulatedVenue refused a corporate action: {reason}. Nothing changed and the id is \
             not recorded"
        );
        CorporateActionResponse::Refused(reason)
    }

    /// Everything a split of `ratio` on `instrument` changes, worked out against the venue as it
    /// stands, changing nothing: the first of the split's two phases, which is the only one that
    /// can refuse. [`commit_split`](Self::commit_split) is the second.
    ///
    /// `instrument` is one the venue trades, as checked before.
    fn plan_split(
        &self,
        instrument: &InstrumentNameExchange,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        option_split: OptionSplit,
    ) -> Result<SplitPlan, CorporateActionRefusal> {
        let ratio = ratio.get();
        let Some(traded) = self.instruments.get(instrument) else {
            unreachable!("corporate_action_refusal checked the venue trades {instrument}");
        };
        let base = &traded.underlying.base;
        let orders = self.account.orders();

        let options = self.options_on(instrument);
        if option_split == OptionSplit::RefuseIfHeld && self.has_exposure_to_any(&options) {
            return Err(CorporateActionRefusal::OptionExposureAtNonStandardSplit);
        }
        // Past that check, an order on an option of the equity remains only on a standard split,
        // which cancels it with the equity's own: neither counts as held elsewhere.
        let split_by_this = |order_instrument: &InstrumentNameExchange| {
            order_instrument == instrument || options.binary_search(&order_instrument).is_ok()
        };

        if self.holds_elsewhere(base, split_by_this) {
            return Err(CorporateActionRefusal::HeldByAnotherInstrument);
        }

        let adjust = match self.split.action(ratio) {
            SplitAction::Cancel => Vec::new(),
            SplitAction::Adjust => {
                let tick = traded
                    .spec
                    .as_ref()
                    .map_or(Decimal::ZERO, |spec| spec.price.tick_size);
                let step = traded.quantity_step().unwrap_or(Decimal::ZERO);
                // Best first, so committing them in turn keeps their order among themselves.
                orders
                    .resting(instrument, Side::Buy)
                    .filter_map(|order| split_adjustment(order, ratio, policy, tick, step))
                    .collect()
            }
        };
        let adjusted = adjust
            .iter()
            .map(|adjustment| &adjustment.cid)
            .collect::<FnvHashSet<_>>();
        let mut cancel = orders
            .iter()
            .filter(|order| split_by_this(&order.key.instrument))
            .map(|order| &order.key.cid)
            .filter(|cid| !adjusted.contains(cid))
            .cloned()
            .collect::<Vec<_>>();
        cancel.sort_unstable();

        let holding = match self.balance_after_cancels(base, &cancel) {
            None => None,
            Some(after_cancels) => {
                let (restated, remainder) = restate_holding(after_cancels, ratio, policy)?;
                Some(SplitHolding {
                    after_cancels,
                    restated,
                    remainder,
                })
            }
        };

        let market = self.market(instrument);
        let cash_in_lieu = match holding.as_ref().map(|holding| holding.remainder) {
            Some(remainder) if remainder > Decimal::ZERO => {
                let price = market
                    .and_then(|market| mid_or_last(&market.snapshot))
                    .ok_or(CorporateActionRefusal::NoPriceForCashInLieu)?;
                let amount = price
                    .checked_div(ratio)
                    .and_then(|price| price.checked_mul(remainder))
                    .ok_or(CorporateActionRefusal::Overflow)?;
                Some(Delivery {
                    asset: traded.underlying.quote.clone(),
                    amount,
                })
            }
            _ => None,
        };

        let market = market
            .map(|market| restate_market(market, ratio).ok_or(CorporateActionRefusal::Overflow))
            .transpose()?;
        let borrow_prices = self
            .borrow_prices
            .get(instrument)
            .map(|window| {
                window
                    .rescaled(ratio)
                    .ok_or(CorporateActionRefusal::Overflow)
            })
            .transpose()?;
        let reference_inputs = self
            .reference_inputs
            .get(instrument)
            .map(|inputs| {
                inputs
                    .rescaled(ratio)
                    .ok_or(CorporateActionRefusal::Overflow)
            })
            .transpose()?;

        let impact_window = self.restated_impact_window(instrument, ratio)?;

        let options = match option_split {
            OptionSplit::Restate => options
                .into_iter()
                .map(|option| self.restate_option(option, ratio))
                .collect::<Result<_, _>>()?,
            // Nothing on them is held, as checked above.
            OptionSplit::RefuseIfHeld => Vec::new(),
        };

        let put_collateral = options.iter().try_fold(Decimal::ZERO, |change, option| {
            self.put_collateral_change(&option.option, option.strike, option.position)
                .and_then(|more| change.checked_add(more))
                .ok_or(CorporateActionRefusal::Overflow)
        })?;
        let paid = cash_in_lieu
            .as_ref()
            .map_or(Decimal::ZERO, |paid| paid.amount);
        if !self.can_hold(&traded.underlying.quote, put_collateral, &cancel, paid) {
            return Err(CorporateActionRefusal::OptionCollateralShortfall);
        }

        Ok(SplitPlan {
            ratio,
            cancel,
            adjust,
            holding,
            cash_in_lieu,
            market,
            borrow_prices,
            reference_inputs,
            impact_window,
            options,
            put_collateral,
        })
    }

    /// Whether an order on an instrument that is not `of_split` holds `base`.
    pub(super) fn holds_elsewhere(
        &self,
        base: &AssetNameExchange,
        of_split: impl Fn(&InstrumentNameExchange) -> bool,
    ) -> bool {
        let orders = self.account.orders();
        orders
            .iter()
            .filter(|order| !of_split(&order.key.instrument))
            .filter_map(|order| orders.resting_order(&order.key.cid)?.reservation.as_ref())
            .any(|reservation| reservation.asset == *base)
    }

    /// The balance of `asset` once the orders `cancel` names are cancelled, or `None` if the
    /// account has never held it.
    pub(super) fn balance_after_cancels(
        &self,
        asset: &AssetNameExchange,
        cancel: &[ClientOrderId],
    ) -> Option<Balance> {
        let orders = self.account.orders();
        self.account.balance_after_releases(
            asset,
            cancel
                .iter()
                .filter_map(|cid| orders.resting_order(cid)?.reservation.as_ref()),
            self.repays_at_cancel(),
        )
    }

    /// Whether the account can hold `more` of `quote`, zero or less included, once the orders
    /// `cancel` names release what they held and `paid` is paid in.
    pub(super) fn can_hold(
        &self,
        quote: &AssetNameExchange,
        more: Decimal,
        cancel: &[ClientOrderId],
        paid: Decimal,
    ) -> bool {
        more <= Decimal::ZERO
            || self
                .balance_after_cancels(quote, cancel)
                .map_or(Decimal::ZERO, |balance| balance.free)
                + paid
                >= more
    }

    /// How much more quote a short put on `option` must hold at `strike` and `position`: what they
    /// call for, less what it holds now. Zero for anything else. `None` on overflow.
    pub(super) fn put_collateral_change(
        &self,
        option: &InstrumentNameExchange,
        strike: Decimal,
        position: Option<NetPosition>,
    ) -> Option<Decimal> {
        let InstrumentKind::Option(contract) = &self.instruments[option].kind else {
            unreachable!("a split adjusts only options, and a restore checks it");
        };
        let short = position.filter(|position| position.quantity.is_sign_negative());
        let (OptionKind::Put, Some(position)) = (contract.kind, short) else {
            return Some(Decimal::ZERO);
        };
        let Some(held) = self.collateral_held(option) else {
            unreachable!("the account is short {option}, which holds collateral");
        };
        // The product `InstrumentTerms::short_collateral` takes, so what the venue holds is what
        // the restated position derives, to the last decimal place.
        let units = position
            .quantity
            .abs()
            .checked_mul(contract.contract_size)?;
        strike.checked_mul(units)?.checked_sub(held.amount)
    }

    /// Holds `more` of `quote` for the short puts a split restated, or releases it when negative,
    /// and pushes the balance onto `events`. Nothing for zero.
    pub(super) fn move_put_collateral(
        &mut self,
        quote: &AssetNameExchange,
        more: Decimal,
        time_exchange: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        if more.is_zero() {
            return;
        }
        let balance = match more.is_sign_positive() {
            true => match self.account.reserve(quote, more, time_exchange) {
                Ok(balance) => balance,
                Err(_) => unreachable!("the plan checked {quote}'s free balance holds it"),
            },
            false => self.account.release(quote, more.abs(), time_exchange),
        };
        events.push(self.build_account_event(Snapshot(balance)));
    }

    /// The options this venue lists on the equity `instrument`: those whose underlying is its
    /// pair. Sorted by name, so the plan built from them does not depend on the map's order, and
    /// so a lookup in them is a binary search.
    ///
    /// The underlying is compared by spelling. That selects what comparing each asset as the same
    /// asset would, because the venue refuses, when built or restored, an asset spelled two ways.
    fn options_on(&self, instrument: &InstrumentNameExchange) -> Vec<&InstrumentNameExchange> {
        let underlying = &self.instruments[instrument].underlying;
        let mut options = self
            .instruments
            .iter()
            .filter(|(_, listed)| {
                matches!(listed.kind, InstrumentKind::Option(_)) && listed.underlying == *underlying
            })
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        options.sort_unstable();
        options
    }

    /// The option `option`'s terms, position and market after a standard split of `ratio`: the
    /// strike divided by it, the contracts multiplied by it and their entry price divided by it,
    /// and the market and the inputs to its reference price restated as the equity's are.
    fn restate_option(
        &self,
        option: &InstrumentNameExchange,
        ratio: Decimal,
    ) -> Result<OptionRestatement, CorporateActionRefusal> {
        let InstrumentKind::Option(contract) = &self.instruments[option].kind else {
            unreachable!("options_on lists only options, and {option} is listed");
        };
        let strike = contract
            .strike
            .checked_div(ratio)
            .ok_or(CorporateActionRefusal::Overflow)?;
        let position = self
            .positions
            .get(option)
            .map(|position| {
                Ok(NetPosition {
                    quantity: position
                        .quantity
                        .checked_mul(ratio)
                        .ok_or(CorporateActionRefusal::Overflow)?,
                    entry: position
                        .entry
                        .checked_div(ratio)
                        .ok_or(CorporateActionRefusal::Overflow)?,
                })
            })
            .transpose()?;
        let market = self
            .market(option)
            .map(|market| restate_market(market, ratio).ok_or(CorporateActionRefusal::Overflow))
            .transpose()?;
        let reference_inputs = self
            .reference_inputs
            .get(option)
            .map(|inputs| {
                inputs
                    .rescaled(ratio)
                    .ok_or(CorporateActionRefusal::Overflow)
            })
            .transpose()?;
        let impact_window = self.restated_impact_window(option, ratio)?;
        Ok(OptionRestatement {
            option: option.clone(),
            strike,
            position,
            market,
            reference_inputs,
            impact_window,
        })
    }

    /// Makes every change `plan` holds to `instrument`, pushing what each reports onto `events`:
    /// the second of the split's two phases, which cannot refuse the action. Its one outcome the
    /// plan does not hold is an adjusted order cancelled because its hold cannot be recommitted:
    /// see [`adjust_for_split`](Self::adjust_for_split). See
    /// [`apply_corporate_action`](Self::apply_corporate_action) for the order it reports in.
    fn commit_split(
        &mut self,
        instrument: &InstrumentNameExchange,
        plan: SplitPlan,
        time_exchange: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        let SplitPlan {
            ratio,
            cancel,
            adjust,
            holding,
            cash_in_lieu,
            market,
            borrow_prices,
            reference_inputs,
            impact_window,
            options,
            put_collateral,
        } = plan;

        self.cancel_each(cancel, time_exchange, &EndReason::CorporateAction, events);
        // Shares located before the split are not the shares lent after it.
        if let Some(traded) = self.instruments.get(instrument) {
            self.located.remove(&traded.underlying.base);
            self.stock_calls.split(&traded.underlying.base, ratio);
        }

        if let Some(SplitHolding {
            after_cancels,
            restated,
            ..
        }) = holding
        {
            let base = &self.instruments[instrument].underlying.base;
            let Some(balance) = self.account.balance_mut(base) else {
                unreachable!("plan_split found a balance of {base}, and nothing removes one");
            };
            debug_assert_eq!(
                balance.balance, after_cancels,
                "SimulatedVenue's cancels left {base} other than plan_split worked out"
            );
            balance.balance = restated;
            balance.time_exchange = time_exchange;
            let restated = balance.clone();
            events.push(self.build_account_event(Snapshot(restated)));
        }

        if let Some(cash_in_lieu) = cash_in_lieu {
            // Paid into the free balance, repaying no loan: the venue pays it, no order receives
            // it.
            let paid =
                self.account
                    .deliver(&cash_in_lieu, MarginEffect::NoSideEffect, time_exchange);
            events.push(self.build_account_event(Snapshot(paid)));
        }

        if let Some(market) = market {
            self.market.insert(
                instrument.clone(),
                VenueInstrumentMarket {
                    split_at: Some(time_exchange),
                    ..market
                },
            );
        }
        if let Some(window) = borrow_prices {
            self.borrow_prices.insert(instrument.clone(), window);
        }
        if let Some(inputs) = reference_inputs {
            self.reference_inputs.insert(instrument.clone(), inputs);
        }
        if let (Some(window), Some(impact)) = (impact_window, &mut self.impact) {
            impact.replace(instrument, window);
        }

        // A restated position is still open, so no holding-cost boundary moves.
        for option in options {
            self.commit_option_restatement(option, time_exchange);
        }
        let quote = self.instruments[instrument].underlying.quote.clone();
        self.move_put_collateral(&quote, put_collateral, time_exchange, events);

        for adjustment in adjust {
            self.adjust_for_split(adjustment, time_exchange, events);
        }

        // Cancelling an order can repay the loan it took, and the split restates a loan of the
        // equity.
        self.refresh_next_loan_charge_if_loans_changed();
        self.report_debt_changes(events);
    }

    /// `instrument`'s market impact window after a split of `ratio`, if the venue keeps one.
    fn restated_impact_window(
        &self,
        instrument: &InstrumentNameExchange,
        ratio: Decimal,
    ) -> Result<Option<super::impact::ImpactWindow>, CorporateActionRefusal> {
        self.impact
            .as_ref()
            .and_then(|impact| impact.windows().get(instrument))
            .map(|window| {
                window
                    .rescaled(ratio)
                    .ok_or(CorporateActionRefusal::Overflow)
            })
            .transpose()
    }

    /// Gives an option on a split equity the strike, position, market and reference inputs
    /// `restatement` holds. It reports nothing: see
    /// [`apply_corporate_action`](Self::apply_corporate_action).
    fn commit_option_restatement(
        &mut self,
        restatement: OptionRestatement,
        time_exchange: Timestamp,
    ) {
        let OptionRestatement {
            option,
            strike,
            position,
            market,
            reference_inputs,
            impact_window,
        } = restatement;
        let Some(InstrumentKind::Option(contract)) = self
            .instruments
            .get_mut(&option)
            .map(|listed| &mut listed.kind)
        else {
            unreachable!("plan_split found {option} listed as an option, and the list is fixed");
        };
        contract.strike = strike;
        self.restated_strikes.insert(option.clone(), strike);
        if let Some(position) = position {
            self.positions.insert(option.clone(), position);
        }
        if let Some(inputs) = reference_inputs {
            self.reference_inputs.insert(option.clone(), inputs);
        }
        if let (Some(window), Some(impact)) = (impact_window, &mut self.impact) {
            impact.replace(&option, window);
        }
        if let Some(market) = market {
            self.market.insert(
                option,
                VenueInstrumentMarket {
                    split_at: Some(time_exchange),
                    ..market
                },
            );
        }
    }

    /// Adjusts the buy limit order `adjustment` names to its terms after the split, recommitting
    /// its hold as an amend does, or cancels it if the account cannot afford that hold. Pushes
    /// what it reports onto `events`.
    fn adjust_for_split(
        &mut self,
        adjustment: SplitAdjustment,
        time_exchange: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        let SplitAdjustment {
            cid,
            price,
            quantity,
            filled,
        } = adjustment;
        let Some(RestingOrder {
            order, reservation, ..
        }) = self.account.orders().resting_order(&cid).cloned()
        else {
            unreachable!("plan_split found {cid} resting, and only the split has moved since");
        };
        let adjusted = Order {
            price: Some(price),
            quantity,
            state: Open::new(order.state.id.clone(), time_exchange, filled),
            ..order
        };

        let reservation = match reservation {
            // Seeded through `initial_state`: the venue holds nothing against it to recommit.
            None => None,
            Some(reservation) => {
                let reentry = match self.instrument_terms(&adjusted.key.instrument) {
                    // No market crosses an order on an instrument just split: see `split_at`.
                    Ok(terms) => self.reenter(
                        &adjusted,
                        Some(reservation),
                        price,
                        Release::Market(&MarketSnapshot::default()),
                        &terms,
                        time_exchange,
                    ),
                    Err(error) => {
                        unreachable!("SimulatedVenue trades the instrument of {cid}: {error:?}")
                    }
                };
                match reentry {
                    Reentry::Entered(Part {
                        committed,
                        trade,
                        remainder,
                    }) => {
                        debug_assert!(trade.is_none(), "an empty market crossed {cid}");
                        self.push_committed(events, committed, trade);
                        let Some(remainder) = remainder else {
                            unreachable!("{cid} traded nothing, so it has something left to rest");
                        };
                        Some(remainder)
                    }
                    Reentry::Refused { cause, .. } => {
                        warn!(
                            exchange = %self.exchange,
                            %cid,
                            ?cause,
                            "SimulatedVenue cancelled an order a split would have adjusted: it \
                             cannot recommit the order's hold at the adjusted terms"
                        );
                        // The refusal left the order holding what it held, so it is cancelled as
                        // the plan's cancels were.
                        let reason = EndReason::CorporateAction;
                        self.cancel_each(vec![cid], time_exchange, &reason, events);
                        return;
                    }
                }
            }
        };

        // Re-queued at the split, behind those adjusted before it: see `apply_corporate_action`.
        if let Err(NotQueued(_)) =
            self.account
                .amend_order(adjusted.clone(), reservation, Rank::Lost)
        {
            unreachable!("plan_split found {cid} queued, and only the split has moved since");
        }
        events.push(self.build_account_event(Snapshot(booked_report(
            adjusted.map_state(OrderState::active),
        ))));
    }
}

/// Everything a split changes, worked out by [`SimulatedVenue::plan_split`] and made by
/// [`SimulatedVenue::commit_split`].
#[derive(Debug)]
pub(super) struct SplitPlan {
    ratio: Decimal,
    /// The orders cancelled, in that order: by client order id.
    cancel: Vec<ClientOrderId>,
    /// The buy limit orders adjusted, best first.
    adjust: Vec<SplitAdjustment>,
    /// The balance of the equity, or `None` if the account has never held it.
    pub(super) holding: Option<SplitHolding>,
    /// The cash in lieu paid for a fraction of a share, if any.
    pub(super) cash_in_lieu: Option<Delivery>,
    /// The market held for the equity, restated, if the venue holds one.
    pub(super) market: Option<VenueInstrumentMarket>,
    /// The equity's borrow price window, restated, if the venue keeps one.
    borrow_prices: Option<super::PriceWindow>,
    /// What the equity's reference price is worked out from, restated, if the venue keeps it.
    pub(super) reference_inputs: Option<super::reference::ReferenceInputs>,
    /// What the cost of its takers' size is worked out from, restated, if the venue keeps it.
    impact_window: Option<super::impact::ImpactWindow>,
    /// The options on the equity, restated: every one the venue lists on a standard split, by
    /// name, and none on any other.
    pub(super) options: Vec<OptionRestatement>,
    /// How much more quote the restated short puts hold, negative for less: the rounding of
    /// their exactly divided strikes.
    put_collateral: Decimal,
}

/// What a split does to the options on its equity, by its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OptionSplit {
    /// A standard split: each option's strike, position and market are restated.
    Restate,
    /// Any other split: refused while the account holds a position in, or has an order on, an
    /// option on the equity, and otherwise touching no option.
    RefuseIfHeld,
}

/// An option on a split equity, after a standard split.
#[derive(Debug)]
pub(super) struct OptionRestatement {
    pub(super) option: InstrumentNameExchange,
    strike: Decimal,
    /// The account's position in it, or `None` if it holds none.
    pub(super) position: Option<NetPosition>,
    /// The market held for it, or `None` if the venue holds none.
    pub(super) market: Option<VenueInstrumentMarket>,
    /// What its reference price is worked out from, restated, if the venue keeps it.
    pub(super) reference_inputs: Option<super::reference::ReferenceInputs>,
    /// What the cost of its takers' size is worked out from, restated, if the venue keeps it.
    impact_window: Option<super::impact::ImpactWindow>,
}

/// A buy limit order's terms after a split.
#[derive(Debug)]
struct SplitAdjustment {
    cid: ClientOrderId,
    price: Decimal,
    quantity: Decimal,
    filled: Decimal,
}

/// The balance of a split equity.
#[derive(Debug)]
pub(super) struct SplitHolding {
    /// What the split's cancels leave it, before the split restates it.
    pub(super) after_cancels: Balance,
    /// What the split restates it to.
    pub(super) restated: Balance,
    /// The fraction of a share taken off it under `Floor`, in post-split shares, paid as cash in
    /// lieu.
    remainder: Decimal,
}

/// The terms `order`, a resting buy limit order, takes on a split of `ratio`, as
/// [`SplitAction::Adjust`] describes, or `None` if it is cancelled instead: a price or an unfilled
/// quantity that rounds to zero, or a value that overflows. A step or tick of zero rounds nothing.
fn split_adjustment(
    order: &OpenOrder,
    ratio: Decimal,
    policy: SplitRoundingPolicy,
    tick: Decimal,
    step: Decimal,
) -> Option<SplitAdjustment> {
    if order.kind != OrderKind::Limit {
        return None;
    }
    let price = round_toward_zero_to_step(order.price?.checked_div(ratio)?, tick);
    let filled = order.state.filled_quantity.checked_mul(ratio)?;
    let unfilled = order
        .state
        .quantity_remaining(order.quantity)
        .checked_mul(ratio)?;
    let unfilled = round_toward_zero_to_step(policy.round_shares(unfilled), step);
    if price <= Decimal::ZERO || unfilled <= Decimal::ZERO {
        return None;
    }
    Some(SplitAdjustment {
        cid: order.key.cid.clone(),
        price,
        quantity: filled.checked_add(unfilled)?,
        filled,
    })
}

/// `balance`, of a split equity, restated for a split of `ratio` under `policy`, with the fraction
/// of a share `Floor` takes off it.
fn restate_holding(
    balance: Balance,
    ratio: Decimal,
    policy: SplitRoundingPolicy,
) -> Result<(Balance, Decimal), CorporateActionRefusal> {
    let scale = |value: Decimal| {
        value
            .checked_mul(ratio)
            .ok_or(CorporateActionRefusal::Overflow)
    };
    let margin = balance
        .margin
        .map(|margin| {
            Ok::<_, CorporateActionRefusal>(MarginDetails {
                borrowed: scale(margin.borrowed)?,
                interest: scale(margin.interest)?,
            })
        })
        .transpose()?;
    let total = scale(balance.total)?;
    let free = scale(balance.free)?;
    // A carry accrued in the equity is counted in shares too.
    let accrued = balance.accrued.map(scale).transpose()?;
    // Rounding a loan or a holding below zero would need a rule for who pays or is paid for the
    // fraction, which the venue does not model yet.
    let borrowed = margin.map_or(Decimal::ZERO, |margin| margin.borrowed);
    let rounds = |shares: Decimal| policy.round_shares(shares) != shares;
    if rounds(borrowed) || (total < Decimal::ZERO && rounds(total)) {
        return Err(CorporateActionRefusal::FractionalShortUnderFloor);
    }
    let remainder = total - policy.round_shares(total);
    Ok((
        Balance {
            total: total - remainder,
            free: free - remainder,
            margin,
            accrued,
        },
        remainder,
    ))
}

/// `market` restated for a split of `ratio`: prices divided by it, sizes multiplied by it. `None`
/// if a value overflows.
fn restate_market(market: &VenueInstrumentMarket, ratio: Decimal) -> Option<VenueInstrumentMarket> {
    // `Some(None)` for a value the market does not have, `None` on overflow.
    let price = |price: Option<Decimal>| match price {
        Some(price) => price.checked_div(ratio).map(Some),
        None => Some(None),
    };
    let size = |size: Option<Decimal>| match size {
        Some(size) => size.checked_mul(ratio).map(Some),
        None => Some(None),
    };
    let bar = match market.bar {
        Some(bar) => Some(MarketBar {
            open: bar.open.checked_div(ratio)?,
            high: bar.high.checked_div(ratio)?,
            low: bar.low.checked_div(ratio)?,
            close: bar.close.checked_div(ratio)?,
            volume: size(bar.volume)?,
            spread: price(bar.spread)?,
            ..bar
        }),
        None => None,
    };
    Some(VenueInstrumentMarket {
        snapshot: MarketSnapshot {
            best_bid: price(market.snapshot.best_bid)?,
            best_ask: price(market.snapshot.best_ask)?,
            last_price: price(market.snapshot.last_price)?,
        },
        depth: MarketDepth {
            best_bid: size(market.depth.best_bid)?,
            best_ask: size(market.depth.best_ask)?,
        },
        bar,
        band: VenuePriceBand::new(price(market.band.upper)?, price(market.band.lower)?),
        ..*market
    })
}
