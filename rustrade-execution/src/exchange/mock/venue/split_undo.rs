//! What a venue keeps of the corporate actions it applied, and undoing the last split.
//!
//! Applied ids are kept by instrument, as an engine keeps them: one id used for the splits of two
//! instruments is applied to both. Beside them, each equity keeps what its last split changed, as
//! it was before, so that an [`UndoStockSplit`] puts it back rather than working it out.
//!
//! [`UndoStockSplit`]: rustrade_instrument::corporate_action::CorporateActionKind::UndoStockSplit

use super::{
    NetPosition, SimulatedVenue, VenueInstrumentMarket,
    corporate_action::{CorporateActionRefusal, SplitPlan},
    price_window::PriceWindow,
    reference::ReferenceInputs,
};
use crate::{
    UnindexedAccountEvent,
    balance::Balance,
    market::VenueReferencePrice,
    order::{id::ClientOrderId, state::EndReason},
};
use fnv::{FnvHashMap, FnvHashSet};
use itertools::Itertools;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    corporate_action::SplitRatio,
    instrument::{kind::InstrumentKind, name::InstrumentNameExchange},
};
use rustrade_integration::collection::snapshot::Snapshot;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::collections::BTreeSet;

/// The corporate actions a venue applied, by instrument.
#[derive(Debug, Clone, Default)]
pub(super) struct AppliedActions {
    /// Ids from a snapshot that did not say which instrument each was applied to. Each counts as
    /// applied to every one.
    unattributed: FnvHashSet<SmolStr>,
    by_instrument: FnvHashMap<InstrumentNameExchange, AppliedToInstrument>,
    /// The market each last split restated, as it was before and after. Apart from the rest because
    /// a venue's snapshot holds no market.
    markets: FnvHashMap<InstrumentNameExchange, RestatedMarkets>,
    /// The instruments that traded since the last split of their equity. One no split adjusted is
    /// here too, which nothing asks.
    traded: FnvHashSet<InstrumentNameExchange>,
}

/// The actions applied to one instrument, as a snapshot holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub(super) struct AppliedToInstrument {
    ids: BTreeSet<SmolStr>,
    /// The last split applied, or `None` once it is undone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_split: Option<LastSplit>,
}

/// What the last split of an equity changed, as it was before.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub(super) struct LastSplit {
    id: SmolStr,
    ratio: SplitRatio,
    /// Whether it paid out a fraction of a share as cash in lieu.
    paid_in_lieu: bool,
    /// The balance of the equity before and after, once its orders were cancelled, or `None` if
    /// the account had never held it.
    holding: Option<(Balance, Balance)>,
    /// The options it adjusted, by name.
    options: Vec<AdjustedOption>,
    /// The equity's borrow price window before, if the venue keeps one.
    borrow_prices: Option<PriceWindow>,
}

/// An option a split adjusted, as it was before.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct AdjustedOption {
    option: InstrumentNameExchange,
    strike: Decimal,
    /// The strike an earlier split had left it, or `None` if it was the one it is listed with.
    restated_strike: Option<Decimal>,
    /// The account's position before and after, or `None` if it held none.
    position: Option<(NetPosition, NetPosition)>,
}

/// The market a split restated, for each instrument it adjusted that the venue held one for.
#[derive(Debug, Clone, Default)]
struct RestatedMarkets {
    markets: Vec<(
        InstrumentNameExchange,
        VenueInstrumentMarket,
        VenueInstrumentMarket,
    )>,
    /// Each with the inputs before, and the reported reference after.
    references: Vec<(
        InstrumentNameExchange,
        ReferenceInputs,
        Option<VenueReferencePrice>,
    )>,
}

/// Everything undoing a split changes, worked out by [`SimulatedVenue::plan_split_undo`] and made
/// by [`SimulatedVenue::commit_split_undo`].
#[derive(Debug)]
pub(super) struct SplitUndoPlan {
    /// The orders cancelled, in that order: by client order id.
    cancel: Vec<ClientOrderId>,
    split: LastSplit,
    /// How much more quote the short puts hold once their strikes are back, negative for less.
    put_collateral: Decimal,
}

impl AppliedActions {
    /// Those a snapshot holds: `by_instrument`, with the `traded` instruments, and the ids it did
    /// not attribute.
    pub(super) fn restored(
        unattributed: Vec<SmolStr>,
        by_instrument: Vec<(InstrumentNameExchange, AppliedToInstrument)>,
        traded: Vec<InstrumentNameExchange>,
    ) -> Self {
        Self {
            unattributed: unattributed.into_iter().collect(),
            by_instrument: by_instrument.into_iter().collect(),
            markets: FnvHashMap::default(),
            traded: traded.into_iter().collect(),
        }
    }

    /// The ids not attributed to an instrument, sorted.
    pub(super) fn unattributed(&self) -> Vec<SmolStr> {
        self.unattributed
            .iter()
            .cloned()
            .sorted_unstable()
            .collect()
    }

    /// The actions applied to each instrument, sorted by its name.
    pub(super) fn by_instrument(&self) -> Vec<(InstrumentNameExchange, AppliedToInstrument)> {
        self.by_instrument
            .iter()
            .map(|(instrument, applied)| (instrument.clone(), applied.clone()))
            .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
            .collect()
    }

    /// The instruments that traded since the last split of their equity, sorted.
    pub(super) fn traded(&self) -> Vec<InstrumentNameExchange> {
        self.traded.iter().cloned().sorted_unstable().collect()
    }

    /// Whether an action was applied to `instrument` under `id`.
    pub(super) fn contains(&self, instrument: &InstrumentNameExchange, id: &str) -> bool {
        self.unattributed.contains(id)
            || self
                .by_instrument
                .get(instrument)
                .is_some_and(|applied| applied.ids.contains(id))
    }

    /// Records a fill of `instrument`, after which a split that adjusted it is not undone.
    pub(super) fn note_trade(&mut self, instrument: &InstrumentNameExchange) {
        // Nothing to record against before the first split, which most venues never see.
        if !self.by_instrument.is_empty() && !self.traded.contains(instrument) {
            self.traded.insert(instrument.clone());
        }
    }

    fn record(&mut self, instrument: &InstrumentNameExchange, id: &str, split: Option<LastSplit>) {
        let applied = self.by_instrument.entry(instrument.clone()).or_default();
        applied.ids.insert(SmolStr::new(id));
        applied.last_split = split;
    }
}

impl AppliedToInstrument {
    /// The options its last split adjusted.
    pub(super) fn options(&self) -> impl Iterator<Item = &InstrumentNameExchange> {
        self.last_split
            .iter()
            .flat_map(|split| split.options.iter().map(|adjusted| &adjusted.option))
    }
}

impl SimulatedVenue {
    /// What `plan`, a split of `instrument` under `id`, changes, as it is now, before the split is
    /// made.
    pub(super) fn record_split(
        &mut self,
        id: &str,
        instrument: &InstrumentNameExchange,
        ratio: SplitRatio,
        plan: &SplitPlan,
    ) {
        let options = plan
            .options
            .iter()
            .map(|restated| {
                let InstrumentKind::Option(contract) = &self.instruments[&restated.option].kind
                else {
                    unreachable!("a split restates only options beside its equity");
                };
                let held = self.positions.get(&restated.option).copied();
                AdjustedOption {
                    option: restated.option.clone(),
                    strike: contract.strike,
                    restated_strike: self.restated_strikes.get(&restated.option).copied(),
                    position: held.zip(restated.position),
                }
            })
            .collect::<Vec<_>>();
        let split = LastSplit {
            id: SmolStr::new(id),
            ratio,
            paid_in_lieu: plan.cash_in_lieu.is_some(),
            holding: plan
                .holding
                .as_ref()
                .map(|holding| (holding.after_cancels, holding.restated)),
            options,
            borrow_prices: self.borrow_prices.get(instrument).cloned(),
        };

        let equity = (
            instrument,
            plan.market.as_ref(),
            plan.reference_inputs.as_ref(),
        );
        let options = plan.options.iter().map(|restated| {
            (
                &restated.option,
                restated.market.as_ref(),
                restated.reference_inputs.as_ref(),
            )
        });
        let mut before = RestatedMarkets::default();
        for (name, market, reference) in std::iter::once(equity).chain(options) {
            self.actions.traded.remove(name);
            if let (Some(held), Some(restated)) = (self.market.get(name), market) {
                before.markets.push((name.clone(), *held, *restated));
            }
            if let (Some(held), Some(restated)) = (self.reference_inputs.get(name), reference) {
                before
                    .references
                    .push((name.clone(), held.clone(), restated.reported()));
            }
        }
        self.actions.markets.insert(instrument.clone(), before);
        self.actions.record(instrument, id, Some(split));
    }

    /// Everything undoing the split `undone` of `instrument` changes, worked out against the venue
    /// as it stands, changing nothing, or why it cannot be undone.
    pub(super) fn plan_split_undo(
        &self,
        instrument: &InstrumentNameExchange,
        undone: &str,
    ) -> Result<SplitUndoPlan, CorporateActionRefusal> {
        if !self.actions.contains(instrument, undone) {
            return Err(CorporateActionRefusal::SplitNotApplied);
        }
        let split = self
            .actions
            .by_instrument
            .get(instrument)
            .and_then(|applied| applied.last_split.as_ref())
            .filter(|split| split.id == undone)
            .ok_or(CorporateActionRefusal::SplitNotLast)?;
        if split.paid_in_lieu {
            return Err(CorporateActionRefusal::SplitPaidOutFraction);
        }
        let mut options = split
            .options
            .iter()
            .map(|adjusted| &adjusted.option)
            .collect::<Vec<_>>();
        // Sorted when recorded, but a snapshot can be edited.
        options.sort_unstable();
        let traded = |name| self.actions.traded.contains(name);
        if traded(instrument) || options.iter().any(|option| traded(option)) {
            return Err(CorporateActionRefusal::TradedSinceSplit);
        }

        let underlying = &self.instruments[instrument].underlying;
        let of_split = |name: &InstrumentNameExchange| {
            name == instrument || options.binary_search(&name).is_ok()
        };
        if self.holds_elsewhere(&underlying.base, of_split) {
            return Err(CorporateActionRefusal::HeldByAnotherInstrument);
        }
        let orders = self.account.orders();
        let mut cancel = orders
            .iter()
            .filter(|order| of_split(&order.key.instrument))
            .map(|order| order.key.cid.clone())
            .collect::<Vec<_>>();
        cancel.sort_unstable();

        // A delivery, a loan or its interest moves the balance, and an expiry the position, with no
        // fill of the instrument.
        let holding = self.balance_after_cancels(&underlying.base, &cancel);
        let positions_held = split.options.iter().all(|adjusted| {
            self.positions.get(&adjusted.option).copied()
                == adjusted.position.map(|(_, after)| after)
        });
        if holding != split.holding.map(|(_, after)| after) || !positions_held {
            return Err(CorporateActionRefusal::TradedSinceSplit);
        }

        let put_collateral = split
            .options
            .iter()
            .try_fold(Decimal::ZERO, |sum, adjusted| {
                let before = adjusted.position.map(|(before, _)| before);
                self.put_collateral_change(&adjusted.option, adjusted.strike, before)
                    .and_then(|more| sum.checked_add(more))
                    .ok_or(CorporateActionRefusal::Overflow)
            })?;
        if !self.can_hold(&underlying.quote, put_collateral, &cancel, Decimal::ZERO) {
            return Err(CorporateActionRefusal::OptionCollateralShortfall);
        }

        Ok(SplitUndoPlan {
            cancel,
            split: split.clone(),
            put_collateral,
        })
    }

    /// Makes every change `plan` holds to `instrument`, pushing what each reports onto `events`,
    /// and records `id`, the undo's own, as applied. The id of the split stays recorded, so a
    /// second delivery of it still changes nothing.
    pub(super) fn commit_split_undo(
        &mut self,
        id: &str,
        instrument: &InstrumentNameExchange,
        plan: SplitUndoPlan,
        time_exchange: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        let SplitUndoPlan {
            cancel,
            split,
            put_collateral,
        } = plan;
        let underlying = self.instruments[instrument].underlying.clone();

        self.cancel_each(cancel, time_exchange, &EndReason::CorporateAction, events);
        // Shares located at the split's scale are not the shares lent at the one before it.
        self.located.remove(&underlying.base);
        self.stock_calls
            .undo_split(&underlying.base, split.ratio.get());

        if let Some((before, _)) = split.holding {
            let Some(balance) = self.account.balance_mut(&underlying.base) else {
                unreachable!("the split found a balance of the equity, and nothing removes one");
            };
            balance.balance = before;
            balance.time_exchange = time_exchange;
            let restored = balance.clone();
            events.push(self.build_account_event(Snapshot(restored)));
        }
        if let Some(before) = split.borrow_prices
            && let Some(window) = self.borrow_prices.get_mut(instrument)
        {
            window.undo_split(before, split.ratio.get());
        }

        if let Some(impact) = &mut self.impact {
            let adjusted = split.options.iter().map(|adjusted| &adjusted.option);
            for restated in std::iter::once(instrument).chain(adjusted) {
                impact.undo_split(restated, split.ratio.get());
            }
        }

        for adjusted in split.options {
            let Some(InstrumentKind::Option(contract)) = self
                .instruments
                .get_mut(&adjusted.option)
                .map(|listed| &mut listed.kind)
            else {
                unreachable!("the split found it listed as an option, and the list is fixed");
            };
            contract.strike = adjusted.strike;
            match adjusted.restated_strike {
                Some(strike) => self
                    .restated_strikes
                    .insert(adjusted.option.clone(), strike),
                None => self.restated_strikes.remove(&adjusted.option),
            };
            if let Some((before, _)) = adjusted.position {
                self.positions.insert(adjusted.option, before);
            }
        }

        let before = self.actions.markets.remove(instrument).unwrap_or_default();
        for (name, before, after) in before.markets {
            if let Some(market) = self.market.get_mut(&name) {
                undo_market(market, before, after, time_exchange);
            }
        }
        for (name, before, after) in before.references {
            if let Some(inputs) = self.reference_inputs.get_mut(&name) {
                inputs.undo_split(before, after);
            }
        }

        self.move_put_collateral(&underlying.quote, put_collateral, time_exchange, events);
        self.actions.record(instrument, id, None);
        self.refresh_next_loan_charge_if_loans_changed();
        self.report_debt_changes(events);
    }
}

/// Takes `market`, restated from `before` to `after` by a split now undone at `time_exchange`, back
/// to what it was, but for what was observed since, which is on the market's own scale.
fn undo_market(
    market: &mut VenueInstrumentMarket,
    before: VenueInstrumentMarket,
    after: VenueInstrumentMarket,
    time_exchange: Timestamp,
) {
    // Cleared by the first observation since the split.
    if market.split_at.is_some() {
        *market = VenueInstrumentMarket {
            split_at: Some(time_exchange),
            // A feed reported down since still is.
            stale_since: market.stale_since,
            ..before
        };
        return;
    }
    // An observation need not replace all of it: a tick brings no bar or band, and a trade comes
    // beside the book held before it. What still equals the split's own value is taken back.
    take_back(&mut market.bar, before.bar, after.bar);
    take_back(&mut market.band, before.band, after.band);
    take_back(
        &mut market.snapshot.last_price,
        before.snapshot.last_price,
        after.snapshot.last_price,
    );
    // The price says which book a side is from, and the size goes with it: a new book can well show
    // a size the split made of an old one.
    if market.snapshot.best_bid == after.snapshot.best_bid {
        market.snapshot.best_bid = before.snapshot.best_bid;
        market.depth.best_bid = before.depth.best_bid;
    }
    if market.snapshot.best_ask == after.snapshot.best_ask {
        market.snapshot.best_ask = before.snapshot.best_ask;
        market.depth.best_ask = before.depth.best_ask;
    }
}

/// Sets `held` to what it was `before` a split, if it is still what the split made of it.
fn take_back<T: PartialEq>(held: &mut T, before: T, restated: T) {
    if *held == restated {
        *held = before;
    }
}
