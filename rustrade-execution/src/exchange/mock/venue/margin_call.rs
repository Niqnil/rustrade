//! What happens to a US stock margin account that falls short of what it must keep: the daily
//! cutoff, the margin calls, and a liquidation of as much as ends the shortfall. See
//! [`UsEquityMarginConfig`]'s `# When the account falls short` for the rules.

use super::{
    FeePricing, NetPosition, SimulatedVenue, clamp_to_band,
    impact::VolumeAsOf,
    liquidation::{ForcedTrade, delivered},
    session::SessionRule,
};
use crate::{
    UnindexedAccountEvent,
    client::mock::MockExecutionConfig,
    fee::Liquidity,
    margin::{MarginEffect, SpotMarginRegime},
    notice::NoticeKind,
    order::state::EndReason,
    stock_margin::{MarginEnforcement, UsEquityMarginConfig},
};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side, asset::name::AssetNameExchange, calendar::SessionCalendar,
    instrument::name::InstrumentNameExchange,
};
use rustrade_integration::collection::snapshot::Snapshot;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tracing::warn;

/// How much of each stock an account holds, less what it owes. None is zero.
type Positions = BTreeMap<AssetNameExchange, Decimal>;

/// The requirement an account falls short of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Requirement {
    Maintenance,
    Initial,
}

impl Requirement {
    /// How a notice names it in its status.
    fn name(self) -> &'static str {
        match self {
            Self::Maintenance => "maintenance",
            Self::Initial => "initial",
        }
    }
}

/// A shortfall of the initial requirement, found at a cutoff and not yet gone.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct InitialCall {
    /// When it is liquidated.
    due: Timestamp,
    /// The positions at the cutoff before the one that found it: what the account may go back to.
    before: Positions,
}

/// Where a US stock margin account stands against its [`MarginEnforcement`].
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub(super) struct StockCalls {
    /// The positions at the last cutoff, or when the clock first moved. `None` before that, and in
    /// a venue restored from a snapshot that did not record them, whose next cutoff then only
    /// records them.
    held: Option<Positions>,
    /// When a shortfall of the maintenance requirement is liquidated, while there is one.
    maintenance: Option<Timestamp>,
    initial: Option<InitialCall>,
}

impl StockCalls {
    pub(super) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// When `requirement`'s shortfall is liquidated, or `None` without one.
    fn due(&self, requirement: Requirement) -> Option<Timestamp> {
        match requirement {
            Requirement::Maintenance => self.maintenance,
            Requirement::Initial => self.initial.as_ref().map(|call| call.due),
        }
    }

    fn clear(&mut self, requirement: Requirement) {
        match requirement {
            Requirement::Maintenance => self.maintenance = None,
            Requirement::Initial => self.initial = None,
        }
    }

    /// Restates what the account held of `stock` for a split of `ratio`, so that the split is not
    /// taken for a trade.
    pub(super) fn split(&mut self, stock: &AssetNameExchange, ratio: Decimal) {
        // A split whose restated holding overflows was refused before it got here, and the
        // position at an earlier cutoff only sets what a trade is measured from.
        self.rescale(stock, |held| held.saturating_mul(ratio));
    }

    /// Takes back [`split`](Self::split).
    pub(super) fn undo_split(&mut self, stock: &AssetNameExchange, ratio: Decimal) {
        // Only a ratio below one enlarges it, where a split enlarged what is taken back.
        self.rescale(stock, |held| held.checked_div(ratio).unwrap_or(held));
    }

    fn rescale(&mut self, stock: &AssetNameExchange, scale: impl Fn(Decimal) -> Decimal) {
        let positions = self
            .held
            .iter_mut()
            .chain(self.initial.as_mut().map(|call| &mut call.before));
        for held in positions.filter_map(|positions| positions.get_mut(stock)) {
            *held = scale(*held);
        }
    }
}

/// An account's equity against one requirement.
#[derive(Debug, Clone, Copy)]
struct Standing {
    equity: Decimal,
    required: Decimal,
    /// Of the initial requirement, what the positions before the day's trades would be required:
    /// the account falls short only of what those trades added to it.
    before: Option<Decimal>,
}

impl Standing {
    /// By how much the account falls short, zero or less if it does not, once trades have freed
    /// `freed` of the requirement at a `cost` in equity.
    fn shortfall_after(&self, freed: Decimal, cost: Decimal) -> Decimal {
        let equity = self.equity - cost;
        self.required - freed - self.before.map_or(equity, |before| equity.max(before))
    }

    fn shortfall(&self) -> Decimal {
        self.shortfall_after(Decimal::ZERO, Decimal::ZERO)
    }

    fn is_short(&self) -> bool {
        self.shortfall() > Decimal::ZERO
    }

    /// The equity as a multiple of what is required, for a notice.
    fn level(&self) -> Option<Decimal> {
        self.equity.checked_div(self.required)
    }
}

/// What some positions are worth, and what one requirement asks for them.
#[derive(Debug, Clone, Copy, Default)]
struct StocksValued {
    value: Decimal,
    required: Decimal,
}

/// The trade that closes a position, or as much of it as a shortfall needs.
struct Closing {
    trade: ForcedTrade,
    /// Whether it stops short of what the shortfall needs, for want of depth or of free shares.
    cut_short: bool,
}

/// Whether `config` sets a US stock margin account with a daily cutoff.
pub(super) fn has_daily_cutoff(config: &MockExecutionConfig) -> bool {
    config
        .spot_margin
        .as_ref()
        .and_then(SpotMarginRegime::us_equity)
        .and_then(UsEquityMarginConfig::enforcement)
        .is_some_and(|enforcement| enforcement.cutoff_before_close().is_some())
}

impl SimulatedVenue {
    fn enforcement(&self) -> Option<MarginEnforcement> {
        self.stock_margin()?.enforcement()
    }

    /// The session calendar that places the daily cutoff: the venue's own.
    fn margin_calendar(&self) -> Option<&Arc<dyn SessionCalendar>> {
        self.session_rule.as_ref().and_then(SessionRule::calendar)
    }

    /// Panics if the enforcement has a daily cutoff and the venue has no session calendar to place
    /// it: see [`next_deadline`](Self::next_deadline)'s `# Panics`.
    pub(super) fn assert_margin_cutoff_placed(&self) {
        assert!(
            !self.margin_cutoff_unplaced,
            "SimulatedVenue's MarginEnforcement has a daily cutoff, but the venue has no session \
             calendar to place it. Configure one in MockExecutionConfig::sessions or \
             SimulatedVenue::with_session_calendar"
        );
    }

    /// The first daily cutoff strictly after `after`, or `None` if the account has none, the venue
    /// has no session calendar yet, or the calendar cannot say, with a warning.
    fn margin_cutoff_after(&self, after: Timestamp) -> Option<Timestamp> {
        let before_close = self.enforcement()?.cutoff_before_close()?;
        let calendar = self.margin_calendar()?;
        let mut close = after;
        loop {
            close = match calendar.next_close_after(close) {
                Ok(next) => next,
                Err(error) => {
                    warn!(
                        exchange = %self.exchange,
                        %after,
                        %error,
                        "SimulatedVenue cannot place the next daily margin cutoff, so it checks \
                         the initial requirement no more"
                    );
                    return None;
                }
            };
            // A cutoff before the clock's range is before `after` too.
            if let Ok(cutoff) = close.checked_sub(before_close)
                && cutoff > after
            {
                return Some(cutoff);
            }
        }
    }

    /// Recomputes [`next_margin_cutoff`](Self::next_margin_cutoff) from the instant reached.
    pub(super) fn refresh_next_margin_cutoff(&mut self) {
        self.next_margin_cutoff = self
            .accrued_through
            .and_then(|after| self.margin_cutoff_after(after));
    }

    /// Records the positions held as the clock first moves, which the first cutoff measures the
    /// day's trades from.
    pub(super) fn start_margin_day(&mut self) {
        if self.enforcement().is_some() {
            self.stock_calls.held = Some(self.stock_positions());
            self.refresh_next_margin_cutoff();
        }
    }

    /// When a shortfall found at `now` is liquidated.
    fn margin_due(&self, enforcement: MarginEnforcement, now: Timestamp) -> Timestamp {
        let MarginEnforcement::Call { due_after, .. } = enforcement else {
            return now;
        };
        // From just before `now`, so that a cutoff at `now` ends the day of the call.
        let mut due = now
            .checked_sub(SignedDuration::from_nanos(1))
            .unwrap_or(now);
        for _ in 0..=due_after {
            let Some(cutoff) = self.margin_cutoff_after(due) else {
                warn!(
                    exchange = %self.exchange,
                    %now,
                    "SimulatedVenue cannot place when a margin call falls due, so it is due at once"
                );
                return now;
            };
            due = cutoff;
        }
        due
    }

    /// The stocks the account holds or owes, each with what it holds less what it owes, but for
    /// those that come to nothing.
    fn stock_nets<'a>(
        &'a self,
        cash: &'a AssetNameExchange,
    ) -> impl Iterator<Item = (&'a AssetNameExchange, Decimal)> + 'a {
        self.account
            .balances()
            .filter(move |balance| balance.asset != *cash)
            .map(|balance| (&balance.asset, balance.balance.net_asset()))
            .filter(|(_, net)| !net.is_zero())
    }

    fn stock_positions(&self) -> Positions {
        self.stock_margin().map_or_else(Positions::new, |config| {
            self.stock_nets(config.valuation_asset())
                .map(|(stock, net)| (stock.clone(), net))
                .collect()
        })
    }

    /// What `positions` are worth and `requirement` asks for them, or `None` if one has no price
    /// yet. A holding no instrument of this venue prices counts for nothing.
    fn stocks_valued<'a>(
        &self,
        config: &UsEquityMarginConfig,
        requirement: Requirement,
        positions: impl Iterator<Item = (&'a AssetNameExchange, Decimal)>,
    ) -> Option<StocksValued> {
        let cash = config.valuation_asset();
        let mut valued = StocksValued::default();
        for (stock, net) in positions {
            let Some(mark) = self.price_in(stock, cash, None) else {
                if net > Decimal::ZERO && self.spot_pairs.between(stock, cash).is_empty() {
                    continue;
                }
                return None;
            };
            valued.value += net * mark;
            valued.required += net.abs() * per_share(config, requirement, stock, net, mark);
        }
        Some(valued)
    }

    /// The account against `requirement`, or `None` if a stock it holds or owes has no price yet,
    /// whichever the requirement.
    ///
    /// Of the initial requirement, the account falls short only by what its trades since the
    /// positions `before` have added. One of those sold since has no price after a restore until it
    /// is observed again, if it ever is, and counts for nothing until then: the account is still
    /// left what its equity supports.
    fn standing(&self, requirement: Requirement, before: Option<&Positions>) -> Option<Standing> {
        let config = self.stock_margin()?;
        let cash = config.valuation_asset();
        let held = self.stocks_valued(config, requirement, self.stock_nets(cash))?;
        let before = before.map(|before| {
            before
                .iter()
                .filter_map(|(stock, net)| {
                    let mark = self.price_in(stock, cash, None)?;
                    Some(net.abs() * per_share(config, requirement, stock, *net, mark))
                })
                .sum()
        });
        let cash = self
            .account
            .balances()
            .find(|balance| balance.asset == *cash)
            .map_or(Decimal::ZERO, |balance| balance.balance.net_asset());
        Some(Standing {
            equity: cash + held.value,
            required: held.required,
            before,
        })
    }

    /// [`standing`](Self::standing) against `requirement`, as the call outstanding measures it.
    fn called_standing(&self, requirement: Requirement) -> Option<Standing> {
        let before = match requirement {
            Requirement::Maintenance => None,
            Requirement::Initial => self.stock_calls.initial.as_ref().map(|call| &call.before),
        };
        self.standing(requirement, before)
    }

    /// Ends the day at the cutoff `at`: finds a shortfall of the initial requirement the day's
    /// trades caused, calls it under [`MarginEnforcement::Call`], and records the positions the
    /// next day's trades are measured from. A shortfall due now is liquidated by the
    /// [check](Self::check_stock_calls) that ends the input.
    ///
    /// A call already outstanding stands as it is, and covers what the day added. A cutoff that
    /// cannot value the account records nothing, so that the next measures this day's trades too.
    pub(super) fn end_margin_day(
        &mut self,
        at: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        self.refresh_next_margin_cutoff();
        let Some(enforcement) = self.enforcement() else {
            return;
        };
        let before = match self.stock_calls.initial {
            Some(_) => None,
            None => self.stock_calls.held.as_ref(),
        };
        let standing = match before {
            Some(before) => match self.standing(Requirement::Initial, Some(before)) {
                Some(standing) => Some(standing),
                None => return,
            },
            None => None,
        };
        let before = self.stock_calls.held.replace(self.stock_positions());
        let (Some(standing), Some(before)) = (standing.filter(Standing::is_short), before) else {
            return;
        };
        self.stock_calls.initial = Some(InitialCall {
            due: self.margin_due(enforcement, at),
            before,
        });
        if matches!(enforcement, MarginEnforcement::Call { .. }) {
            events.push(self.stock_notice(
                NoticeKind::MarginCall,
                Requirement::Initial,
                &standing,
                at,
            ));
        }
    }

    /// Checks a US stock margin account at the end of an input, as its [`MarginEnforcement`] says:
    /// calls a new shortfall of the maintenance requirement, ends the calls that are met, and
    /// liquidates what is due. Nothing without an enforcement.
    pub(super) fn check_stock_calls(
        &mut self,
        now: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        let Some(enforcement) = self.enforcement() else {
            return;
        };
        let Some(maintenance) = self.standing(Requirement::Maintenance, None) else {
            if self.liquidation.warn_unvalued() {
                warn!(
                    exchange = %self.exchange,
                    "SimulatedVenue has no price for a stock its margin account holds or owes, so \
                     does not check the account's requirements until it does; warned once per venue"
                );
            }
            return;
        };
        if maintenance.is_short() && self.stock_calls.maintenance.is_none() {
            self.stock_calls.maintenance = Some(self.margin_due(enforcement, now));
            if matches!(enforcement, MarginEnforcement::Call { .. }) {
                events.push(self.stock_notice(
                    NoticeKind::MarginCall,
                    Requirement::Maintenance,
                    &maintenance,
                    now,
                ));
            }
        }
        self.end_met_calls(enforcement, now, events);

        let Some(due) = self.stock_call_due(now) else {
            self.liquidation.end();
            return;
        };
        self.liquidate_stocks(due, now, events);
        self.end_met_calls(enforcement, now, events);
        if self.stock_call_due(now).is_none() {
            self.liquidation.end();
        } else if self.liquidation.warn_shortfall() {
            warn!(
                exchange = %self.exchange,
                "SimulatedVenue could not close enough of the margin account it is liquidating \
                 to meet its requirement: it continues on later inputs; warned once per liquidation"
            );
        }
    }

    /// The requirement whose shortfall is due for liquidation at `now`, maintenance first.
    fn stock_call_due(&self, now: Timestamp) -> Option<Requirement> {
        [Requirement::Maintenance, Requirement::Initial]
            .into_iter()
            .find(|requirement| {
                self.stock_calls
                    .due(*requirement)
                    .is_some_and(|due| due <= now)
            })
    }

    /// Ends each call whose shortfall is gone, with a notice, but for one a liquidation under way
    /// met.
    fn end_met_calls(
        &mut self,
        enforcement: MarginEnforcement,
        now: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        for requirement in [Requirement::Maintenance, Requirement::Initial] {
            let Some(due) = self.stock_calls.due(requirement) else {
                continue;
            };
            let standing = self.called_standing(requirement);
            let Some(standing) = standing.filter(|standing| !standing.is_short()) else {
                continue;
            };
            self.stock_calls.clear(requirement);
            let liquidated = self.liquidation.under_way() && due <= now;
            if matches!(enforcement, MarginEnforcement::Call { .. }) && !liquidated {
                events.push(self.stock_notice(
                    NoticeKind::MarginRestored,
                    requirement,
                    &standing,
                    now,
                ));
            }
        }
    }

    /// One pass of a liquidation: the notice if it starts here, the cancels, then the trades that
    /// end each shortfall due.
    fn liquidate_stocks(
        &mut self,
        first: Requirement,
        now: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) {
        if self.liquidation.start()
            && let Some(standing) = self.called_standing(first)
        {
            events.push(self.stock_notice(NoticeKind::Liquidation, first, &standing, now));
        }
        self.cancel_orders(|_| true, now, &EndReason::Liquidation, events);

        // The stocks this pass can close no more of.
        let mut done = BTreeSet::new();
        for requirement in [Requirement::Maintenance, Requirement::Initial] {
            if self
                .stock_calls
                .due(requirement)
                .is_none_or(|due| due > now)
            {
                continue;
            }
            // Each turn closes a step at least, or a whole position, or gives up on a stock.
            let mut standing = self.called_standing(requirement);
            while let Some(short) = standing.filter(Standing::is_short)
                && let Some((stock, net)) = self.most_required(requirement, &done)
            {
                let closing = self.closing(requirement, &stock, net, &short, now);
                let Some(Closing { trade, cut_short }) = closing else {
                    done.insert(stock);
                    continue;
                };
                if !self.close_stock(&stock, trade, now, events) || cut_short {
                    done.insert(stock);
                }
                standing = self.called_standing(requirement);
            }
        }
    }

    /// The position whose closing frees the most of `requirement`, the first by name of equals,
    /// but for the stocks `done`.
    fn most_required(
        &self,
        requirement: Requirement,
        done: &BTreeSet<AssetNameExchange>,
    ) -> Option<(AssetNameExchange, Decimal)> {
        let config = self.stock_margin()?;
        let cash = config.valuation_asset();
        self.stock_nets(cash)
            .filter(|(stock, _)| !done.contains(*stock))
            .filter_map(|(stock, net)| {
                let mark = self.price_in(stock, cash, None)?;
                let frees = net.abs() * per_share(config, requirement, stock, net, mark);
                Some((frees, stock, net))
            })
            .max_by(|(a, a_stock, _), (b, b_stock, _)| a.cmp(b).then_with(|| b_stock.cmp(a_stock)))
            .map(|(_, stock, net)| (stock.clone(), net))
    }

    /// The trade closing as much of the position `net` in `stock` as ends the shortfall of
    /// `standing`, or all of it if that does not, or as much as can trade now. `None` if none can:
    /// no instrument of it has a market that matches orders and prices the trade, or nothing is on
    /// offer.
    ///
    /// Pricing the trade takes a draw from the slippage stream, so nothing is priced where the
    /// account has no free share to sell or the market has no size left.
    fn closing(
        &mut self,
        requirement: Requirement,
        stock: &AssetNameExchange,
        net: Decimal,
        standing: &Standing,
        now: Timestamp,
    ) -> Option<Closing> {
        let config = self.stock_margin()?;
        let cash = config.valuation_asset();
        let mark = self.price_in(stock, cash, None)?;
        let frees = per_share(config, requirement, stock, net, mark);
        let side = match net < Decimal::ZERO {
            true => Side::Buy,
            false => Side::Sell,
        };
        // By name. Every instrument of this venue is quoted in `cash`, so none is inverse.
        let instruments: Vec<_> = self
            .spot_pairs
            .between(stock, cash)
            .iter()
            .map(|pair| pair.instrument.clone())
            .collect();
        let instrument = instruments.into_iter().find(|instrument| {
            self.trading_market(instrument).is_some() && self.halt_at(instrument, now).is_none()
        })?;
        let snapshot = self.trading_market(&instrument)?.snapshot;
        let terms = self.instrument_terms(&instrument).ok()?;

        // The free shares: those securing a short call are not to be sold.
        let position = match side {
            Side::Buy => net.abs(),
            Side::Sell => net.min(self.account.free(stock)),
        };
        let available = self
            .depth_available(&instrument, side)
            .map_or(position, |depth| depth.min(position));
        if available <= Decimal::ZERO {
            return None;
        }
        let estimate = standing
            .shortfall()
            .checked_div(frees)
            .map_or(position, |shares| shares.min(position));
        let reference = self.taker_price(side, estimate, &snapshot)?;
        let band = self.band_limit(&instrument, side);
        let slipped = self.slippage.apply(side, reference);
        let size_cost = self.size_cost(&instrument, side, VolumeAsOf::Now);
        // Charged for the quantity it closes, which the search below is for.
        let price_of = |quantity: Decimal| {
            let price = size_cost.map_or(slipped, |cost| cost.charged(quantity, slipped));
            clamp_to_band(side, price, band)
        };
        if price_of(estimate) <= Decimal::ZERO {
            return None;
        }

        // Closing shares frees what they are required, and costs the equity their spread and fee
        // take, which a minimum or a fee per order keeps from being in proportion to them.
        let after = |quantity: Decimal| {
            let settled = self.fill_settlement(
                &terms,
                NetPosition::default(),
                side,
                quantity,
                price_of(quantity),
                FeePricing::first(Liquidity::Taker, quantity, now),
            );
            let received = delivered(&settled.credit);
            let cost = match side {
                Side::Buy => settled.amount - received * mark,
                Side::Sell => settled.amount * mark - received,
            };
            standing.shortfall_after(quantity * frees, cost)
        };
        let wanted = least_ending(
            net.abs(),
            self.share_step(&instrument),
            size_cost.is_some(),
            after,
        );
        let quantity = wanted.min(available);
        (quantity > Decimal::ZERO).then(|| Closing {
            cut_short: quantity < wanted,
            trade: ForcedTrade {
                instrument,
                terms,
                side,
                // Above zero, as the price for the estimate is: no cost takes one below.
                price: price_of(quantity),
                quantity,
            },
        })
    }

    /// `instrument`'s quantity step, else a whole share.
    fn share_step(&self, instrument: &InstrumentNameExchange) -> Decimal {
        self.order_rules
            .get(instrument)
            .and_then(|rules| rules.quantity.step)
            .or_else(|| self.instruments.get(instrument)?.quantity_step())
            .filter(|step| *step > Decimal::ZERO)
            .unwrap_or(Decimal::ONE)
    }

    /// Fills `trade`, which closes `stock`, a buy borrowing the cash it lacks and repaying the
    /// shares owed. False if the account could not settle it, which leaves everything as it was.
    fn close_stock(
        &mut self,
        stock: &AssetNameExchange,
        trade: ForcedTrade,
        now: Timestamp,
        events: &mut Vec<UnindexedAccountEvent>,
    ) -> bool {
        let settlement = self.price_forced(&trade);
        // An order either borrows or repays. A buy that must borrow repays separately.
        let borrows = settlement.requirement() > self.account.free(&settlement.asset);
        let effect = match borrows {
            true => MarginEffect::Borrow,
            false => MarginEffect::Repay,
        };
        if !self.force_trade(trade, &settlement, effect, now, events) {
            return false;
        }
        if borrows {
            let balance = self
                .account
                .repay_loan(stock, delivered(&settlement.credit), now);
            events.push(self.build_account_event(Snapshot(balance)));
        }
        true
    }

    /// An account notice of `kind` about `requirement`, which its status names.
    fn stock_notice(
        &self,
        kind: NoticeKind,
        requirement: Requirement,
        standing: &Standing,
        at: Timestamp,
    ) -> UnindexedAccountEvent {
        self.notice(kind, standing.level(), requirement.name(), at)
    }
}

/// The least number of `step`s, up to all of `position`, whose closing ends a shortfall, or all of
/// it if none does. `after` is what closing a quantity leaves of it, at or below zero once it has
/// ended.
///
/// Exact while every quantity above one that ends it does too. A fee charged only from some order
/// size breaks that, and the quantity found may then be more than the least.
///
/// What the trade's size costs, where `sized`, breaks it too: past some quantity, closing one more
/// loses the account more than it frees. The search then looks first for a quantity that ends it or
/// is past that point, from one step up, as half of a large position could be past it already. What
/// is left can fall again further on, once a price band bounds the price or the account's equity is
/// below what an initial requirement counts, so where that one ends nothing it looks as it does
/// without the cost. Where two ranges of quantities end it, the one found may be in the later.
fn least_ending(
    position: Decimal,
    step: Decimal,
    sized: bool,
    after: impl Fn(Decimal) -> Decimal,
) -> Decimal {
    let Some(steps) = position.checked_div(step) else {
        return position;
    };
    let (all, left) = (steps.ceil(), |steps: Decimal| after(steps * step));
    let ends = |steps| left(steps) <= Decimal::ZERO;
    if !sized {
        return (first_step(all, ends) * step).min(position);
    }

    let stops = |steps| ends(steps) || left(steps + Decimal::ONE) >= left(steps);
    let mut most = Decimal::ONE.min(all);
    while most < all && !stops(most) {
        most = (most * Decimal::TWO).min(all);
    }
    let first = first_step(most, stops);
    let least = match ends(first) {
        true => first,
        false => first_step(all, ends),
    };
    (least * step).min(position)
}

/// The first number of steps that `holds`, or `most` if none below it does, where every number
/// above one that holds does too.
fn first_step(most: Decimal, holds: impl Fn(Decimal) -> bool) -> Decimal {
    // `short` steps are too few, and `enough` are enough or all there is.
    let (mut short, mut enough) = (Decimal::ZERO, most);
    while enough - short > Decimal::ONE {
        let middle = ((short + enough) / Decimal::TWO).floor();
        match holds(middle) {
            true => enough = middle,
            false => short = middle,
        }
    }
    enough
}

/// What `requirement` is for one share of `stock` at `mark`, in a position of `net`.
fn per_share(
    config: &UsEquityMarginConfig,
    requirement: Requirement,
    stock: &AssetNameExchange,
    net: Decimal,
    mark: Decimal,
) -> Decimal {
    let side = match net < Decimal::ZERO {
        true => Side::Sell,
        false => Side::Buy,
    };
    let maintenance = config
        .maintenance_of(stock)
        .required(side, Decimal::ONE, mark);
    match requirement {
        Requirement::Maintenance => maintenance,
        Requirement::Initial => {
            maintenance.max(config.initial().required(side, Decimal::ONE, mark))
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    /// Ended from 9 to 15 shares, with the least left at 12.
    fn valley(quantity: Decimal) -> Decimal {
        (quantity - d("12")) * (quantity - d("12")) - d("10")
    }

    #[test]
    fn the_least_that_ends_a_shortfall_is_closed_or_all_of_it() {
        for sized in [false, true] {
            let least = |position, after: fn(Decimal) -> Decimal| {
                least_ending(d(position), Decimal::ONE, sized, after)
            };
            assert_eq!(least("300", |q| d("99.5") - q), d("100"));
            assert_eq!(least("300", |q| d("0.5") - q), d("1"));
            assert_eq!(least("300", |q| d("1000") - q), d("300"));
            assert_eq!(least("2.5", |q| d("2.2") - q), d("2.5"));
            assert_eq!(least("0.5", |q| d("0.2") - q), d("0.5"));

            let in_tens = least_ending(d("300"), d("10"), sized, |q| d("95") - q);
            assert_eq!(in_tens, d("100"));
        }
    }

    /// Each quantity tried is settled in full, so a large position takes few of them.
    #[test]
    fn a_large_position_is_searched_in_few_tries() {
        let tried = std::cell::Cell::new(0);
        let after = |quantity: Decimal| {
            tried.set(tried.get() + 1);
            d("700000") - quantity
        };
        let least = least_ending(d("1000000"), Decimal::ONE, true, after);
        assert_eq!(least, d("700000"));
        assert!(tried.get() < 200, "{}", tried.get());
    }

    #[test]
    fn what_ends_a_shortfall_is_found_though_closing_more_would_not() {
        let least =
            |after: &dyn Fn(Decimal) -> Decimal| least_ending(d("300"), Decimal::ONE, true, after);
        assert_eq!(least(&valley), d("9"));
        // What is left falls again once the account has no more equity to lose that counts.
        assert_eq!(
            least(&|q| valley(q.min(d("20"))) - (q - d("20")).max(Decimal::ZERO) / d("10")),
            d("9")
        );
        // Not at the least of the valley, but where what is left falls again after it.
        let falls_again = |q| (valley(q) + d("11")).min(d("100") - q);
        assert_eq!(least(&falls_again), d("100"));
        // Nowhere, so all of it goes.
        assert_eq!(least(&|q| valley(q) + d("11")), d("300"));
    }
}
