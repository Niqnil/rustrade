//! What a US stock margin account lets an order open. See [`UsEquityMarginConfig`] for the rules.

use super::{
    FeePricing, InstrumentTerms, ProposedOrder, Settles, SimulatedVenue, liquidation, remaining,
};
use crate::{
    error::{ApiError, UnindexedApiError},
    fee::Liquidity,
    margin::{MarginEffect, SpotMarginRegime},
    market::MarketSnapshot,
    order::id::ClientOrderId,
    stock_margin::{StockMarginRequirement, UsEquityMarginConfig},
};
use rust_decimal::Decimal;
use rustrade_instrument::{Side, asset::name::AssetNameExchange, instrument::kind::InstrumentKind};
use std::collections::BTreeMap;

/// Part of an order: how many shares, at what price.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Shares {
    quantity: Decimal,
    price: Decimal,
}

/// One stock of a [`StockAccount`]: the position, and what rests on each side.
#[derive(Debug, Default)]
struct Stock {
    /// What the account holds less what it owes: long above zero, short below.
    net: Decimal,
    /// What a share is worth, or `None` for a holding the venue cannot value.
    mark: Option<Decimal>,
    buys: Vec<Shares>,
    sells: Vec<Shares>,
}

impl Stock {
    fn resting(&self, side: Side) -> &[Shares] {
        match side {
            Side::Buy => &self.buys,
            Side::Sell => &self.sells,
        }
    }

    fn rest(&mut self, side: Side, order: Shares) {
        match side {
            Side::Buy => self.buys.push(order),
            Side::Sell => self.sells.push(order),
        }
    }

    /// The shares an order on `side` could close: a short for a buy, a long for a sell.
    fn closable(&self, side: Side) -> Decimal {
        match side {
            Side::Buy => -self.net,
            Side::Sell => self.net,
        }
        .max(Decimal::ZERO)
    }

    /// [`closable`](Self::closable), less what the orders resting on `side` already close.
    fn left_to_close(&self, side: Side) -> Decimal {
        let resting: Decimal = self.resting(side).iter().map(|order| order.quantity).sum();
        (self.closable(side) - resting).max(Decimal::ZERO)
    }

    /// What a position of `net` requires, valued at the mark: nothing if the venue has none.
    fn position_requires(&self, net: Decimal, maintenance: &StockMarginRequirement) -> Decimal {
        let side = match net < Decimal::ZERO {
            true => Side::Sell,
            false => Side::Buy,
        };
        self.mark.map_or(Decimal::ZERO, |mark| {
            maintenance.required(side, net.abs(), mark)
        })
    }

    /// The orders resting on `side`, best price first: the order they fill in.
    fn best_first(&self, side: Side) -> Vec<Shares> {
        let mut orders = self.resting(side).to_vec();
        orders.sort_by_key(|order| order.price);
        if side == Side::Buy {
            orders.reverse();
        }
        orders
    }

    /// What the orders resting on `side` require if each opens a position in full.
    fn requires_opened(&self, side: Side, maintenance: &StockMarginRequirement) -> Decimal {
        self.resting(side)
            .iter()
            .map(|order| maintenance.required(side, order.quantity, order.price))
            .sum()
    }

    /// What the stock requires once every order resting on `side` has filled, best price first,
    /// each closing what it can of the position before it opens any.
    fn requires_filled(&self, side: Side, maintenance: &StockMarginRequirement) -> Decimal {
        let closable = self.closable(side);
        if closable.is_zero() {
            // Every order opens in full, so the order they fill in changes nothing.
            return self.position_requires(self.net, maintenance)
                + self.requires_opened(side, maintenance);
        }
        let mut left = closable;
        let opened: Decimal = self
            .best_first(side)
            .iter()
            .map(|order| {
                let closes = left.min(order.quantity);
                left -= closes;
                maintenance.required(side, order.quantity - closes, order.price)
            })
            .sum();
        let after = self.moved(side, closable - left);
        self.position_requires(after, maintenance) + opened
    }

    /// The position once `quantity` has traded on `side`.
    fn moved(&self, side: Side, quantity: Decimal) -> Decimal {
        match side {
            Side::Buy => self.net + quantity,
            Side::Sell => self.net - quantity,
        }
    }

    /// The equity this stock must be backed by: the most of what it requires as it is, and with
    /// the orders resting on either side filled.
    fn requires(&self, maintenance: &StockMarginRequirement) -> Decimal {
        self.position_requires(self.net, maintenance)
            .max(self.requires_filled(Side::Buy, maintenance))
            .max(self.requires_filled(Side::Sell, maintenance))
    }

    /// The most shares an order on `side` may trade at the mark while this stock requires no more
    /// than `limit`, or `None` without a mark, or for more shares than can be counted. Never less
    /// than what is [left to close](Self::left_to_close), which no requirement stops.
    fn most(
        mut self,
        side: Side,
        limit: Decimal,
        maintenance: &StockMarginRequirement,
    ) -> Option<Decimal> {
        let mark = self.mark?;
        let least = self.left_to_close(side);
        let closable = self.closable(side);
        let held = match closable.is_zero() {
            true => self.position_requires(self.net, maintenance),
            false => Decimal::ZERO,
        };
        // With the whole position closed, every order resting on its side opens in full.
        let room = limit - held - self.requires_opened(side, maintenance);
        let quantity = if room >= Decimal::ZERO {
            let per_share = maintenance.required(side, Decimal::ONE, mark);
            closable.checked_add(shares_worth(room, per_share)?)?
        } else {
            // It must leave some of the position for those orders to close, the best first.
            let mut over = -room;
            let mut leaves = Decimal::ZERO;
            for order in self.best_first(side) {
                let per_share = maintenance.required(side, Decimal::ONE, order.price);
                let closes = order.quantity.min(over.checked_div(per_share)?);
                over -= closes * per_share;
                leaves += closes;
            }
            (closable - leaves).trunc_with_scale(SHARE_DECIMALS)
        };

        // The orders on the other side, or the position left, may require too much at that size,
        // and then they do at every smaller one.
        self.net = self.moved(side, quantity);
        Some(match self.requires(maintenance) > limit {
            true => least,
            false => quantity.max(least),
        })
    }
}

/// How many decimal places of a share [`Stock::most`] answers to, rounded down, so that what it
/// answers is within the limit whatever its divisions rounded.
const SHARE_DECIMALS: u32 = 12;

/// The shares that `equity` backs at `per_share` each, or `None` if that is too many to count.
fn shares_worth(equity: Decimal, per_share: Decimal) -> Option<Decimal> {
    Some(
        equity
            .checked_div(per_share)?
            .trunc_with_scale(SHARE_DECIMALS),
    )
}

/// The stock an order trades, with the snapshot the order is priced from.
#[derive(Clone, Copy)]
struct PricedStock<'a> {
    stock: &'a AssetNameExchange,
    market: &'a MarketSnapshot,
    /// Whether that snapshot, not the market the venue holds, values the stock. It does for a held
    /// order, released at a price the venue's market may already have moved past: a bar's open,
    /// once the bar has closed.
    first: bool,
}

/// A US stock margin account as its rules see it: its equity, and what its stocks require.
struct StockAccount<'a> {
    config: &'a UsEquityMarginConfig,
    /// Cash plus the value of each stock's [`net`](Stock::net).
    equity: Decimal,
    /// What resting option buys would pay.
    premiums: Decimal,
    stocks: BTreeMap<&'a AssetNameExchange, Stock>,
}

impl StockAccount<'_> {
    fn required(&self) -> Decimal {
        self.stocks
            .iter()
            .map(|(name, stock)| stock.requires(self.config.maintenance_of(name)))
            .sum()
    }

    /// The equity left to meet the requirement.
    fn backing(&self) -> Decimal {
        self.equity - self.premiums
    }

    /// The equity beyond what is required, negative for an account below its requirement.
    fn excess(&self) -> Decimal {
        self.backing() - self.required()
    }
}

impl SimulatedVenue {
    /// The rules of a US stock margin account, or `None` for an account of any other kind.
    pub(super) fn stock_margin(&self) -> Option<&UsEquityMarginConfig> {
        self.spot_margin
            .as_ref()
            .and_then(SpotMarginRegime::us_equity)
    }

    /// What a share of `stock` is worth in `cash`: at the market this venue holds, else at the
    /// snapshot `priced` gives for that stock, or the other way round if it comes
    /// [first](PricedStock::first). `None` if neither has a positive price.
    fn stock_mark(
        &self,
        stock: &AssetNameExchange,
        cash: &AssetNameExchange,
        priced: Option<PricedStock<'_>>,
    ) -> Option<Decimal> {
        let held = || self.price_in(stock, cash, None);
        let Some(priced) = priced.filter(|priced| priced.stock == stock) else {
            return held();
        };
        let given = || super::mid_or_last(priced.market).filter(|price| *price > Decimal::ZERO);
        match priced.first {
            true => given().or_else(held),
            false => held().or_else(given),
        }
    }

    /// The shares of `stock` an order on `side` could close that no order resting on that side
    /// already closes, but for those `except` leaves out. Values nothing.
    fn stock_left_to_close(
        &self,
        stock: &AssetNameExchange,
        side: Side,
        except: impl Fn(&ClientOrderId) -> bool,
    ) -> Decimal {
        let position = Stock {
            net: self
                .account
                .balances()
                .find(|balance| balance.asset == *stock)
                .map_or(Decimal::ZERO, |balance| balance.balance.net_asset()),
            ..Stock::default()
        };
        let closable = position.closable(side);
        if closable.is_zero() {
            return closable;
        }
        let resting: Decimal = self
            .account
            .orders_open()
            .filter(|order| order.side == side && !except(&order.key.cid))
            .filter(|order| {
                self.find_instrument_data(&order.key.instrument)
                    .is_ok_and(|instrument| {
                        matches!(instrument.kind, InstrumentKind::Spot)
                            && instrument.underlying.base == *stock
                    })
            })
            .map(remaining)
            .sum();
        (closable - resting).max(Decimal::ZERO)
    }

    /// The account under `config`, without the orders `except` leaves out, or `None` if it owes a
    /// stock this venue cannot value. `priced` is as for [`stock_mark`](Self::stock_mark).
    fn stock_account<'a>(
        &'a self,
        config: &'a UsEquityMarginConfig,
        priced: Option<PricedStock<'_>>,
        except: impl Fn(&ClientOrderId) -> bool,
    ) -> Option<StockAccount<'a>> {
        let cash = config.valuation_asset();
        let mut account = StockAccount {
            config,
            equity: Decimal::ZERO,
            premiums: Decimal::ZERO,
            stocks: BTreeMap::new(),
        };
        for balance in self.account.balances() {
            let net = balance.balance.net_asset();
            if balance.asset == *cash {
                account.equity += net;
                continue;
            }
            if net.is_zero() {
                continue;
            }
            let mark = self.stock_mark(&balance.asset, cash, priced);
            if mark.is_none() && net < Decimal::ZERO {
                return None;
            }
            account.equity += mark.map_or(Decimal::ZERO, |mark| net * mark);
            account.stocks.insert(
                &balance.asset,
                Stock {
                    net,
                    mark,
                    ..Stock::default()
                },
            );
        }
        for order in self
            .account
            .orders_open()
            .filter(|order| !except(&order.key.cid))
        {
            let Ok(instrument) = self.find_instrument_data(&order.key.instrument) else {
                continue;
            };
            let quantity = remaining(order);
            match &instrument.kind {
                InstrumentKind::Spot => {
                    let stock = &instrument.underlying.base;
                    // A held market order has no price of its own.
                    let price = match order.price {
                        Some(price) => price,
                        None => self.stock_mark(stock, cash, priced)?,
                    };
                    let entry = account.stocks.entry(stock).or_insert_with(|| Stock {
                        mark: self.stock_mark(stock, cash, priced),
                        ..Stock::default()
                    });
                    entry.rest(order.side, Shares { quantity, price });
                }
                InstrumentKind::Option(contract) if order.side == Side::Buy => {
                    let price = order.price.or_else(|| {
                        let market = self.market(&order.key.instrument)?;
                        super::mid_or_last(&market.snapshot)
                    })?;
                    account.premiums += quantity * price * contract.contract_size;
                }
                _ => {}
            }
        }
        Some(account)
    }

    /// Refuses an order that opens or increases a position a US stock margin account's equity
    /// cannot support, as [`UsEquityMarginConfig`]'s `# What an order may open` and
    /// `# Minimum equity` say. Passes every order on any other account.
    ///
    /// An order this cannot price, or that lacks the balance to pay and may not borrow it, passes
    /// too: it is refused for that instead. `market` is the snapshot the order will be priced
    /// from, and the stock it trades valued at.
    pub(super) fn check_stock_margin(
        &self,
        order: &ProposedOrder<'_>,
        terms: &InstrumentTerms,
        market: Option<&MarketSnapshot>,
    ) -> Result<(), UnindexedApiError> {
        if self.stock_margin().is_none() {
            return Ok(());
        }
        let band = self.band_limit(order.instrument, order.side);
        match self.estimate(order, band, market, None) {
            Some((price, liquidity)) => {
                self.check_stock_margin_at(order, terms, market, price, liquidity)
            }
            None => Ok(()),
        }
    }

    /// [`check_stock_margin`](Self::check_stock_margin) of an order known to trade, or rest, at
    /// `price`.
    pub(super) fn check_stock_margin_at(
        &self,
        order: &ProposedOrder<'_>,
        terms: &InstrumentTerms,
        market: Option<&MarketSnapshot>,
        price: Decimal,
        liquidity: Liquidity,
    ) -> Result<(), UnindexedApiError> {
        let Some(config) = self.stock_margin() else {
            return Ok(());
        };
        let spot = matches!(terms.settles, Settles::Spot);
        // Selling an option and trading a CFD are secured by rules of their own.
        let checked =
            spot || (matches!(terms.settles, Settles::Option { .. }) && order.side == Side::Buy);
        if !checked && !self.liquidation.under_way() {
            return Ok(());
        }
        // Before anything is valued: an order that only reduces needs no price to be let through.
        let base = &terms.underlying.base;
        let position = self.net_position(terms, order.instrument);
        let left_out = |cid: &ClientOrderId| order.leaves_out(cid);
        let left_to_close = match spot {
            true => self.stock_left_to_close(base, order.side, left_out),
            false => {
                let held = match order.side {
                    Side::Buy => -position.quantity,
                    Side::Sell => position.quantity,
                };
                held - self.resting_quantity(order.instrument, order.side, |resting| {
                    left_out(&resting.key.cid)
                })
            }
        };
        if order.quantity <= left_to_close {
            return Ok(());
        }
        if self.liquidation.under_way() {
            return Err(ApiError::BalanceInsufficient(
                Some(config.valuation_asset().clone()),
                format!(
                    "cannot open {}: the account is being liquidated",
                    order.instrument
                ),
            ));
        }
        // Its fee is in quote and undiscounted, as a hold's is, whatever asset the fill pays it in.
        let settlement = self.settlement(
            terms,
            position,
            order.side,
            order.quantity,
            price,
            FeePricing::first(liquidity, order.quantity, self.time_exchange()),
        );

        // What the order holds is there for it to spend: for an amend all of it, for a release only
        // what the account did not lend it, since the loan is what is being decided again.
        let released = order.replacing.map_or(Decimal::ZERO, |replacing| {
            replacing.reservation.map_or(Decimal::ZERO, |held| {
                match replacing.released_before.is_some() {
                    true => held.amount - held.borrowed,
                    false => held.amount,
                }
            })
        });
        let borrows = settlement.requirement() > self.account.free(&settlement.asset) + released;
        if borrows && (!spot || order.effect != MarginEffect::Borrow) {
            return Ok(());
        }

        let cash = config.valuation_asset();
        let refuse = |message: String| {
            Err(ApiError::BalanceInsufficient(
                Some(cash.clone()),
                format!("cannot open {}: {message}", order.instrument),
            ))
        };
        // An option's market says nothing of what the stock beneath it is worth.
        let priced = market.filter(|_| spot).map(|market| PricedStock {
            stock: base,
            market,
            first: order.is_released(),
        });
        let Some(mut account) = self.stock_account(config, priced, left_out) else {
            return refuse("the account owes a stock this venue cannot value".to_owned());
        };

        if spot {
            let Some(mark) = self.stock_mark(base, cash, priced) else {
                return refuse(format!("this venue cannot value {base}"));
            };
            let equity = account.equity;
            let stock = account.stocks.entry(base).or_default();
            stock.mark = Some(mark);
            if borrows && equity < config.minimum_equity() {
                return refuse(format!(
                    "it needs a loan, and an equity of {equity} {cash} is below the minimum of {}",
                    config.minimum_equity()
                ));
            }
            match liquidity {
                Liquidity::Maker => stock.rest(
                    order.side,
                    Shares {
                        quantity: order.quantity,
                        price,
                    },
                ),
                Liquidity::Taker => {
                    let received = liquidation::delivered(&settlement.credit);
                    let (shares, paid) = match order.side {
                        Side::Buy => (received, -settlement.amount),
                        Side::Sell => (-settlement.amount, received),
                    };
                    stock.net += shares;
                    account.equity += shares * mark + paid;
                }
            }
        } else {
            account.premiums += settlement.amount;
        }

        let excess = account.excess();
        if excess >= Decimal::ZERO {
            return Ok(());
        }
        // An amend of an order the account could not place today may still ask for less.
        if order.replacing.is_some()
            && !order.is_released()
            && self
                .stock_account(config, priced, |_| false)
                .is_some_and(|before| excess >= before.excess())
        {
            return Ok(());
        }
        refuse(format!(
            "with it and every resting order filled, the account would have an equity of {} {cash} \
             against a maintenance requirement of {}",
            account.backing(),
            account.required(),
        ))
    }

    /// How much more a US stock margin account may borrow for an order on `stock` on `side` that
    /// trades at the mark: cash for a buy, shares for a sell. `None` if this venue cannot value
    /// `stock`, or a stock the account owes.
    ///
    /// The loan beyond the account's free balance, which an order spends first.
    pub(super) fn stock_room(
        &self,
        config: &UsEquityMarginConfig,
        stock: &AssetNameExchange,
        side: Side,
    ) -> Option<Decimal> {
        let cash = config.valuation_asset();
        let mark = self.price_in(stock, cash, None)?;
        let mut account = self.stock_account(config, None, |_| false)?;
        let position = account.stocks.remove(stock).unwrap_or_else(|| Stock {
            mark: Some(mark),
            ..Stock::default()
        });
        let closes_only = self.liquidation.under_way() || account.equity < config.minimum_equity();
        let quantity = match closes_only {
            // It borrows nothing to open a position, but what closes one is lent.
            true => position.left_to_close(side),
            // Without `stock`, so what every other stock leaves for it.
            false => position.most(side, account.excess(), config.maintenance_of(stock))?,
        };
        let loan = match side {
            Side::Buy => quantity.checked_mul(mark)? - self.account.free(cash),
            Side::Sell => quantity - self.account.free(stock),
        };
        Some(loan.max(Decimal::ZERO))
    }
}
