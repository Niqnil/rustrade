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
use rustrade_instrument::{
    Side, Underlying, asset::name::AssetNameExchange, instrument::kind::InstrumentKind,
};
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

    /// What the stock requires once every order resting on `side` has filled, best price first,
    /// each closing what it can of the position before it opens any.
    fn requires_filled(&self, side: Side, maintenance: &StockMarginRequirement) -> Decimal {
        let mut orders = self.resting(side).to_vec();
        orders.sort_by_key(|order| order.price);
        if side == Side::Buy {
            orders.reverse();
        }
        let closable = self.closable(side);
        let mut left = closable;
        let opened: Decimal = orders
            .iter()
            .map(|order| {
                let closes = left.min(order.quantity);
                left -= closes;
                maintenance.required(side, order.quantity - closes, order.price)
            })
            .sum();
        let closed = closable - left;
        let net = match side {
            Side::Buy => self.net + closed,
            Side::Sell => self.net - closed,
        };
        self.position_requires(net, maintenance) + opened
    }

    /// The equity this stock must be backed by: the most of what it requires as it is, and with
    /// the orders resting on either side filled.
    fn requires(&self, maintenance: &StockMarginRequirement) -> Decimal {
        self.position_requires(self.net, maintenance)
            .max(self.requires_filled(Side::Buy, maintenance))
            .max(self.requires_filled(Side::Sell, maintenance))
    }

    /// The most shares an order on `side` may trade at the mark while this stock requires no more
    /// than `limit`, or `None` without a mark. Never less than closes what is
    /// [left to close](Self::left_to_close), which no requirement stops.
    fn most(
        &self,
        side: Side,
        limit: Decimal,
        maintenance: &StockMarginRequirement,
    ) -> Option<Decimal> {
        let mark = self.mark?;
        let least = self.left_to_close(side);
        // The order closes first, so once it opens anything every order resting on its side opens
        // in full.
        let resting: Decimal = self
            .resting(side)
            .iter()
            .map(|order| maintenance.required(side, order.quantity, order.price))
            .sum();
        let closable = self.closable(side);
        let held = match closable.is_zero() {
            true => self.position_requires(self.net, maintenance),
            false => Decimal::ZERO,
        };
        let room = limit - held - resting;
        if room < Decimal::ZERO {
            return Some(least);
        }
        let per_share = maintenance.required(side, Decimal::ONE, mark);
        let opens = room
            .checked_div(per_share)
            .unwrap_or(Decimal::MAX / Decimal::TEN);
        let quantity = closable + opens;

        // The orders on the other side open less as the position on `side` grows, so if they still
        // require too much at this size, they do at every smaller one.
        let after = Stock {
            net: match side {
                Side::Buy => self.net + quantity,
                Side::Sell => self.net - quantity,
            },
            mark: self.mark,
            buys: self.buys.clone(),
            sells: self.sells.clone(),
        };
        let other = match side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let opposed =
            !after.resting(other).is_empty() && after.requires_filled(other, maintenance) > limit;
        Some(match opposed {
            true => least,
            false => quantity.max(least),
        })
    }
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
    /// The account under `config`, without the order `except`, or `None` if it owes a stock this
    /// venue cannot value. `priced` is as for [`price_in`](Self::price_in).
    fn stock_account<'a>(
        &'a self,
        config: &'a UsEquityMarginConfig,
        priced: Option<(&Underlying<AssetNameExchange>, &MarketSnapshot)>,
        except: Option<&ClientOrderId>,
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
            let mark = self.price_in(&balance.asset, cash, priced);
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
            .filter(|order| except != Some(&order.key.cid))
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
                        None => self.price_in(stock, cash, priced)?,
                    };
                    let entry = account.stocks.entry(stock).or_insert_with(|| Stock {
                        mark: self.price_in(stock, cash, priced),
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
    /// from.
    pub(super) fn check_stock_margin(
        &self,
        order: &ProposedOrder<'_>,
        terms: &InstrumentTerms,
        market: Option<&MarketSnapshot>,
    ) -> Result<(), UnindexedApiError> {
        let Some(config) = self
            .spot_margin
            .as_ref()
            .and_then(SpotMarginRegime::us_equity)
        else {
            return Ok(());
        };
        let spot = match terms.settles {
            Settles::Spot => true,
            Settles::Option { .. } if order.side == Side::Buy => false,
            Settles::Option { .. } | Settles::Cfd => return Ok(()),
        };
        let band = self.band_limit(order.instrument, order.side);
        let Some((price, liquidity)) = self.estimate(order, band, market) else {
            return Ok(());
        };
        let settlement = self.settlement(
            terms,
            self.net_position(terms, order.instrument),
            order.side,
            order.quantity,
            price,
            FeePricing::first(liquidity, order.quantity, self.time_exchange()),
        );

        // An amend frees what the order holds before the order as amended takes what it needs.
        let released = order
            .replacing
            .and_then(|replacing| replacing.reservation)
            .map_or(Decimal::ZERO, |reservation| reservation.amount);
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
        let priced = market.map(|market| (&terms.underlying, market));
        let replaced = order.replacing.map(|replacing| replacing.cid);
        let Some(mut account) = self.stock_account(config, priced, replaced) else {
            return refuse("the account owes a stock this venue cannot value".to_owned());
        };

        if spot {
            let base = &terms.underlying.base;
            let Some(mark) = self.price_in(base, cash, priced) else {
                return refuse(format!("this venue cannot value {base}"));
            };
            let equity = account.equity;
            let stock = account.stocks.entry(base).or_default();
            stock.mark = Some(mark);
            if order.quantity <= stock.left_to_close(order.side) {
                return Ok(());
            }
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
                    if settlement.fee_apart {
                        account.equity -= settlement.fees.fees_quote.unwrap_or_default();
                    }
                }
            }
        } else {
            let short = self.net_position(terms, order.instrument).quantity;
            if order.quantity <= -short {
                return Ok(());
            }
            account.premiums += settlement.amount;
        }

        let excess = account.excess();
        if excess >= Decimal::ZERO {
            return Ok(());
        }
        // An amend of an order the account could not place today may still ask for less.
        if order.replacing.is_some()
            && self
                .stock_account(config, priced, None)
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
        let mut account = self.stock_account(config, None, None)?;
        if account.equity < config.minimum_equity() {
            return Some(Decimal::ZERO);
        }
        let position = account.stocks.remove(stock).unwrap_or_else(|| Stock {
            mark: Some(mark),
            ..Stock::default()
        });
        // Without `stock`, so what every other stock leaves for it.
        let quantity = position.most(side, account.excess(), config.maintenance_of(stock))?;
        let loan = match side {
            Side::Buy => quantity * mark - self.account.free(cash),
            Side::Sell => quantity - self.account.free(stock),
        };
        Some(loan.max(Decimal::ZERO))
    }
}
