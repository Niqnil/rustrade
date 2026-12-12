# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **A simulated venue can refuse a crossing post-only order and a no-fill immediate order as the
  venues that refuse them do** (`rustrade-execution`, #1198). Three new `OpenRefusal` variants,
  carried by `ApiError::OpenRefused`, say which rule refused an order on arrival:
  `WouldTakeLiquidity` (a post-only order the market would have filled at once: re-price and
  resend), `ImmediateUnfilled` (an immediate-or-cancel or fill-or-kill limit order with nothing to
  match at its limit) and `InsufficientLiquidity` (an order with no limit of its own that found no
  size to trade).
  - **`MockExecutionConfig::post_only_crossing`** (`PostOnlyCrossing`, with
    `with_post_only_crossing`) says what the venue does with a post-only order the market crosses
    when it arrives: `Refused` (the default), as Binance spot and Hyperliquid do, or `Cancelled`,
    as a venue that accepts the order and then cancels it does.
  - **`ImmediateRemainder::RefusedWhenUnfilled`** refuses an immediate order, an immediate-or-cancel
    or fill-or-kill limit order or a market order, that trades nothing on arrival, as Hyperliquid
    does, with `ImmediateUnfilled` for a limit order and `InsufficientLiquidity` for a market
    order. One that trades in part keeps its fill and has the rest cancelled with no reason, as
    under `Cancelled`.
  - **Neither refuses an order the venue already acknowledged.** A held order (for a stale market,
    a halt, a closed session or the next bar) that would take liquidity or trade nothing when it
    is released ends as cancelled, as before, and an amend that would make a post-only order take
    liquidity is still refused as `AmendRefusal::WouldTakeLiquidity`.
  - A refusal reserves nothing and uses no order id, as any other refusal on arrival.

- **An opt-in queue model for a simulated resting limit order** (`rustrade-execution`, #1207).
  A resting order fills as if it were first in line at its price, however much was displayed
  there when it joined. `MockExecutionConfig::resting_queue` selects `QueueModel::Ignored`, the
  default and no change, or `QueueModel::Displayed`, which sets the size displayed at the touch
  ahead of an order that joins there, and fills it only from the volume that trades beyond it. It
  is set apart from `resting_fill` and `resting_liquidity`, and combines with each: an unlimited
  volume cap with the queue on is meaningful.
  - **The quantity ahead** is the displayed size for an order at the touch, and none for one
    better than it. It is not known for an order behind the touch, one whose feed gives no size,
    a seeded one, or one placed while the instrument is halted or
    its session closed, and such an order is judged by `resting_fill` and `resting_liquidity` as
    before. An order is not promoted to a known queue when the book later moves to it, and only
    the touch is read. For an order whose queue is known, a print at its limit is judged by the
    queue whatever `resting_fill` says: `Touch` and `TradeThrough` no longer differ for it, and
    `resting_fill` governs only the orders whose queue is unknown, and bars.
  - **A trade print at the order's price** spends the quantity ahead first, and the order fills
    only from what is left, shared by this account's orders at the price in the order they
    joined. A print through its price fills it. A fall in the displayed size caps the quantity
    ahead at the new size, the level leaving the touch or a print through the price clears it,
    and an amend that loses the order's priority starts again from the book. A print at the
    price that says no size fills nothing and spends nothing, and warns, rate-limited. A bar is
    judged as before.
  - **What it changes.** On a feed with only a book it changes no fills, as long as its snapshots
    carry no last price: a last price beside a one-sided book can fill an order under
    `resting_fill` without the queue, and does not fill one with a known queue. On a feed with a
    book and trades it adds the fills prints give, since without the queue a print is evidence only
    on a feed with no book. A driver must deliver a print before the book update it belongs to: the
    other order counts what traded twice. It cannot see hidden liquidity, or how this account's
    own orders at one level stand to one another beyond the order they joined in.
  - `RestingOrder` gains `queue_ahead`, which a venue snapshot carries when the queue is known
    and leaves out when it is not, so older snapshots restore as they were.

- **An opt-in volume cap on a simulated resting limit order, with partial fills**
  (`rustrade-execution`, `rustrade`, #1206). A resting order fills its whole remainder when the
  market reaches it, however little traded. `MockExecutionConfig::resting_liquidity` selects
  `RestingLiquidity::Unlimited`, the default and no change, or `RestingLiquidity::Capped {
  bar_share }`, under which a reached order fills at most what traded and keeps resting:
  - **A trade print** gives the order its `MarketTrade::size`, and **a bar** a `bar_share` of
    its `MarketBar::volume`, for both sides together as one pool. The orders it reaches share
    the pool and spend it once per observation, best price first within a side, and across the
    two sides by whichever side's next order joined its queue earlier. `BarShare` is above zero
    and at most one, checked when built and when deserialised.
  - **Each part is reported as it happens**, as a trade and the order's new `Open` state carrying
    its filled quantity. The order keeps its place in its queue, and what it holds is the
    remainder alone. A part is rounded down to the instrument's quantity step where its order
    rules set one, and an order given less than a step is not filled. A fill of exactly the
    remainder ends the order as filled, with no `avg_price` after more than one fill.
  - **A book is never capped**, whatever the setting, so a feed with a book fills a resting order
    whole when its book reaches it. A print or bar with no size fills uncapped and warns,
    rate-limited. Under the cap, a last price no print or bar of the observation traded at
    fills nothing: otherwise a part-filled order would fill the rest on the next quote.
  - `MarketBar` gains `volume: Option<Decimal>` (`with_volume`), read off a `Candle`'s volume
    by `rustrade`'s `DataKind` implementation, and `MarketTrade`, a print's price and optional
    size, is new.

- **`OccSymbol`, an option contract's OCC symbol** (`rustrade-instrument`, #1202). It spells a
  contract's root, expiration date, call or put, and strike as `SPY261218C00600000`, and reads
  one back. `OccSymbol::new` refuses what the symbol cannot carry: a root that is empty, longer
  than six characters or holds anything but printable ASCII (whitespace included), an
  expiration outside 2000–2099, or a strike that is
  not positive, finer than a thousandth, or 100,000 or more. `OccSymbol::parse` (and `FromStr`)
  reads the unpadded spelling and the padded one, where the root is padded with spaces to six
  characters. `Display` writes the unpadded spelling and `padded()` the padded one. The
  expiration is a calendar date (`jiff::civil::Date`): a caller holding an expiry instant
  converts it in the time zone it means. It serialises as the unpadded string. The Alpaca
  client, and the London Strategic Edge and Massive connectors, now read and write their
  symbols through it, which changes a few edge cases:
  - Alpaca treats a symbol as an option contract only when it names a real date and a positive
    strike, in any letter case: `aapl250620c00200000` is now an option order, while an OCC-shaped
    symbol with month 13 is no longer looked up as an option contract.
  - `lse::options::rest_symbol` also takes a padded ticker, and an option row whose ticker is
    not an OSI symbol fails to decode with the reason.
  - A Massive or London Strategic Edge option instrument whose root is longer than six
    characters, or whose expiry falls outside 2000–2099, has no symbol, as one whose strike
    cannot be spelled already had none.
  - On their streams, a symbol counts as an option contract only when its root is upper-case
    printable ASCII of at most six characters, its `YYMMDD` names a real date and its strike is
    positive; a padded symbol now counts too.

- **An expired order says why** (`rustrade-execution`, `rustrade`, #1183). `Expired` gains
  `reason: Option<EndReason>`, `None` where the venue gave none (Alpaca and IBKR never do).
  `EndReason` is `#[non_exhaustive]`: `TimeInForceElapsed`, `InstrumentExpired`,
  `ImmediateUnfilled`, `InsufficientLiquidity`, `OutsideExecutionRange`, `QuoteNotionalLimit`,
  `AmendedToFilled`, `SelfTradePrevention`, `LinkedOrderTriggered`, `LinkedOrderExpired`,
  `RejectedOnRelease`, `ExchangeCancelled`, `RunEnded` (the simulated venue's data ended first), and
  `Other(String)` for a reason a venue sent that has no variant. A state saved without the field
  reads as `None`. Each variant's rustdoc says who reports it. `Cancelled` carries the same type
  (#1195, below).
  - The simulated venue sets it: `TimeInForceElapsed` for an order's own deadline (a
    good-till-date time, a session close, or one already past on arrival), `InstrumentExpired`
    for an option's expiry, `OutsideExecutionRange` for a taker the execution range stopped,
    `AmendedToFilled` for an amend down to the fill, and `RunEnded` for an order still held when
    the data ends. By default it still reports an IOC or FOK remainder as `Cancelled`, where
    Binance reports it as expired; `MockExecutionConfig::immediate_remainder` selects the Binance
    ending (#1196).
  - The Binance spot and margin clients read it from the account stream's `eR`, and the spot REST
    order lookups, placement answers and cancel-replace legs from `expiryReason`. The status
    `EXPIRED_IN_MATCH` is `SelfTradePrevention`, from the status alone: Binance sends no reason
    with it. An unknown code is `Other` with the code as sent, warned about on its first
    occurrence and every 1000th. Margin REST reads none: the SDK's margin models have no such
    field. A malformed `eR` costs the reason alone, never the report.

- **A cancelled order says why** (`rustrade-execution`, `rustrade`, #1195). `Cancelled` gains
  `reason: Option<EndReason>`, the type `Expired` carries, since venues disagree on which of the
  two a cause ends an order as (a self-trade prevention, a liquidation, a linked order, an
  immediate-or-cancel remainder). `InactiveOrderState::end_reason` reads the reason of either.
  `EndReason::Requested` is a cancel the account asked for; any other reason is the venue's own
  cancel; `None` says no cause was named. A state saved without the field reads as `None`.
  `EndReason` gains `Requested`, `DeadMansSwitch`, `InsufficientFunds`, `Liquidation`,
  `ReduceOnlyWouldIncrease`, `OpenInterestCap`, `Delisted`, `VaultWithdrawal`, `CorporateAction`,
  `PostOnlyWouldTake` and `Unpriceable`; `LinkedOrderTriggered` also covers a take-profit and
  stop-loss pair whose other order filled.
  - Every client's answer to its own cancel request, and the engine's answer to a cancel of an
    open it never sent, is `Requested`.
  - Hyperliquid: `canceled` is `Requested`, and each cause it reports as a status has its reason
    (`scheduledCancel`, `marginCanceled`, `selfTradeCanceled`, `reduceOnlyCanceled`,
    `siblingFilledCanceled`, `delistedCanceled`, `liquidatedCanceled`,
    `openInterestCapCanceled`, `vaultWithdrawalCanceled`); another status ending in `Canceled`
    is `Other` with the status as sent.
  - Binance spot: `CANCELED` from the account stream or a lookup is `Requested`, as Binance
    documents it. Binance margin's has no reason: how a forced liquidation ends a margin
    account's orders is not documented.
  - IBKR: `Cancelled` is `Requested` when this client sent the cancel, else no reason.
  - Alpaca: `canceled` from the stream or a lookup is `Requested` for an order this client (any
    clone of it) asked Alpaca to cancel, and has no reason otherwise, since Alpaca reports it for
    its own actions and another session's as well as this client's. The client remembers its
    last 8,192 cancel requests, each recorded before the request is sent, so a `canceled` that
    arrives before the request's answer is read too. `replaced` has no reason.
  - The simulated venue: `Requested` for a cancel and for the order an amend replaced,
    `PostOnlyWouldTake`, `InsufficientFunds` for a fill the account can no longer afford,
    `Unpriceable` for a held order the market can no longer price, `Liquidation`,
    `CorporateAction` for a split's cancels, and `ExchangeCancelled` for the orders on an option it
    sells out before expiry. An immediate-or-cancel remainder ended as `Cancelled` has no reason,
    as Alpaca and IBKR report it.

- **A simulated venue can end an immediate remainder as expired** (`rustrade-execution`, #1196).
  The new `MockExecutionConfig::immediate_remainder` (`ImmediateRemainder`, with
  `with_immediate_remainder`) says how the venue ends the part of an order that was asked to
  trade now and could not. `Cancelled`, the default, is today's behaviour, as Alpaca and IBKR
  report it. `Expired` is Binance spot's: the order's last state is `Expired`, with
  `EndReason::ImmediateUnfilled` for an immediate-or-cancel or fill-or-kill limit order's
  unfilled part (not marketable on arrival, a partial fill, a fill-or-kill the book was too thin
  for) and `EndReason::InsufficientLiquidity` for a market order's leftover the book had no
  size for. It applies on arrival and to a market order held for the next bar or for a fresh
  market, including one a bar with nothing traded in it drops. Fills, balances, reservations and
  the order of the events are the same under both settings; the order's last state differs, so a
  later cancel of it is answered `OrderAlreadyExpired` rather than `OrderAlreadyCancelled`. A
  `post_only` order that would have taken liquidity, a cancel, and an order a liquidation cancels
  stay `Cancelled`. Binance documents that it expires a market order's leftover but not with which
  reason, and Binance's testnet books are too deep to exhaust, so the market-order reason is the
  closest one Binance names, unconfirmed.

- **Reference-price bands in the simulated venue** (`rustrade-execution`, `rustrade`). A venue
  such as Binance spot bounds orders and trades by a band around a reference price it works out
  itself. `OrderRules::reference_band` (`ReferenceBand`) holds it: an entry band and an execution
  range, each a pair of multipliers per side, and where the reference comes from
  (`ReferenceSource::TradeMean { window }`, a plain mean of trade prices, or `Reported` only).
  A `SimulatedVenue` given these rules:
  - refuses an order, or an amend repricing one, whose limit price is outside the entry band, with
    `ApiError::OutsidePriceBand`. Both sides are bounded;
  - expires a taker that would trade outside the execution range (`Expired`, nothing traded),
    whether it arrives, is released from a hold, or is a held limit order released into a crossed
    market. An amend that would make an order take liquidity outside the range is refused;
  - enforces neither band while the instrument has no reference, as Binance does.

  The reference is the one the feed reports (`MarketObservation::reference`, a
  `VenueReferencePrice`), else the mean of the trades observed (`MarketObservation::trade`)
  over the window, trades sharing a timestamp each counted. A reported reference replaces the mean
  for good. `VenueMarketUpdate` gains `trade` and `reference`, both `None` by default.
  The `DataKind` implementation reports each public trade the state takes, so `SimRunner` and the
  paper venues average trades with no further setup. `OrderRules::check_reference_band` checks the
  entry band for a caller that holds a reference price. Rules a venue cannot enforce (a
  multiplier that is not positive, a side whose low end is above its high end, an empty or
  overlong window)
  are refused at build with `InvalidOrderRules::ReferenceBand`.

  `BinanceSpot::load_rules_with_reference_bands` loads Binance's bands for a simulated venue: the
  entry band from `PERCENT_PRICE_BY_SIDE` (or `PERCENT_PRICE`), the execution range from
  `GET /api/v3/executionRules`, and the reference's source from
  `GET /api/v3/referencePrice/calculation`: the matching engine's trade mean over its buckets, or
  only as reported for a reference set outside it. A symbol with no reference price keeps the
  trade mean over the filter's `avgPriceMins` for its entry band, where Binance takes the
  volume-weighted average, and has no execution range. It costs one request more than
  `load_rules`, plus one per symbol, so it stays out of `load_rules`.

- **London Strategic Edge: the Kalshi prediction market** (`rustrade-data`, `lse`).
  `LseMarketCode::Kalshi` names the market the provider now lists as `kalshi`, under a paid tier.
  A contract's symbol (`ACPI-22-B3.5`) passes through `rest_symbol_for` unchanged, and
  `quote_asset` gives it US dollars.
  The provider documents no price unit for the market, so check whether a price is in dollars or
  cents before valuing a position on it. **The retrieved data is not redistributable**, and use by
  or for an organisation needs the provider's licence: <https://londonstrategicedge.com/licence>,
  <https://londonstrategicedge.com/terms>.

- **Implied volatility seeded from a guess** (`rustrade-pricing`). The new
  `implied_volatility_seeded` takes a guess, such as a neighbouring strike's implied volatility or
  the previous snapshot's, brackets the answer around it (`ImpliedVolatilityConfig::seed_half_width`,
  5% either side by default), and moves the bracket in growing steps when the guess misses. A close
  guess costs fewer model prices than `implied_volatility`, since a bracket that holds the answer
  needs neither the floor nor a bracket top priced; where the model's price may be flat near the
  bracket's lower end, the floor is still checked. The errors are `implied_volatility`'s, and a
  search that does not converge falls back to it. The answer matches the unseeded one within the
  tolerances, not bit for bit, and is deterministic for the same guess. A guess that is not finite
  and positive is refused with the new `ImpliedVolatilityError::InvalidGuess`. The rustdoc shows
  how to seed a chain strike by strike.

- **IBKR amends a working order in place** (`rustrade-execution`, feature `ibkr`). `IbkrClient`
  now declares and carries amends through IB's modify, sent under the order's IB order id: the
  price, the total quantity (up or down) and the trigger price, several at once. The order keeps
  its IB order id; its place in the queue is the routed exchange's rule, so it is declared
  unknown. IB sends no answer of its own to a modify, so the client takes the order sent back with
  the amended values and a validated status as made, an error naming the order as refused (the
  order unchanged), and silence for 10 seconds, a lost connection or a hold notice (399, 404) as
  unknown, for the manager's lookup to settle. IB sends an amend that reaches it while it still
  processes an earlier one back with its requested terms and `PendingSubmit` before validating
  it, and may then refuse it: such terms are never taken as the order's, by the amend's answer,
  the account stream or `fetch_open_orders` (which reports the terms held), and
  `fetch_order_status` reports such an order `Unknown`, so the lookup asks again. IB's 104,
  "Can't modify a filled order", which IB also sends for a cancelled order, is
  `ApiError::OrderNotLive`. Trailing stops are refused unsent
  (`AmendRefusal::NotOnKind`), since the order would be sent again with the stop it was placed
  with while IB has since trailed it. Only the API client that placed an order can modify it, and
  a field set on the order by hand in TWS is not carried by the amend.

- **Binance spot amends a resting order's quantity in place** (`rustrade-execution`, feature
  `binance`). `BinanceSpot` now declares and carries amends through Binance's keep-priority amend
  (`order.amend.keepPriority`): an order's total quantity can be lowered, nothing else, and the
  order keeps its order id, its client order id and its place in the queue. What Binance would
  refuse is refused before sending: a raise, a price or trigger change, a symbol whose
  `exchangeInfo` says it takes no amend, and, with the symbol's rules enforced, a new quantity off
  the lot step or under the minimum notional, which Binance checks on an amend as on an open.
  Binance's limit on amends per order is left to Binance. An amend a fill overtook, down to what has
  filled, is made by Binance and ends the order. Binance margin has no amend and still refuses every
  one.

- **Per-instrument amend rules, enforced by the simulated venue** (`rustrade-execution`). The new
  `OrderRules::amend` (`AmendRule`: `Any` by default, `AtMost(n)` per order, or `Refused`) says
  which amends an instrument's orders take. `BinanceSpot::load_rules` and `BinanceMargin::load_rules`
  now fill it from the symbol's `amendAllowed` and `MAX_NUM_ORDER_AMENDS` filter, so a simulated
  venue given those rules (`MockExecutionConfig::with_order_rules_from`) refuses what Binance
  refuses: every amend on a symbol that takes none (`AmendRefusal::Venue`, unsent, as the live
  client refuses it), and the amend past an order's limit (`OrderError::Rejected`, as Binance
  answers it). The venue counts each order's amends that it made: a refused amend and a change
  through `SimulatedVenue::modify_externally` take none of the limit, and the count carries over
  when an amend gives the order a new venue order id. The live client still leaves the count to
  Binance. Rules serialized without the field read as `Any`, so a config written before this
  release loads unchanged, and rules serialize the field from now on (`"amend": "any"`). Rules
  freshly loaded from Binance now carry the symbol's amend rule, so a simulated venue fed them
  refuses amends it used to make.

- **The simulated venue can stop trading outside an instrument's session** (`rustrade-execution`,
  `rustrade`; **breaking**). A venue read only its calendar's closes, for day orders' deadlines,
  so it matched every order at every hour: an order sent after the close, or one resting
  overnight, filled on after-hours data that a live venue would hold until the next open. The
  calendar's opens are now read too, under the new `ClosedSessionPolicy`, set beside each calendar
  in the new `SessionConfig`. Under `Off`, the default, nothing changes. Under `Hold`, `HoldLimits`
  and `Reject`, nothing matches outside `[open, close]` (the close included, as for day orders):
  `Hold` holds a market order and rests a limit order uncrossed until the session opens,
  `HoldLimits` does the same with a limit order but refuses a market order (as Alpaca does for
  options outside market hours), and `Reject` refuses new orders and amends. Under the two hold
  policies an immediate-or-cancel or fill-or-kill order is refused, and an order that arrived
  while closed cannot be amended until the session opens (a live broker refuses to replace an
  order it has queued); the new `RestingOrder::queued_until` records that, and snapshots keep it.
  Cancels always pass. Refusals are `ApiError::NotTrading` with the new
  `VenueTradingState::Closed`. At the open, held orders fill against the first observation in the
  session, never at a price from before it, and until that observation an order arriving waits as
  after a halt resumes; no opening auction is modelled. An observation is judged at its own
  instant, and one carrying a bar by the bar's period, through the new `MarketBar::period`
  (`with_period`; `MarketBar` is now `#[non_exhaustive]`): a bar with a period is in the session
  if any length of it is, so a minute bar ending at the open or beginning at the close is not, and
  one without (every bar `SimRunner` builds from a candle, which carries no interval) is taken as
  in the session. A calendar that cannot place an instant
  trades as if open and logs a warning once per instrument. The new
  `SessionCalendarConfig::Continuous` keeps an instrument trading around the clock, for crypto on a
  venue whose other instruments keep exchange hours. Renamed, with the old names still read from a
  serialised configuration: `MockExecutionConfig::session_close` to `sessions` (now a
  `SessionConfig`; a bare `SessionCalendarConfig` converts into one under `Off`),
  `session_close_overrides` to `session_overrides`, `SessionCloseOverrides` to `SessionOverrides`,
  `with_session_close` to `with_sessions`, `with_session_close_overrides` to
  `with_session_overrides`, and `AssetSource::SessionCloseOverride` to `SessionOverride`.
  `SessionCalendarConfig::calendar` returns an `Option`. `SimulatedVenue::with_session_calendar` and
  `SimVenueOptions::with_session_calendar` take the `ClosedSessionPolicy` for their calendar
  (`SimVenueOptions::session_calendar` now holds the calendar with its policy), and
  `SimulatedVenue::fills_ahead_of` takes the instant the observation will be applied at.

- **The simulated venue holds or refuses orders while an instrument is halted**
  (`rustrade-execution`, `rustrade`; **breaking** at run time). A venue dropped every trading
  status its feed carried, so a backtest filled orders straight through a halt, at quotes nobody
  could trade at. A venue now keeps each instrument's `VenueTradingState` (`Trading`, `Halted`,
  `Paused`, `QuoteOnly`), reported through the new `MarketObservation::trading`; `SimRunner` and
  the paper venues fill it from each `TradingStatus` event, `Unknown` keeps the last state, and an
  instrument with no status reported trades. While it is not trading nothing on it matches, and
  the new `MockExecutionConfig::halt_policy` decides what arriving orders do: `HaltPolicy::Hold`
  (the default, as US equity venues and Alpaca do) holds a market order, rests a limit order
  uncrossed, makes an amend without trading, and refuses an immediate-or-cancel or fill-or-kill
  order; `HaltPolicy::Reject` (as Binance spot does) refuses new orders and amends. Cancels
  always pass, and refusals use the new `ApiError::NotTrading`. The venue matches only data
  observed after the resume, and models no reopening auction: held market orders fill at the first
  observation after it, resting limit orders at their limits. `VenueMarketUpdate` gains a
  `trading` method, `None` by default. A backtest whose feed carries trading statuses now holds
  orders through the halts it reports.

- **The simulated venue never fills an order beyond the instrument's price band**
  (`rustrade-execution`, `rustrade`; **breaking** at run time). A venue dropped every price band
  its feed carried, so a backtest could fill a market order at a quote outside a Limit Up-Limit
  Down band, where no one can trade. A venue now keeps each instrument's `VenuePriceBand`, reported
  through the new `MarketObservation::band`; `SimRunner` and the paper venues fill it from each
  `PriceBand` event. An observation that reports no band leaves the last one standing, across a
  feed gap or overnight; a band with neither side removes it; and an instrument whose feed never
  reported a band has none. A buy never fills above the band's upper limit, nor a sell below its lower one, whether
  it arrives, rests, is released after being held, or is amended, and slippage never moves a fill
  past it. A market order trades as if the band's limit were its own: what cannot fill within the
  band is cancelled. The new `MockExecutionConfig::band_policy` decides what an order priced
  through the band does: `BandPolicy::Clip` (the default, as a broker's client sees an order the
  exchange slid to the band) accepts it with its limit unchanged, and a resting one fills at the
  band's limit where that is better than its own; `BandPolicy::Reject` refuses a limit order or a
  repricing amend through the band with the new `ApiError::OutsidePriceBand`. A split restates the
  band. Bands a venue computes itself, such as Binance's `PERCENT_PRICE_BY_SIDE`, are not modelled.
  `VenueMarketUpdate` gains a `band` method, `None` by default. A backtest whose feed carries price
  bands now trades within them.

- **Alpaca reports the fills of orders it placed itself as `TradeOrigin::Liquidation`**
  (`rustrade-execution`; **breaking** at run time). Alpaca sells an in-the-money option the account
  cannot exercise before the close of its expiry day, and that sale's fill was reported as an
  ordinary `Order`, so a program could not tell it from its own trade, while the simulated venue
  reports the same sale as a liquidation. Alpaca marks such an order `origin: "broker"` on its REST
  order endpoints, not on its `trade_updates` stream, and does not document the field; the
  client reads it where it appears, and any other value reads as an ordinary order. The account
  stream reads the order of a fill this client did not place (one `GET /v2/orders/{id}` per
  order, holding that order's events for at most five seconds), while its own orders' fills cost
  no request. `fetch_trades` and the stream's fill recovery join the other fills to one listing
  of the account's orders over those fills' span. `fetch_trades` now fails when that listing
  fails, rather than report fills without their origin, and returns `resume` where a listing
  that stops short left off, or fails with `Truncated` when that listing stops at or before the
  span's start.

- **A benchmark of shared-socket routing** (`rustrade-data`, `benches/shared_routing`). It times
  the Alpaca, Massive and London Strategic Edge shared connections' read of a frame, which runs
  in one task for every stream on the socket, next to a stream's own parse of the same frame. It
  needs the `alpaca`, `lse` and `massive` features.

- **The engine reports where each cash flow went, and what it did to carry** (`rustrade`;
  **breaking**). A cash flow's outcome was logged and dropped, so a program could not tell whether a
  venue's charge reached a position's carry or why it did not, and flows from before the session
  (those a restart re-reads to rebuild a restored position's carry) were logged only at DEBUG.
  `EngineState::update_from_account` now returns it in the new `AccountEventApplied::cash_flow`
  (renamed below), a `CashFlowRouted`: `Instrument { instrument, carry }` with the `CarryUpdate` for
  a flow routed to an instrument (`Applied` included), or `Account` for one that named no instrument
  and that the strategy did not attribute. `Engine::update_from_account_stream` therefore returns
  `UpdateFromAccountOutput::Applied` for a cash flow instead of `None`, and the audit carries the
  new `EngineOutput::CashFlowRouted`, one per cash flow. `CarryUpdate` gains `PartialOrd`, `Ord`,
  `Hash`, `Serialize` and `Deserialize`. Outputs serialised before load with `cash_flow` empty, but
  an audit reader built before this change cannot decode the new `EngineOutput` variant. A caller
  driving the engine by hand calls `Engine::attribute_cash_flow` first, or a flow the strategy would
  have attributed comes back as `Account`.

- **`de_str_with`** (`rustrade-integration`): reads a string wherever the deserializer holds it
  (borrowed, unescaped or owned) and passes it to a mapping that returns a `Result`, for a
  `deserialize_with` function that turns a string into another type without copying it. `de_str`
  is built on it.

### Changed

- **The simulated venue refuses a post-only order the market would fill at once, and the Binance
  and Hyperliquid clients report these refusals as `OpenRefused`** (`rustrade-execution`,
  breaking, #1198).
  - **Simulated venue.** A post-only limit order that crosses the market on arrival is now refused
    with `OrderError::Rejected(ApiError::OpenRefused(OpenRefusal::WouldTakeLiquidity))`, where it
    was accepted and cancelled with `EndReason::PostOnlyWouldTake`, so a backtest that stands in
    for Binance spot or Hyperliquid sees the refusal its live client reports. Set
    `MockExecutionConfig::post_only_crossing` to `PostOnlyCrossing::Cancelled` for the old
    behaviour. A held post-only order that would take when it is released is still cancelled with
    `PostOnlyWouldTake`.
  - **Binance spot and margin.** The `-2010` text "Order would immediately match and take." (a
    `LIMIT_MAKER` order the book would fill at once) is `ApiError::OpenRefused(
    OpenRefusal::WouldTakeLiquidity)`, where it was `ApiError::OrderRejected`. Any other `-2010`
    text classifies as before. The wording was confirmed on spot; margin reads the same
    classifier.
  - **Hyperliquid.** A post-only order that would match (`badAloPxRejected`, or the text "Post only
    order would have immediately matched"), an immediate-or-cancel order that matches nothing
    (`iocCancelRejected`, "Order could not immediately match against any resting orders") and a
    triggered market order with no liquidity (`marketOrderNoLiquidityRejected`, "No liquidity
    available for market order") are `OpenRefused(WouldTakeLiquidity)`, `OpenRefused(
    ImmediateUnfilled)` and `OpenRefused(InsufficientLiquidity)`, where each was
    `ApiError::OrderRejected` carrying the venue's text. The error no longer carries the venue's
    text (a placement answer's is still logged). A caller that matched these as `OrderRejected`
    must match `OpenRefused`.
  - `ApiError::OpenRefused`'s and `OpenRefusal`'s documentation now covers every variant, not
    only the expiry-day cutoff: only that one means a closing order may still be accepted.

- **`MarketObservation::trade_price` is replaced by `trade`** (`rustrade-execution`,
  `rustrade`, #1206, breaking for the unreleased field only). `trade: Option<MarketTrade>`
  carries a print's price and, where the feed says, its size (`with_trade` replaces
  `with_trade_price`), so a size cannot be given without a price. `VenueMarketUpdate::trade_price`
  becomes `trade`, returning the `MarketTrade`; `DataKind`'s reports a trade's amount as its
  size, and a zero amount as no size. `trade_price` was added after 0.24.0 and never released,
  so only code built on `develop` is affected.

- **The simulated venue fills a resting limit order on a trade through its limit, and on a
  bar's low or high** (`rustrade-execution`, breaking for backtest results, #1205). Results
  change for a backtest that rests limit orders on a feed of trades or bars:
  - **A trade print at the limit no longer fills it** by default. On a feed with no book, a
    resting buy fills only on a print below its limit, a sell only on one above it: a trade at
    the limit may have been an order ahead of this one in the queue at that price. The new
    `MockExecutionConfig::resting_fill` setting (`RestingFill`, in `fill`) selects the rule:
    `TradeThrough` (the default) or `Touch`, which fills on a print at the limit as before.
  - **A bar's low or high fills it, replacing its close.** A resting buy is tested against the
    bar's low, a sell against its high, under the same setting, so a bar that dips through the
    limit and closes above it now fills the order. There is no setting for the old close-only
    test. The order still fills at its limit. The exception: on the first bar of a session (from
    `MockExecutionConfig::sessions`) that opens through the limit, an order that rested over the
    gap fills at the open. A bar counts only for orders that joined their queue by the time it
    began, from its `period`, else the venue's previous observation. An order placed during a
    bar is tested against that bar's close, which traded after it arrived. With a
    `VenueLatency` above zero, that includes an order sent on a bar's close, which arrives after
    the next bar began: its low and high count for the order from the bar after.
  - **Unchanged:** a book still fills a resting order at the touch (an offer at a buy's limit),
    under either setting; an order marketable on arrival takes as before; market orders.

- **`Cancelled` is `#[non_exhaustive]`** (`rustrade-execution`, breaking, #1195). It no longer
  derives `Constructor`: build one with `Cancelled::new(id, time_exchange, filled_quantity)`, as
  before, which sets no reason, and `Cancelled::with_reason`; it cannot be built with a struct
  literal, or matched without `..`, outside the crate.

- **`Expired` carries a reason, and the Binance stream reports an expiry as one**
  (`rustrade-execution`, breaking, #1183). `Expired` is `#[non_exhaustive]` and no longer derives `Constructor`: build one
  with `Expired::new(id, time_exchange, filled_quantity)`, as before, which sets no reason, and
  `Expired::with_reason`; it cannot be built with a struct literal, or matched without `..`, outside
  the crate. The Binance spot and margin streams reported an `EXPIRED` execution report (an IOC or
  FOK remainder, an expiry by the venue) and a `TRADE_PREVENTION` one that left nothing to fill
  (self-trade prevention) as `AccountEventKind::OrderCancelled` with a `Cancelled`, though a REST
  lookup of the same order reads `Expired`. They are now an `OrderSnapshot` of the order as
  `Expired`, with its reason. A report too short to describe the order whole is still an
  `OrderCancelled`, with a warning, so the order is not left held live. A consumer that read an
  expiry from `OrderCancelled` must read it from the snapshot. Such a snapshot is not deduplicated
  as an `OrderCancelled` was. By default the simulated venue still ends an IOC or FOK remainder
  as `Cancelled`, so for that ending a backtest and the live Binance stream now differ, where both
  reported it as cancelled before. Setting `MockExecutionConfig::immediate_remainder` to `Expired`
  makes the simulated venue end it as Binance does (#1196).
- **The Alpaca stream reports an expired order as `Expired`** (`rustrade-execution`, breaking,
  #1199). A `trade_updates` event for an order whose status is `expired`, such as a day order at
  the close, was an `AccountEventKind::OrderCancelled` with a `Cancelled`, though a REST read of
  the same order reads `Expired`. It is now an `OrderSnapshot` of the order as `Expired`, with
  what it filled and no reason (Alpaca gives none), stating none of its terms. A payload whose side
  or type cannot be read is still an `OrderCancelled`, with a warning. The stream now ends an order
  by its status, not by the event's name: on paper, Alpaca sent an `expired` event for a crypto
  immediate-or-cancel order that filled nothing while the order said `canceled`, and that stays an
  `OrderCancelled`, as REST reports it. A consumer that read an expiry from `OrderCancelled` must
  read it from the snapshot.

- **The Binance clients' `load_rules` read `PERCENT_PRICE_BY_SIDE`** (`rustrade-execution`,
  `binance`), or the older `PERCENT_PRICE`, into `OrderRules::reference_band`'s entry band,
  measured from the trade mean over the filter's `avgPriceMins`. Neither client checks it before
  sending an order. A `SimulatedVenue` given these rules now refuses an order priced outside the
  band once it has seen a trade in that window, as Binance does.

- **A cancel of an open held behind a `CancelThenOpen` group's cancels is answered without
  reaching the venue** (`rustrade`, #1179). The `ExecutionManager` and `SimRunner` hold a group's
  opens until its cancels are answered, and the engine already shows each held open as in flight.
  A cancel naming one, sent alone or in another group, used to go to the venue, which had never seen
  the order and refused it as unknown, so a group carrying that cancel dropped its opens under
  `DropOpens`. Now the held open leaves its group, is never sent, and the cancel is answered as
  cancelled with nothing filled: the answer carries the order's client order id where the venue's
  identifier goes, and the manager's clock time (the request's own instant in a backtest). A group
  whose cancels name held opens takes their place: its opens wait for whatever those opens waited
  for, as well as for its own cancels, and its own `on_cancel_failure` decides them. A stop moved as
  `[cancel S1] -> [open S2]` and then replaced by an exit as `[cancel S2] -> [open exit]` sends the
  exit once S1's cancel succeeds and drops it if S1's cancel fails (S1 filled), so the exit never
  goes out while S1 may still fill. Such a group is never sent as one venue request. A dropped open's
  `NotPlacedReason::CancelFailed` can now name a cancel from the group whose place it took,
  including one that had already failed before the later group was sent. In a
  backtest, a group without cancels now sends its opens at once, as the `ExecutionManager` does,
  where it used to wait one round trip; the engine never sends such a group.
- **`ibapi` 5.7.0 → 5.8.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`, feature
  `ibkr`, #1169). The changes that reach the compiled code:
  - An order no longer sends `refFuturesConId` 0, since `ibapi`'s `Order::default()` now leaves the
    reference future unset. The field names a reference future, so a stock or option order loses
    nothing.
  - IB's notice 165 ("Historical Market Data Service query message") is a warning in every form. It
    was an error unless it said the data farm connection had succeeded.
  - Placing an order moves `ibapi`'s own order-id counter past the order's ids. `IbkrClient` numbers
    orders from its own counter, so the ids it sends are unchanged.
- **`binance-sdk` 78.3.0 → 80.1.0** (`rustrade-execution`, `binance` feature, #1170). The SDK adds
  futures and portfolio-margin algo-order endpoints and widens some spot response models the clients
  don't use. Its common module is unchanged and its spot and margin modules change only in
  documentation and those models, so the requests the clients send are unchanged.
- **A value rounded onto an order grid comes back at the grid's scale** (`rustrade-execution`).
  `ValueRule::round_down` / `round_up` and `OrderRules::round_quantity_down` / `round_quantity_up`
  returned the input's scale when the value was already on the grid, and the finer of the input's
  and the step's when it moved. A quantity worked out by division, at a `Decimal`'s full scale of
  28, came back with a long tail of zeros, which its string form and anything serialised from it
  carried. The result now has the step's scale without the step's own trailing zeros, whether or
  not the value moved: `0.19000` on a step of `0.05` rounds down to `0.15`, and `7` on a step of
  `0.01` comes back as `7.00`. The value is unchanged, so `==` gives the same answers as before.
  A value with no room for that many decimal places (a large value on a fine step) keeps as many as
  it can hold. With no step, a value still comes back as it is.

- **The Binance clients connect over rustls with a post-quantum key exchange** (`rustrade-execution`,
  `binance` feature). binance-sdk's REST client and its WebSocket used the system OpenSSL, which
  offers the hybrid `X25519MLKEM768` exchange only where that OpenSSL is 3.5 or newer, and never on
  macOS. The clients now hand the SDK a rustls configuration with the aws-lc-rs provider and
  `X25519MLKEM768` first, verified against the system's trust store as before. Binance's REST hosts
  accept it today; a host that does not, or that speaks only TLS 1.2, gets a classical exchange
  without an extra round trip. On a host with no readable CA certificate the clients keep the SDK's
  default TLS and log one error. On Linux the trust store is read once per process, when the first
  client is constructed. REST stays on HTTP/1.1. The margin account stream, which does not connect
  through binance-sdk, keeps the workspace's own WebSocket TLS (post-quantum first from rustls
  0.23.48). OpenSSL stays linked: binance-sdk enables it unconditionally
  for its WebSocket.

- **Alpaca streams decode a trade frame about a third faster** (`rustrade-data`). The trade,
  quote, LULD and status decoders share the change. Each message names its kind in `T`, and the
  decoders read it through a serde internally tagged enum, which copies every other field into a
  buffer before reading the message from that copy, including messages of another kind that are
  then discarded. They now read `T` first, as Alpaca writes it, and decode the message straight
  from the frame or skip it as they read it, buffering only a message whose `T` comes later. On
  stock trade frames, 30–33% less time per frame (1, 10 and 100 trades); the other kinds were not
  timed. What each stream yields from a frame Alpaca sends is unchanged.

- **The Massive shared connection routes a trade faster** (`rustrade-data`). It read the field
  that names a forex quote's pair, which on a stock, option or crypto trade is the price, through
  a reader that buffered every number before discarding it. It now skips a non-string value as it
  reads it: 18–27% less time per message, measured on stock trade frames. What is routed where
  is unchanged.

- **The Alpaca and Massive shared connections split a frame without parsing it twice**
  (`rustrade-data`). They cut each frame into its messages with serde_json's `RawValue`, which since
  serde_json 1.0.157 parses each message's text again after the frame's own parse. Routing took
  38–50% longer per frame. The connections now find the messages from the array's structure alone
  (brackets, commas and where strings end), and each message is still parsed, and so validated, by
  the read that routes it. Routing now takes 39–42% less time per frame than on 1.0.157 (stock trade
  frames of 1, 10 and 100 trades); for Alpaca, the one measured on both, that is less than before
  1.0.157. A message whose brackets balance but which is not valid JSON no longer costs its whole
  frame: it is logged and dropped, and the frame's other messages are routed. A bracket that closes
  nothing or is never closed still costs the frame, or the messages it runs into. The `alpaca`
  feature no longer turns on serde_json's `raw_value`. The Massive streams' own decoding of a frame
  still uses `RawValue`, and stays slower until serde_json fixes it upstream.

- **Hyperliquid streams decode a book or trade frame in about half the time** (`rustrade-data`).
  `HyperliquidBookMessage` and `HyperliquidMessage` named the frame's kind in `channel` and were
  read through a serde internally tagged enum, which copies the whole `data` field (every book
  level, every trade) into a buffer before reading it from that copy. They now read `channel`
  first, as Hyperliquid writes it, decode `data` straight from the frame or skip a frame of
  another channel as they read it, and buffer `data` only when it comes before `channel`. Per
  frame: 45% and 55% less time on a book of 1 and 20 levels a side, 39% and 47% on 1 and 10
  trades. What each stream yields from a frame Hyperliquid sends is unchanged. Three forms the
  derive accepted, none of which Hyperliquid sends, are now refused: a frame written as an array
  (`["l2Book", {..}]`) instead of an object, a `channel` given as a number (a variant index), and
  a repeated `data` in a frame of another channel.

- **`FillsApplied` is renamed `AccountEventApplied`, and `UpdateFromAccountOutput::FillsApplied`
  is renamed `UpdateFromAccountOutput::Applied`** (`rustrade`; **breaking**). Beside the fills'
  closed positions and capped reduce-only fills, the value carries the valued third-asset fee, what
  the event's order report did to its order, and where a cash flow went, so a reader of the old
  name could take it to mean that a fill happened. Only the names change. An output a caller
  serialised under the old variant name still loads; the engine's audit never stored it.

- **`PricingError::OutsideModelRange` carries its reason as `ModelRangeReason`, not text**
  (`rustrade-pricing`; **breaking**). The new `ModelRangeReason` enum (`NonFiniteResult`,
  `UnrepresentableGrid`; `Copy`, non-exhaustive) replaces the `&'static str` field, so a caller
  can match on why the inputs could not be represented, and store a solve's outcome and read it
  back by variant. Its `Display` gives the same text as before, so error messages are unchanged.
  To migrate, match on `ModelRangeReason` instead of comparing the string, or call
  `reason.to_string()`.

- **Two hedging position seeds on one instrument may no longer name the same entering order**
  (`rustrade`; **breaking**). `EngineStateBuilder::try_build` refuses them with the new
  `PositionSeedError::DuplicateOrder`, inside `EngineStateBuildError::Position` (see the entry
  below), and `build` panics, as for the other seed errors. Before, they were accepted, and a
  charge on that order's loan matched both positions and was left out as
  `CarryUpdate::SeveralOpen` at the first charge, possibly hours into a session. The same order on
  two instruments is still accepted. Positions restored from a checkpoint are not refused: a live
  hedging engine can itself list one order in two open positions, when a late fill it can no
  longer route opens a position of its own.

- **A starting balance for an asset the instruments do not include is an error, not a panic**
  (`rustrade`; **breaking**). `EngineStateBuilder::try_build` panicked on a balance whose exchange
  asset the `IndexedInstruments` do not index, and so did `SystemBuilder::build`, though it
  returns a `Result`. `try_build` now returns the new `EngineStateBuildError`:
  `UnknownBalanceAsset` for such a balance, and `Position` wrapping the `PositionSeedError` it
  returned before for an invalid seed or restored position. `RustradeError::PositionSeed` is
  renamed `RustradeError::EngineStateBuild` and holds an `EngineStateBuildError`, so
  `SystemBuilder::build` returns the balance case too. `EngineStateBuilder::build` still panics on
  either. To migrate, match `EngineStateBuildError::Position(error)` where you matched a
  `PositionSeedError` from `try_build`, and convert your own error type from
  `EngineStateBuildError` where it converted from `PositionSeedError`. The serialised form of the
  `RustradeError` variant changes with it, from `{"PositionSeed": ..}` to
  `{"EngineStateBuild": {"Position": ..}}`.

- **Expiry handling for an exchange none of the instruments trades on is an error, not a
  warning** (`rustrade`; **breaking** at run time). `EngineStateBuilder::expiry_handling` and
  `SystemBuilder::expiry_handling` naming such an exchange were ignored at build, with a warning,
  so naming the wrong exchange left the intended instruments on the default. `try_build` now refuses
  it as the new `EngineStateBuildError::UnknownExpiryExchange`, `SystemBuilder::build` returns it
  as `RustradeError::EngineStateBuild`, and `EngineStateBuilder::build` panics. Only the first
  fault is reported: balances are checked first, then expiry handling, then positions. To
  migrate, name an exchange the `IndexedInstruments` trade on, or remove the call. The new variant
  needs no code change where `EngineStateBuildError` is matched, since it is `#[non_exhaustive]`.

### Fixed

- **An Alpaca cancel answered with a server error is reported as an unknown outcome**
  (`rustrade-execution`, feature `alpaca`, #1214; **breaking**). A 5xx to `cancel_order` was
  reported as `OrderError::Rejected(ApiError::OrderRejected(..))`, which reads as the cancel
  refused and the order still working. Alpaca may have carried the cancel out before it failed,
  so it is now `OrderError::Connectivity`, as a failure in transport is. Only a refusal (a 4xx, a
  redirect, a 429 on every attempt) is `Rejected`. The engine now keeps such an order's cancel in
  flight, rather than returning it to open, until the execution manager's lookup settles it or
  the in-flight deadline flags it; a caller that treated a 5xx cancel as refused must look the
  order up instead.

- **A fill that arrives before an order's placement answer reaches the order's position when
  that answer ends the order part filled** (`rustrade`, #1208). An immediate-or-cancel order can
  come back from its placement already `Expired` (Binance, Alpaca) or `Cancelled` (Alpaca, IBKR)
  with part filled. A fill for it that the account stream delivered first was held for the
  placement answer and then never applied, because only an answer reporting the order `Open` or
  fully filled released it: the balance moved but the position never opened. Such an answer now
  releases it too.

- **The weekly Alpaca live tests run when GitHub starts their schedule after the close** (CI,
  #1194). GitHub was starting the `Alpaca Weekly` run about 15 to 17 hours after its cron, after
  the US close, and its waits covered only about 11 hours, so the run failed without testing. It
  now waits up to about 22 hours, so a run that starts after one day's close tests at the next
  day's open, when the next day is a trading day.
- **SEC EDGAR earnings releases filed before mid-2014 no longer fail the whole request**
  (`rustrade-data`, feature `sec-edgar`, #1164). `SecEdgarClient::earnings_releases` read each
  release's acceptance time from its filing header page, which SEC now answers with 404 for
  filings before about June 2014, so one old release failed every release of the symbol. The
  acceptance time now comes from the company's filing index, which gives the same instant in UTC,
  so the call no longer requests one page per release. Release dates, timings and `known_at` are
  unchanged.
- **Alpaca's answer to a request on a filled order now says it filled** (`rustrade-execution`,
  feature `alpaca`; **breaking**). Alpaca answers a cancel of an order that has already ended with a
  422 naming its status (`order is already in "filled" state`), and every 422 containing "already"
  was mapped to `ApiError::OrderAlreadyCancelled`, so a filled order was reported cancelled. The
  status is now read: `filled` maps to `OrderAlreadyFullyFilled`, `canceled` to
  `OrderAlreadyCancelled`, `expired` to `OrderAlreadyExpired`, and any other status to
  `OrderNotLive`, which says to look the order up. Any other 422 on a cancel, which Alpaca documents
  as the order no longer cancelable, is `OrderNotLive` too, never a refusal that would read as the
  order still live. On any other request, a 422 that names no status is now a refusal on a business
  rule (`OrderRejected`, or `BalanceInsufficient` when it says "insufficient"). Alpaca answers a
  repeated cancel of a cancelled order with success, so `OrderAlreadyCancelled` now comes only from
  a 422 that names `canceled`.
- **`SimulatedVenue::fills_ahead_of` answers `false` when the instant reaches the deadline of every
  held order** (`rustrade-execution`). `apply_market` retires the orders an instant expires before
  it releases those held for the next bar: an order whose deadline it reaches, and every order on an
  option expired at it. `fills_ahead_of` checked only that some order was held, so a bar at the
  deadline of every held order answered `true` and released nothing. The simulation runner then held
  such a bar back behind everything queued at or before its instant, instead of showing it to the
  engine at once. It now asks whether a held order outlives the instant, through the new
  `OpenOrders::holds_past`.

- **`SimulatedVenue::fills_ahead_of` agrees with `apply_market` on an option's bar**
  (`rustrade-execution`). `apply_market` drops an option bar with a price that is not positive, so
  such a bar releases no order held for the next bar, but `fills_ahead_of` judged the bar as given
  and answered `true`. The simulation runner then held such a bar back behind everything queued
  at or before its instant, as it holds a bar that released a fill, instead of showing it to the
  engine at once. Both now judge the same observation.

- **`de_str` reads a string wherever the deserializer holds it** (`rustrade-integration`). It,
  and the timestamp readers built on it (`de_str_u64_epoch_ms_as_timestamp`,
  `de_str_f64_epoch_ms_as_timestamp`), along with `de_str_decimal_epoch_s_as_timestamp`, read the
  string only as text borrowed from the input. So a value written with a JSON escape (`"45\u0030"`)
  failed, and so did every value read from a `serde_json::Value` or from a reader. They now parse
  the string in place, still without copying it, whether it is borrowed, unescaped or owned, and
  a string borrowed from the input decodes as fast as before. A value that is not a string is
  refused as before.

- **Alpaca streams accept a symbol written with a JSON escape** (`rustrade-data`). The trade,
  quote, LULD and status decoders read a message's symbol (`S`) only as text borrowed from the
  frame, so a symbol holding an escape (`"BTC\/USD"`) failed the stream's whole frame, while the
  shared connection unescapes it and routes the message to that stream. They now read it as the
  connection does, and yield the message.

- **Coinbase and Binance streams read a market name written with a JSON escape** (`rustrade-data`).
  The Coinbase trade decoder read its `product_id`, and the Binance trade, L1 and L2 book decoders
  their `s`, only as text borrowed from the frame, so a name holding an escape failed the message,
  and so did one read from a `serde_json::Value` or a reader. They now read it through
  `de_str_with`.

- **Bybit and OKX streams, the Bitmex and Bybit exchange names, and the Alpaca auth answer read
  text written with a JSON escape** (`rustrade-data`). Each read a string only as text borrowed
  from the input, so one holding an escape failed: the Bybit message `topic` and the OKX message
  `arg` failed every message of that stream, the `Bitmex` and `Bybit` exchange types failed to
  deserialise (also from a `serde_json::Value` or a reader), and an Alpaca auth `error` whose text
  held an escape was not recognised, so the connection waited out its 10 s auth timeout instead of
  failing with Alpaca's message. They now read the string wherever the deserializer holds it.

- **The Alpaca trading stream's handshake and ThetaData rows read text written with a JSON escape**
  (`rustrade-execution`, `rustrade-data`). The trading stream read its authorization `status` and
  its listening `streams` only as text borrowed from the frame, so an answer holding an escape was
  not recognised and the connection waited out its handshake timeout. A ThetaData row whose field
  name held an escape failed to decode. Each is now read whether or not it holds an escape, and a
  row's plain field names are still borrowed from the line. An Alpaca handshake answer that cannot
  be read (on the trading stream, an authorization or listening answer whose payload cannot be
  read) is now logged at DEBUG instead of dropped silently.

- **A daily accrual finds and counts a cutoff that a daylight-saving gap moved past midnight**
  (`rustrade-execution`). When a gap past local midnight carried a date's cutoff onto the next
  date, `DailyAccrual::next_boundary` searched from its instant's own date and could pass over it,
  and `DailyAccrual::days` counted settlement days from the date the cutoff landed on, not the
  date it belongs to. In `Pacific/Apia`, which skipped Friday 2011-12-30, an
  `AccrualDays::Settlement` accrual on a weekday calendar now finds that Friday's cutoff (at 16:00
  on Saturday the 31st) from Saturday morning, and charges it Friday to Monday, 3 days. On a
  calendar that also trades on Saturdays, Friday's and Saturday's cutoffs fall on that same
  instant, and the one charge covers both dates, Friday to Monday.
  `SessionCalendar::session_close_on` documents that it answers by its instant's own date in that
  case.
- **A finite-difference price's delta and gamma no longer step where the spot crosses a grid node**
  (`rustrade-pricing`; **results change**). `FiniteDifferenceModel` read the spot's value from a
  cubic through the four nearest grid nodes, so the stencil switched as the spot crossed a node and
  delta stepped by about 1e-6 for a one-ulp change in the spot. It now reads price, delta and gamma
  from a natural cubic spline through every node, which keeps all three continuous in the spot. On
  exact option values the read's error is also smaller (delta's about ten times, gamma's two and a
  half to four). Prices and vega and rho change in about the ninth significant digit, delta in the
  sixth, gamma and theta in the fourth, so results pinned to the bit change once. The
  exercise-region shortcut is unchanged.

### Security

- **`serde_json` 1.0.157 at least, for RUSTSEC-2026-0649 and RUSTSEC-2026-0650.** The workspace
  requires `serde_json` 1.0.157 and locks it. In earlier releases, when serde_json's `raw_value`
  feature was on anywhere in the build, crafted input could overflow the stack while parsing a
  `Value`, and several data clients parse a `Value` from a venue's feed. The `alpaca`, `binance`,
  `lse`, `massive` and `thetadata` features turn `raw_value` on, and so does the `hyperliquid`
  feature's dependency tree; the default features do not. A `RawValue` read out of a `Map` also
  skipped validation; this library reads its raw values from text, which that advisory does not
  affect. An application that locks its own dependencies should update `serde_json` too.

- **`Cargo.lock` takes `rustls` 0.23.48, whose TLS connections offer the post-quantum hybrid
  key exchange first.** With 0.23.46 the HTTPS and WebSocket clients built on `reqwest` and
  `tokio-tungstenite` offered X25519MLKEM768 last and sent no key share for it, so a server that
  accepted the X25519 share it was sent settled on a classical exchange, which recorded traffic
  could be decrypted against once quantum computers break it. 0.23.48 offers X25519MLKEM768
  first in every build, and then SECP384R1 ahead of X25519. That reaches the Alpaca clients, the
  data providers' clients, the Hyperliquid market-data stream and the Binance margin account
  stream; Binance's REST and WS-API clients already offered it first through their own rustls
  configuration, and Hyperliquid's execution and historical clients use the Hyperliquid SDK's
  older TLS stack, which this does not change. The hybrid key share makes the ClientHello about
  1.2 KB larger, so a server or middlebox that cannot handle it now fails to connect; an
  application that needs the old order can build its own rustls configuration. The lock file is
  not published with the library: an application that locks its own dependencies takes this with
  `cargo update -p rustls`.

- **`Cargo.lock` takes `pin-project-lite` 0.2.19.** Every release from 0.2.7 to 0.2.18,
  including the locked 0.2.17, is yanked: the macro accepted a `project_replace` together with a
  `PinnedDrop`, which can break the pinning drop guarantee, and accepted a handwritten `Drop`
  beside a `PinnedDrop` disabled by `cfg`, which bypasses its checks. No crate in this workspace
  uses `pin-project-lite` directly; only dependencies do.

## [0.24.0] - 2026-12-03

### Added

- **`SplitHistory`: convert prices and volumes between as-traded and split-adjusted**
  (`rustrade-instrument`, `corporate_action`). Built once from one instrument's splits
  (`from_actions`, each effective at midnight UTC on its date, or `new` with explicit instants), it
  gives the factor a bar at `at` was restated by when its history was adjusted as of `as_of`: the
  product of the ratios of the splits with `at < effective <= as_of`. `unadjust_price` and
  `unadjust_volume` recover as-traded values from a split-adjusted history, and `adjust_price` and
  `adjust_volume` go the other way. Results are unrounded `Decimal`s, so round prices to the tick
  yourself. Building refuses a split without an effective date, two splits on one date, and actions
  for more than one instrument (`SplitHistoryError`).

- **`VERSION`: each crate's version as a constant** (`rustrade`, `rustrade-data`,
  `rustrade-execution`, `rustrade-instrument`, `rustrade-integration`, `rustrade-pricing`). Store
  it beside results a crate computed, such as a saved volatility surface, to tell when the library
  that produced them changed. Your own crate cannot read a dependency's version, so this saves
  copying it by hand. It changes on every release, and a build from a git checkout between
  releases reports the last release's version.

- **`exchange::us_treasury`: Treasury's daily par yield curve** (`rustrade-data`, new feature
  `us-treasury`). `UsTreasuryClient::par_yield_curve(dates)` returns a `ParYieldCurve` for every
  business day Treasury published in the range, from 1990, oldest first: each tenor's yield in
  percent as published (bond-equivalent, constant maturity Treasury rates), with a tenor Treasury
  gave no yield for that day absent, never zero. The client reads Treasury's list of published
  files and fetches only the archive files the range needs, so callers never name a file. A
  `Tenor` is a length parsed from each column's header ("1 Mo", "1.5 Month", "30 Yr"), so a
  maturity Treasury adds later reads without a code change, and two labels for one length are one
  tenor; a column that is not a maturity refuses the file (`UsTreasuryError::HeaderChanged`).
  Each curve carries `known_at`, the end of its date in New York or its fetch time if earlier.
  No account or key; the rates are a work of the US federal government. The client sends a
  `rustrade-data/<version>` User-Agent (Treasury answers a request without one with a 404 page),
  spaces requests one a second by default, does not follow redirects, and does not retry.
- **`exchange::cboe`: VIX-family index history and VX futures from Cboe** (`rustrade-data`, new
  feature `cboe`). **⚠️ Cboe's website terms allow its data for personal non-commercial use only:
  copying or storing it for others, redistributing it, or building a product, service or index
  from it needs Cboe's written consent** (<https://www.cboe.com/terms/>; see the module docs).
  `CboeClient::index_history(&CboeIndex::VIX)` returns an index's whole daily history as
  `IndexDay`s, for the VIX term structure (constants `VIX`, `VIX9D`, `VIX3M`, `VIX6M`, `VIX1Y`) or
  any index Cboe publishes one for, including close-only histories such as `VVIX`.
  `vx_expirations()` returns every VX contract, expired and listed, monthly and weekly, with its
  expiry read from Cboe's final settlement prices and its list of listed contracts, never derived
  from a rule (which gets holiday-moved expiries wrong). `vx_daily(expiry)` returns one contract's
  daily rows as `VxDay`s, from 2013. Cboe writes "no value" as zero in its futures files (a day
  with no trade; every 2013 settlement), so those prices are `None`, never zero. Rows are returned
  as given, without consistency checks. Each row carries `known_at`: the end of its date in New
  York for an index, the end of the next day for a VX row (Cboe revises open interest the next
  day), capped at its fetch time. A missing file (Cboe's file servers answer 403 with an XML
  `AccessDenied` body) is `CboeError::NotFound`, apart from a refusal by Cboe's website
  (`CboeError::Blocked`). The client paces requests one a second by default, does not follow
  redirects, and does not retry.

- **`RequestAllowance`: a request allowance shared across clients and programs, and
  `AlphaVantageClient::with_allowance`** (`rustrade-data`; the client behind the `alpha-vantage`
  feature). `exchange::allowance::RequestAllowance::open(path, limit, window)` allows at most
  `limit` requests in any rolling `window`, counted in a file at a path the caller names. Every
  allowance that opens the file shares the count, in one program or several on the same machine,
  and across restarts. `try_acquire` records a request just before it is sent, and the request
  counts whatever its answer. When there is no room it refuses with `AllowanceError::Exhausted`,
  which says when the next request is allowed. `remaining` and `next_free` read the count. Given
  one, `AlphaVantageClient` counts every request it sends (for a free key, 25 in 24 hours) and fails
  a request without sending it with the new `AlphaVantageError::Allowance`. A client without an
  allowance is unchanged. The file is guarded by an advisory lock on `<path>.lock`, with the file
  replaced whole on each change. A damaged file, or one opened with a window other than the one it
  records, is an error, never read past. Same machine and local file systems only, in a directory
  only the programs sharing the file can write. The count only approximates the provider's, which
  may reset on its own schedule, and requests made with the key outside the file are not seen.

- **`PositionSeed::with_orders_enter`: name the orders behind a seeded position** (`rustrade`).
  A seeded position named no order, so a charge on a loan its opening order took (`CashFlow::loan`,
  such as a Binance `ON_BORROW` charge linked after `BinanceMargin::recall_loans`) was
  `CarryUpdate::LoanOfOtherOrder` and never reached its carry. The orders given here become the
  position's `orders_enter`, each once, so such a charge is applied whenever it is stamped, as
  for a position built from those orders' fills. Because it is applied even when stamped before
  the seed's `time_enter`, carry seeded with `with_carry` or `with_carry_base` must leave those
  charges out. The new `orders_enter` field is `#[serde(default)]`, so a seed saved before it in
  a self-describing format such as JSON still loads, and `from_venue_position` leaves it empty.

- **Timestamp decoding benchmark** (`rustrade-data`, benches only). The new `decode` benchmark
  times reading each timestamp wire format the integrations accept, alone and inside a whole
  trade frame: RFC 3339 with 0, 3, 6 and 9 fractional digits, integer epoch milliseconds, and
  epoch milliseconds sent as strings, integer or decimal. It also times the public reader of
  decimal epoch seconds sent as a string, which no built-in integration uses today, and writing
  one timestamp as RFC 3339. The frames are synthetic, in the documented shapes of Binance, OKX,
  Gate.io and Kraken trade messages.

- **`settle_cancel`: settle a cancel whose outcome is unknown by looking the order up**
  (`rustrade-execution`, `client::unknown_outcome`). For a caller that sends cancels itself,
  outside an `ExecutionManager`. It takes the cancel's answer and returns a `CancelSettlement`:
  `Cancelled`, `EndProven` (the answer says how the order ended), or `Refused` for an answer that
  settles the cancel by itself; for one that leaves unknown whether the order still works (a lost
  answer, or the new `ApiError::OrderNotLive`), the order is looked up by its client order id
  under an `UnknownOutcomeLookup`, giving `Ended` (with its fills), `StillLive` (the cancel not
  made) or `Unresolved`. An order the lookups cannot settle is never taken as cancelled.
  `look_up_cancel` is the lookup alone, returning a `CancelLookup`, and `look_up_order` the loop
  both are built on, public for settling other requests (its `LookupStep` and `LookupEnd` are
  `#[non_exhaustive]`). New `OrderError::is_cancel_outcome_unknown` and
  `OrderError::proves_order_ended` classify a cancel's answer.
- **`ApiError::OrderNotLive` and `OrderError::CancelRefused(CancelRefusal::NotApplied)`**
  (`rustrade-execution`; **breaking** for exhaustive matches, both enums are `#[non_exhaustive]`).
  `OrderNotLive` is a cancel answered "the order is not live" without saying whether it was
  cancelled, filled or expired, or never placed. `CancelRefused(NotApplied)` is a cancel a lookup
  concluded was not made: the venue went on listing the order live.

### Changed

- **The session calendar knows when sessions open, and how much trading time lies in a range**
  (`rustrade-instrument`, `rustrade-execution`, `rustrade`; **breaking**). `SessionCalendar` now
  answers from one required method, `session_on(date)`, which gives that trade date's `Session`:
  its date, open and close instants, and whether it closes early. A session is half-open, `[open,
  close)`. Built on it, and overridable: `session_at(instant)` (`None` between sessions),
  `next_session_after` and `next_open_after` (strictly after), `next_close_after`,
  `sessions_between(start, end)`, `trading_time_between(start, end) -> SignedDuration` (the time
  inside sessions, negated for a range given backwards), and the existing `session_close_on` and
  `closes_early_on`. `max_closure_days` bounds the scans after an instant (400 dates by default).
  `DailyClose` is renamed `DailySession` and takes an open time:
  `DailySession::new(open, close, zone)` returns a `Result` (`DailySessionError`, formerly
  `DailyCloseError`, which gains `ZeroLengthSession` and `EarlyCloseNotAfterOpen`). An open later
  than the close opens the session the evening before its trade date, as a futures session
  does; the session belongs to the date it closes on, so a holiday removes it whole. Serialised,
  `open` is required, so a `{close, zone}` config written before this change fails to load rather
  than gaining an open it did not state. `CalendarError::OutOfRange` is keyed by date
  (`out_of_range(date)`), and gains `NoSessionWithin`, `InvertedRange`, `InvalidSession` (a clock
  change put a session's open at or after its close) and `Inconsistent` (a calendar answered a
  session for another date, or two sessions overlap), with an `invalid_session(date, source)`
  constructor. A calendar implementing the old three methods now implements `session_on` and
  `zone`. A calendar that knows only a range of dates answers `OutOfRange` past it. The scans
  also read the day before an answer's earliest date, in case a clock change moved that day's
  session past midnight, and an `OutOfRange` there counts as no session, so the first known date
  answers. They read the day after only when it could hold the answer, since a session can open
  the evening before its date, and an `OutOfRange` there is answered: on the last known date, an
  instant before its close answers and one at or after it does not. The simulated venue still
  reads only the close: a `SessionCalendarConfig::Daily` needs an open, which a day order does
  not use yet.

- **`Dividend::known_at` documents a fund's schedule declaration** (`rustrade-data`). Some funds
  publish a year's distribution schedule at once, and a provider may give that date as every
  distribution's declaration date: Alpha Vantage does for SPY and IWM. `known_at` then dates the
  dividend's ex-date, not its amount, which was public only shortly before the ex-date, so using
  the amount from `known_at` is look-ahead. The `dividends` module and field docs, `DividendStore`,
  the Alpha Vantage module docs, `AlphaVantageClient::dividends` and the dividends example now say
  so; the caller applies its own rule for when the amount is known. No behaviour change.

- **A simulated venue's latency is two configured legs** (`rustrade-execution`, `rustrade`;
  **breaking**). `MockExecutionConfig::latency_ms`, one round trip in milliseconds that each driver
  halved, is replaced by `latency: VenueLatency`, with a `to_venue` and a `from_venue` leg as
  `std::time::Duration`s. Live venues are often slower one way than the other, and the way in is
  the leg that decides prices and cancel races, so the two are now set separately.
  - Build one with `VenueLatency::new(to_venue, from_venue)`, or with
    `VenueLatency::round_trip(total)` from a round trip measured on one clock. That splits at the
    nanosecond, with any odd nanosecond on `from_venue`, so the legs always add up to `total`. The
    old halving rounded each leg down to a whole millisecond, so an odd `latency_ms` lost a
    millisecond and a `latency_ms` of 1 was a zero round trip. `VenueLatency::ZERO` sets none.
  - `MockExecutionConfig::new(mocked_exchange, initial_state, latency)` takes a `VenueLatency`, and
    `MockExchange::new_market_driven` takes one in place of `latency_ms`.
  - In a stored config, write `"latency": {"to_venue": "PT0.05S", "from_venue": "PT0.05S"}`.
    Durations are written in ISO 8601, and reading also accepts the friendly form (`"50ms"`). A
    negative leg is refused, and a config stored with `latency_ms` no longer loads. To reproduce an
    old backtest's results, set each leg to half its `latency_ms`, rounded down to a whole
    millisecond.
  - A leg longer than the simulated clock's whole range (`jiff::Timestamp::MIN` to `MAX`) is an
    error from `SimExecutionBuilder::add_venue`. A `MockExchange` drives legs of up to a day
    (`MockExchange::MAX_LATENCY_LEG`, well inside tokio's timers): `ExecutionBuilder::add_mock` and
    `add_paper` return an error for a longer one, and the driver's constructors panic. Its
    `latency_ms` field is replaced by a `latency()` getter, so a leg cannot be changed past that
    check once the driver is built.
  - Unchanged: each leg is a fixed delay, every request pays the same `to_venue`, and market data
    has no leg of its own. `VenueLatency`'s rustdoc says what that leaves out.

- **All crates move from `chrono` and `chrono-tz` to `jiff`** (every crate; **breaking**). Instants
  are `jiff::Timestamp`, intervals and windows `jiff::SignedDuration`, calendar fields
  `jiff::civil::{Date, Time}`, and zones `jiff::tz::TimeZone`. No workspace crate depends on
  `chrono` or `chrono-tz` any more; a caller that used `chrono` through our types depends on `jiff`
  instead. Our manifests require jiff 1.0.3 or later, because 1.0.2 refused epoch milliseconds and
  microseconds in the last second of its range, so `epoch_millis` could not read the millisecond
  holding `Timestamp::MAX`. Migration:

  | chrono | jiff |
  |---|---|
  | `DateTime<Utc>` | `Timestamp` |
  | `TimeDelta` | `SignedDuration` |
  | `NaiveDate`, `NaiveTime` | `civil::Date`, `civil::Time` |
  | `chrono_tz::Tz` | `TimeZone` (a value, not `Copy`) |
  | `DateTime::MIN_UTC`, `MAX_UTC` | `Timestamp::MIN`, `Timestamp::MAX` |
  | `Utc::now()` | `Timestamp::now()` |
  | `to_rfc3339()` | `to_string()` |

  - **Range.** jiff's years run from -9999 to 9999, where chrono's ran to ±262,143. A conversion
    that could leave the range now returns `None` or an error instead of a value:
    `split_effective_instant` returns an `Option`, `OptionChainError::ExpirationOutOfRange` is new,
    ThetaData's and Massive's `to_market_data_contract` return an `Option`, and the Databento
    request builder is infallible (an instant always fits, so the old year-9999 refusal is gone).
    A saved snapshot holding chrono's minimum instant (`-262143-01-01T00:00:00Z`) no longer loads:
    jiff reads years from -9999 only, and our "never stated" sentinel is `Timestamp::MIN`.
  - **Serialised and printed times.** An instant is written as RFC 3339 with the shortest
    fraction (`.1Z`, not `.100Z`; `Z`, not `+00:00`), and strings written before still read.
    `Display` and `Debug` of an instant are RFC 3339 and of a duration ISO 8601 (`PT2H`), which
    changes log lines and error messages. `Timestamp` writes epoch milliseconds truncating toward
    zero where chrono floored; the two differ only before 1970. Instrument expiries
    (`epoch_millis`), Alpaca's request bounds, candle bucketing and Hyperliquid's fill spans keep
    flooring.
  - **Time zones come from the bundled database.** Zone names resolve through `jiff`'s compiled-in
    tz database (`rustrade_instrument::zone`: `get`, `new_york`, `name`, `serde_name`,
    `TZDB_VERSION`; `new_york` returns a `&'static TimeZone`), never the host's, so a backtest
    gives the same result on every machine.
    Record `zone::TZDB_VERSION` with your results; `cargo update -p jiff-tzdb` takes a newer one.
    To use other rules, pass your own `TimeZone`. `DailySession` compares, hashes and orders by its
    zone's IANA name.
  - **Breaking signatures.** `DailyAccrual`, `BorrowFeeModel` and `FinancingModel` take a
    `TimeZone` value instead of a generic zone; `DividendStore::new` and `EarningsStore::new` take
    a `TimeZone`, and `zone()` returns `&TimeZone`, as does `SessionCalendar::zone`;
    `IbkrClient::session_zone` returns `Option<&TimeZone>`; `PeriodicMarginInterest::new` and
    `FundingModel::new` take a `SignedDuration`; `SettlementCalendar::is_business_day` and
    `HolidayCalendar::new` take `civil::Date`, `ExpiryAnchor::AtLocalTime` a `civil::Time`;
    `year_fraction` takes `Timestamp`; the IBKR historical request bounds are `Option<Timestamp>`;
    `aggregate_candles`' base interval and the interval fields of its errors are `SignedDuration`; a
    borrow price window above `i64::MAX` milliseconds is refused; Hyperliquid's
    `HistoricalRequest::hourly` and `daily` panic when `days` reaches past `Timestamp::MIN`
    (documented).
  - **Renamed.** The `*_as_datetime_utc` deserialisers in `rustrade-integration` are
    `*_as_timestamp`, `datetime_utc_from_epoch_duration` is `timestamp_from_epoch_duration`, and
    Hyperliquid's `millis_to_datetime` (`rustrade-execution`) is `millis_to_timestamp`.
  - **A local time inside a daylight-saving gap or fold** follows jiff's `compatible` rule, which
    is the rule the earlier gap entry in this section describes.
  - **Engine clock.** The seqlock clock keeps its protocol; its raw instant stores seconds rounded
    down and nanoseconds in `0..1e9`, so a pre-1970 instant orders correctly.
  - **Behaviour that stays.** LSE `from` and `to` bounds keep their 0/3/6/9-digit spelling.

- **ThetaData open interest history is fetched in longer spans** (`rustrade-data`, `thetadata`
  feature). `option_open_interest_history` now sends up to 31 days per request for a whole chain
  (`Expiration::All`), so a calendar month's range is one request, and up to 365 days for a single
  expiration, ThetaData's limit for it. Both were 28 days. A whole chain fetched over several days
  in one request was checked to return the same rows as one request per day.
- **ThetaData option end-of-day history covers up to 365 days per request** (`rustrade-data`,
  `thetadata` feature). `option_end_of_day_history` sent up to 28 days per request; it now sends up
  to 365, for one expiration and for a whole chain alike, so a long range takes fewer requests. The
  Terminal was observed to accept up to 365 days between the start and end dates and to refuse
  more.

- **A local time inside a daylight-saving gap now moves forward by the gap's length**
  (`rustrade-instrument`, `rustrade-execution`; **behaviour change**). `calendar::instant_at_local`,
  which places `DailySession` opens and closes, `DailyAccrual` cutoffs and
  `ExpiryAnchor::AtLocalTime` expiries, reads a local time that never happens with the UTC offset in
  force before the gap, the rule calendars commonly use for a single time. 02:30 on a day New York
  goes from 02:00 EST to 03:00 EDT is now 03:30 EDT, where it was 03:00 EDT, the first local time
  after the gap. A time at the very start of a gap (a skipped midnight) and every time outside a gap
  are placed as before, and a time that happens twice is still taken the first time. A 16:00 New
  York close never falls in a gap; only a configured time inside one moves. On a day a zone skips
  whole (Samoa, 2011-12-30), that day's time lands on the next day's, and each caller passes that
  instant once.
- **A cancel whose outcome is unknown keeps the order in flight and is settled by a lookup**
  (`rustrade`; **behaviour change**). The engine used to put an order back to `Open` on any failed
  cancel. Now a cancel whose answer was lost, or timed out, or said only that the order is not live
  keeps the order `CancelInFlight`. The `ExecutionManager` looks the order up by its client order id
  under its `UnknownOutcomeLookup`, as it does for opens and amends, and answers the cancel again:
  the order's end, fills included, retires it; the venue still listing it live past the grace
  period refuses the cancel (`CancelRefused(NotApplied)`) and puts it back to `Open`; lookups that
  run out leave it in flight for the in-flight deadline to flag (`InFlightOverdue`). A caller that
  re-cancelled on seeing `Open` should watch `InFlightOverdue` instead: a second cancel of an order
  in flight is ignored, and an order left in flight stays `CancelInFlight` until the account stream
  reports how it ended (a live listing only refreshes it). With lookups off
  (`UnknownOutcomeLookup::with_attempts(0)`) every such cancel stays in flight that way. A cancel
  answered with how the order ended (`OrderAlreadyCancelled`, `OrderAlreadyFullyFilled`,
  `OrderAlreadyExpired`) now retires the order instead of restoring it; its fills still arrive as
  trades and are booked to its position. A definite refusal still restores `Open`. A
  `CancelThenOpen` group waits for the settlement of a cancel left unknown before deciding its
  opens, and a cancel the lookup finds cancelled counts as made. A native cancel-replace looks its
  cancel up too, while its open is answered by the venue's own answer, since the venue placed or
  dropped it with the cancel. `InFlightDeadlines::deadline_for` now counts the lookups twice, as it
  counts `request_timeout`, to cover a group's open waiting on its cancel's lookups; for every
  other request the deadline is that much looser than it needs to be. The simulated venue always
  says how an order ended, so backtests never start such a lookup.
- **Binance `-2011` and `-2013`, and Hyperliquid's "Order was never placed, already canceled, or
  filled.", map to `ApiError::OrderNotLive`** (`rustrade-execution`, `binance` and `hyperliquid`
  features; **breaking**). Binance mapped them to `OrderAlreadyCancelled`, though the order may have
  filled; Hyperliquid's was a plain `OrderRejected`. Code matching `-2011` as
  `OrderAlreadyCancelled` should match `OrderNotLive` and look the order up (`settle_cancel`).
- **`UnknownOutcomeLookup` moves to `rustrade-execution`** (`client::unknown_outcome`), so a caller
  holding only a client can use it. It is re-exported at `rustrade::execution::unknown_outcome`, so
  existing imports still work.
- **`binance-sdk` 78.1.0 → 78.3.0** (`rustrade-execution`, `binance` feature, #1100). The SDK adds a
  stock options module and a portfolio-margin endpoint, behind features the clients don't enable.
  Its spot, margin and common modules are unchanged, so the requests the clients send are too.
- **`databento` 0.64.0 → 0.65.0** (`rustrade-data`, `databento` feature, #1102). It moves to DBN
  0.74.0, which fixes reading a record shorter than its type requires: the decoder returns an
  error where it could read past the record's end or panic. No change to this crate's API.
- **`timestamp_from_epoch_duration` (formerly `datetime_utc_from_epoch_duration`) returns an
  `Option`** (`rustrade-integration`; **breaking**). It panicked when the instant was past the
  latest one it could hold; it now returns `None`. Callers that pass a known-good duration can
  `unwrap` it; callers reading venue input should map `None` to an error.
- **`de_str_f64_epoch_s_as_datetime_utc` is renamed `de_str_decimal_epoch_s_as_timestamp`**
  (`rustrade-integration`; **breaking**). It no longer parses through an `f64`: it reads a strict
  decimal string exactly (see Fixed), and the name now says so.

### Fixed

- **The next session close is found when a clock change moved it onto the next date**
  (`rustrade-instrument`). `next_close_after` searched from its instant's own local date, so in a
  zone that skipped a day it could pass over a close that the skip had pushed onto that date:
  in `Pacific/Apia`, at any time on Saturday 2011-12-31 before 16:00 it answered Monday's close,
  not the skipped Friday's at 16:00 that Saturday. The search now starts a day earlier.

- **An American option's finite-difference price no longer jumps where the dividend yield
  crosses zero** (`rustrade-pricing`). `FiniteDifferenceModel` solved each step's early-exercise
  problem exactly only when the yield was non-negative, and floored the values after the step
  otherwise, which converges more slowly. A put's price therefore differed between a yield of
  `-1e-12` and `0` (by about 1.5e-4 on a 30-day at-the-money put with the default grid), and a
  solver for an implied yield, such as a borrow fee, found no root in that gap. Every step is now
  solved exactly: by the in-solve floor where the early-exercise region is one interval, and,
  where it can split in two (a put with `q < r < 0`, a call with `r < q < 0`), by policy iteration
  from that result. All cases give the same discrete solution, so price, delta and rho have no
  seam where the case changes, including across a zero rate. Prices at a negative yield change
  slightly, to the more accurate value. Policy iteration solves the discrete problem exactly
  whenever the step's matrix is an M-matrix, which holds at the volatility the grid is built for
  for any time step `dt` with `dt·|r| < 2`, far coarser than the default grid. The model's rustdoc
  now states how a long time step against a large negative rate limits accuracy in every case.
- **A Databento candle range ending after 2262 or starting before 1677 no longer panics**
  (`rustrade-data`, `databento` feature). `DatabentoHistorical::fetch_candles` and
  `fetch_candles_stream` handed `DatabentoOhlcvParams::time_range` to the Databento client's own
  conversion, which panics outside the nanosecond range of an `i64`. The range is now converted
  here, to the nanosecond, and is sent to Databento whatever its years (a range ending at the
  latest instant panicked before). The Databento client's `chrono` feature is no longer enabled:
  a project that uses its `DateTimeRange` conversions from `chrono` types directly must enable it
  itself.
- **`SimFeedbackLoop` names the cause it can actually have** (`rustrade`). Its message said
  simulated time was not advancing and advised a non-zero `latency_ms`. But the run is abandoned
  whenever `limit` account events fall between two source events, so it also fires at a non-zero
  latency: when a strategy answers each fill with several orders, or trades on its own fills through
  a long gap in the data. Raising the latency does not help there. The message and rustdoc now say
  that the strategy is trading on its own fills faster than the source supplies events, and that a
  venue latency of zero both ways is a zero round trip. Behaviour is unchanged; a new test pins the
  non-zero-latency case.
- **An Okx future or option expiring around New Year is named with the right year**
  (`rustrade-data`). The market name took the expiry's year from its ISO 8601 week-based year, which
  differs from the calendar year for a few days around New Year: a contract expiring 2024-12-30 was
  named `BTC-USD-251230`, and one expiring 2027-01-01 `BTC-USD-260101`. The subscription then named
  a contract that does not exist, or a different one. The name now uses the calendar year of the UTC
  expiry date.
- **An epoch timestamp past the latest instant the readers can hold
  (`9999-12-30T22:00:00.999999999Z`) is a deserialisation error, not a panic**
  (`rustrade-integration`, `rustrade-data`). The epoch readers in `rustrade_integration::serde::de`
  (now `de_u64_epoch_ms_as_timestamp`, `de_str_u64_epoch_ms_as_timestamp`,
  `de_str_f64_epoch_ms_as_timestamp` and `de_str_decimal_epoch_s_as_timestamp`) and the Bitfinex
  trade reader panicked on such a value, for example a corrupt `u64` milliseconds field or
  `"1e30"` milliseconds in a string, taking the stream down with them. Each now returns an error
  for that message.
- **Decimal epoch seconds are read exactly** (`rustrade-integration`; **behaviour change**). The
  reader now named `de_str_decimal_epoch_s_as_timestamp` (see Changed) parsed the string as an
  `f64`, whose precision near today's timestamps is about a quarter of a microsecond, so
  `"1661978265.280067"` read as `.280066`. It now reads the digits directly, keeping every
  fractional digit to the nanosecond and dropping any past the ninth. A sign or an exponent, which
  the `f64` parse accepted, is now refused.

## [0.23.0] - 2026-11-29

### Added

- **London Strategic Edge: one client for LSE Data 3.0** (`rustrade-data`, `lse`). The provider
  retired its previous hosts; `LseClient` reads its single `/v3` host. Besides candles and the
  option print tape (see Changed), it adds `fetch_option_chain` (one page of an underlying's
  contracts with their latest Greeks), `fetch_option_greeks` (one contract's Greeks per traded
  minute), `fetch_markets` and `fetch_pairs` (the catalogue, with what the key may download), and
  `usage` (`LseUsage`: the plan's rows per day and per download, weekly bytes, and how far back
  each market goes). **The retrieved data is not redistributable**, and use by or for an
  organisation needs the provider's licence: <https://londonstrategicedge.com/licence>,
  <https://londonstrategicedge.com/terms>.

- **London Strategic Edge: verified exports and macroeconomic series on LSE Data 3.0**
  (`rustrade-data`, `lse`). **The retrieved data is not redistributable**, and use by or for an
  organisation needs the provider's licence: <https://londonstrategicedge.com/licence>,
  <https://londonstrategicedge.com/terms>.
  - `LseClient::fetch_export` returns one selection's file in memory, and `download_export` streams
    it to disk; both check it against the provider's size and SHA-256 headers before returning
    anything. A download writes its own `<destination>.<process id>-<n>.part`, then syncs, renames
    and syncs the directory, so the destination holds a whole verified file or is untouched, and two
    downloads to one destination never share a `.part` file; it is removed on any error and when the
    future is dropped. `LseExistingFile` chooses between refusing an
    existing destination (the default, checked before any request) and replacing it atomically.
    An `LseExportRequest` names the market, symbol, `LseExportData` (`Candles(interval)`,
    `TradeSlice`, `Greeks`), an `LseWindow` (timestamps with an exclusive end, to the nanosecond, or
    trading days with both ends included), the format (Parquet or CSV) and split adjustment;
    `file_name()` gives a name that records the selection. A selection with nothing stored is
    `Ok(None)`.
  - `macroeconomic`: `fetch_macro_summary`, `fetch_macro_catalogue` (one page of a kind's series,
    filtered by country, code or search) and one typed read per kind: `fetch_macro_observations`
    (`day, value`), `fetch_macro_yields` (`day, close`) and `fetch_macro_releases` (`released_at`
    and the actual, previous, consensus and forecast figures as the provider's text, with a
    non-scaling `LseReleaseValue::parse` into a number and its unit).

- **London Strategic Edge: UK, European and Canadian equities stream live, each connector on its
  market's socket** (`rustrade-data`, `rustrade-instrument`, `lse`; part of #914). **The retrieved
  data is not redistributable**, and use by or for an organisation needs the provider's licence:
  <https://londonstrategicedge.com/licence>, <https://londonstrategicedge.com/terms>.
  - New connectors `LseUkEquities` (`VOD.L`, priced in pence), `LseEuEquities` (`ASML.EU`, trades
    only: its bid and ask are the provider's model, stamped `spread_basis: "modeled"`, and it
    publishes no size, so each trade's `amount` is `0`) and `LseCaEquities` (`RY.TO`), with the
    `ExchangeId`s `LseUkEquities`, `LseEuEquities` and `LseCaEquities` (appended, so no index
    moves), in the support matrix and `DynamicStreams`.
  - The provider serves its markets over four sockets, now `WEBSOCKET_URL_DATA`,
    `WEBSOCKET_URL_CHICAGO`, `WEBSOCKET_URL_LONDON` and `WEBSOCKET_URL_TSX`, and each connector
    names its own. `LseSubscriber::with_endpoint(exchange, url)` streams a connector over another
    socket, such as futures or the major forex pairs over the Chicago one.
  - Each connection sends the provider's `{"action":"ping"}` every `connection::KEEPALIVE` (60 s),
    and a connection that delivers nothing between two pings is treated as lost.

- **A refused connection over the venue's connection limit is typed** (`rustrade-integration`,
  `rustrade-data`). `SocketError::ConnectionLimit(message)` and
  `DataError::ConnectionLimitReached { message }` report it for London Strategic Edge
  (`TOO_MANY_CONNECTIONS`, one connection per key per socket) and Alpaca (`connection limit
  exceeded`, one per feed), so a caller can tell it from refused credentials without matching
  text. A retry succeeds only once the other connection closes.

- **Market stream initialisation is bounded** (`rustrade-data`, `rustrade-integration`). An attempt
  to initialise a market stream (connect, subscribe, wait for acknowledgements, fetch any initial
  snapshots) that stalled left the stream waiting with nothing yielded and nothing retried, and a
  silence timeout could not catch it because its timer starts only once the stream is up. Each
  attempt built through `init_market_stream` (and so `StreamBuilder` and `DynamicStreams`) is now
  abandoned after `MarketStreamOptions::init_timeout`, by default `DEFAULT_INIT_TIMEOUT` (60 s),
  set with `with_init_timeout` (zero refused with `MarketStreamOptionsError::InitTimeoutZero`) or
  removed with `without_init_timeout`. Expiry is the new `DataError::InitTimeout { timeout }`: the
  `init` error on the first attempt, and inside `ReinitFailed` on a re-initialisation, which is
  retried with the stream's backoff. Within an attempt:
  - Establishing a WebSocket connection (TCP, TLS and upgrade together) is bounded by the new
    `Connector::connect_timeout()` (default 10 s), for every exchange including the shared Alpaca,
    LSE and Massive connections, and reported as the new `DataError::ConnectTimeout { timeout }`.
  - `rustrade_integration::protocol::websocket::connect` now gives up after
    `DEFAULT_CONNECT_TIMEOUT` (10 s), and the new `connect_with_timeout` takes the bound. Either
    reports `SocketError::ConnectTimeout { timeout }`. This also bounds Alpaca's account stream
    connect in `rustrade-execution`.
  - Binance spot and futures order book snapshots are fetched with a timeout of
    `HTTP_BOOK_L2_SNAPSHOT_TIMEOUT` (10 s), reported as `SocketError::HttpTimeout`.
  The rustdoc of `MarketStream::init`, `Subscriber::subscribe` and `SnapshotFetcher` now states
  that the future may be dropped at any `.await`. `IbkrMarketStream` (`ibkr` feature) applies the
  timeout to each attempt to open its connection. That attempt blocks on a thread of its own, so
  one that times out stops at its next step and closes what it connected, and the stream's next
  attempt waits for it, so that no two of the stream's connections use the same client ID at once.

- **A refused IB client ID has its own error** (`rustrade-data`, `ibkr` feature). When TWS/Gateway
  refuses an `IbkrMarketStream` connection because another connection holds its client ID (IB code
  326), the error is now the new `DataError::IbkrClientIdInUse { client_id }` instead of a
  `DataError::Socket` string, so a caller can tell it from an unreachable host without matching
  text. `init` returns it for the first attempt without retrying; a started stream yields it inside
  `ReinitFailed` and retries after its backoff. TWS/Gateway can hold an ID briefly after its
  connection closes, so a retry after a backoff can succeed; a refusal that persists means the ID
  is shared with another connection.

- **Option lapse instructions** (`rustrade-execution`, `rustrade`). The new optional
  `OptionExerciseClient` trait sends a venue an instruction about how a held option is exercised:
  so far `ExerciseInstruction::Lapse`, which lets a long option expire unexercised, in the money
  or not, as a do-not-exercise instruction does. It covers an `ExerciseQuantity`: the whole
  position, or a number of contracts on a venue that takes one. Accepted, it answers an
  `ExerciseAck`; refused, `ApiError::ExerciseRefused` with an `ExerciseRefusal` (`NoPosition`,
  `ShortPosition`, `QuantityUnsupported`, `Expired`, `NotExpiryDay`, `PastDeadline`, and `Other`
  with the venue's own message for a reason none of these names). The simulated venue honours
  it (`SimulatedVenue::instruct_exercise`, the mock client, and `PaperVenue::instruct_exercise`):
  an instructed long lapses at zero at expiry whatever `LongOptionExpiry` says, needs no price
  for the underlying, and is still sold by an `ExpirySellOut` when it is in the money and the
  account cannot afford to exercise it, as brokers sell such a long whatever the holder
  instructed (judged as if exercised, so a kept instructed long spends the account's money like
  any other). It takes whole positions only, holds for whatever long the position is at expiry,
  is dropped when the position goes flat or short (a sell-out of the whole position included),
  and is kept in the venue's snapshot (an additive field; format version unchanged). The new
  `MockExecutionConfig::lapse_deadline` (`LapseDeadline`, anchored as the other expiry-day rules
  are) refuses instructions from a set time before each option's close or expiry; by default
  they are taken until expiry. `LapseDeadline::expiry_day_only` also refuses an instruction sent
  on any date but the option's expiry day, dated in its session calendar's zone, with
  `NotExpiryDay`, judged before the position as a venue that takes instructions only on the
  expiry day judges it; it needs a session calendar whatever the anchor. The new anchor
  `ExpiryAnchor::AtLocalTime { time, early_close }` places a rule at a local time of day on the
  expiry's date in the option's calendar zone, `early_close` on a date the calendar closes early:
  Alpaca takes do-not-exercise instructions until 17:15 New York, and until 14:30 on a 13:00
  early close, which no offset from the close matches. It needs a session calendar, may fall
  after the close, and is refused with the new `ExpiryAnchorError::AfterExpiry` if it falls after
  the expiry (stamp the expiry at or after the deadline). `ExpiryRule` gains `LapseDeadline` and
  `VenueRestoreError` gains `LapseWithoutLong`.

- **Alpaca do-not-exercise** (`rustrade-execution`, feature `alpaca`). `AlpacaClient` implements
  `OptionExerciseClient` with `POST /v2/positions/{symbol}/do-not-exercise`, for a whole position
  only: a quantity of contracts is refused with `QuantityUnsupported` without sending anything,
  as is a name that is not an OCC option symbol, with `InstrumentInvalid`. Alpaca's paper API
  takes the instruction only on the contract's expiration day, until 5:15 PM New York time, or
  2:30 PM when the market closes early at 1:00 PM, and judges that before the position. Its
  refusals, all but one under the same generic code, are read by their message: `NotExpiryDay`
  (dated from the symbol), `PastDeadline` (the stated time on the expiration day in New York),
  `NoPosition`, and `ShortPosition` by its own code.
  `NoPosition` is also read from the 404 "long position not found" that the paper API sends for a
  contract the account does not hold, in place of the documented 403. Any other is `Other` with
  Alpaca's code and message. A request whose outcome is unknown, such as
  one that timed out, is reported as a connectivity error and not sent again.

- **American option pricing benchmark** (`rustrade-pricing`, benches only). The new `american`
  benchmark times `price`, `greeks` and `implied_volatility` with `FiniteDifferenceModel` on
  grids of 400×200 (the default), 200×100 and 100×50, over 48 American calls and puts: expiries
  from 7 to 365 days, strikes one standard deviation either side of the money and at it, with and
  without a cash dividend. It reports cases per second, so the cost of a coarser grid, or of a
  change to the solver, can be measured. Run it with `cargo bench -p rustrade-pricing`.

- **Trading status from market data: halts and pauses** (`rustrade-data`, #881). The new
  `DataKind::TradingStatus` reports a change in whether an instrument can trade at its venue: a
  `TradingState` (`Trading`, `Halted`, `Paused` for a timed volatility pause, `QuoteOnly`,
  `Unknown`), an optional `HaltReason`, and the venue's own code. The IBKR stream's quote
  subscriptions report IB's Halted tick this way, on change only, with no extra market data line:
  -1 is `Unknown`, 0 `Trading`, 1 `Halted` (regulatory), 2 `Paused` (volatility), delayed data
  included. IB documents 0 as sent only for a contract in a TWS watchlist, so a contract that
  trades normally may report no status at all; IB sends no Limit Up-Limit Down price bands.
- **IBKR live candles** (`rustrade-data`, `rustrade-instrument`, #1019). `IbkrMarketStream` takes a
  candle subscription (`IbkrSubscription::candles`, `IbkrCandleRequest`): completed bars only,
  each emitted once and never revised, stamped with its `close_time`. It asks IB for its historical
  bars kept up to date, the bars `IbkrHistoricalData::fetch_candles` returns, so that a live candle
  matches a later history read for that period. A bar counts as complete on IB's update for it
  after its end, on the first update of a later bar, or `candles::BAR_SETTLE` (2 s) after its end,
  timed on IB's clock (IB's server time, sampled at connect and every ten minutes, counted forward
  on the monotonic clock; an offset from the host's clock over 1 s is logged as a warning). An
  update for a bar already emitted is dropped with a warning. After a reconnect each candle
  subscription resumes after the last candle the stream yielded, its request reaching back over
  the gap, deduplicated by bar open. It starts with the bar forming when the stream connects, or at
  `since`, to continue from a history read. Sizes are 5 seconds to 30 minutes
  (`IbkrLiveBarSize`), from trades, the midpoint, the bid, the ask or aggregated trades
  (`IbkrBarSource`). Without a live market data subscription IB sends the history and then code
  2188, after which no live bar comes, so the subscription ends with
  `DataError::MarketDataNotAvailable` (`codes::RECENT_HISTORY_NOT_SUBSCRIBED`). A candle
  subscription whose channel `ibapi` closes without an end or an error ends with
  `DataError::ConnectionLost`, so the stream reconnects, rather than looking again at once without
  end. Not yet checked against a live subscription: how late IB's closing update comes, and so
  `BAR_SETTLE`, may change.
- **`DataError::InvalidSubscription`** (`rustrade-data`). `IbkrMarketStream::init` refuses, before
  connecting, a subscription built or deserialized past its constructor's check: depth rows
  outside 1-20, or a candle `since` later than one bar from now.

- **Alpaca trading status and Limit Up-Limit Down bands** (`rustrade-data`, #881). Two new
  subscription kinds read the Alpaca stock feeds' `statuses` and `lulds` channels, on the feed's
  shared connection: `TradingStatuses` yields `TradingStatus`, and `PriceBands` yields the new
  `PriceBand` (optional upper and lower limits, a `PriceBandUpdate` saying why it was published,
  and the venue's code), also as the new `DataKind::PriceBand`. Both are served by the typed
  `Streams` builder and by `DynamicStreams` (`SubKind::TradingStatuses`, `SubKind::PriceBands`,
  with `select_trading_statuses` / `select_price_bands` and their `select_all_*` forms) on
  `AlpacaIex` and `AlpacaSip` only: the crypto feed has neither, and a crypto subscription to one
  does not compile. Status and reason codes are read by tape, since the two US tape plans spell
  them differently: a halt is `Halted` with a typed reason, a Limit Up-Limit Down or volatility
  pause is `Paused`, a quotation resumption `QuoteOnly`, and a resumption `Trading` with no reason.
  Codes that report no trading state (imbalances, indications, the short sale restriction) are not
  reported, so they cannot overwrite the real state; an undocumented code or tape is dropped with
  a warning once per connection. A blank reason code is no reason. Tape B re-sends a halt every
  few seconds with a blank reason while it lasts, so a tape A or B halt with a blank reason for a
  symbol already halted or paused on that connection is a repeat and is not reported: without
  this, each repeat would turn a Limit Up-Limit Down pause into a halt. A band's zero limit is
  `None`.
  Alpaca does not document the band indicator, so it is read by tape as each plan defines it: A–F
  on tapes C and O; on tapes A and B a republished band is `Restated`, any other band `Other`, and
  a limit-state message, which is not a band, is not reported. The raw codes are kept in
  `venue_code` (`"<tape>:<sc>:<rc>"` for a status, `"<tape>:<i>"` for a band). The engine's
  `DefaultInstrumentMarketData` and the simulated venue ignore price bands. Alpaca does not say
  which stock feeds publish these channels; the IEX and delayed SIP feeds send both in session.

- **IBKR market data: typed refusals and delayed data** (`rustrade-data`, `rustrade-instrument`,
  #877). A subscription IB refuses now ends with a typed error instead of a `DataError::Socket`
  string: `DataError::SubscriptionLimitReached` when the account's market data lines (IB code
  101) or depth requests (309) are all in use, and `DataError::MarketDataNotAvailable` when the
  account has no market data for the instrument (354, 10089, 10168) or a competing live session
  has precedence (10197). Both carry the exchange, the instrument, and IB's code and message; only
  that subscription ends, and the stream's other subscriptions continue. IB offers no way to read
  how many lines are free, and its cap is shared by TWS and every API connection on the username,
  so no count is offered. `IbkrStreamConfig::with_market_data_type` asks IB for frozen, delayed or
  delayed-frozen data (`IbkrMarketDataType`), so an account without a live subscription, such as
  OPRA for US options, can stream delayed quotes; delayed events carry no mark that they are
  delayed. Errors and logs now name a subscription by its instrument rather than the contract's
  symbol, which is the same for every option on an underlying. IB's message codes the workspace
  acts on are in `rustrade_instrument::ibkr::codes`.

- **The Alpaca client follows an order Alpaca replaces.** Alpaca carries out a replace as a new
  order under a new order id and client order id. Every live report of the replacement, on the
  account stream and in `account_snapshot`'s open orders, is now linked to the order it replaces
  (`OrderReport::replaces`), by order id and, on the stream, by client order id once it has seen
  the `pending_replace` or the `replaced`, so the engine keeps one order with its strategy and
  fills. The stream sends the old order's end after the replacement's first event, holding it for
  up to 5 s if it arrives first. For an equity order, Alpaca's stream sends only the old order's
  `replaced` and nothing for the replacement until it next changes, so the stream reads the
  replacement over REST (`GET /v2/orders/{id}`) and reports it from that read. Quantities are
  reported as Alpaca states them, which are taken to count the old order's fills; that was not
  observed for a partly filled order, and a replacement reporting less filled than the old order
  is logged at `warn`. `fetch_open_orders` returns orders without the link. An order replaced
  while the stream was disconnected is followed by the reconnect's check: a replacement listed
  open in place of an order held is linked to it, and an order held that Alpaca reports
  `replaced` is read along its `replaced_by` chain (`GET /v2/orders/{id}`, at most 8 replaces) to
  the order now standing for it, which is reported live or ended and linked straight to the order
  held. A replacement Alpaca does not know, an order replaced that names no replacement, or a
  longer chain leaves the order held recovered as cancelled, with a warning.
  `fetch_ended_orders` still reports an order replaced as cancelled under its own key.
- **An instrument spec from loaded order rules** (`rustrade-execution`).
  `OrderRules::instrument_spec(unit)` describes the rules as an `InstrumentSpec`, and
  `BinanceSpot::load_specs` / `BinanceMargin::load_specs` load a set of symbols' rules from
  `exchangeInfo` (holding them for the pre-send check, as `load_rules` does) and return each as a
  spec counted in `OrderQuantityUnits::Base`, for an instrument keyed by any asset type. The
  spec's quantity step, which `Instrument::quantity_step` gives the engine to round a position to
  when a fill's fee is taken from the base asset, is the grid a market order's quantity must sit
  on: the grid the lot and market lot steps share, or the lot step where the market step is off.
  A position on it can be closed by an order of any kind. The quantity minimum is the larger of
  the two, and the price minimum and tick and the notional minimum carry over. When a `Decimal`
  cannot hold the shared grid, the conversion fails with
  `InstrumentSpecError::QuantityGridOverflow` rather than taking the finer step. A spec is a copy
  of the rules as loaded: a later reload of the rules does not change it.
- **Hyperliquid clients follow an order the venue replaces.** A modify gives an order a new venue
  id and restarts its size and fill. The account stream now reports the new order linked to the
  one it replaced (`OrderReport::replaces`), with the fill of the old order added back to its
  size and fill, and leaves out the old order's `canceled` record, so the engine keeps one order
  instead of ending it. The two records are paired within one `orderUpdates` message by coin,
  cloid and status time; records that cannot be paired unambiguously are read as before. Every
  later report of the new order, from the stream, `fetch_order_status`, `fetch_open_orders` or
  the account snapshot, has the earlier fills added back too, across repeated modifies. The
  client learns them from the account stream and holds them in memory, so a modify it did not
  see on its stream is reported without them.
- **Option pricing: American and European prices, implied volatility and Greeks, with discrete
  cash dividends** (new crate `rustrade-pricing`). Pure computation, with no I/O, clock or market
  data access, so a backtest and a live system that feed it the same quotes get the same
  answers.
  - **`OptionModel` trait**: `value` gives the price, delta, gamma and theta at a volatility;
    `vega`, `rho` and `greeks` default to central differences, and a model can override them. A
    user can implement it for their own model and keep the rest of the crate.
  - **`FiniteDifferenceModel`** prices American and European calls and puts with a Crank-Nicolson
    grid. Discrete cash dividends drop the stock on their ex-dividend instants (`CashDividend`), a
    continuous yield can be given as well, and early exercise is solved exactly at each time step
    when the yield is not negative. Delta and gamma come from the grid; theta from the
    Black-Scholes equation; vega and rho bump the input on the same grid. The grid size is
    configurable (`FiniteDifferenceModel::new`), and results are bit-identical across platforms
    for a given `libm` version: the transcendental functions come from the pure-Rust `libm`
    crate. Inputs too extreme for the grid to represent are refused with
    `PricingError::OutsideModelRange` rather than giving NaN.
  - **`implied_volatility`** solves for the volatility at which any `OptionModel` reproduces a
    price, by Brent's method. When none exists it returns an `ImpliedVolatilityError` that says
    why, checked before any search: `BelowIntrinsic` (below the no-arbitrage floor),
    `AtIntrinsic` (at the floor, where no volatility is determined), `AboveUpperBound`,
    `NoConvergence`, or an invalid price, input or setting. It never returns NaN or a made-up zero.
  - **`mid_price`** turns a bid and ask into a midpoint, or a `QuoteError` for a quote with none:
    no quote, one-sided, zero bid, crossed, or an invalid side.
  - **`OptionInputs`** holds the contract and market inputs. Times are years of 365 days counted
    to the second (`year_fraction`), and rates are continuously compounded. Greeks are per unit
    of each input: vega per 1.0 of volatility, rho per 1.0 of rate, theta per year.
    `OptionInputs`, `CashDividend` and `ImpliedVolatilityConfig` are `#[non_exhaustive]`, so
    fields can be added later: build them with `new` and the `with_*` setters (the config from
    `Default`).

- **Earnings releases, from SEC EDGAR (past) and Alpha Vantage (coming and past), and a store
  that answers them as of any instant** (`rustrade-data`, #879).
  - **New `earnings` module** with one record for every provider: `EarningsRelease` carries the
    issuer's symbol, the fiscal period's end, the release's date and `ReleaseTiming`
    (`BeforeOpen`, `DuringSession`, `AfterClose`, `Unknown`), a `ReleaseStatus` (`Reported`,
    `Confirmed`, `Projected`, `Postponed`, `Canceled`, `Unknown`), `known_at` and a
    `ReleaseSource`. Both structs are `#[non_exhaustive]`, so fields can be added later: build
    them with `EarningsRelease::new` and `ReleaseSource::new` (plus `with_record_id` and
    `with_updated_at`). `EarningsRelease::key` identifies the release, so a later record of the
    same release supersedes an earlier one.
  - **An `EarningsKey` names the fiscal period by the month end nearest its last day**
    (`earnings::nearest_month_end`). Providers disagree on that day: SEC gives the exact end, a
    weekday for an issuer whose fiscal year has 52 or 53 weeks (a quarter ending Saturday 26
    September), and Alpha Vantage rounds it to the month end (30 September). Both name the same
    key; the record keeps the provider's date. A key's fields are read with `symbol()` and
    `period()`, and `EarningsKey::new` normalises.
  - **`known_at` is the earliest instant the record is known to have been public**, so a
    backtest that keeps only records known at its clock uses only what had been made public by
    then. It is not when a provider could return the record: a backtest replaying one provider as
    a live feed applies that provider's delay itself.
  - **New `EarningsStore`: the next and the previous release of a symbol as of an instant**,
    from the records put in, whatever their provider. A query as of T uses only records known by
    T (`known_at <= T`). Of one release's visible records, a `Reported` one stands over any other,
    so a calendar's estimate known later does not hide a release; then the later `known_at`,
    `observed_at` and `updated_at`, then the later insertion. A `Canceled` release is neither
    next nor previous, and a `Postponed` one is next whatever its date. Any other release has
    happened once its standing record is `Reported` or dated before T's date in the store's time
    zone (`EarningsStore::new(zone)`, one zone per store); on its own date, with no `Reported`
    record yet, it is still next. `current` gives a release's standing record and `observations`
    all of its records. Every record is kept, so an earlier instant's answer stays the same.
  - **New `exchange::sec_edgar` (feature `sec-edgar`):** `SecEdgarClient::earnings_releases`
    reads a company's filing index and pairs each 10-Q or 10-K with the latest 8-K furnishing
    Item 2.02 ("Results of Operations") filed between the period's end and the report. Taking
    the latest skips other figures some issuers furnish under the same item first, such as
    quarterly production numbers. Each release is dated, timed against the 09:30–16:00 New York
    session, and stamped `known_at` from the acceptance time in its filing header.
    `company_tickers` maps tickers to CIKs.
  - **SEC requires a declared sender:** `SecEdgarClient::new` takes a User-Agent with a name and
    a contact email, refuses one without both, and keeps it out of `Debug`. The client paces its
    requests to 9 a second (SEC allows 10), shared by its clones.
  - **Known limitations:** the newest period appears only once its 10-Q or 10-K is filed, which
    can be weeks after the release. A release whose 8-K was filed late is dated late (Item 2.02
    allows four business days), and its timing describes the 8-K's acceptance, which can come
    hours after the release. A later Item 2.02 filing before the report, such as an updated
    outlook, is taken as the release. Early closes are not known, so a release after one reads as
    during the session. Foreign private issuers (20-F, 6-K filers) are refused with
    `SecEdgarError::ForeignPrivateIssuer`. Some 8-Ks before 2012 lack their item list, so their
    releases can be missing. EDGAR has no coming dates.
  - SEC states that information on sec.gov may be copied and redistributed, citing SEC as the
    source.
  - **New `exchange::alpha_vantage` (feature `alpha-vantage`):** `AlphaVantageClient` reads Alpha
    Vantage's earnings calendar (`earnings_calendar`, coming releases within three, six or twelve
    months, for one company or all) and its earnings history (`earnings_history`, one company's
    past quarterly releases). **Alpha Vantage's data is for personal, non-commercial use only:**
    use by or for a firm, or giving others access, needs a commercial licence. See
    <https://www.alphavantage.co/terms_of_service/>.
    - Calendar records are `ReleaseStatus::Unknown`, since the calendar does not say whether a
      date is announced or estimated, and are known when fetched. The calendar lists only dates
      Alpha Vantage has, so a company without one is missing.
    - Past releases are `Reported` and known by their session bound: 09:30 New York on the
      release date for a release before the open, else 00:00 New York the next day. A release
      whose bound has not passed when fetched is `Unknown`, known when fetched.
    - Alpha Vantage answers a refused request (its request rate, its daily allowance, a
      premium-only call) with HTTP 200 and a notice; on the CSV calendar the notice arrives cut
      into the columns. Both read as `AlphaVantageError::Refused`. An unknown symbol's empty
      history is `NotFound`.
    - The client paces its requests to 50 a minute (a free key allows one a second and 25 a day;
      `with_requests_per_minute` for a premium plan), keeps the API key out of `Debug`, and
      removes it from every error.

- **Cash dividends known as of any instant, and stock splits, from Alpha Vantage**
  (`rustrade-data`, #1036).
  - **New `dividends` module** with one record for every provider: `Dividend` carries the
    symbol, the ex-date, the amount per share as paid (`Decimal`, not adjusted for later splits),
    the declaration, record and payment dates where given, `known_at` and a `DividendProvenance`
    (`DividendProvider`, `record_id`, `observed_at`). Both structs are `#[non_exhaustive]`: build
    them with `new` and the `with_*` setters. A dividend is identified by its symbol and ex-date.
  - **New `DividendStore`: the next and the previous dividend of a symbol as of an instant, and
    every one known by then** (`known(symbol, as_of, ex_dates)`, the question an option pricer
    asks for the ex-dates up to an expiry). A query as of T uses only records known by T. Of one
    dividend's records the later `known_at` stands, then the later `observed_at`, then the later
    insertion. A dividend has gone ex from the start of its ex-date in the store's time zone.
    `current` gives a dividend's standing record and `observations` all of its records. The store
    does not project undeclared dividends or restate amounts for splits.
  - **`AlphaVantageClient::dividends`** reads a company's past and declared coming dividends. Each
    is known at the end of its declaration date (00:00 New York the next day), or, with no
    declaration date (most dividends before 2016), from the start of its ex-date, so a backtest
    does not see it coming; never later than it was fetched. Rows with an amount of zero, which
    Alpha Vantage lists with full dates, are skipped and logged at DEBUG.
  - **`AlphaVantageClient` implements `StockSplitSource`**, one request per symbol, the filter's
    dates applied to each split's `effective_date`. Alpha Vantage rounds the factor to four
    decimals, so a ratio of whole numbers with a denominator up to 100 within half a unit of its
    last decimal is taken as the split (a one-for-three reverse split's `0.3333` is exactly 1/3).
    A filter with no symbol is refused with `InvalidInput`; a symbol named twice is fetched once.
  - **Known limitations:** Alpha Vantage answers an unknown symbol like one with no dividends or
    splits, with an empty list. It gives no currency and does not mark a dividend as regular or
    special. Splits carry no declaration date. Two dividends on one ex-date are one dividend in
    the store, a withdrawn dividend stays, and a corrected amount counts from the original
    record's `known_at`.
  - **Alpha Vantage's data is for personal, non-commercial use only:** use by or for a firm, or
    giving others access, needs a commercial licence. See
    <https://www.alphavantage.co/terms_of_service/>. A free key's 25 requests a day cover
    dividends and splits for about 12 companies.

- **Cancel an order's unfilled remainder after a set time** (`rustrade-execution`, `rustrade`,
  #919).
  - **New `RequestOpen::cancel_after: Option<Duration>`**, set with `with_cancel_after`. It is an
    instruction to the driver and the engine, not to the venue, so it composes with any time in
    force: send a day limit with a short `cancel_after` where a venue takes no immediate-or-cancel
    order. A client that sends the request directly ignores it.
  - **The driver times it from when it sends the open**, so the time includes the request's
    latency: `ExecutionManager` on tokio's monotonic clock, `SimRunner` and `SimStepper` on
    simulated time. When it runs out, the driver sends a new
    `AccountEventKind::OrderDeadline(OrderDeadline)` on the account stream. It is not evidence
    that the account link is up. The deadline is dropped if the open is refused, filled or
    cancelled at once, and when the manager drains.
  - **The engine sends an ordinary cancel** and reports it as a new
    `EngineOutput::OrderDeadline(OrderDeadlineOutput)`: `Cancel`, `AwaitingAck`,
    `AlreadyCancelling`, `NotTracked` or `Draining`. It does so whatever the trading state, but
    sends nothing during a drain, when the driver accepts no more requests. An open the venue
    has not acknowledged yet is cancelled once it is acknowledged. An order being amended is
    cancelled by the id the venue last gave it. An order already being cancelled is left to that
    cancel, so a deadline sends at most one. A cancel refused because the order filled first is
    an ordinary refused cancel.
  - **In a simulation,** a deadline at an instant follows every account event at that instant
    and precedes its market data. One shorter than the trip to the venue is delivered when the
    open arrives. None is delivered after the last source event.
  - **Known limitations:** a deadline lives in the driver's memory, so a restart loses it and an
    order first seen in a snapshot has none (use `TimeInForce::GoodTillDate` for a bound the
    venue enforces). An amend does not restart the timer.
  - New `OrderState::has_ended`: filled, cancelled, expired or refused, but not an open whose
    outcome is unknown.

- **Amend in place: change a working order's price, total quantity or trigger price without
  cancelling it** (`rustrade-execution`, `rustrade`, #892). Where the venue allows it, the order
  keeps its identity, and often its place in the queue, instead of being replaced.
  - **The request:** an `OrderAmend` names the order by its key and carries an `AmendPatch` (new
    in `rustrade_execution::order::amend`), built from `AmendPatch::default()` and its `with_*`
    methods. `quantity` is the new total, filled part included, and must stay above the quantity
    filled. The engine builds the `RequestAmend` the client receives from the order it tracks:
    the venue id, the order as it stands (`AmendTarget`) and the quantity filled.
    `AmendTarget::reduce_only` is `None` when the engine did not send the order, such as one
    adopted from the venue's listing of open orders. A client that sends the whole order again
    reads it with `AmendTarget::known_reduce_only`, which refuses the amend
    (`AmendRefusal::ReduceOnlyUnknown`) rather than guess the flag.
  - **What a client can amend:** `ExecutionClient::amend_support` returns an `AmendSupport`: per
    field, `AmendAllowed::{Unsupported, Any, DecreaseOnly}`, plus whether several fields can
    change at once, whether the order keeps its venue id, and the queue priority after an amend
    (`AmendPriority`). The `ExecutionManager` refuses an amend the client does not permit without
    sending it. `ExecutionClient::amend_order` sends the amend. Both are default methods
    (`AmendSupport::NONE`, and a refusal), so existing clients are unaffected and refuse every
    amend. A wrapping client must forward both or neither.
  - **The answer:** `AccountEventKind::OrderAmended`, once per amend. `Ok(Amended)` is the order
    as the venue amended it, with `previous_id` set when the venue now addresses it by another id.
    A refusal is the new `OrderError::AmendRefused(AmendRefusal)`, and leaves the order unchanged.
  - **A lost answer** (a connectivity error or a timeout) is resolved by looking the order up, as
    for an open or a cancel. The new values listed mean the amend was made. The old values listed
    are not conclusive, since the venue may not have caught up: the manager keeps looking, and
    when it runs out of attempts answers `AmendRefusal::NotApplied`.
  - **Engine state:** while an amend is in flight the order is
    `ActiveOrderState::AmendInFlight`. It keeps working at its old values: fills advance it, and
    the amend's values are taken only from its answer. One request at a time per order: an amend
    of an order with an open, cancel or amend in flight is refused (`AmendRefusal::RequestInFlight`).
    A cancel of such an order is still sent, including by `Command::CancelOrders` and at contract
    expiry. While an amend raising the quantity is in flight, a fill beyond the old total retires
    the order only once it reaches the new total. An `Ok(Amended)` is applied only to the amend it
    answers: one for an order with no amend in flight, or naming another venue order, is ignored.
  - **From a strategy:** `AlgoStrategy::generate_amends` and `RiskManager::check_amends`, both
    with defaults, so existing implementations are unaffected. The default check approves an
    amend that only lowers the quantity. It passes any other amend through `RiskManager::check`
    as the open the amended order would leave resting, and refuses it if `check` refuses or
    adjusts that open. An order whose reduce-only flag is not known is checked as one that may
    add exposure. The amends appear in `GenerateAlgoOrdersOutput::amends`.
  - **From a command:** `Command::SendAmendRequests`, reported in `ActionOutput::Amends`. Like the
    other commands, it skips the risk manager.
  - **The engine** refuses an amend unsent, as `RecoverableEngineError::AmendRefused`, when it
    does not track the order, when the amend changes nothing, raises a quantity to or below the
    quantity filled, or names a field the order's kind does not have, or when the order has a
    request in flight. Amends are sent after every other request in the same batch, so an amend
    of an order that a cancel in that batch has claimed is refused.
  - **Venues:** the simulated venue amends, as below. Every live client in the library still
    declares `AmendSupport::NONE`, so an amend is answered as refused there, never silently
    dropped.
- **The simulated venue amends a resting limit order in place** (`rustrade-execution`,
  `rustrade`, #892). This covers `MockExecution`, the paper venue and the backtest runner. **By
  default it now amends, where it refused before.**
  - **What it amends:** price and total quantity, alone or together. It has no conditional orders,
    so it never amends a trigger price.
  - **Queue priority:** the order keeps its place only when its quantity is lowered and its price
    is left alone. Any other amend moves it behind every order at its new price. `amend_support`
    declares `AmendPriority::KeptOnQuantityDecrease`.
  - **Reported:** every amend stamps the order's `Open::time_exchange` with the amend's time,
    whether or not it keeps its place, and the account stream reports the amended order's
    `OrderSnapshot` after the balances it restated, before the answer. On a venue configured with
    `reassign_id`, that snapshot names the new id.
  - **Cost:** the order's hold is released and the amended order costed afresh against the
    venue's current market, as one change.
    - A new price that crosses the market trades as a taker, up to the size the market has. The
      rest stays on the book at the new price, under the same id. The fill is reported under the
      order's id from before the amend.
    - An amend the account cannot afford is refused with `ApiError::BalanceInsufficient` (or a
      borrow limit), and changes nothing.
    - A margin order keeps its loan and borrows only for what the amend adds. It repays what it no
      longer needs only where the venue repays on a cancel.
    - The interest on a new borrow waits for a trade only while the order has traded nothing.
  - **Refused, changing nothing:**
    - a post-only order whose new price would cross the market: the new
      `AmendRefusal::WouldTakeLiquidity`;
    - with `AmendRefusal::Venue`: an order held for a later bar or a fresh market, an order seeded
      through `initial_state`, an option order, and, on a market that is stale under
      `StaleMarketPolicy::Wait`, an amend that reprices the order or would trade (a quantity-only
      amend of an order the market does not reach is made);
    - an amend raising a CFD sell, or repricing it through the market, that the configured
      shortability does not allow, measured with the order's own old quantity left out.
    - The venue checks an amend against the order as it holds it, not the order its sender
      tracked.
    - An amend of an order the venue no longer holds gets the answer a cancel would get, such as
      `ApiError::OrderAlreadyFullyFilled`, or `OrderAlreadyExpired` once its deadline has passed.
  - **Configured by the new `MockExecutionConfig::amend`**, an `AmendConfig`:
    - what may change (`price`, `quantity`, as `AmendAllowed`), and whether both at once
      (`multi_field`);
    - whether an amended order gets a new venue order id (`reassign_id`), so a test can exercise
      `Amended::previous_id`.
    - The default, `AmendConfig::FULL`, amends both fields and keeps the id. `AmendConfig::NONE`
      restores the old behaviour.
    - `AmendConfig::support` gives the `AmendSupport` that `MockExecution` declares. The
      `rustrade` execution builders take it from the venue's config. A client built by hand
      must pass the same.
- **A typed refusal for a time in force that is not taken, and the simulated venue refuses what
  its live venue refuses** (`rustrade-execution`, #902).
  - **New `OrderError::UnsupportedTimeInForce { time_in_force, reason }`:** the order was refused
    without being sent, because its time in force is not taken for it. Non-transient. Built with
    `OrderError::unsupported_time_in_force`.
  - **`AlpacaClient` refuses an options order whose time in force Alpaca does not take**, before
    sending it. Alpaca takes an options order only as `day` (`GoodUntilEndOfDay`) or `gtc`
    (`GoodUntilCancelled` without post-only), and rejects any other with HTTP 422. The set is
    `AlpacaClient::OPTION_TIME_IN_FORCE`. Equity orders map as before.
  - **`AlpacaClient` refuses a crypto order whose time in force Alpaca does not take**, before
    sending it. Alpaca takes a crypto order (a `BASE/QUOTE` symbol) only as `gtc` (without
    post-only) or `ioc`, and rejects `day`, `fok`, `opg` and `cls`. The set is
    `AlpacaClient::CRYPTO_TIME_IN_FORCE`. A simulated venue standing in for Alpaca crypto alone
    can take it as its `Spot` rule. One that also trades equities cannot, because both are `Spot`.
  - **New `MockExecutionConfig::time_in_force: TimeInForceRules`:** which time in force the
    simulated venue takes for each kind of instrument, so a backtest refuses what the live venue
    refuses. `TimeInForceRules::with_accepted` with `InstrumentKindDiscriminant::Option` and
    `AlpacaClient::OPTION_TIME_IN_FORCE` refuses an options IOC as Alpaca does. A rule only
    narrows what the venue models. A config without it has no rules.
  - **New `TimeInForceKind` and `TimeInForce::kind`:** the payload-free spelling of a time in
    force, with post-only as its own kind.

- **The simulated venue takes a day limit order, expiring it when the session closes**
  (`rustrade-execution`, `rustrade-instrument`, `rustrade`, #905).
  - **New `MockExecutionConfig::session_close: Option<SessionCalendarConfig>`**, opt-in. Its one
    variant, `SessionCalendarConfig::Daily(DailyClose)`, is a close time in an IANA time zone,
    every weekday except the holidays and early closes it is given. Without it, a
    `GoodUntilEndOfDay` limit order is still refused.
  - **With it, the venue accepts a day limit order and expires it at the first instant after the
    next session close.** The deadline is fixed when the order is accepted. An amend does not move
    it, a snapshot keeps it, and it is kept while the order is held for a fresh market. Something
    trading at the close itself can still fill the order. An order sent after the close, on a
    weekend, or before the open expires at the next close. The order keeps reporting
    `GoodUntilEndOfDay`, and a cancel after expiry is answered `OrderAlreadyExpired`. A marketable
    day limit that fills in part rests its remainder.
  - **A close per class of instrument:** `MockExecutionConfig::session_close_overrides`
    (`SessionCloseOverrides`, keyed like `FeeModelOverrides`: by name, by kind and underlying, or
    by kind) gives the instruments an entry matches their own close, such as 16:15 for index
    options on a venue closing at 16:00. Such an instrument takes a day order without
    `session_close`, keeps its close when a calendar is attached, and the venue warns of an entry
    no instrument matches.
  - **Known limitations:** holidays and early closes only as listed (none are built in); no open
    time, so an order sent after the close can fill on after-hours data.
  - **New `rustrade_instrument::calendar`:** the `SessionCalendar` trait (`next_close_after`,
    strictly after; `session_close_on`, the close of the session on an instant's own local date
    or `None` on a day without one; UTC in and out; `closes_early_on`, whether that date's
    session closes early; and `zone`, the time zone it dates sessions in, for a rule set by local
    date), `CalendarError`, `DailyClose`,
    `instant_at_local` (local time to UTC, with the daylight-saving rule `DailyAccrual` already
    used), and a re-export of `chrono_tz::Tz`.
  - **Holidays and early closes:** `SessionDates` lists a market's holidays and early-close days
    by local date, once for every class of instrument trading there; `SessionDates::new` and
    deserialising refuse a weekend date and a date in both lists (`SessionDatesError`).
    `DailyClose::with_dates(dates, early_close)` gives a close rule those dates and its own
    early-close time (16:00 options close early at 13:00, 16:15 ones at 13:15), refusing
    early-close days with no early-close time and an early close not before the regular close
    (`DailyCloseError`). Serialised, a `DailyClose` adds `early_close`, `holidays` and
    `early_closes` to `close` and `zone`, each left out when empty, and refuses an unknown field.
  - **A calendar of your own:** `SimulatedVenue::with_session_calendar` and
    `SimVenueOptions::session_calendar` override the configured close. A day order seeded in
    `initial_state` expires at the close after the instant the live venue accepted it, placed
    by the options' calendar when one is given. `with_session_calendar` returns a
    `VenueConfigError`: `SessionCalendar` for a seeded day order the calendar cannot place, or
    `ExpiryRule` for an expiry sell-out or expiry-day cutoff it cannot place.
  - **New `VenueRestoreError::SessionCalendar`:** a restored snapshot holds a seeded day order whose
    close the configured calendar cannot place.

- **Fees tiered by premium and by order size, and fee models per instrument**
  (`rustrade-execution`, `rustrade`, #908).
  - **New `FeeBasis::PerContractByPrice(PriceBands)`:** a per-contract charge whose rate depends on
    the fill's price, such as an index option's exchange fee tiered by premium. `PriceBands` is a
    list of `PriceBand { from, per_contract }`, each charging from its price (inclusive) until the
    next band's. `PriceBands::new` and deserialising refuse an empty list, a first band that does
    not start at zero, and prices that do not strictly increase (`PriceBandsError`). A price below
    zero pays the first band.
  - **New `FeeComponent::from_order_quantity(min)`:** charges a component only on fills of orders
    of at least `min` contracts in all, counted on the order's whole quantity, not the fill's. A
    negative threshold is refused (`FeeModelError::NegativeOrderQuantity`).
  - **New `FeeInput::order_quantity`**, set with `with_order_quantity`. `None` means the order's
    size is unknown, and a threshold component is then charged, which overstates rather than
    understates the fee. The simulated venue always sets it. The engine's `InstrumentState`
    reads it from the order it tracks, and leaves it unknown for a fill of an order it does not
    track, or no longer tracks because the order's terminal update arrived first.
  - **New `FeeModelOverrides` and `MockExecutionConfig::fee_model_overrides`**, set with
    `with_fee_model_overrides`: fee models in place of `fee_model`, by the instrument's exact name,
    by its kind and underlying, or by its kind, in that order of precedence. `resolve` picks one
    for an instrument. A key by kind and underlying separates the options on an underlying from
    the underlying itself; two option families on one underlying need keys by name. Serialised,
    the entries by kind and underlying are a list, each naming its model `value`, and a repeated
    entry or an unknown key is refused (`FeeModelOverridesError`). When it is built, the simulated
    venue logs a warning for each entry by name, or by kind and underlying, that none of its
    instruments matches.
  - **`FeeModelOverrides` is `InstrumentOverrides<FeeModelConfig>`** (`rustrade-instrument`): the
    keys, the order of precedence, the serialised form and the check for entries no instrument
    matches (`unmatched`, returning `UnmatchedOverride`s) are generic over the value, so other
    per-instrument settings can be keyed the same way. `FeeModelOverridesError` is
    `InstrumentOverridesError`.
  - The `CompositeFeeModel` rustdoc has an index option example of both new rules.
  - The `CompositeFeeModel` rustdoc also has IBKR's US option commissions at one volume tier, with
    their premium bands, minimum per order and pass-through clearing and regulatory fees, and says
    what a fee model cannot express: monthly volume tiers, and exchange and regulatory fees that
    depend on where an order executes (#878).

- **A fee schedule that changes over time** (`rustrade-execution`, `rustrade`, #912).
  - **New `FeeModelConfig::Dated(DatedFeeModel)`:** an initial model, then a list of `FeeChange`s,
    each a whole model in effect from its `from` time. A fill is charged by the model in effect at
    its time: the last change at or before it, else the initial model. A backtest spanning a fee
    revision then charges each fill the fees of its day rather than today's.
  - **`DatedFeeModel::new` refuses** changes whose times are not strictly increasing
    (`FeeModelError::ChangesNotIncreasing`) and a dated model inside another
    (`FeeModelError::NestedDated`). Deserialising validates the same way. An empty list of changes
    charges as the initial model.
  - **The simulated venue and the engine price a fill at its exchange time.** A resting order
    holds the fee in effect when it rested. If its fill costs differently because the schedule
    changed in between, the venue costs the fill afresh, and cancels the order if the account can
    no longer afford it.

- **A composable fee model** (`rustrade-execution`, `rustrade`, #907).
  - **New `FeeModelConfig::Composite(CompositeFeeModel)`:** a list of `FeeComponent`s whose
    charges add. A component charges a `FeeBasis`: per contract, per underlying unit, a share of
    notional, or once per order. It can be limited to one `Side` and to one `Liquidity`, and
    bounded by a minimum and a maximum per order. This expresses a $0 commission with regulatory
    pass-through fees (the `CompositeFeeModel` rustdoc has Alpaca's US option fees as an
    example), a commission with a minimum per order, or a ticket charge per order.
  - **Bounds and per-order charges are charged by difference** on what the order has filled in
    total. An order pays the same however it is split into fills, and a rested remainder holds
    exactly what its fills are charged. The fee is not rounded; a venue that rounds each fee type
    up to the cent charges up to a cent more per fee type per rounding.
  - **A fee model per instrument kind**, in place of `fee_model`, for a venue whose options and
    shares pay different fees: see `MockExecutionConfig::fee_model_overrides` (#908).
  - **The engine's `InstrumentState::fee_model`** reads what a fill's order had filled before it
    from `Trade::order_filled_quantity`. A fill that does not report it is priced as its order's
    first, so a per-order charge is charged on each such fill.
  - **The spot margin liquidation** sizes its forced trade by searching on the settlement under a
    fee model that is not linear in quantity, instead of scaling one unit's price. Without this,
    a per-order charge would have bought back more or less than the debt.

- **The simulated venue sells out a long option the account cannot afford to exercise**
  (`rustrade-execution`, #917).
  - **New `MockExecutionConfig::expiry_sell_out: Option<ExpirySellOut>`**, opt-in. At the instant
    its anchor places for each physically settled option, a long in the money that the account
    cannot afford to exercise is sold, as a broker sells out an account short of buying power
    (Alpaca sells in the last hour before the expiry day's close). A call's exercise needs the strike's cash:
    free quote, plus on a spot margin venue what it would lend for a buy. A put's needs free shares,
    which excludes shares securing a short call, and balances reserved for working orders, the
    option's own included, are not free. Longs checked at one instant share what the account has,
    in name order: each spends on what goes on to expiry, the contracts kept and any its sale left
    unsold.
  - **`ExpiryAnchor`** (`#[non_exhaustive]`), set by `ExpirySellOut::new(anchor)` and read by
    `anchor()`: `BeforeClose(Duration)` checks that long before the session close on the expiry's
    date in the option's own calendar (its `session_close_overrides` entry, else the venue's
    `session_close` or `with_session_calendar`); `BeforeExpiry(Duration)` checks that long before
    the expiry instant, for a venue trading around the clock. Serialised externally tagged in
    snake case, as `"anchor": {"before_close": {"secs": 3600, "nanos": 0}}`.
    `ExpiryAnchor::instant` places it, or says why not (`ExpiryAnchorError`).
  - **`BeforeClose` refusals:** building the venue (`VenueConfigError::ExpiryRule`), restoring
    it (`VenueRestoreError::ExpiryRule`) or attaching a calendar refuses an option whose expiry
    falls on a date with no session, whose expiry day closes after its expiry (stamp the expiry at
    or after the close; a close equal to it is accepted), or whose calendar cannot answer; the
    error is an `ExpiryRuleUnplaceable` naming the rule (`ExpiryRule::SellOut`) and the option.
    An option with no calendar at all is built, so that `with_session_calendar` can supply one,
    and the venue panics when its clock first moves (`advance_time`, `apply_market`) or on
    `next_deadline` if none has. An expiry stamped at midnight UTC falls on the previous New York
    date, so it is anchored to that day's close, as the venue also settles it that evening.
  - **`SellOutAffordability`:** `PerPosition`, the default, sells the whole position unless all of
    it is affordable. `PerContract` keeps the contracts the account can exercise and sells the rest.
  - **The sale** cancels the orders working on the option, then sells as a market sell fills
    (fill model, slippage, depth, taker sell-side fee), at a price cut by an optional haircut in
    `[0, 1)`. It is reported as a `TradeOrigin::Liquidation` trade with no client order id, and
    `next_deadline` includes each check. What is not sold, because it is affordable or out of the
    money, or because nothing prices the sale or the underlying, goes on to expiry under
    `long_option_expiry`. Cash-settled options are never sold.
  - **Known limitations:** one check at the instant set, against the market held then; one anchor
    for every option, so classes sold out at different offsets before their closes cannot be
    modelled; one exercise's proceeds do not fund another. Orders between the check and expiry
    are refused only under the expiry-day cutoff (below).
  - `TradeOrigin::Liquidation`'s rustdoc now also covers this sale.

- **The simulated venue refuses orders that open a position in an option about to expire**
  (`rustrade-execution`).
  - **New `MockExecutionConfig::expiry_day_cutoff: Option<ExpiryDayCutoff>`**, opt-in, set with
    `with_expiry_day_cutoff`. From the instant `ExpiryDayCutoff::new(anchor)` places for an option
    until its expiry, the venue refuses an order on it of which any part would open or increase a
    position, as a broker stops taking new exposure in an option on its expiry day. Every option
    is covered, cash-settled too. Serialised as `{"anchor": {"before_close": {...}}}`.
  - **What counts as closing:** an order is measured against the position as it would stand once
    every order already working on its side filled, in acceptance order, so working orders that
    together close the whole position leave nothing for a new one to close. An order that would
    close the position and open the other side is refused whole. The venue amends no option
    order, so the cutoff cannot be passed by amending a closing order upwards.
  - **New `ApiError::OpenRefused(OpenRefusal)`**, with `OpenRefusal::ExpiryDayCutoff { cutoff }`
    (`#[non_exhaustive]`): an order refused because it would open a position while only closing
    orders are taken. The simulated venue reports it; live clients report such a refusal as
    `OrderRejected` until their venue's wording is confirmed.
  - **Placement** follows the expiry sell-out's: `BeforeClose` anchors to the option's own session
    close, refusals at build, restore or `with_session_calendar` are a
    `VenueConfigError::ExpiryRule` / `VenueRestoreError::ExpiryRule` naming
    `ExpiryRule::DayCutoff`, and an option with no calendar at all panics when the clock first
    moves, or on any order on it before its expiry, closing ones included.
  - **Known limitations:** orders accepted before the cutoff keep working and may fill until
    expiry (or until a sell-out check cancels them); one anchor for every option, so classes cut
    off at different offsets, or at one time of day whatever their close, cannot be modelled.

- **The simulated venue refuses orders that break an instrument's order rules**
  (`rustrade-execution`, #1023).
  - **New `MockExecutionConfig::order_rules: BTreeMap<InstrumentNameExchange, OrderRules>`**,
    opt-in and empty by default, set with `with_order_rules(instrument, rules)` or
    `with_order_rules_from(map)`, which takes the map a live client's `load_rules` returns or one
    built by hand. An instrument with no entry is not checked. Rules are never derived from an
    instrument's spec. `SimulatedVenue::order_rules(instrument)` reads them back.
  - **What is refused, never rounded,** with the error a live client loading the same rules
    returns (`OrderError::InvalidPrecision` / `OrderError::OutOfBounds`): on arrival, everything
    `OrderRules::check` checks, and a market order's notional at the price the venue's fill model
    gives before slippage, times the quantity asked for; an amend, a client's or
    `modify_externally`'s, on the whole order as amended, except an external amend to no more
    than has filled, which ends the order. No exemption for a closing order.
  - **A held market order** (`MarketOrderTiming::NextBar`, or `StaleMarketPolicy::Wait` on a stale
    market) has its notional checked at release, at the release price. One that breaks the rule
    releases its hold and ends as `InactiveOrderState::OpenFailed` with the same
    `OrderError::OutOfBounds`, which an order-state lookup reports too.
  - **New `OrderRules::check_market_notional(reference_price, quantity)`**, the market-notional
    check for any caller holding a price it trusts, returning the same typed `OutOfBounds`.
    `ValueRule` and `OrderRules` now derive `PartialOrd` and `Ord`.
  - **Building or restoring the venue refuses** rules for an instrument it does not trade, and a
    rule whose minimum is above its maximum: new `VenueConfigError::OrderRules` /
    `VenueRestoreError::OrderRules` carrying `InvalidOrderRules` (`UnknownInstrument`,
    `MinAboveMax` naming an `OrderRulesField`).
  - **Known limitations:** rules are fixed for the venue's life (a live client reloads them); the
    market notional is measured at the venue's own unslipped price, not the live venue's reference
    price; filters `OrderRules` has no field for are not enforced; a split does not restate the
    rules; orders seeded through `initial_state` are not checked.

- **`AlpacaClient::fetch_options_late_close_underlyings`** (`rustrade-execution`, `alpaca`
  feature, #1017): the symbols of the underlyings whose options close at 16:15 ET instead of
  16:00 ET (13:15 instead of 13:00 on an early close), sorted, read from the assets Alpaca marks
  `options_late_close` with one `GET /v2/assets` request, inactive ones included. Use it to give
  those underlyings' options their own close in a simulated venue's `session_close_overrides`,
  from which its expiry-day cutoff and sell-out are measured; the rustdoc has an example. Key
  only the underlyings your instruments use, as the venue warns of each entry no instrument
  matches. Known limitation: the list is as of the request, and Alpaca gives no date on which an
  underlying joined or left it.

- **The engine tracks an order on the terms the venue states for it, and reports a change**
  (`rustrade`). An order changed at the venue other than by the engine's own amend (in the
  venue's interface, by another API client, or by the venue) was tracked on its old terms: its
  remaining quantity was counted against the wrong total, an order resized to what filled was not
  retired, and the next amend was built from stale values.
  - **What is adopted**, and only where the report's `ReportedTerms` say the venue stated it: the
    total quantity; the limit price of a kind with a fixed one; the trigger of a stop or
    take-profit, within the same kind; and the venue's kind or time in force for an order tracked
    with the stand-in `OrderKind::ConditionalUnresolved` (of the same family, bringing its limit
    price with it) or `TimeInForce::Unreported`. A trailing order's moving stop, or a restated
    activation price, is no change.
  - **What is not:** a change of kind or time in force, of a trailing order's offsets, or a limit
    price reported gone. The engine keeps its terms and reports the difference.
  - **When:** from the venue's first report of an order whose open is in flight, and from any
    later report that reports no less filled than the state held, each stated term only when
    the report is stamped no earlier than the venue last stated that term
    (`TrackedOrder::terms_times`: per term, the latest report stating it, or the venue's answer to
    an amend setting it). Terms are ordered by their own time, not by the order's state, so a
    report stating no terms (a listing or a placement answer on another path, stamped a little
    later) cannot hide a change, nor can one stating only some terms hide a change to the others;
    a report whose state does not
    supersede the one held changes only the terms, and retires the order if they leave nothing to
    fill. Behind a cancel in flight the order is not retired, since the cancel's answer ends it (a
    refused cancel retires an order the adopted terms left nothing to fill). Nothing is adopted
    while an amend is in flight: the amend's answer settles the terms.
  - **New outputs:** `EngineOutput::OrderTermsChanged` (`key`, `from`, `to`) for terms adopted,
    and `EngineOutput::OrderTermsDiverged` (`key`, `tracked`, `reported`, `terms`,
    `amend_in_flight`) for terms not adopted, including terms matching neither side of an amend in
    flight. Both are emitted for an order snapshot and for an account snapshot, ahead of that
    event's other outputs. A divergence that persists is reported again with each report stating
    the term. Their types, `OrderTerms`, `OrderTermsChanged` and `OrderTermsDiverged`, are in
    `engine::state::order::terms`. `OrderReportsApplied` (what one or more reports did: the
    changes and divergences, and the untracked orders adopted or refused) is in
    `engine::state::order::applied`.
  - **New `ReportedTerms::union` and `ReportedTerms::is_none`** (`rustrade-execution`).
  - **New `ReportedTerms::from_venue_read` and `ReportedTerms::from_read`**
    (`rustrade-execution`), the terms a report states when it read an order's terms from the
    venue: every one, less a zero or missing limit price on a kind that has one and a zero
    quantity. `from_venue_read` states them on the venue's time and none on this host's;
    `from_read` states them whatever the time, for a producer that meets the ordering obligation
    below. A producer, a client written outside this crate included, builds its flags with them.
    `OrderReport`'s producer obligations say when a report may state terms: when its timestamp
    is the venue's time for them, or when every report of the order stating terms comes off one
    channel in the venue's order, stamped on receipt with a time that never goes back.
  - **New `OrderKind::has_limit_price`** (`rustrade-execution`): whether orders of the kind carry
    a limit price in `Order::price`. A `TrailingStopLimit` carries none, since its limit follows
    from its stop.
  - **New `AmendTarget::known_time_in_force`** (`rustrade-execution`), refusing with
    `AmendRefusal::TimeInForceUnknown` for an order whose time in force the venue never stated, for
    a client that must send the whole order again to amend it.

- **The engine reports each order it begins tracking from a venue's report** (`rustrade`). An
  order the venue reports working that the engine has no request for (placed by hand, by another
  API client on the account, or by an earlier run and listed again after a restart or reconnect)
  is tracked, as before, and now also reported as `EngineOutput::OrderAdopted`, carrying the
  order as tracked and the terms its report stated (`reported`). Whether to cancel it, hand it to
  a strategy or leave it is the consumer's decision. A report of such an order whose quantity is
  zero or negative is not tracked, and is reported as `EngineOutput::OrderNotAdopted`, carrying
  the order as reported and an `OrderNotAdoptedReason` (`QuantityNotPositive`). The refusal is not
  remembered, so it is emitted again for every such report of the order. Both are emitted
  for an order snapshot and for an account snapshot, after that event's `OrderTermsDiverged`
  outputs. The types are in `engine::state::order::applied`.

- **The engine follows an order a venue replaces** (`rustrade`, `rustrade-execution`). Some venues
  carry out a change to a working order by replacing it, under a new venue order id, a new client
  order id, or both. A report can now say so: `OrderReport` gains `replaces`, an optional
  `Replaces { id, cid }` naming the venue order id, and the client order id when it changed, of
  the order replaced (`OrderReport::with_replaces`, `Replaces::new`, `Replaces::with_cid`).
  `OrderReport`'s rustdoc gives the producer's obligations: link only on the venue's own word and
  on a report naming the replacement's venue order id, report the replacement in totals (fills of
  the order replaced included), and send the old order's end after the replacement. A report linked to an order the engine tracks keeps it one
  order:
  - **A new venue order id** under the same client order id is followed when the link names the
    id held.
  - **A new client order id**: the order moves to it, found by the client order id the link names
    or else by its venue order id, keeping its strategy, fills and terms, with no cancel reported.
    A cancel or amend in flight under the old id is dropped, and its answer is ignored. The
    order's position routing and reduce-only record move with it (`ReduceOnlyBook::rekey`).
  - **Late reports of the order replaced**, naming a venue order id it was replaced from, are
    ignored, working or ended, so the cancel of the old order a venue reports alongside its
    replacement no longer ends the order. A late fill on such an id still counts towards the order
    and routes to its position, also after the order retires. `TrackedOrder::superseded_ids` holds
    the last `MAX_SUPERSEDED_IDS` (16) of them; serialised beside the order once any is set.
  - Each replace followed is reported as `EngineOutput::OrderReplaced` (`OrderReplaced { key, id,
    replaced }`, in `engine::state::order::applied`, and `OrderReportsApplied::replaced`), before
    any other output of the event. The engine's own amend answered under a new venue order id
    records the old id in the same way, without that output.

  A link is ignored on a report naming no venue order id, and on a report under a client order id
  already retired, such as a replay of a replace already followed. An unlinked report naming a
  different venue order id is still refused. The live clients do not link replaces yet.

- **The simulated venue links a reassigned order to the id it replaces, and can restart it**
  (`rustrade-execution`). With `AmendConfig::reassign_id`, the account stream's report of the
  amended order now carries `replaces`. The new `AmendConfig::filled_restarts` (with
  `with_filled_restarts`; off in `FULL` and `NONE`) models a venue that replaces the order with a
  new one: the order under the old id is then reported cancelled, with what filled under it, after
  the report of the amended order, which stays in totals.

- **A test hook to change a resting order on the simulated venue from outside any client**
  (`rustrade-execution`). `SimulatedVenue::modify_externally(cid, change)` amends the order as a
  change made in the venue's own interface would, and reports it only on the account stream, for a
  test of how a consumer learns of an order changed without it. `change` is an `ExternalChange`
  (an `AmendPatch` converts into one): the patch, and optionally a new client order id
  (`ExternalChange::with_cid`). The change never passes through a client, so the venue's
  `AmendConfig` (what a client may ask to amend) does not limit it, and it may change an order
  seeded through `initial_state`, which then holds what it needs. The book's rules apply as to
  `amend_order`: the venue's refusals, trading, queue priority, a reassigned id and the reported
  events. Two differ:
  - **A new client order id renames the order**, as a venue's amend or replace under a new client
    order id does. The order works on under the new id with its venue order id (unless one is
    reassigned), its queue position as the priority rule allows, its deadline and its hold, and
    the old id no longer finds it. Its snapshot is linked to the order it renames
    (`OrderReport::replaces`: its venue order id before the change, and the old client order id).
    A new id that already names an order the venue holds is refused with `AmendRefusal::Venue`.
  - **An amend to a positive quantity no more than the filled quantity ends the order**, as a
    Binance spot amend does, instead of being refused: its hold is released and it is reported
    ended as `Expired`, with what filled, its quantity cut to that. A price in the patch is not
    applied, and the market refusals do not apply. Whether other venues end such an order or
    refuse the amend is not known, so the rule is not configurable yet. A client's own amend is
    still refused (`AmendRefusal::QuantityNotAboveFilled`).

  A running `MockExchange` takes it as `MockExchangeRequest::modify_externally`, whose events go
  to the account stream. `RestingOrder` gains `kept_place_since`: the time an order joined its
  queue, kept when an amend that keeps its place moves its `time_exchange`.
  `OpenOrders::amend_renaming` and `AccountState::amend_order_renaming` amend an order queued
  under one client order id onto another.
- **Building the engine state logs each instrument without a quantity step** (`rustrade`).
  `EngineStateBuilder::try_build` (and `build`) checks every instrument's
  `Instrument::try_quantity_step` once per build. An instrument whose spec gives no step (counted
  in a unit other than the one a position is counted in, or an increment not above zero) is
  logged at `warn` with the reason, naming the asset the spec counts in where it names one, since
  neither a position left by a base-asset fee nor a close order is then rounded to a step. An
  instrument with no spec is logged at `debug`, as is normal when running without specs.

### Changed
- **Breaking: reconnect waits are jittered, fully by default** (`rustrade-data`).
  `ReconnectionBackoffPolicy` gains `backoff_jitter_percent`: each wait is drawn at random from
  the top that many percent of the backoff. At the new `DEFAULT_BACKOFF_JITTER_PERCENT` (100) a
  wait falls anywhere from no wait to all of the backoff. Streams that drop together, such as
  every stream to a venue that dropped them all at once, no longer reconnect at the same instants,
  in bursts against the venue's connection limits. A wait the policy draws is still never longer
  than `backoff_ms_max`, and `0` gives exactly the old waits. On average a wait is now half the
  backoff, so a stream retries sooner than before, and about twice as often once the backoff
  reaches its cap; a lower percent keeps a floor under each wait, and a higher `backoff_ms_max`
  retries less often. A retry-after hint given to `with_reconnect_backoff_reporting_hinted` that
  is longer than the drawn wait is still waited exactly, with no jitter.
  `STREAM_RECONNECTION_POLICY` uses the default, so market streams and `AccountStreamOptions`
  (`rustrade`) jitter by default, and a configuration deserialized without the field gets it.
  Building the policy with a struct literal or `::new` now needs the fourth value. IBKR's wait
  after a connection that ends at once is jittered the same way. The backoff no longer overflows
  a very large `backoff_ms_max`, and a `backoff_ms_initial` above the cap now waits the cap.
- **Breaking: a refused IB client ID has its own error when `IbkrClient` connects**
  (`rustrade-execution`, `ibkr` feature). When TWS/Gateway refuses the connection because another
  connection holds the client ID (IB code 326), `IbkrClient::connect_sync` and
  `connect_sync_lenient` now return the new `IbkrConnectError::ClientIdInUse { client_id }` instead
  of a `ConnectivityError::Socket` string, so a caller can tell it from an unreachable host without
  matching text. `connect_sync_lenient` now returns `IbkrConnectError` instead of
  `UnindexedClientError` (never its `Contracts` variant). Any other connect failure stays
  `IbkrConnectError::Connect`, its socket message now prefixed `IB connect:`. TWS/Gateway can hold
  an ID briefly after its connection closes, so connecting again after a backoff can succeed; a
  refusal that persists means the ID is shared with another connection. The library does not
  retry.
- **Breaking: London Strategic Edge history moves to `LseClient` on LSE Data 3.0**
  (`rustrade-data`, `lse`). The data is not redistributable and an organisation needs the
  provider's licence (<https://londonstrategicedge.com/licence>).
  - `fetch_candles`, `collect_candles`, `fetch_option_flow`, `collect_option_flow` and the
    catalogue are on `LseClient`; `LseVaultClient` is removed (see the entry on exports below).
    `reference` (`fetch_catalog`, `LseCatalogEntry`) is replaced by `catalogue`.
  - A candle fetch takes an `LseCandleRequest` (market, symbol as the market's REST listing spells
    it, interval, range, and `as_published()` for unadjusted prices). It downloads aligned chunks
    of `with_chunk_bars` bars (default 50,000), each checked against its SHA-256 and size before
    any bar is yielded, and fills `trade_count`. A chunk the provider stores nothing for yields no
    bars.
  - Option candles are plain `Candle`s from `fetch_option_candles(ticker, interval, ..)`;
    `LseOptionCandle` and `collect_option_candles` are removed.
  - `LseOptionPrint` loses `id` (the provider no longer sends one) and renames `volume` to `size`,
    and gains `pair_id` and `venue`. The print tape is paged by time rather than by offset, because
    the provider orders prints sharing an instant differently from one request to the next;
    `with_page_limit` is removed.
  - `LseCandleSource::new` and `resolve` take the `LseMarketCode` the symbol is listed in, and
    `replay_candles` takes an `Arc<LseClient>`. Symbols stay in the websocket spelling (`EUR/USD`,
    `VOD.L`) and are translated for REST by `market::rest_symbol_for`.
  - `LseError::Api` and `RateLimited` carry the provider's error `code`. `UnknownMarket` and
    `NonMonotonicCandles` are new, and `UnexpectedCandleRange` reports the bar's open and the
    window. `CursorOverflow`, `NonMonotonicCandlePage` and `OptionFlowWindowSaturated` are removed,
    and `UnexpectedOptionFlowRow` names the contract's `ticker` instead of a print id.
  - Each client admits one request at a time by default (was two): the provider allows one
    download per key. Requests start a second apart by default (was 300 ms), the free plan's 60
    calls per minute; `with_pace` lowers it for a larger allowance.
- **Breaking: London Strategic Edge exports, bond yields and the economic calendar move to LSE
  Data 3.0** (`rustrade-data`, `lse`). The data is not redistributable and an organisation needs
  the provider's licence (<https://londonstrategicedge.com/licence>).
  - The export job flow is removed with the hosts it ran on: `LseVaultClient` (`submit_export`,
    `export_status`, `await_export`, the old `download_export`), `LseExport`, `LseExportJob`,
    `LseExportJobStatus`, `LseExportStatus`, `LseExportTimeframe` and `LseExportRange` (whose end
    was exclusive; an `LseWindow` of dates includes both ends). Exports are single requests on
    `LseClient` (see Added); a cut transfer is requested again, since the provider no longer
    resumes one.
  - `bond_yield`, `calendar`, `data_api` (`LseDataApiClient`) and `quota` (`QuotaStatus`) are
    removed; bond yields, economic observations and releases are read from `macroeconomic` by the
    catalogue's codes (`US10Y`, `US.inflation_rate`). The provider's new series carry no release
    impact level and no country or maturity vocabulary of their own.
  - The Parquet decoder (`lse-parquet`) reads LSE Data 3.0 files: `read_export(path, data,
    exchange, instrument)` takes the `LseExportData` the file was exported as, and
    `read_export_rows` yields `(time, DataKind)` without an instrument key. Candles are checked and
    stamped as on the CSV path (shared rules, `close_time` = open + interval) and prices convert
    through their shortest decimal text, so a bar is the same from either format; the trade slice
    decodes to `PublicTrade`s. Greeks are not decoded (`fetch_option_greeks` reads them).
    `symbols_in_export` is removed: the files carry no symbol, so nothing checks that a file
    belongs to its instrument.
  - `LseError`: `IntegrityMismatch` becomes `{ expected, actual }`, and `MissingChecksum`,
    `DestinationExists`, `ExportMismatch`, `UnsupportedExportData` and `UnexpectedTradeKind` are
    new; a damaged download is classified `Network` (resumable).
    `QuotaExceeded`, `ExportFailed`, `ExportTimeout`, `ExportJobMismatch`, `SymbolMismatch` and the
    bond-yield and calendar variants are removed, as is `LseErrorKind::Timeout`.
    `TimestampNotRepresentable` reports the value and its unit.
- **Breaking: the London Strategic Edge websocket moves to LSE Data 3.0's four sockets**
  (`rustrade-data`, `lse`; part of #914). The data is not redistributable and an organisation needs
  the provider's licence (<https://londonstrategicedge.com/licence>).
  - `WEBSOCKET_URL` is replaced by one constant per socket (see Added). `LseCrypto` streams on
    the London socket; `LseEquities` is US stocks and ETFs only, with UK, European and Canadian
    listings on their own connectors.
  - A subscriber holds one connection per socket, not one in all, so the subscription cap (16 per
    connection on a free key) is per socket.
  - A subscription whose listing its connector's socket does not stream is refused before
    connecting: `.L`, `.EU`, `.TO` and `.F` belong to the UK, European, Canadian and futures
    connectors, FX, crypto and CFDs take `BASE/QUOTE` pairs, and US equities refuse those
    suffixes and the Asian ones no socket streams (`.HK`, `.KS`, `.T`, `.NS`, `.AX`, `.TW`). The
    provider confirms such a symbol and then sends nothing for it.
  - Replay is removed, as the provider removed it: `LseSubscriber::with_resume`, the `resume`
    module (`LseResumeState`), `transformer::LseResume`, `LseTick::replay` and
    `LseMessage::ReplayStarted`. A reconnect resumes live, and missed ticks are not recovered.
  - `LseTick::time_exchange` keeps the nanoseconds the major forex pairs and European equities
    send (was rounded to microseconds), and a numeric `ts` is refused.
  - `LseTick::volume` is an `Option<Decimal>`: `None` where the provider sends `null`, as on every
    European equity tick. A trade decoded from such a tick has `amount` `0`.
  - `market::LseDataset`, `LseSlug`, `slug` and the errors `LseError::UnknownDataset` and
    `AmbiguousSlug` are removed; the websocket category check is declared per connector.
  - `market::quote_asset` and `market::underlying` return a `Result`: `.TO` is CAD (was USD), and
    a `.EU` listing is refused with the new `LseError::UnknownQuoteAsset`, since the provider
    publishes no currency for listings from several European venues. `instrument_index_for` and
    `LseCandleSource::resolve` return that error for a `.EU` symbol.
- **Breaking: the shared-connection stream no longer hands its transformer anything on
  attaching** (`rustrade-data`). `SharedTransport::Attached`, `SharedTransport::take_attached` and
  `AttachedTransformer` are removed; only London Strategic Edge replay used them.
- **Breaking: Alpaca's refused connection is `ConnectionLimit`** (`rustrade-data`, `alpaca`). A
  connection refused because another holds the feed returns `SocketError::ConnectionLimit`
  (`DataError::ConnectionLimitReached` from a stream) instead of `SocketError::Subscribe`.
- **Breaking: `SocketError` is `#[non_exhaustive]`** (`rustrade-integration`). It gains
  `ConnectTimeout { timeout }`, and future failure kinds are added the same way, so a `match` on it
  needs a wildcard arm.
- **Breaking: IBKR name-only contracts move out of `ContractRegistry`** (`rustrade-instrument`,
  `rustrade-data`, `rustrade-execution`, `ibkr`). `ContractRegistry::register_by_name_only` put a
  contract under a name for lookups by name only and removed the name's contract ID mapping, so on
  a registry shared with an `IbkrClient`, registering a traded name that way for a market data
  subscription left IB's fills, orders and positions for it unattributed: the client dropped them.
  `register_by_name_only` is removed, and every name in a `ContractRegistry` now has a contract ID
  that maps back to it. Lookups by name only use the new `ContractsByName` (`insert`,
  `get_contract`), which takes any contract, resolved or not, and keeps no contract ID mapping.
  Both implement the new read-only `ContractLookup`, and `IbkrMarketStream::init` takes any
  `ContractLookup` by value instead of an `Arc<ContractRegistry>`, so a market data stream can read
  an `IbkrClient`'s `contract_registry().clone()` without being able to change it. Migrate
  `registry.register_by_name_only(name, contract)` to `contracts.insert(name, contract)` on a
  `ContractsByName`, and pass it (or the registry) to `init` without the `Arc`: a clone of either
  shares its contents.
  `ContractRegistry::register` and `IbkrClient::register_contract` now document that registering a
  name again with another contract frees its earlier contract ID, so fills IB still reports under
  that ID are no longer attributed to the name.
- **Breaking: the simulated venue's reads refuse an instrument it does not know**
  (`rustrade-execution`). `MockExecution::account_snapshot`, `fetch_open_orders` and
  `fetch_trades` left out a requested instrument the venue neither trades nor holds an order on,
  including one it trades spelled in another case (`btcusdt` for `BTCUSDT`), so a read filtered to
  it returned nothing, as if it had no orders, fills or position, where a live venue refuses a
  symbol it does not list. All three now fail with `ApiError::InstrumentInvalid` on the first such
  instrument, as `open_order` already did. An empty `instruments` slice is not checked. The venue
  decides, so `SimulatedVenue::account_snapshot` and `SimulatedVenue::orders_open` return
  `Result<_, UnindexedApiError>`, the new `SimulatedVenue::trades_between` is what
  `fetch_trades` reads, and `MockExchangeRequest::fetch_account_snapshot`, `fetch_orders_open`
  and `fetch_trades` answer with a `Result` (`fetch_trades` also takes the instruments). With
  this, every client refuses an instrument it cannot match (Alpaca's `fetch_trades` still reads a
  contract past its expiry without a lookup), so the `ExecutionClient` contract on
  `account_snapshot`, `fetch_open_orders` and `fetch_trades` says it must.
- **Breaking: Binance isolated margin reads refuse a pair the client is not configured for**
  (`rustrade-execution`, `binance`). `BinanceMargin::account_snapshot`, `fetch_open_orders` and
  `fetch_trades` on an isolated client left out, with a warning, a requested instrument not in
  `BinanceMarginConfig::isolated_symbols` under that exact name, case included, so a read
  filtered only to it returned nothing, as if it had no orders, fills or isolated balance. All
  three now fail with `ApiError::InstrumentInvalid` on the first such instrument, before sending
  anything to Binance. Add the pair to `isolated_symbols`, or correct the name. An empty
  `instruments` slice still reads every configured pair.
- **Breaking: IBKR reads refuse an instrument the client cannot match to IB's reports**
  (`rustrade-execution`, `ibkr`). `IbkrClient::account_snapshot`, `fetch_open_orders` and
  `fetch_trades` silently left out a requested instrument that is not in the client's contract
  registry under that exact name, case included (`aapl` for a registered `AAPL`), so a read
  filtered to it returned nothing, as if it had no orders, fills or position. All three now fail
  with `ApiError::InstrumentInvalid` on the first such instrument, before sending anything to IB.
  Register the contract with `IbkrClient::register_contract`, or correct the name. An empty
  `instruments` slice is not checked.
- **Breaking: Alpaca reads refuse an instrument Alpaca does not list under that name**
  (`rustrade-execution`, `alpaca`). `AlpacaClient::account_snapshot` reported a requested equity
  or option Alpaca does not list (`NOPE`) as flat with no open orders, complete, without having
  looked, and a crypto pair named without its `/` (`BTCUSD`) the same way while the pair had open
  orders and a balance, which Alpaca reports under `BTC/USD`; `fetch_open_orders` and
  `fetch_trades` returned nothing for either. All three now check, before reading anything, that
  Alpaca lists each requested name, ignoring case, and fail with `ApiError::InstrumentInvalid` on
  the first it does not; for a name Alpaca lists under another symbol, the reason names that
  symbol. Each name not yet known costs one request, `GET /v2/options/contracts/{symbol}` for an
  OCC symbol and `GET /v2/assets/{symbol}` for any other, against the rate limit shared with
  orders; a listed name is remembered for the client's life, by every clone. An inactive asset
  or an expired contract is still listed, so its history can be read. Alpaca does not keep
  every expired contract (one that expired in January 2023 is no longer found), so
  `fetch_trades` does not look up an OCC symbol whose expiry, read from the symbol, is before
  today (UTC): it reads that contract's trades, and a misspelt past contract reads as having
  none. `account_snapshot` and `fetch_open_orders` look up every name, so they refuse a contract
  Alpaca no longer keeps. An empty `instruments` slice is not checked. An empty name, `.` or `..`
  is refused without a request. The `ExecutionClient` documentation now tabulates how each client
  matches instrument names, what spelling it reports, and what it does with a name it cannot
  match, and `CONTRIBUTING.md` states the rule new clients follow.
- **Breaking: `StockSplitSource::fetch_splits` returns a stream that borrows only the source**
  (`rustrade-integration`). The stream's type captured `filter` too, though every implementation
  copies what it needs from the filter first, so a caller could not pass a temporary filter and
  keep the stream. The signature now ends `+ use<'_, Self>`, and the trait documents that the
  stream borrows `self` only. An implementation outside this repo must add `+ use<'_>` to its
  `fetch_splits` return type; callers need no change.
- **Breaking: Hyperliquid perpetual reads refuse a coin no DEX listed, or one spelled otherwise**
  (`rustrade-execution`, #1047). `HyperliquidClient` checked a requested perpetual's form, DEX and
  collateral, but not that the DEX lists its coin, so `account_snapshot` listed an unlisted
  perpetual (`FOOBAR-USDC-PERP`) with no open orders, complete, without having looked; under
  another spelling of a listed coin (`btc-USDC-PERP` for `BTC`) it did so while the perpetual had
  open orders, reported under Hyperliquid's spelling. `account_snapshot`, `fetch_open_orders` and
  `fetch_trades` now fail with `ApiError::InstrumentInvalid` before reading anything for a coin
  no DEX traded listed when the client connected, or one spelled otherwise than Hyperliquid, even
  only in ASCII case. A delisted perpetual stays listed, so its history can still be read.
  `open_order` refused both already, but told a misspelled coin to reconnect; its reason now names
  the spelling to use. The client reads each DEX's perpetuals once, at `connect`, so a perpetual
  listed since is refused until the client connects again, as for orders. An empty `instruments`
  slice is not checked.
- **Breaking: Hyperliquid spot reads refuse an instrument naming no spot pair the client trades**
  (`rustrade-execution`, #1043). `HyperliquidSpotClient::account_snapshot` listed every requested
  instrument with no open orders, complete, even one naming no listed pair, so it reported an
  instrument it had not looked at; under another spelling of a listed pair (`hype-usdc-SPOT` for
  `HYPE-USDC-SPOT`) it did so while the pair had open orders, reported under Hyperliquid's
  spelling. `account_snapshot`, `fetch_open_orders` and `fetch_trades` now fail with
  `ApiError::InstrumentInvalid` before reading anything, as the perpetuals client does, for a name
  that is not `BASE-QUOTE-SPOT`, names no pair in `spotMeta`, or spells a listed pair's tokens
  otherwise than Hyperliquid; the reason names the spelling to use, as `open_order`'s refusal
  does. A pair the client holds no record of makes it read `spotMeta` again first, as before.
  When that read fails, the pair may have been listed since, so the reads fail with the read's
  error (a `ConnectivityError` for a network fault), and `open_order` leaves the order
  `NotPlaced(NotSent)` for a network fault, or rejects it with a rate limit, instead of refusing
  the instrument. An empty `instruments` slice is not checked.
- **Breaking: `ExecutionClient::account_snapshot` must return balances for the requested assets
  only** (`rustrade-execution`, `rustrade`, #998). They are matched as `fetch_balances` matches
  them: an empty slice means every asset held, and names are compared ignoring ASCII case. The
  contract said a client may return others; every client in the workspace now filters (see
  Fixed), so an implementation outside it must too. The `ExecutionManager` still drops a balance
  for an unregistered asset, but logs it at `error!` instead of `warn!`, as a client that broke
  the contract (or, when the map registers no asset for the exchange, as a map that asked for
  every balance). To carry the assets to the simulated venue, `SimulatedVenue::account_snapshot`
  and `MockExchangeRequest::fetch_account_snapshot` take them, and
  `MockExchangeRequestKind::FetchAccountSnapshot` carries them in a new `assets` field; pass
  `&[]` or an empty `Vec` to keep every balance.
- **Breaking: `ExecutionClient::account_snapshot` states its contract for `instruments`**
  (`rustrade-execution`, `rustrade`, #1041). A client returns entries for the requested
  instruments only, each one it read listed whether or not it has orders; an instrument it could
  not read is left out, listed incomplete and `Unreported`, or fails the call, never listed with
  an empty, complete order list; an empty slice means every instrument with something to report
  (Binance spot and cross margin need instruments and read none). The `ExecutionManager` now
  drops an entry for an instrument the map does not register and logs the names at `error!` once
  per snapshot, as it does a stray balance, instead of failing the whole snapshot (and with it
  every account-stream open); that holds for every snapshot it indexes, a `Snapshot` event on the
  account stream included. `AccountEventIndexer::snapshot_partitioned` skips such an entry too:
  `PartitionedSnapshot::untracked` is renamed `untracked_assets`, beside a new
  `untracked_instruments`. `AccountEventIndexer::snapshot` still fails on either.
  `SimulatedVenue::account_snapshot` and `MockExchangeRequest::fetch_account_snapshot` take the
  instruments, and `MockExchangeRequestKind::FetchAccountSnapshot` carries them in a new
  `instruments` field; pass `&[]` or an empty `Vec` for every instrument.
- **Breaking: `IbkrSubscriptionKind` is `#[non_exhaustive]` and no longer `Copy`**
  (`rustrade-data`, #1019). It gains `Candles(IbkrCandleRequest)`; a `match` on it needs a
  wildcard arm, and a copy of it a `.clone()`. It also derives `PartialEq` and `Eq`.
- **Breaking: `rustrade::logging::AuditSpanFilter` is renamed `ReplicaLogFilter`** (`rustrade`).
  It no longer looks at a span: it drops the log lines a `StateReplicaManager` repeats while it
  updates its replica (see Fixed). There is no deprecated alias: replace `AuditSpanFilter` with
  `ReplicaLogFilter` where a subscriber is built by hand. `init_logging` and `init_json_logging`
  install it as before.
- **A third-asset fee the engine cannot value logs one WARN per instrument, then DEBUG**
  (`rustrade`). It logged at INFO on every such fill. Now the fill that takes the instrument's
  `TearSheet::fills_fee_unconverted` from zero to one logs a WARN, and later ones log at DEBUG.
  The WARN goes to the instrument's first such fill whatever its fee asset or reason, including
  one that arrives before the pricing instrument's first price. `TearSheetGenerator::reset`
  re-arms it. Each fill is still reported as `EngineOutput::FeeConversion` and counted.
- **The engine logs each user command and each routine order update at DEBUG, not INFO**
  (`rustrade`). Every `Command` the engine actions (`SendOpenRequests`, `SendCancelRequests`,
  `SendCancelThenOpenRequests`, `SendAmendRequests`, `ClosePositions`, `CancelOrders`, each with its
  payload), a fill sized to trade free base past the position it reduces, an order followed or
  re-keyed after a venue replaced it, and an order's terms adopted from a venue's report. At high
  order rates (backtests, simulations, reinforcement-learning training) these lines dominated an
  INFO log. INFO keeps lifecycle, connectivity and margin events and anything unusual; enable
  `rustrade::engine=debug` to see the per-order lines again.
- **Breaking: the IBKR market data stream reconnects and resubscribes by itself** (`rustrade-data`,
  `rustrade-instrument`, #877). `IbkrMarketStream::init` is now `async`, takes a
  `MarketStreamOptions` (reconnect backoff and optional silence timeout, as for the other venues'
  market streams), and yields `MarketStreamResult` (`reconnect::Event<ExchangeId,
  Result<MarketEvent, DataError>>`) rather than bare results. When the connection is lost (the
  socket to TWS/Gateway closing, TWS/Gateway losing its link to IB's servers (1100) or regaining it
  with its subscriptions lost (1101), or the `ibapi` client shutting down) the stream yields the new
  `DataError::ConnectionLost`, then `Event::Reconnecting`, then connects again and makes every
  subscription anew; each failed attempt yields `DataError::ReinitFailed`. A connection made during
  a link outage is remade on the 1102 restore, and connections that end soon after opening space
  their reconnects out with the backoff. Before, a socket loss ended the stream, and a 1101 left
  every subscription silent with nothing reported. The stream no longer ends by itself, not even
  when every subscription has ended (it stays open, silent): drop it to stop it. `disconnect` is
  removed (dropping closes the connection, on a thread of its own, so the dropping task never
  blocks), and the per-connection stream is no longer public. Every request passes a per-connection
  rate limiter, `IbkrStreamConfig::max_messages_per_second` (default 40; IB documents 50 per second
  for all clients of one gateway together), so resubscribing many lines does not exceed IB's message
  rate; a serialized configuration without it still loads. IB's link codes 1100, 1101 and 1102 are
  in `rustrade_instrument::ibkr::codes`.
- **Breaking: `IbkrStreamConfig` is `#[non_exhaustive]`, and `QuoteAggregator::new` takes the
  instrument's security type** (`rustrade-data`, #877). Build the configuration with
  `IbkrStreamConfig::new(host, port, client_id)` (or `Default`) and the `with_*` methods rather
  than a struct literal; a serialized configuration without `market_data_type` still loads, as
  live. The security type decides which prices mean "no quote" (see Fixed).
- **Breaking: `DataKind` is `#[non_exhaustive]`** (`rustrade-data`, #881). It gains
  `TradingStatus` (see Added), and kinds will keep being added as venues publish them, so a `match`
  on it outside `rustrade-data` needs a wildcard arm. The engine's `DefaultInstrumentMarketData` and
  the simulated venue ignore `TradingStatus`; a kind added later that reaches their wildcard arm is
  logged (a rate-limited warning naming it) rather than ignored silently.
- **Breaking: `SubKind` and `DynamicStreams` are `#[non_exhaustive]`, and `SubKind` gains
  `TradingStatuses` and `PriceBands`** (`rustrade-data`, #881). Kinds keep being added as venues
  publish them, so a `match` on `SubKind` outside `rustrade-data` needs a wildcard arm.
  `DynamicStreams` gains the public fields `trading_statuses` and `price_bands`; it is
  `#[non_exhaustive]` so that a later kind's field is not a breaking change, which means
  destructuring it outside `rustrade-data` needs `..` and only its `init*` constructors build it.
  `DynamicStreams::select_all` requires `MarketStreamResult<_, TradingStatus>` and
  `MarketStreamResult<_, PriceBand>` to convert into its output too;
  `MarketStreamResult<_, DataKind>` does.
- **Breaking: `BarterError` is renamed `RustradeError`, and `BarterStreamExt` is renamed
  `RustradeStreamExt`** (`rustrade`, `rustrade-integration`). The old names came from the project
  rustrade was forked from. There are no deprecated aliases: replace `rustrade::error::BarterError`
  with `rustrade::error::RustradeError`, and `rustrade_integration::stream::ext::BarterStreamExt`
  with `rustrade_integration::stream::ext::RustradeStreamExt`. The variants, methods and serde
  representation are unchanged.
- **Breaking: a split rescales the engine's view of the orders it tracks** (`rustrade`). On a
  stock split, the engine kept each tracked order on its pre-split terms, so a strategy read an
  order for 10 shares at 100 after a 2-for-1 split where the venue now held one for 20 at 50. A
  reverse split was worse: the venue's next report showed less filled than the engine held, so
  the engine refused it as stale and kept the old terms. Now `process_corporate_action` rescales
  each order of the split equity, and each order of an option a standard split adjusts, exactly,
  with no rounding: the quantity and the filled quantity × the ratio, and the limit price, every
  trigger and activation price, a trailing stop-limit's stop price and limit offset, and an
  absolute trailing offset ÷ the ratio. A percentage or basis-point offset is unchanged. An amend in flight
  has its new values rescaled too. The venue's next report of each order replaces the rescaled
  state whatever its time, even with less filled, and every term it states is taken
  (`TrackedOrder::split_unreported` is `true` until then). A fill does not count, as it states no
  terms. The engine still sends nothing on a split. `OpenOrderAtSplit` replaces
  `price_pre_split` and `quantity_pre_split` with `pre_split` and `post_split`, each an
  `OrderTerms`, so a stop order's trigger is listed too, and is now `#[non_exhaustive]` (build
  one with `OpenOrderAtSplit::new`); an `OpenOrdersAtSplit` output serialized before this change
  does not read back. A serialized `TrackedOrder` carries `split_unreported` while it is `true`,
  and one without the field reads back with it `false`. The audit replica applies the same
  rescale. A rescale that overflows `Decimal` rejects the whole action with
  `ArithmeticOverflow`, as a position's does. What the simulated venue does on a split is in the
  next entry.
- **A split cancels the simulated venue's orders on the split equity** (`rustrade-execution`,
  `rustrade`). The simulated venue did nothing on a split: it kept each order on its pre-split
  terms and filled it against post-split prices, so a backtest had to cancel the orders itself.
  `SimulatedVenue::apply_corporate_action` now applies a stock split as many venues do: it
  cancels every order on the instrument, resting or held, releasing what each held and reporting
  each as an ended `Cancelled` order snapshot stamped at the split, which the engine takes in
  place of the rescaled order. Until the instrument's next market observation the venue trades
  nothing on it: a market order is refused as unpriced, and a limit order, arriving or amended,
  rests uncrossed (`VenueInstrumentMarket::split_at`). The market it holds, restated, still values
  what the account holds. An action id applied once is not applied again
  (`CorporateActionResponse`), and the venue's snapshot keeps the ids. A backtest (`SimRunner`,
  `SimStepper`) hands each injected `EngineEvent::CorporateAction` to the venues listing its
  instrument as well as to the engine, and drops the market it folded for the instrument. A paper
  venue applies one sent with `PaperVenue::apply_corporate_action`, and a `MockExchange` one sent
  as `MockExchangeRequest::corporate_action`. A backtest with orders resting across a split now ends
  them at the split, unless the venue is configured to adjust them (see the next entry). What a
  split does to the options on the split equity is two entries below.
- **A split restates the simulated venue's holdings, and can adjust its buy limits**
  (`rustrade-execution`, `rustrade-instrument`, `rustrade`). On a stock split the simulated venue
  now restates the account's balance of the split equity (`total`, `free`, and a loan's principal
  and interest, multiplied by the ratio), and the market and borrow price window it values them
  at (prices divided by the ratio, sizes multiplied). `SimulatedVenue::apply_corporate_action`,
  `PaperVenue::apply_corporate_action`, `MockExchangeRequest::corporate_action` and
  `request_corporate_action` take the action's `SplitRoundingPolicy`, which a backtest passes on
  from the `EngineEvent::CorporateAction`, so the venue rounds as the engine does. Under `Floor`
  the balance is rounded down to a whole share and the fraction is paid as cash in lieu into the
  quote asset, at the held market's mid divided by the ratio (an approximation of the broker's
  price), reported as a balance snapshot. The new `MockExecutionConfig::split` (`SplitConfig`, one
  `SplitAction` for a forward split and one for a reverse) chooses what happens to the orders:
  `Cancel`, the default, or `Adjust`, which adjusts each resting buy limit as FINRA Rule 5330 has
  US brokers do (price divided by the ratio and rounded down to the tick, unfilled quantity
  multiplied and rounded down to a whole share under `Floor`, then to the quantity step) and
  cancels every other order. `SplitConfig::ADJUST_FORWARD` adjusts on a forward split and cancels
  on a reverse one, as Rule 5330 does. An adjusted order keeps its venue order id and is reported
  as an `Open` snapshot, which the engine takes in place of its own rescale; with no tick or step
  and fractional shares the two agree exactly. One whose hold the account can no longer afford is
  cancelled instead, with a warning. New `CorporateActionRefusal` reasons, each changing
  nothing: `HeldByAnotherInstrument` (an order on another instrument holds the equity),
  `FractionalShortUnderFloor` (under `Floor`, a loan or a holding below zero the split leaves
  fractional), `NoPriceForCashInLieu` (cash in lieu to pay and no market to price it) and
  `Overflow`. `SplitRoundingPolicy` moves to `rustrade_instrument::corporate_action`, still
  re-exported at `rustrade::SplitRoundingPolicy` and
  `rustrade::engine::state::position::SplitRoundingPolicy`, and gains
  `SplitRoundingPolicy::round_shares`, with which the engine and the venue both round.
- **A split restates the simulated venue's options on the split equity** (`rustrade-execution`).
  The simulated venue left options on a split equity untouched: their strikes and the account's
  positions kept their pre-split terms, so an option settled at expiry against the wrong strike
  and contract count, and a short call's collateral no longer matched the shares the restated
  balance held. Every order on an option on the equity is now cancelled at the split, whatever
  `SplitConfig` says, as options exchanges cancel the resting orders in options a split adjusts.
  On a standard split (a whole-number forward split, `SplitAdjustmentKind::Standard`) the venue
  adjusts the options as listed options are adjusted, matching the engine: every option's strike
  is divided by the ratio, exactly, with the contract size unchanged; the account's position in
  it is multiplied by the ratio and its entry price divided by it; and the market held for it is
  restated and trades nothing until observed again, as the equity's is. Short collateral follows:
  a call holds the restated shares, and a put the restated strike times the restated contracts.
  Where the exact division rounds the strike in its last decimal place, the venue holds or
  releases the difference in the quote asset and reports the balance, or refuses the split with
  the new `CorporateActionRefusal::OptionCollateralShortfall` if too little of it is free.
  `SimulatedVenue::instruments` reports the
  restated strikes, and the venue's snapshot carries them, so a restore gives the options their
  restated strikes (new `VenueRestoreError::RestatedStrikeOfNonOption` for a snapshot that names
  something else). A non-standard split (a reverse split, or a ratio that is not a whole number)
  changes what each contract delivers, and the options then trade under a new symbol, which the
  venue does not model: it is refused with the new
  `CorporateActionRefusal::OptionExposureAtNonStandardSplit` while the account holds a position in,
  or has an order on, an option on the equity, changing nothing so it can be applied once they are
  closed. With none, the options are left as they are.
- **Breaking: `OrderQuantityUnits::Base`, and why an instrument has no quantity step**
  (`rustrade-instrument`, #981). The new variant counts quantities in the instrument's own base
  asset without naming it, so a spec in it cannot disagree with the base. Before, a spot spec had
  to name the base as `OrderQuantityUnits::Asset`, and on an unindexed instrument a name spelled
  unlike the base's (`BTC` and `btc`) made `Instrument::quantity_step` return `None` with no
  error. `Asset` is compared with the base as the next entry says, and an instrument index
  registers no asset for `Base`.
  `Instrument::try_quantity_step` returns the same step as `quantity_step`, or a
  `StepUnavailable` saying why there is none: `NoSpec`, `OtherUnit` naming the spec's unit, or
  `NotPositive` with the increment. A `match` on `OrderQuantityUnits` needs an arm for `Base`.
- **Breaking: asset keys are compared as assets, not spellings** (`rustrade-instrument`,
  `rustrade-execution`, `rustrade`, #986). On unindexed keys, `Trade::holding_move` missed a spot
  fee the venue reported in the base spelled in another case (`BTC` against a base built as
  `btc`): the fee was not netted and the position not rounded to the step, so a mirror of the
  engine's positions overstated the account by the fee, with nothing reported. An indexed client
  resolves both names to one `AssetIndex`, so the engine and such a mirror disagreed.
  `Instrument::quantity_step` had the same flaw for an `OrderQuantityUnits::Asset` naming the
  base. The new trait `asset::SameAsset` says whether two keys name one asset on one exchange: an
  `AssetNameExchange`, and an `Asset` by its `name_exchange`, ignoring ASCII case, the rule the
  instrument index enforces uniqueness under and an indexed client resolves names by; an
  `AssetIndex` or `AssetNameInternal` by `==`. `holding_move`, `quantity_step`,
  `try_quantity_step`, `Position::apply_carry` and the engine's instrument state now require
  `AssetKey: SameAsset` instead of `PartialEq`, so a custom asset key type needs an
  implementation. `PartialEq` on the key types stays exact. The new `Underlying::classify`
  returns which asset of the pair a fee is in, `FeeAsset::Base`, `Quote` or `Other` (such as
  BNB), by the same rule.
- **Breaking: the simulated venue refuses a configuration that spells one asset two ways, and
  can return its configuration errors** (`rustrade-execution`, `rustrade`, #991). The venue keyed
  balances and looked up prices and the fee asset by exact spelling, so a configuration naming one
  asset as `BTC` in one place and `btc` in another split it in two, silently: a buy credited a new
  `btc` balance beside the configured `BTC`, and a fee asset configured as `bnb` against a `BNB`
  balance fell back to the base/quote fee rule. A live venue spells each asset one way. The venue
  now reads every asset name its configuration gives it (the instruments' base, quote and
  settlement assets, the account's balances, the fee asset, the spot margin configuration and the
  fee model overrides) and refuses two that name one asset under `SameAsset` but differ in
  spelling, with `AssetSpelledTwice` naming both and where each was read. New
  `SimulatedVenue::try_new` and `try_new_market_driven` return a `VenueConfigError` for this and
  for every refusal `new` and `new_market_driven` panicked on (a duplicate seeded order, a seeded
  position with no entry price, an unsecured short option, a seeded day order the session close
  cannot place); those two still panic, with the error. `SimulatedVenue::from_snapshot` refuses
  the same with the new `VenueRestoreError::AssetSpelledTwice`. The backtest and paper trading
  builders now return such a configuration as `RustradeError::ExecutionBuilder` instead of
  panicking.
- **Breaking (`rustrade-execution`, `alpaca` feature): a replaced order, and a replacement Alpaca
  rejects, end as an order snapshot.** The account stream reports Alpaca's `replaced` event as
  an `OrderSnapshot` of a cancelled order with what it filled, instead of `OrderCancelled`, so a
  reader that followed the replace ignores the end of the order it left. A `rejected` event for
  a replacement, which Alpaca sends when the old order filled first, is reported the same way
  instead of `OrderCancelled` with a rejection error, since the order was working; every
  `rejected` event naming an order it replaces is read so, whatever its reason. A `rejected`
  event for any other order is unchanged. A `replaced` payload whose side or type cannot be read
  is still reported as `OrderCancelled`.
- **`binance-sdk` 78.0.0 → 78.1.0** (`rustrade-execution`, `binance` feature, #968). The SDK adds
  Binance spot's optional quote notional limit to its order parameters, and an optional event
  filter to the user-data stream subscription. The clients set neither, so the requests they send
  are unchanged, and the SDK internals the clients rely on are unchanged.
- **Breaking: `Orders` tracks each order as a `TrackedOrder`** (`rustrade`). `Orders.0` maps a
  `ClientOrderId` to a `TrackedOrder` (its `order`, and `terms_times()`: a `TermsTimes` saying
  when the venue last stated each term) rather than to the `Order` itself, so that the times of
  an order's terms live with it and survive a restored engine. Read the order through `.order`,
  or through the new `Orders::get`, `Orders::iter` and `Orders::values`, which yield the `Order`s;
  `Orders::tracked` yields the `TrackedOrder`. `OrderManager::orders` is unchanged, and
  `Orders::new` still takes the orders themselves. In JSON and other self-describing formats the
  serialized form is unchanged, with `terms_times` beside the order's fields once set, so an
  `Orders` serialized before reads back. In a format that is not self-describing, such as
  bincode, it changes and an old one does not read back.
- **Breaking: the engine's order snapshot path takes the whole report and returns what it did**
  (`rustrade`).
  - `OrderManager::update_from_order_snapshot` takes a `Snapshot<&OrderReport>` and returns a
    `SnapshotApplied` (whether it retired the order, and in `orders` the `OrderReportsApplied`
    saying what it did to the order). `InstrumentState::update_from_order_snapshot` takes a
    `Snapshot<&OrderReport>` too, and `InstrumentState::update_from_account_snapshot` returns the
    `OrderReportsApplied` of its reports.
  - `FillsApplied` gains an `orders` field (an `OrderReportsApplied`, defaulting when deserialised)
    and a third type parameter, `ExchangeKey`, defaulting to `ExchangeIndex`.
  - `UpdateFromAccountOutput::PositionDrift(drift)` is replaced by
    `UpdateFromAccountOutput::AccountSnapshot { drift, orders }`, which carries what the
    snapshot's order reports did alongside its position drift.
  - **An order is retired against the quantity tracked, not the snapshot's.** A snapshot that
    does not state its quantity no longer retires an order on a quantity that may be an echo of
    the placement. Every arm now retires at or below zero remaining, so an order reported filled
    beyond its quantity is retired (with a warning) rather than kept. While an amend is in flight,
    an order is retired only once nothing is left of the greater of its quantity and the amend's.
  - `OrderKind::is_conditional_unresolved` is public (`rustrade-execution`).
- **Breaking: `MockExecutionConfig` is built with `new` and `with_*` setters** (`rustrade-execution`,
  #921). Adding a setting no longer breaks every caller.
  - It is `#[non_exhaustive]`: outside `rustrade-execution`, a struct literal (including one with
    `..base`) no longer compiles. The fields stay public, so a built config can still be read and
    changed in place.
  - `MockExecutionConfig::new(mocked_exchange, initial_state, latency_ms)` takes only the three
    settings with no neutral value; every other setting takes its documented default. It replaces
    the positional `new` that took every field.
  - Each other setting has a consuming `with_*` setter named after its field. The setters for an
    optional setting (`with_spot_margin`, `with_fee_asset`, `with_session_close`,
    `with_expiry_sell_out`) take the value itself.
  - Serialised configs are unchanged: the same three fields are required and the rest default.
- **Breaking: `ExecutionManager` has a `clock` field** (`rustrade`, #919). It stamps an
  `AccountEventKind::OrderDeadline`. `ExecutionManager::new` takes it as its last argument, and a
  struct literal must set it. `ExecutionManager::init` takes it from `AccountStreamOptions::clock`.

- **Breaking: the fee model API** (`rustrade-execution`, #907, #908, #912).
  - `FeeModel::compute_fee` takes a `&FeeInput`, which adds the fill's side, its time, the
    order's prior filled quantity and the order's whole quantity to the price, quantity, contract
    size and liquidity it took before. Build one with
    `FeeInput::new(side, price, quantity, contract_size, time)`, then `with_liquidity`,
    `with_prior_filled` and `with_order_quantity`.
  - `FeeModelConfig` is no longer `Copy`, and is `#[non_exhaustive]`: clone it where it was
    copied, and give a `match` on it a wildcard arm.

- **Breaking: amend in place grows the engine's enums, output and order-tracking traits**
  (`rustrade-execution`, `rustrade`, #892).
  - **New variants:** `ActiveOrderState::AmendInFlight`, `ExecutionRequest::Amend`,
    `InFlightRequest::Amend`, `Command::SendAmendRequests` and `ActionOutput::Amends`. An
    exhaustive `match` on any of them needs an arm for each.
  - **`GenerateAlgoOrdersOutput` has an `amends` field.** A struct literal must set it (`None`
    for no amends); `GenerateAlgoOrdersOutput::new` sets it.
  - **New required trait methods:** `InFlightRequestRecorder::record_in_flight_amend` and
    `OrderManager::update_from_amend_response`. A custom `InstrumentDataState` implements
    `record_in_flight_amend`; one that tracks no orders can leave its body empty.
  - **The engine's `GenerateAlgoOrders` implementation requires `State: PreparesAmend`.**
    `EngineState` implements it; a custom engine state must implement it too.
- **Breaking: the simulated venue's configs gain amend fields** (`rustrade-execution`, #892).
  - `MockExecutionConfig` has an `amend` field. `MockExecutionConfig::new` sets it to
    `AmendConfig::default()`, which amends both fields; `with_amend(AmendConfig::NONE)` refuses
    every amend. A serialized config without it reads as `AmendConfig::FULL`.
  - `MockExecutionClientConfig` and `MockExecution` have an `amend_support` field, which the
    `rustrade` builders fill from the venue's config. Their struct literals and `new`
    constructors must set it.
- **Breaking: a refused time in force is now `OrderError::UnsupportedTimeInForce`**
  (`rustrade-execution`, #902). It was `OrderError::Rejected(ApiError::OrderRejected(..))`.
  - `AlpacaClient`: a post-only order, a `GoodTillDate` order, and a bracket order with a time in
    force other than `day` or `gtc`.
  - The simulated venue: `AtOpen` and `AtClose` on any order, `GoodUntilEndOfDay` on a limit order,
    and post-only on a market order.
  - A caller matching on the old error for these cases must match the new variant.
  - `MockExecutionConfig` has a `time_in_force` field. `MockExecutionConfig::new` sets it to
    `TimeInForceRules::default()`, no rules; `with_time_in_force` sets others.

- **Breaking: the Binance and IBKR clients refuse a time in force they cannot send with
  `OrderError::UnsupportedTimeInForce`** (`rustrade-execution`, #923).
  - **`BinanceSpot` and `BinanceMargin` take `GoodUntilCancelled` and `ImmediateOrCancel` on
    every order kind, post-only on a limit order alone** (sent as `LIMIT_MAKER`), **and
    `FillOrKill` on a limit-priced order alone** (limit, stop-limit, take-profit-limit or
    fixed-limit trailing stop). They refuse anything else before any request. The set is
    `BinanceSpot::TIME_IN_FORCE` (also `BinanceMargin::TIME_IN_FORCE`). A simulated venue
    standing in for Binance can take it as its `Spot` rule (a rule per instrument kind cannot
    limit post-only or `FillOrKill` to some order kinds).
  - **No time in force is dropped any more.** A market, stop, take-profit or trailing order
    carries no `timeInForce` to Binance and works as a market order, which can fill in part.
    Sent with `GoodUntilEndOfDay`, `GoodTillDate`, `AtOpen`, `AtClose`, post-only or
    `FillOrKill`, it used to go out without it. A post-only market order took liquidity, a
    `FillOrKill` one could fill in part, and a `GoodTillDate` stop never expired. Such an order
    is now refused.
  - The Binance refusals that were `OrderError::UnsupportedOrderType` for a limit-priced order's
    time in force are now `UnsupportedTimeInForce`.
  - `BinanceSpot` checks the order kind and time in force before loading the symbol's rules or
    connecting, so such a refusal costs no request.
  - `IbkrClient`: post-only, `AtClose` on an order other than a market or limit order, and an
    `AtClose` bracket were `OrderError::Rejected(ApiError::OrderRejected(..))`.
    `OrderMappingError::into_order_error` gives the error for a mapping failure.

- **Breaking: the Hyperliquid clients refuse a time in force they cannot honour with
  `OrderError::UnsupportedTimeInForce`** (`rustrade-execution`, #925).
  - **`HyperliquidClient` and `HyperliquidSpotClient` take, per order kind:**
    - a limit order: `GoodUntilCancelled`, post-only (sent as `Alo`) and `ImmediateOrCancel`;
    - a stop or take-profit order, which places a market order once triggered:
      `GoodUntilCancelled` and `ImmediateOrCancel`;
    - a stop-limit or take-profit-limit order: `GoodUntilCancelled` alone. The limit order it
      places once triggered rests until cancelled, as seen on testnet.

    They refuse anything else before any request. The set is `HyperliquidClient::TIME_IN_FORCE`
    (also `HyperliquidSpotClient::TIME_IN_FORCE`). A simulated venue standing in for Hyperliquid
    can take it as its `Perpetual` or `Spot` rule (a rule per instrument kind cannot limit
    post-only or `ImmediateOrCancel` to some order kinds).
  - **No time in force is changed or dropped any more.** `FillOrKill` used to go out as `Ioc`,
    which can fill in part. `GoodUntilEndOfDay`, `GoodTillDate`, `AtOpen` and `AtClose` went out
    as `Gtc`, so the order rested until cancelled. A trigger order carries no time in force, so
    whatever it was sent with was dropped. Such an order is now refused, and the `warn!`s logged
    for the changes are gone.
  - `common::map_tif` is removed. A market, trailing or unresolved order is still refused with
    `UnsupportedOrderType`, whatever its time in force.

- **Breaking: `IbkrClient` refuses an order type IB does not take with
  `OrderError::UnsupportedOrderType`** (`rustrade-execution`, #926). It was
  `OrderError::Rejected(ApiError::OrderRejected(..))`, the error for a venue's refusal, although
  the order was never sent.
  - The order kinds: `TakeProfit`, `TakeProfitLimit`, `TrailingStopFixedLimit`, a `TrailingStop`
    with an `activation_price`, and `ConditionalUnresolved`.
  - The trailing offset type: `TrailingOffsetType::BasisPoints` on a `TrailingStop` or
    `TrailingStopLimit` (IB takes an amount or a percentage).
  - A caller matching on the old error for these cases must match the new variant. A mapping
    failure about the request's values (a missing or unexpected limit price,
    a non-positive stop price, a price that does not convert, bracket prices, the client order
    id) stays `Rejected(OrderRejected)`.

- **Breaking: `MockExecutionConfig` has an `expiry_sell_out` field** (`rustrade-execution`,
  #917). `MockExecutionConfig::new` sets it to `None`, holding every long to expiry;
  `with_expiry_sell_out` sets a rule. A serialized config without it reads as `None`.

- **Breaking: `MockExecutionConfig` has an `expiry_day_cutoff` field** (`rustrade-execution`).
  `MockExecutionConfig::new` sets it to `None`, taking opening orders until expiry;
  `with_expiry_day_cutoff` sets a cutoff. A serialized config without it reads as `None`.

- **Breaking: `MockExecutionConfig` has a `session_close_overrides` field** (`rustrade-execution`).
  `MockExecutionConfig::new` sets it empty; `with_session_close_overrides` sets overrides. A
  serialized config without it reads as empty.

- **Breaking: day limit orders on the simulated venue** (`rustrade-execution`,
  `rustrade-instrument`, #905).
  - `MockExecutionConfig` has a `session_close` field. `MockExecutionConfig::new` sets it to
    `None`; `with_session_close` sets a calendar.
  - `RestingOrder` has a `deadline` field and is `#[non_exhaustive]`: build one with
    `RestingOrder::new`. `OpenOrders::insert` and `OpenOrders::hold`, and `AccountState::book`
    and `AccountState::hold`, take a `RestingOrder` instead of an order and its reservation.
  - `rustrade-instrument` depends on `chrono-tz`.

- **`binance-sdk` 77.2.0 → 78.0.0** (`rustrade-execution`, `binance` feature, #931). The SDK now
  keeps the body of a REST error answer, and answers HTTP 409 with its own `ConflictError`, which
  the clients read as a refusal, as they read a 409 before.
  - **Binance spot's cancel-replace is sent through the SDK.** Its legs are read from the
    `data` of the SDK's error, which 77.2.0 dropped and which the client therefore fetched with
    its own signed HTTP request. Each leg is answered as before. The request keeps its 5 s bound,
    and is never sent twice: the SDK re-sends a request whose answer it could not read, which
    for an order the venue may already have acted on. The weight reported by an error answer,
    a partial failure included, no longer reaches the rate limiter, as for every other REST
    request the SDK fails: the SDK's error does not keep the answer's headers.

- **Breaking: new `TimeInForce::Unreported`, and clients read back a time in force they cannot
  name as it, not as a guess** (`rustrade-execution`, #950). A report used to put a plausible time
  in force on an order whose real one it did not know, so a reader could not tell a guess from the
  venue's word.
  - `TimeInForce::Unreported` (and `TimeInForceKind::Unreported`) is only read back, never placed.
    Every client and the simulated venue refuse it with `OrderError::UnsupportedTimeInForce`. An
    exhaustive `match` on `TimeInForce` or `TimeInForceKind` needs an arm for it.
  - **Hyperliquid:** open orders, account-stream updates and order lookups carry no time in force,
    so they report `Unreported`. They reported plain good-until-cancelled, which was wrong for every
    post-only and immediate-or-cancel order.
  - **Binance spot and margin:** a `LIMIT_MAKER` order reads back as post-only
    (`GoodUntilCancelled { post_only: true }`); it read back as plain good-until-cancelled, since
    Binance reports its `timeInForce` as `GTC`. `GTD`, an unknown value and a missing one read as
    `Unreported`; `GTD` read as `GoodUntilEndOfDay`, and the other two as good-until-cancelled.
  - **Alpaca:** `opg` and `cls` read back as `AtOpen` and `AtClose`; they read as
    `GoodUntilEndOfDay`. An unknown value reads as `Unreported`, with a warning.
  - **IBKR:** an order this client does not track (placed elsewhere, or before a restart) whose time
    in force this client does not send (day-till-cancelled, auction, good-till-crossing), or whose
    good-till-date time does not parse, is now read with `Unreported`. It was left out of
    open-order listings, ended-order lookups and reconnect snapshots altogether.

- **Breaking: an order snapshot says which of its order's terms the venue stated**
  (`rustrade-execution`, `rustrade`). A report's price, quantity, kind and time in force may be
  the venue's current values, an echo of what the order was placed with, or a stand-in, and a
  reader could not tell which.
  - **New `OrderReport { order, reported }`** in `order::report`: the order as before, and a
    `ReportedTerms` saying which of `quantity`, `price`, `kind` and `time_in_force` are the
    venue's current values. `OrderReport` is `#[non_exhaustive]`: build one with
    `OrderReport::new` or `OrderReport::state_only`. `ReportedTerms` is `#[non_exhaustive]`: build one from
    `ReportedTerms::NONE` or `ReportedTerms::ALL` and the `with_*` setters.
    `OrderReport::new` never states a `TimeInForce::Unreported` or an
    `OrderKind::ConditionalUnresolved`; `OrderReport::state_only` states no term.
  - **`AccountEventKind::OrderSnapshot` carries a `Snapshot<OrderReport>`, and
    `InstrumentAccountSnapshot::orders` is a `Vec<OrderReport>`.** Read the order as
    `report.order`. Serialised, the order's fields stay where they were and `reported` sits
    beside them; a snapshot serialised without it reads as stating no term.
  - **Hyperliquid states the terms its reads carry.** An open-order listing states every term,
    less the quantity on a row without `origSz`, the kind on a row whose type is missing,
    unknown or triggered, the price on a row whose type is missing or unknown (its `limitPx` may
    be a market trigger's worst fill price), and a time in force it reads as `Unreported`. An
    account-stream update carries no type, so it states only its quantity.
  - **The simulated venue states every term** of each order it reports, in snapshots and its
    account snapshot alike, since its own book is where the terms live.
  - **Binance spot and margin state the terms their reads carry.** An account-stream report and an
    open-order row state every term, less a limit price that is zero or missing on a kind that
    has one, a kind the row leaves unresolved (filled in from the order the client placed, or left
    `ConditionalUnresolved`), a time in force read as `Unreported`, and a zero quantity (an order
    sized in the quote asset). A report or row stamped with this host's clock, because Binance
    sent no time, states none, and so does a row whose only time is its creation.
  - **A Binance spot keep-priority amend is reported as the order's new state**, on its new
    quantity, where it was logged and dropped. The stream's deduplication now tells a report's
    stated terms apart, so the amend is not taken for a replay of the order's acknowledgement.
    - **An amend under a new client order id** is reported under the new id, linked to the order
      it renames (`OrderReport::replaces`: the same venue order id, and the old client order id),
      so the engine moves the order to the new id, keeping its strategy and fills. Binance links
      the two ids only in the amend's own report, and no longer finds the order by the old id.
      The client's record of live orders follows the rename, so a reconnect asks about the order
      by the id Binance knows it by.
    - **A rename made while the account stream was disconnected** is followed by the reconnect's
      check of the orders held as live: an order listed open under a new client order id with the
      venue order id held for it is reported under its new id, linked to the order held, with no
      further request; one not listed, which Binance no longer knows by the old client order id
      (`-2013`), is looked up by the venue order id held and reported, live or ended, likewise.
      An order held without its venue order id cannot be followed, and is still dropped as
      unknown. `fetch_ended_orders` looks such an order up by its venue order id too, and leaves
      it out when it is found renamed, since every order it returns carries the key asked for.
    - **A client order id a rename left is not mistaken for the order held.** Binance accepts a
      new order under it, and a lookup by it then finds that order. A lookup, on reconnect or in
      `fetch_ended_orders`, that finds an order under another venue order id than the one held
      looks the order held up by its venue order id instead, and the reconnect's listing does not
      count an order listed under the held client order id but another venue order id as the
      order held.
    - **An amend down to the filled quantity or below ends the order**: Binance sends that one
      report with order status `EXPIRED` (expiry reason `EXHAUSTED`) and no `EXPIRED` report
      after it, so it is reported as an order snapshot ended as `Expired`, with what filled, on
      its new terms, and linked when the amend renamed the order. Any order status that leaves
      the order nothing to fill (`EXPIRED`, `EXPIRED_IN_MATCH`, `FILLED`) is read so. An amend
      whose order status is neither live nor one of those, or missing, is logged and dropped.
  - **Alpaca states the terms its reads carry.** An account-stream snapshot and an open order in
    `account_snapshot` state every term, less a limit price that does not parse and a time in
    force read as `Unreported`. One stamped with this host's clock, because Alpaca sent no time,
    states none. A listed order without `updated_at` states its terms on `created_at`: Alpaca
    never changes an order's terms in place, as a replace is a new order. An order of a kind
    without a limit price holds none, whatever Alpaca's `limit_price` says.
  - **IBKR states the terms its account stream carries.** IB sends an order's terms (`openOrder`)
    when it is placed, modified in place (as by hand in TWS) or listed on the connection, each
    followed by its status. For an order the client tracks, the account stream's `OrderSnapshot`
    of that status states every term IB sent, with the status's fill; an `openOrder` whose terms
    don't read back, a zero quantity included, restates none. A trailing stop-limit's stop is
    stated as the client holds it (as placed, or as listed when the client adopted the order):
    IB re-sends the order each time its stop trails, and lists the trailed stop, which is the
    order's state rather than a term changed.
    Every other report states none: IB gives an order no time, so the stream, which carries
    IB's messages in order, is the only path whose host-time stamps order them. A change made
    while the gateway is logged out of IB, as by hand in another session that took over the
    login, reaches the stream when IB sends the order's terms on the gateway's next login, and
    again when the stream lists the open orders after the gap. The client's own record of the
    order takes the new terms too, so its later statuses, its ended-order lookups and its
    reading of a cancellation as an expiry use them; an order modified by hand used to keep
    the terms it was placed with in all of these.
  - **IBKR's open-order listings report the terms IB lists for an order the client tracks**
    (`fetch_open_orders`, `account_snapshot`), where they reported the terms it was placed with.
    They state none. A tracked order whose listed terms do not read back keeps the terms held,
    and a tracked trailing stop-limit keeps the stop held for it.
  - **IBKR stamps the order reports it times itself with this host's clock held so that it never
    goes back** (statuses, placement and cancel answers, open-order listings, an ended order IB
    lists without a completion time, and the `TradeAmended` of a corrected execution), across the
    client's threads, so a wall-clock step back cannot stamp a later report earlier.
  - **Every other producer states no term yet**, the engine's own snapshots included. The engine
    adopts the terms a report states (see Added, "The engine tracks an order on the terms the
    venue states").

- **New dependency releases wait 7 days before this workspace takes them** (development and
  CI only; dependents are unaffected). Malicious releases are usually found and yanked within
  hours, so the wait keeps a short-lived one out.
  - **Dependabot** holds back version updates for crates, GitHub Actions and the Rust toolchain
    until a release is 7 days old. Patch updates outside the high-risk list merge without review
    once CI passes, so this matters most for them.
  - **Cargo** (`.cargo/config.toml`, Cargo 1.100+) resolves no crates.io release younger than 7
    days, in `cargo update`, the weekly latest-deps job and Dependabot's own cargo runs. So a
    crate's Dependabot security update waits until the fix is 7 days old (GitHub Actions and
    toolchain security updates do not). An exact (`=`) requirement on a younger release makes
    `cargo update` fail as "too new"; `CONTRIBUTING.md` gives the override.
  - **For users:** the window does not reach a dependent's build, which resolves rustrade's
    dependencies itself. The README's "Dependency Security" section and the `rustrade` crate docs
    show how to set the same window in your own Cargo config.
- **Crate documentation describes rustrade** (all crates; documentation only). The crate-level
  docs of `rustrade`, `rustrade-data`, `rustrade-execution`, `rustrade-instrument` and
  `rustrade-integration` are rewritten to describe what each crate does today, and doc comments
  no longer use the name of the project rustrade was forked from. The `rustrade` docs link to the
  examples on `main` (the old link pointed to a branch that no longer exists), and the
  `rustrade-data` docs and README now list the `alpha-vantage` and `sec-edgar` features too. The
  `rustrade-data` and `rustrade` package descriptions are updated to match.
- **Binance order book snapshots share one HTTP client per initialisation** (`rustrade-data`).
  Initialising a Binance Spot or USD-M futures L2 order book stream fetches one snapshot per
  instrument; those requests now share one client, and with it one TLS configuration and
  connection pool, instead of building both for every instrument.

### Fixed

- **A shared Alpaca, Massive or London Strategic Edge socket whose writes stop draining is reported
  lost** (`rustrade-data`, `alpaca`, `massive`, `lse`). The task that owns a shared socket waited
  without limit for each frame it wrote. A peer that stopped reading, or a route that dropped
  everything, could hold it inside a write once the socket buffers filled, which stalled every
  stream on the socket with no error and, for Massive and LSE, kept the keepalive from noticing.
  Each write now has a limit: a ping must be written before the next is due, so a dead pinged socket
  is still noticed within two keepalive intervals; a subscribe's frames within the subscription
  timeout, which now also covers the wait for its answer; a release's frames and the wait for its
  confirmation within ten seconds, and the close within ten more. A write that misses its limit
  loses the socket, so its streams end and reconnect, and an attach whose subscribe misses it fails
  with `SocketError::Subscribe`.
- **`IbkrMarketStream` waits for a close it runs inline before reconnecting** (`rustrade-data`,
  `ibkr`, #1081). A dropped connection closes on a thread of its own, and the next connection
  waits for it before connecting with the same client ID. When the OS refused that thread, the
  close ran on the dropping thread instead, but the next connection did not wait for it, so it
  could connect while the old connection was still open. It now waits. Such a drop still blocks
  the thread it runs on, an async worker included, until `ibapi`'s disconnect returns; the
  rustdoc says so.
- **The Binance clients no longer follow HTTP redirects** (`rustrade-execution`, `binance`).
  binance-sdk builds its own HTTP client, which followed up to ten redirects. It sends the API key
  as the custom `X-MBX-APIKEY` header, which a redirect to another host carried along, and a 301
  or 302 turned an order `POST` into a `GET`. `BinanceSpot` and `BinanceMargin` now have the SDK's
  client refuse redirects, and report a REST answer with a 3xx as `ApiError::RequestRejected`,
  naming the status and where it pointed: an order or cancel so answered was not acted on, and is
  not sent again. Before, such an answer read as an unreadable one, with an unknown outcome.
- **London Strategic Edge candles, option prints, exports, bond yields and economic releases work
  again** (`rustrade-data`, `lse`; part of #914). The provider retired the hosts they were read
  from; `LseClient` reads LSE Data 3.0 instead (see Added and Changed).
- **London Strategic Edge live ticks flow again** (`rustrade-data`, `lse`; part of #914). The
  provider moved crypto to its London socket, refused any subscribe carrying a replay window with
  `REPLAY_REMOVED`, and closes a London connection after ten minutes without a client message;
  each connector now streams on its market's socket, subscribes without a window and pings the
  provider (see Changed). A close by the provider is reported with its code and reason.
- **The Alpaca clients no longer follow HTTP redirects** (`rustrade-execution`, `alpaca`;
  `rustrade-data`). `AlpacaClient` and `AlpacaRestClient` send the API key and secret as custom
  headers, which reqwest's default policy carries across a redirect to another host, and a 301 or
  302 turned an order `POST` into a `GET`. A 3xx is now returned unfollowed: `AlpacaClient`
  reports it as `ApiError::RequestRejected`, naming the status and where it pointed (an order so
  answered was not placed), and `AlpacaRestClient` as `AlpacaRestError::Api` with the 3xx status.
  `AlphaVantageClient` no longer follows redirects either: the `Referer` a followed redirect sends
  holds the request's URL, whose query carries the API key. It reports a 3xx as
  `AlphaVantageError::Api`.
- **`AlpacaClient` reads a 404 as "not found" only when Alpaca sent it** (`rustrade-execution`,
  `alpaca`). Every 404 used to count as Alpaca knowing nothing under the id or symbol asked for,
  so a wrong base URL, or a proxy answering 404, made an order lookup report the order unknown, a
  followed replacement read as cancelled, and an instrument refused as unlisted, with no error
  saying the URL was wrong. Now only Alpaca's not-found answer (code `40410000`) counts. Any
  other 404 fails the request with `ApiError::RequestRejected`, naming the answer: one without
  that code, and one worded "endpoint not found", which Alpaca sends for a path it serves nothing
  under. Other requests that met such a 404, cancels among them, reported
  `ApiError::OrderRejected("order not found: …")`, and a do-not-exercise
  `ExerciseRefusal::Other`; both now report the same `RequestRejected`. A cancel Alpaca answers
  with its not-found answer still reports `OrderRejected("order not found: …")`.

- **A failed market stream initialisation no longer leaves tasks running** (`rustrade-data`). On
  an exchange with application-level pings, an initialisation that failed after subscribing left
  its ping task and the task writing to the socket running, and the connection open, until the
  venue closed it. Both tasks are now started only once the initialisation can no longer fail.

- **A name repeated in a read's `instruments` is read once** (`rustrade-execution`, `binance`,
  `alpaca`). Binance spot and margin, cross and isolated, queried once per listed name, so
  `["BTCUSDT", "BTCUSDT"]` returned each open order and trade twice, and two `account_snapshot`
  entries, at twice the request weight. Alpaca's `account_snapshot` gave the repeat a second
  entry, its position `Unreported` and its orders not complete. Each read now answers as for the
  name given once, and a pair named twice in `BinanceMarginConfig::isolated_symbols` is kept
  once. The `ExecutionClient` "# Instrument names" docs now state this for every client; the
  others already met it. The engine never repeats a name, so only direct callers were affected.

- **EDGAR earnings releases furnished after the report are no longer dropped** (`rustrade-data`,
  `sec-edgar`). `SecEdgarClient::earnings_releases` paired a period only with an Item 2.02 8-K
  filed no later than its 10-Q or 10-K, so a release whose 8-K reached EDGAR after the report,
  within Item 2.02's four business days, left the period with no release. Such an 8-K is now
  paired when the event it reports (its report date) falls after the period end and no later
  than the report, and it is filed no later than the next period's end, with no limit while no
  later report is filed. As before, the latest candidate by filing date wins, and the release is
  dated by the 8-K's acceptance, so it reads as late as the filing.

- **Binance reads refuse a miscased or empty symbol as `InstrumentInvalid`**
  (`rustrade-execution`, `binance`). Binance refuses a symbol in lower case (`-1100`) or empty
  (`-1105`, or `-1102` on margin `myTrades`), as its open-order and trade reads answer, and a read
  naming one instrument reported that as `ApiError::RequestRejected`, while an unlisted symbol
  (`-1121`) was already `ApiError::InstrumentInvalid`. Every read filtered to an instrument (the
  filtered `fetch_open_orders` and `fetch_trades`, `account_snapshot`'s open orders,
  `fetch_commission_rates` and the margin pair reads) now reports any of these codes refusing the
  symbol as `InstrumentInvalid`, naming the instrument. Order lookups by key
  (`fetch_ended_orders`, `fetch_order_status`) leave such an order out as unknown, as they already
  did for an unlisted symbol. Margin's refusal texts do not name the parameter, so on a lookup,
  which also sends a client order id, they count as the symbol's only when the symbol is
  miscased or empty; others, such as `BTC/USDT`, still fail the lookup.
- **Alpaca's `fetch_shortability` matches the name ignoring case** (`rustrade-execution`,
  `alpaca`). It sent the name to `GET /v2/assets/{symbol}` as spelled, and Alpaca's lookup matches
  case, so `aapl` was refused as an unknown instrument. It now sends the name upper-cased, as the
  client's other reads match names.
- **Alpaca's trade and open-order reads match instrument names ignoring case**
  (`rustrade-execution`, `alpaca`). `AlpacaClient::fetch_trades` matched requested names exactly,
  so a name in another case than Alpaca's symbol (`spy` for `SPY`) read no trades, and
  `fetch_open_orders` sent the name to Alpaca as spelled. Both now match ignoring case, as
  `account_snapshot` already did, and send Alpaca's spelling once per symbol. What they find keeps
  Alpaca's symbol, as the account stream reports it, so a fill read again after a reconnect is
  still recognised as one the stream delivered. The account stream's own fill recovery after a
  reconnect matches the same way.
- **Databento's historical streams no longer borrow the client or the request**
  (`rustrade-data`). `DatabentoHistorical::fetch_candles_stream`, `fetch_trades_stream` and
  `fetch_quotes_stream` return a stream that owns its decoder, but its type borrowed the client
  (mutably) and the request parameters, so a caller could not make a second request with the same
  client, or drop the parameters, while reading the stream. It now borrows neither.
- **The simulated venue's account snapshot reports only the requested instruments**
  (`rustrade-execution`, #1041). `MockExecution` dropped the instruments it was asked for, and the
  venue reported every instrument with an order and every CFD and option, so a venue trading more
  instruments than the engine registered failed its snapshot at startup and on every reconnect,
  where a live client succeeded. Each requested instrument the venue trades is now listed, orders
  or not, as `ExecutionClient::account_snapshot` now requires. Names are matched exactly, as the
  venue's other reads match them, so a requested name that differs from the venue's only in case
  is now left out, where the instrument map's case-insensitive lookup used to index it.
- **The Databento DBN file loaders no longer tie their iterator to the path**
  (`rustrade-data`). `load_trades_from_dbn` and `load_quotes_from_dbn` return an iterator that
  owns the open file, but its type borrowed `path`, so a caller could not drop the path, such as
  a temporary `PathBuf`, while iterating. It now borrows nothing.
- **An IBKR tick-by-tick halt marker is no longer reported as a trade** (`rustrade-data`, #881).
  IB marks halts in tick-by-tick data with a tick of zero price and zero size, which the trades
  subscription passed on as a `PublicTrade` at price 0. It is now skipped.
- **Hyperliquid and simulated-venue account snapshots report only the requested assets'
  balances** (`rustrade-execution`, #998). Hyperliquid perp and spot, and `MockExecution`, ignored
  `account_snapshot`'s `assets` and returned every balance, though their `fetch_balances` filtered.
  An account holding an asset the caller did not register made the `ExecutionManager` warn at
  startup and on every account-stream reconnect, and a backtest saw balances a live venue would
  not have reported.
- **`DuplicateSeededOrder`'s message no longer says the id was listed twice "among its open and
  cancelled orders"** (`rustrade-execution`). Restoring a venue snapshot raises it for a repeated
  id among the filled, expired and refused orders too, so the message now says "among its orders".
- **IBKR `fetch_shortability` ends at once on a competing live session** (`rustrade-execution`,
  `rustrade-instrument`). IB's notice 10197, no market data on a paper account while the same
  user is logged in to a live session elsewhere, was gathered like any other notice, so the read
  waited out `IbkrConfig::shortability_timeout` (10 s by default) before failing with
  `ApiError::RequestRejected`. It now ends the read at once, as the not-subscribed notices do,
  with the same error. `rustrade_instrument::ibkr::codes::MARKET_DATA_NOT_AVAILABLE_CODES` holds
  every code after which IB sends no market data (354, 10089, 10168 and 10197); the market data
  stream and `fetch_shortability` both read it.
- **`ReplicaLogFilter` (formerly `AuditSpanFilter`) drops a replica's log lines whatever the log
  filters** (`rustrade`). A `StateReplicaManager` applies the audit stream through the same
  `EngineState` methods as the engine, so each log line on that path is written twice unless the
  filter drops the replica's copy. The filter keyed on the replica's INFO span, so a level filter
  excluding INFO (such as `RUST_LOG=warn`) or one naming only other targets disabled the span and
  let every copy through, as did any span entered beneath it.
  `StateReplicaManager::update_from_event` now marks its thread while it applies an event, and the
  filter drops what is logged then, also when `update_from_event` is called directly. The span
  remains, as context. `ReplicaLogFilter`,
  `AUDIT_REPLICA_STATE_UPDATE_SPAN_NAME` and `StateReplicaManager` now document that a subscriber
  built by hand needs the filter added; `init_logging` and `init_json_logging` install it.
- **IBKR quotes no longer report IB's "no quote" price as a price** (`rustrade-data`, #877). IB
  sends a price of -1 for a side it has no quote on, for example while the market is closed, and
  the IBKR stream's `OrderBookL1` carried it as a level at -1. The side is now withdrawn (`None`,
  with its size) and the book is emitted, so a consumer sees the side go. For an instrument whose
  price cannot be negative (stocks, options, futures options, warrants, bonds, funds, currencies,
  crypto) any negative price withdraws the side; for one whose price can be (futures, spreads,
  indices, commodities, CFDs), only -1 with a size of 0 or no size does.

- **`fetch_balances` matches assets ignoring case, and Hyperliquid honours the filter**
  (`rustrade-execution`, #996). The Binance spot, Binance margin and IBKR clients and the
  simulated venue matched the requested assets by exact spelling, so asking for `btc` on a venue
  that names it `BTC` returned nothing, with no error. They now match as `SameAsset` compares
  names, as Alpaca already did, and return each balance under the venue's spelling. The Hyperliquid
  perpetual and spot clients ignored the requested assets and returned every balance; they now
  return only those asked for. On a per-DEX perpetual account a HIP-3 DEX's balance is named
  `{dex}:{collateral}` (e.g. `xyz:USDC`); a unified account names each collateral token bare.
- **The weekly Alpaca live tests run in the US regular session, one equity stream at a time**
  (`rustrade-data` tests, CI). The IEX and SIP stream tests now run serially: Alpaca allows one
  connection per data feed, and in parallel they failed with "connection limit exceeded". The tests
  that wait for IEX or SIP trades and quotes read Alpaca's clock first and fail at once, with the
  clock in the message, when the session is closed, instead of waiting out their timeout while
  holding the feed's connection. The `Alpaca Weekly` workflow is scheduled before the open and
  waits for it by Alpaca's clock, since its scheduled runs were starting after the close. It also
  fails when the paper account is not flat after the tests, and when its test job is cancelled
  while waiting for the paper account.
- **Alpaca REST requests time out** (`rustrade-execution`, `alpaca`, #979). The client's HTTP client
  had no timeout, so a request on a connection that stopped answering without closing could wait
  forever: a placement, cancel, order lookup, listing or page of account activities. Each attempt
  is now bounded by `AlpacaConfig::request_timeout`, from connecting to the last byte of the
  answer (10 seconds by default, `DEFAULT_REQUEST_TIMEOUT`; `request_timeout_ms` in a config
  file; `AlpacaConfig::with_request_timeout`), with 5 seconds of it for the connection. A retry
  after a rate-limit refusal has the whole timeout again, so a request refused more than once can
  take longer in all. A request that runs out fails with
  `ConnectivityError::Timeout`, where every transport failure was a `Socket` error before. An
  order or cancel that times out may have reached Alpaca and been carried out, so it fails as
  `OrderError::Connectivity`, whose outcome is unknown until the order is looked up.
- **The engine keeps an order's venue order id when a report names the order by its client order
  id alone** (`rustrade`). A working report carrying `VenueOrderId::ClientAssigned` for an order
  the engine already held a venue id for replaced the held state whole, id included, whenever it
  was the later state. The engine then lost the id it had learned, and could no longer refuse a
  report of a different venue order under the same client order id. The report's state is now
  taken with the held id kept, for an `Open` order, an order with a cancel or an amend in flight,
  a cancel's carried state, and an amend's answer.
- **The Binance margin docs now say that margin debt and margin notices are streamed for cross
  margin only** (`rustrade-execution`, `binance`). They said only that Binance had not been seen to
  send `liabilityChange` for an isolated pair, and described how an isolated pair's
  `marginLevelChange` was delivered. Binance has confirmed
  ([forum thread](https://dev.binance.vision/t/39387)) that both events are sent for the cross
  account alone and name no pair. An isolated client receives no `MarginDebt` or `Notice` events
  from the stream: it reads its pairs' debt, margin level and liquidation price from
  `account_snapshot`, which Binance suggests reading again after a pair's order and balance
  events. `IsolatedMarginRisk`'s freshness note no longer points to a margin-level notice for an
  isolated pair either. The client still handles either event for an isolated pair, should Binance
  start sending them.

- **An unparseable Alpaca account stream message no longer panics the connection task when it is
  logged** (`rustrade-execution`, `alpaca`). The log line quoted the message's first 200 bytes by
  slicing at byte 200, which panics when that byte falls inside a multi-byte character. A
  `trade_updates` payload that failed to deserialize hit this whenever `warn` was enabled, as
  production log filters usually are; a non-JSON frame hit it at `trace`. The line now quotes the
  first 200 characters, as the Binance clients' log lines do.

- **A venue's report of an untracked working order with no positive quantity no longer reads as
  a finished order** (`rustrade`). Such a quantity is a placeholder or a value the producer could
  not read. The engine used to take the order as having nothing left to fill, remember it as
  retired, and so ignore every later report of it, while the order might still be working. It is
  now refused, reported as `EngineOutput::OrderNotAdopted`, and not remembered, so a later report
  with a positive quantity tracks it.

- **An amend answered under a new venue order id keeps that id's fill routing** (`rustrade`). The
  new id was never indexed, so a fill on it reached the order only by a scan of the working
  orders, and once the amend had left the order nothing to fill, not at all: such a fill opened a
  position under its raw order id. The new id is now indexed beside the old one, and kept for a
  late fill when the order retires.

- **An order adopted from a venue's report replays the fills parked for its id** (`rustrade`). A
  fill that arrived while another order's open was in flight was parked, and stayed parked when a
  report adopted the order it named, until a cancel's answer found no open in flight and dropped
  it unapplied. It is now applied when a report adopts the order it names, as for an order whose
  own open is answered.

- **A completed order keeps its fill routing when it had an amend or a cancel in flight**
  (`rustrade`). A snapshot completing an order restores its live routing for a fill reported
  after it, but only did so for an order tracked `Open`; one completed with a request in flight
  left a late fill to the bounded fallback for retired orders.

- **The simulated venue answers a market order with no price** (`rustrade-execution`). A market
  order's price is ignored, but its answer, and its record once filled or cancelled, carried the
  price its request did, while a held one carried none. Every record of a market order now
  carries `price: None`.

- **A Hyperliquid order that fills in part when placed is no longer reported fully filled**
  (`rustrade-execution`, `hyperliquid` feature). Hyperliquid answers such a placement `filled`,
  with only the part that filled. Both clients reported every `filled` answer as a full fill,
  so the engine retired a `Gtc` order whose rest was still resting on the book.
  - A `Gtc` limit order (or a limit order a trigger places) is now reported open under its oid,
    with that part filled. An `Ioc` limit order (or a market order a trigger places) cancelled
    the rest, so it is reported cancelled with that part filled.
  - Only an order that filled whole is reported fully filled. An answer whose filled size does
    not parse leaves the order's outcome unknown, rather than read as a full fill.

- **A Hyperliquid order that filled in part and had the rest cancelled is no longer reported
  fully filled on the account stream or by an order lookup** (`rustrade-execution`, `hyperliquid`
  feature, #962). Hyperliquid marks such an order `filled` too, as it does an `Ioc` limit order
  that meets less than its size, with the cancelled remainder as its size. Both clients read every
  `filled` record as a full fill of the order's whole quantity.
  - A `filled` record with a remainder is now reported cancelled, with the part that filled.
    Only one with nothing left is reported fully filled.
  - A `filled` record whose remainder does not parse ends the order as cancelled with its fill
    unknown, with a warning, rather than read as a full fill.
  - Unchanged, and now documented: an `open` record doesn't show a fill the order made when it was
    placed, so it reports nothing filled. The fill itself arrives as a trade. The engine never
    lets an open snapshot with a smaller fill replace the one it holds.

- **Hyperliquid open-order listings and order lookups report each order's kind, trigger and time
  in force** (`rustrade-execution`, `hyperliquid` feature). They reported every order as a
  `Limit` order with `TimeInForce::Unreported`, a stop or take-profit order included.
  - **Listings** (`fetch_open_orders`, `account_snapshot`, and the reconnect check of the
    account streams) read `frontendOpenOrders` instead of `openOrders`, at the same weight (20).
    **Lookups** (`fetch_order_status`, and the reconnect check) read the same fields from
    `orderStatus`.
  - **Kind:** `Limit`, `Stop`, `StopLimit`, `TakeProfit` or `TakeProfitLimit`, the trigger
    kinds with their trigger price. A stop or take-profit market order reports no price: its
    `limitPx` is only the worst price its market order may fill at. A type with no `OrderKind`
    reads as `Limit`, with a warning.
  - **Time in force:** `Gtc`, `Alo` and `Ioc` read as `GoodUntilCancelled`, post-only
    `GoodUntilCancelled` and `ImmediateOrCancel`. A trigger order not yet triggered has none on
    Hyperliquid, and reads as `Unreported`, as does any other value (with a warning).
  - **A triggered order** is listed as the `Limit` order it placed, `Gtc`, under the same id:
    Hyperliquid's listing no longer carries its trigger price. A lookup still reports the order
    as placed, with its trigger, and with `Unreported`.
  - The account stream's order updates carry none of these, so they still report `Limit` and
    `Unreported`.
  - **Breaking:** `hyperliquid::common::OpenOrder` has a new field, `terms` (the new
    `OrderTerms`: `order_type`, `trigger_condition`, `tif`, `trigger_px`), and both are
    `#[non_exhaustive]`: they are parsed from the venue, not built.

- **`parquet` 60.2.0** (`rustrade-data`, feature `lse-parquet`). 60.1.0 carried
  RUSTSEC-2026-0595: writing an encrypted Parquet file with bloom filters left the filters in
  plaintext. Nothing here was exposed: the crate only decodes Parquet and does not enable
  `parquet`'s `encryption` feature. The requirement is raised to 60.2.0, so a dependent that
  enables `lse-parquet` resolves 60.2.0 or later.

- **`url` 2.5.9, and the Massive client refuses a non-http(s) `next_url`** (`rustrade-data`,
  feature `massive`). `url` 2.5.8 carried RUSTSEC-2026-0592: `Url::origin()` recursed once per
  nested `blob:` prefix, so a long enough URL overflowed the stack and aborted the process. The
  Massive REST client calls it on the `next_url` a server returns while paginating, so a hostile
  or compromised server could crash the program. The workspace now requires `url` 2.5.9 (with
  `form_urlencoded` 1.2.3, which it needs), so a downstream lock file moves to `url` 2.5.9 or
  later, and the client refuses any `next_url` whose scheme is
  not http or https before resolving its origin, with `MassiveError::UntrustedNextUrl`. That
  check also refuses a `blob:` URL wrapping the API's own address, whose origin matched the
  client's before. `url` 2.5.9 also follows the URL Standard more closely: a `^` in a path is now
  percent-encoded, and a `blob:` URL whose inner scheme is not http, https or file has an opaque
  origin.

- **`Cargo.lock` takes `quinn-udp` 0.5.16.** 0.5.14 carried RUSTSEC-2026-0538: on OpenBSD,
  NetBSD, Solaris, illumos and Apple platforms without `fast-apple-datapath`, a datagram larger
  than the receive buffer left the receive loop spinning instead of returning `WouldBlock`, until
  a later datagram fit. Nothing here compiles it: it arrives only through
  `reqwest`'s optional HTTP/3 support, which no crate in the workspace enables. The bump clears
  the advisory from `cargo audit`.

- **`Cargo.lock` takes `rustix` 1.1.6, and the audit ignore lists cover `zstd-safe` 5.0.2's
  unsound warnings.** `rustix` 1.1.4 carried RUSTSEC-2026-0486 (its xattr functions could mark
  unwritten bytes as initialized). It reaches the build only through the `hyperliquid` feature
  (`ethers-core` -> `tempfile`), and nothing here calls those functions. The eight `zstd-safe` 5.0.2
  warnings (RUSTSEC-2026-0395, -0397, -0399 to -0402, -0404, -0406) concern a copy that is never
  compiled, like the RUSTSEC-2026-0403 entry already ignored. They are now ignored in `deny.toml`
  and the CI audit job, because any warning made that job report a check run, which
  intermittently failed. `cargo audit` now reports no vulnerabilities and no warnings.

- **The audit ignore lists cover the new `chrono`, `chrono-tz` and `humantime` unmaintained
  notices, and two new `zip` 0.6.6 advisories.** RustSec now lists `chrono` (RUSTSEC-2026-0543)
  and `chrono-tz` (RUSTSEC-2026-0555) as unmaintained, and `humantime` (RUSTSEC-2026-0542) with
  them. These are informational notices, not vulnerabilities. `chrono` and `chrono-tz` are direct
  dependencies, and `chrono`'s `DateTime<Utc>` is in every crate's public API, so moving off them
  is a breaking change of its own, tracked in #975. `humantime` arrives only through
  `hyperliquid_rust_sdk`. The `zip` advisories (RUSTSEC-2026-0545, -0548) concern the same copy
  as the `zip` entries already ignored, which is never compiled. `cargo deny` and `cargo audit`
  pass again.

- **The audit ignore lists drop `rkyv`'s RUSTSEC-2026-0235** (#1033, thanks @zyl71).
  `rust_decimal` 1.43.0 no longer depends on `rkyv`, so the entry matched nothing in
  `Cargo.lock`. It is gone from `deny.toml` and from the CI audit job's list.

- **`IbkrHistoricalData`'s requests no longer wait forever** (`rustrade-data`, `ibkr` feature,
  #883). Its requests had no deadline: one IB never answered never returned, and a candle or
  calculator request caught by a dropped connection waited through every reconnect attempt,
  holding a blocking-pool thread either way.
  - **Every request now gives up after two minutes by default**, with the new
    `DataError::RequestTimeout { operation }`: `fetch_candles`, `fetch_historical_ticks`,
    `fetch_historical_bid_ask`, `calculate_theoretical_greeks`, `calculate_implied_volatility`
    and `fetch_option_chain`, `operation` naming the method. The bound runs from the call. For
    the candle and calculator requests it also covers a wait for the connection to come back
    and the request to be resent. A tick or option chain request that runs out of time fails
    whole, rather than returning what had arrived as a truncated result.
  - **New `IbkrHistoricalData::connect_with(url, client_id, IbkrHistoricalDataConfig)`** sets
    the bound: `IbkrHistoricalDataConfig::default().with_request_timeout(..)`, or `None` for no
    limit. `connect` uses the default.
  - With `from_client`, the candle and calculator requests follow the client's own `ibapi`
    `one_shot_timeout`, and are unbounded without one. The tick and option chain requests use
    the default bound.
  - **A tick or option chain request whose subscription closes before IB marks the end**
    (the connection dropped mid-answer) now sets `truncation_error`, where it returned what
    had arrived as complete.
  - The six requests' other error messages now name the method too.

- **A refused option buyback no longer panics the simulated venue when a charge has overdrawn
  the account** (`rustrade-execution`). A buyback of a short option releases the short's
  collateral to pay with. When the account still could not pay, the venue reserved the
  collateral again, and that reserve panicked if `free` had been below zero before the release,
  as a CFD holding cost can leave it. The venue now undoes the release exactly, as it already did
  for a resting order's hold, so the buyback is refused and the collateral stays held.
- **A Binance margin order or cancel is sent once** (`rustrade-execution`, `binance` feature,
  #932). The new-order and cancel requests used the SDK's default of 3 retries, and the SDK
  re-sends a request whose answer body it could not read, and a cancel that failed without an
  answer. The venue may have acted by then, so an order could be placed twice, the second answer
  hiding the first order, and a cancel that worked could come back as `-2011` (unknown order).
  Both requests now go out once, on an HTTP client of their own that waits 5 s for the answer
  (it was the SDK's 1 s), as the spot cancel-replace does. A lost answer, cut short or later
  than 5 s, leaves the outcome unknown (`OrderError::Connectivity`), as any other transport
  failure does. Reads keep the retries and the 1 s bound.

## [0.22.0] - 2026-11-09

### Added

- **A ThetaData provider: US options, stocks, indices, interest rates and the market calendar**
  (`rustrade-data`, new `thetadata` feature, #865). `ThetaDataClient` talks to the REST API (v3)
  of a Theta Terminal, ThetaData's local application, which the caller runs logged in to their
  account.
  - **Options:** roots, expirations, strikes, and the contracts listed on a date with expired ones
    included. History: NBBO quotes (every quote or one per interval), OHLC bars, open interest and
    end-of-day reports. Snapshots: quotes, where one request covers a whole chain, plus OHLC and
    open interest.
  - **Stocks and indices:** symbols, dates, OHLC bars, NBBO quotes, index prices, end-of-day
    reports and snapshots.
  - **Interest rates and calendar:** daily SOFR and Treasury yields, and the market's schedule for
    a day or a year's holidays.
  - **Output types:** quotes and bars convert to `OrderBookL1` and `Candle`. An end-of-day report
    carries its trading date and the day's `Candle`, closing at 00:00 UTC after that date, after
    ThetaData generates the report, so a free account can drive a daily backtest. Option contracts
    keep ThetaData's root (such as `SPXW`) and convert to `MarketDataOptionContract`.
  - **Exchange ids:** `ExchangeId::ThetaDataStocks`, `ThetaDataOptions` and `ThetaDataIndices`
    (`rustrade-instrument`), one per asset class, so a backtest can give stocks and options their
    own mock fee model and expiry handling.
  - **Example:** `engine_backtest_with_thetadata_candles` (`rustrade`, `thetadata` feature) runs a
    backtest on daily candles from end-of-day reports, or on one-minute bars with
    `--minute-bars` (value plan).
  - **Prices are exact:** each is read from its decimal text. ThetaData's New York wall-clock
    times are converted to UTC, with the daylight-saving transitions documented.
  - **Ranges and concurrency:** date ranges are split into requests within ThetaData's per-request
    caps and streamed back in order. The client keeps at most a caller-set number of requests in
    flight, matching the account's concurrency limit. A stream holds its slot until it ends or is
    dropped, so at a limit of 1, drain or drop one stream before polling the next.
  - **Errors:** `ThetaDataError` tells apart an unreachable Terminal, a request the plan does not
    include, a session taken over by another login, a full queue and other failures, and marks
    the transient ones. A request with no data yields no rows, or `None` from the calendar's
    single-day methods. Dates before the plan's history
    starts are refused as an invalid request (HTTP 400), not as a permission error.
  - **Securing the Terminal:** its API has no authentication, and the Terminal may listen on every
    network interface whatever its configured host. Keep its port behind a firewall, or in a
    container that does not publish it beyond `127.0.0.1` or a private network.

  ⚠️ ThetaData's individual plans are for personal, non-commercial use, and its terms forbid
  redistributing the data. Do not commit or publish what this integration retrieves. See
  <https://www.thetadata.net/terms-and-conditions>.

- **A market stream can be ended and reconnected when it stays silent** (`rustrade-data`, #862).
  A WebSocket can stay open, and keep answering pings, while its subscriptions deliver nothing.
  Such a stream never ended, so it never reconnected.
  - `MarketStreamOptions::with_silence_timeout(threshold)` sets a per-connection timeout, off by
    default. When the connection delivers no market event for `threshold`, its stream yields the
    new `DataError::SilenceTimeout { threshold }`, then `Reconnecting`, and re-initialises with
    its backoff, as after any other end. A zero threshold is refused
    (`MarketStreamOptionsError::SilenceTimeoutZero`).
  - Only the market events the stream delivers restart the timer: pings, pongs, a venue's
    heartbeat and acknowledgement messages, an update the integration does not deliver (such as
    a candle that has not closed) and the stream's errors do not. The timer starts once the
    stream has initialised, including the venue acknowledging its subscriptions.
  - `SilenceTimeout` is not terminal, and is yielded as an error so a caller can count it apart
    from the stream's transport errors.
  - New `StreamBuilder::subscribe_with_options` and `DynamicStreams::init_with_options` take the
    options per `subscribe` call and per subscription batch. `subscribe`, `init` and `init_with`
    use `MarketStreamOptions::default()`.
  - `MarketStreamOptions` also carries the reconnect backoff (`with_reconnect`), which the
    builders used to fix at `STREAM_RECONNECTION_POLICY`.
  - The Binance USD-M futures rustdoc replaces its "caller obligation" to detect a silently dead
    stream with how to set the timeout. It also notes that 1-second continuous klines are
    delivered on the `/market` path only, and that `BinanceHistoricalClient::futures` returns
    1-second candles from only about four months back, without an error for an earlier start.

- **`Engine::attribute_cash_flow` is public** (`rustrade`). `Engine::process` asks the strategy's
  `CashFlowAttributionStrategy` which position an account-level cash flow belongs to.
  `Engine::update_from_account_stream` does not, so a caller driving the engine by hand left every
  such flow on the account. That caller now calls `attribute_cash_flow` on each account event
  before `update_from_account_stream`, and before recording the event in any audit it keeps.

- **The engine can let long options lapse at expiry** (`rustrade`, #868).
  `ExpiryHandling::Engine(LongOptionExpiry::Lapse)` settles every long option at zero, in the money
  or not, matching a holder who instructs the venue not to exercise. Set it per exchange with
  `expiry_handling`.
  - Short options still settle at their intrinsic value, standing in for assignment, and futures at
    their own last price.
  - A lapsing long needs no underlying price. When any position that needs the price is open and
    the price is missing, nothing is settled and the expiry stays retryable, as before.

- **The simulated venue holds options, long or fully secured short, and settles them at expiry
  itself** (`rustrade-execution`, #872). `SimulatedVenue` used to refuse every option order. Now:
  - **Premium is paid in cash.** A buy pays `price × quantity × contract_size` and the fee in the
    quote asset, and a sale receives it, less the fee, whether it opens or closes a position. The
    venue keeps a net position per option and reports it in its account snapshot.
  - **Orders.** A buy needs its premium and fee in free cash. Orders at or after expiry are
    refused. A price that is not positive is no price, so a zero candle never fills an option. A
    request-priced venue (`SimulatedVenue::new`, and so `MockExchange::new`) has no market feed to
    price the underlying, so it refuses a buy opening a long unless `long_option_expiry` is
    `Lapse`, and every sale opening a short.
  - **Shorts are fully secured, as a cash account writes them.** A sale that opens or increases a
    short holds collateral while the short is open, out of `free` and still in `total`: a put the
    cash to buy the underlying at the strike, `strike × quantity × contract_size` of quote; a call
    the shares it would deliver, `quantity × contract_size` of base. Covering shares cannot be
    sold or used by another order, and collateral is never borrowed. A limit sale holds it while
    it rests, measured, like every order, as if the orders already resting on its side filled
    first; a buy-back releases its share as it fills. `SimulatedVenue::collateral_held` reports
    it as a `Collateral`. A short whose collateral is not free is refused (`ApiError::BalanceInsufficient`), and a
    short cash-settled call always is.
  - **`MockExecutionConfig::short_put_collateral`** (`ShortPutCollateral`) decides whether a put's
    premium counts towards its collateral: `Strike`, the default, holds the full strike before the
    premium arrives, as Interactive Brokers does in a cash account; `StrikeLessPremium` lets the
    premium count, as Alpaca does.
  - **Not modelled:** naked shorts, margin against the underlying's price, credit for a long
    option covering a short (spreads), and early assignment.
  - **Expiry is settled by the venue.** When the clock passes a contract's expiry, the venue retires
    the orders still working on it and settles the position against its own last price for the
    underlying, at zero fee: out of the money at zero (`TradeOrigin::Expiry`); in the money,
    exercised, by delivering the underlying at the strike or paying the intrinsic value, as the
    contract's `settlement` says (`TradeOrigin::Exercise`). A short in the money is always
    assigned (`TradeOrigin::Assignment`), whole, and pays out of the collateral it held: a put buys
    the shares with its cash, a call delivers its shares for the strike, a cash-settled put pays its
    intrinsic value and releases the rest. Out of the money, a short's collateral is released.
    A long's delivery the account cannot cover is still made: on a cash account with a WARN, the
    balance going negative; on a venue that lends, the shortfall is lent as a margin loan, past the
    borrow cap if need be (with a WARN), owed, counted as debt, and charged interest.
    `AccountState::lend` takes such a loan. Without an underlying price, settlement waits for one;
    an option whose underlying no single spot instrument on the venue trades settles only by a long
    lapsing. `MockExecutionConfig::long_option_expiry` makes every long lapse instead; it does not
    apply to shorts.
  - **Restore** refuses a snapshot holding a short cash-settled call
    (`VenueRestoreError::OptionShortUnsecurable`), or whose balances do not hold its shorts'
    collateral (`VenueRestoreError::OptionCollateralNotHeld`). The snapshot format is unchanged:
    collateral is derived from the positions.
  - **Leave expiry to the venue:** configure the engine with `ExpiryHandling::Venue` for that
    exchange, or the position is closed twice.
  - The `rustrade` execution builder now accepts option instruments for a mock exchange.
  - A `SimStart` may hold an option position, seeded into the venue and the engine at its entry
    price with its premium already paid or received. A short holds its collateral out of the listed
    balances, which a spot position may supply for a covered call; one they do not cover is refused
    (`SimStartError::OptionShortUncovered`), as is a short cash-settled call
    (`SimStartError::OptionShortUnsecurable`). A venue's `initial_state` seeding a short holds its
    collateral the same way, and panics if the seeded balances do not cover it.
- **A simulated venue learns when its market feed goes down** (`rustrade-execution`, `rustrade`,
  #876). Under `StaleMarketPolicy::Wait`, a venue could tell a dead feed from a quiet market only
  by its age, so a `max_age` short enough to catch an outage also refused orders on a quiet book.
  - `SimulatedVenue::mark_market_stale(instrument, time)` records that an instrument's feed is
    down, in the new `VenueInstrumentMarket::stale_since`. Under `Wait`, a marked market is stale
    however recently it was observed fresh, so an order waits for its next fresh observation, and
    an immediate-or-cancel or fill-or-kill order is rejected with a reason naming the feed. The
    next fresh observation clears the mark. Under `StaleMarketPolicy::Off` nothing changes.
  - **Paper venues:** `PaperMarketFeed::tap` now passes a `Reconnecting` event on to the venues,
    which mark every instrument they trade whose market data comes from that exchange
    (`Instrument::data_exchange`). The end of the stream marks all of them. A reconnection names
    only its exchange, so it also marks that exchange's instruments on connections still
    delivering, until each one's next fresh observation.
  - **Backtests:** `SimRunner` and `SimStepper` mark the same instruments on a `Reconnecting` event
    in their source, as a paper venue does.
  - **Custom drivers:** `MarketFeedEvent::Stale { instruments }` marks instruments on a
    market-driven `MockExchange`, and the driver marks every instrument when its feed ends.
  - `ExecutionInstrumentMap::own_instruments_priced_from(exchange)` lists an exchange's
    instruments priced from another, or its own, exchange.
  - A connection that stays open but delivers nothing reconnects only with
    `MarketStreamOptions::with_silence_timeout` (#862); without it, such a feed is still noticed
    only by its age.
- **`OptionContract::settlement`: whether an exercised option delivers the underlying or pays cash**
  (`rustrade-instrument`, #872). `OptionSettlement::{Physical, Cash}`, a contract term beside
  `exercise`. A serialised contract without it loads as `Physical`.
- **Cancel, then open: an open sent only once the cancels it depends on have been answered**
  (`rustrade-execution`, `rustrade`, #887). Requests are otherwise sent concurrently and reach the
  venue in no guaranteed order, so an exit could race the cancel of a resting stop that would block
  or flip it, and a stop could not be moved without two resting at once.
  - **`CancelThenOpen { cancels, opens, on_cancel_failure }`** (`rustrade_execution::order::request`):
    cancels and opens on one exchange. The opens are sent once every cancel has been answered.
    Requests outside the group, other groups included, stay concurrent.
  - **When a cancel fails** (any error: already filled, cancelled or expired, not found, rejected,
    or timed out), `OnCancelFailure::DropOpens`, the default, sends none of the opens and answers
    each with an inactive order whose error is the new
    `NotPlacedReason::CancelFailed { cancel }`, naming the first cancel that failed.
    `OnCancelFailure::SendOpens` sends them anyway. Each cancel is answered as a cancel sent alone
    would be.
  - **Not atomic:** between the cancels' answers and the opens' arrival nothing in the group rests,
    so a stop being moved leaves its position unprotected for one round trip to the venue.
  - **From a strategy:** `AlgoStrategy::generate_cancel_then_opens` and
    `RiskManager::check_cancel_then_opens`, both with defaults, so existing implementations are
    unaffected. The default check passes each group's legs, alone, through `RiskManager::check`
    and approves the group only if no leg is refused, otherwise refusing it whole. The groups
    appear in `GenerateAlgoOrdersOutput::cancel_then_opens`.
  - **From a command:** `Command::SendCancelThenOpenRequests`, reported in
    `ActionOutput::CancelThenOpens`. Like the other commands, it skips the risk manager.
  - **The engine** sends a group whole or not at all, refusing it when it is not valid (no cancel,
    no open, or more than one exchange: `RecoverableEngineError::InvalidCancelThenOpen`), when a
    leg names an untracked instrument, or when an open reuses a client order id. Every leg is
    recorded in flight when the group is sent.
  - **Sequenced by the `ExecutionManager`, and by the backtest runner**, where the opens act one
    simulated round trip after the cancels: `2 × to_venue + from_venue` after the group is sent.
    A drain waits for held opens.
- **A cancel and its open sent as one venue request, where the client offers one**
  (`rustrade-execution`, `rustrade`, #891). That takes out the round trip in which a group leaves
  nothing resting.
  - **`ExecutionClient::cancel_replace`:** a default method that declines every pair. A client
    overrides it where its venue can carry a `CancelThenOpen` group of one cancel and one open as
    one request, with exactly the group's semantics. The `ExecutionManager` offers each such group
    to it first, and sequences the group itself when the client declines.
  - **One answer per leg, saying what the venue did with it,** in the new `CancelReplaceAnswer`.
    When a cancel fails under `DropOpens` and the venue does not attempt the open, the open is
    answered as dropped, as when sequenced. A timeout fails the cancel and leaves the open's
    outcome unknown, so the open is looked up like any other.
  - **A request the venue refuses whole changes nothing,** unlike a sequenced group. The venue
    refuses it before acting on either leg, for example on a filter, an order limit, or a
    malformed or unauthorised request. The order to cancel then still rests: the cancel is
    answered as failed with the venue's reason, and the open as dropped under `DropOpens` or
    refused under `SendOpens`. Sequenced, the cancel could have gone through with only the open
    refused, leaving nothing resting.
  - **Binance Spot** sends such a group as `POST /api/v3/order/cancelReplace`:
    - The mode is `STOP_ON_FAILURE` for `DropOpens` and `ALLOW_FAILURE` for `SendOpens`.
    - The venue answers each leg separately. A cancel that went through beside a refused new
      order, or a cancel that failed, each carries its own reason, read as a plain cancel or open
      would read it.
    - The client declines, and the group is sequenced instead, for a pair on two symbols, an
      order kind or time in force the plain open refuses, a borrow, or a venue id that is not a
      number.
  - **Wrapping clients** keep the sequential path unless they forward `cancel_replace`.

### Changed

- **Breaking: `OptionContract` has a `settlement` field** (`rustrade-instrument`, #872). Struct
  literals must set it; `OptionSettlement::Physical` is what every contract was taken to be before.
- **Breaking: `MockExecutionConfig` has `long_option_expiry` and `short_put_collateral` fields**
  (`rustrade-execution`, #872). Struct literals and `MockExecutionConfig::new` must set them;
  `LongOptionExpiry::default()` keeps exercising in-the-money options, and
  `ShortPutCollateral::default()` holds a short put's full strike. A serialised config without
  them loads with the defaults.
- **`LongOptionExpiry` moved to `rustrade_execution::expiry`** (#872), so the simulated venue settles
  by the same choice as the engine. `rustrade::engine::state::instrument::LongOptionExpiry` still
  names it.
- **Breaking: `ExpiryHandling::Engine` carries a `LongOptionExpiry`** (`rustrade`, #868). Write
  `ExpiryHandling::Engine(LongOptionExpiry::Exercise)`, or `ExpiryHandling::default()`, for the
  old behaviour. In a human-readable format such as JSON, a serialised bare `"Engine"` still
  deserialises, as that. `ExpiryHandling` and `LongOptionExpiry` are `#[non_exhaustive]`, so a
  `match` on either outside `rustrade` needs a wildcard arm.

- **Breaking: `VenueInstrumentMarket` is `#[non_exhaustive]` and has a `stale_since` field**
  (`rustrade-execution`, #876). Outside the crate it can no longer be built with a struct literal;
  start from `VenueInstrumentMarket::default()`.

- **Breaking: `ExecutionRequest`, `Command`, `ActionOutput` and `GenerateAlgoOrdersOutput` grow
  for `CancelThenOpen`** (`rustrade`, #887). New variants `ExecutionRequest::CancelThenOpen`,
  `Command::SendCancelThenOpenRequests` and `ActionOutput::CancelThenOpens`, so an exhaustive
  `match` needs an arm for each. A struct literal of `GenerateAlgoOrdersOutput` must set its new
  field `cancel_then_opens` (`None` for no groups); `GenerateAlgoOrdersOutput::new` sets it. The
  engine's `GenerateAlgoOrders` implementation also requires `ExchangeKey: PartialEq`, which every
  key type in the library is.
- **`InFlightDeadlines::deadline_for` adds one more `request_timeout`** (`rustrade`, #887): an open
  held behind a cancel waits up to that long before it is sent. Deadlines derived by the
  `ExecutionBuilder` grow by the same amount, so an order stranded in flight is flagged that much
  later.

- **Breaking: `init_market_stream` takes `MarketStreamOptions` in place of its
  `ReconnectionBackoffPolicy`** (`rustrade-data`, #862). Pass
  `MarketStreamOptions::default().with_reconnect(policy)` to keep the old behaviour.
- **`ibapi` 5.5.0 → 5.7.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`, feature
  `ibkr`, #859). The bytes sent for every order this crate builds are unchanged. The changes that
  reach the compiled code:
  - A one-shot request with a deadline no longer waits past it for a reconnect, and fails with a
    timeout instead. So `IbkrClient::account_snapshot`, when the connection drops just as it
    starts, now waits at most 30 seconds for the reconnect and then fails with the transient
    `ConnectivityError::Timeout`. It used to return only once the reconnect ended, which can take
    minutes. While the connection is down it still fails at once.
  - A request sent while `ibapi` reconnects is either written on the old connection or refused with
    a connection reset. It can no longer reach the new connection before its handshake has
    finished. A write stuck on a gateway that stopped reading now fails with a connection reset,
    and the reconnect goes ahead.
  - The handshake offers server version 227. It changes only combo implied bid/ask ticks, which
    this crate does not request.
- The IBKR execution module rustdoc now records how a paper account handled a short stock
  position's borrow fee: it accrued daily in that currency's `AccruedCash`, was booked several
  days late (once after the position had closed), and posted to cash on the third business day of
  the next month as interest, so until it posted `Balance::total` left it out and
  `Balance::total + Balance::accrued` included it. IB still does not document this, and a live
  account may differ (`rustrade-execution`).

### Fixed

- **A simulated market tick now moves the clock requests read** (`rustrade-execution`).
  `SimulatedVenue::apply_market` advanced the venue's clock but not `time_exchange()`, which only
  `advance_time` set. A request placed after a tick, with no `advance_time` in between, was stamped
  earlier than the tick had already reported, and a `GoodTillDate` order whose deadline the tick
  had reached was accepted and rested until the next input swept it. Now `time_exchange()` is the
  latest instant either input reached, so such a request is stamped at the tick and such an order
  expires on arrival. A snapshot written with the lagging clock restores it at the instant
  reached. Drivers that call `advance_time` before each request, as `MockExchange` does, see no
  change.
- **The IBKR client's docs no longer say IB cannot modify an order in flight** (`rustrade-execution`,
  #888). IB allows an open order's price, size and time in force to be changed in place. This
  client never does so, which is why the order context it stores at placement stays fixed. The
  module's limitations now say so, along with the consequence: an order modified outside the client,
  such as by hand in TWS, is still reported with the price, quantity and time in force it was
  placed with.

## [0.21.0] - 2026-11-04

### Added

- **Binance's fetched collateral ratios can be applied to a simulated venue's spot margin**
  (`rustrade-execution`, `binance`, #852). `apply_collateral_ratios(config, &ratios, assets)`
  sets each named asset's borrow and liquidation collateral ratios on a `SpotMarginConfig` from
  what `BinanceMargin::fetch_collateral_ratios` returns, so a backtest weights collateral as
  Binance cross margin does without copying each value by hand.
  - It applies only the assets named, and refuses, with `ApplyCollateralRatiosError`, an asset
    Binance does not list, or one whose borrow or liquidation ratio is not a single tier covering
    every USD value. The simulated venue applies one ratio per asset, and Binance's tiers are
    progressive, so such an asset has no exact single ratio. A ratio the configuration refuses is
    passed on, not clamped.
  - Transfer-out ratios are not applied: the simulated venue does not check transfers out.
- **`SpotMarginConfig::with_collateral_ratios` sets an asset's borrow and liquidation collateral
  ratios together** (`rustrade-execution`, #852), checking the pair once both are set. Setting
  them one at a time checks each against the other's old value, and so could refuse a valid
  pair in one order or the other.
- **A simulated venue can be snapshotted and restored, so it carries on where it stopped**
  (`rustrade-execution`, #836). A run that stops and starts again, such as a paper venue across a
  process restart, no longer loses its account.
  - `SimulatedVenue::snapshot()` returns a `SimulatedVenueSnapshot`, a serde value holding what
    the venue has accumulated: balances with their loans and unpaid interest, open and held orders
    with what is held against them and their place in the queue, ended orders and trades, CFD
    positions, the id sequences, the venue's clock and the instant it has charged interest
    through, the debt it last reported, its liquidation and margin-call state, the borrow price
    window, and how far its slippage stream has drawn.
  - `SimulatedVenue::from_snapshot(config, instruments, snapshot)` builds the venue back. A
    restored venue produces exactly the events the original would have from the same inputs. It
    is given its models through the same builder methods as a fresh venue.
  - It does not hold the configuration, the models, or the market. A restored venue holds no
    market until it is fed one. Interest boundaries passed in between are charged once its clock
    moves, and a resting order is matched against the first market it observes after the restore.
  - The snapshot carries a format version. `from_snapshot` refuses another version, another
    exchange, other instruments, a margin account restored without `spot_margin` or the other way
    round, an order id listed twice, and an instrument or asset listed twice where the venue holds
    one entry for each, each with a `VenueRestoreError` variant.
- **A paper venue and the engine trading on it can be checkpointed together and restored after a
  restart** (`rustrade-execution`, `rustrade`, #836). The venue sends its snapshot in band on its
  account stream, and the engine answers it with its own positions at the same point, so the two
  halves always agree: an order the venue filled before the checkpoint is in both, one filled
  after it in neither.
  - `PaperVenue::checkpoint()` asks the venue for one and returns its id. The venue sends a new
    `AccountEventKind::VenueCheckpoint`, carrying a `VenueCheckpoint` (the id and the venue's
    `SimulatedVenueSnapshot`), after every account event it sent before.
    `SimulatedVenue::checkpoint()` makes one directly.
  - The engine answers that event with the new `EngineOutput::Checkpoint(Box<EngineCheckpoint>)`,
    in the audit `process` returns, so an engine driven by hand gets it too. An
    `EngineCheckpoint` holds the venue's checkpoint and the engine's positions on that venue, each
    a `PositionCheckpoint`: the engine's `Position` exactly, keyed by instrument and asset names,
    with its slot. `EngineState::position_checkpoints` reads them.
  - `PaperOptions::with_checkpoint(checkpoint)` restores the venue from the checkpoint's venue
    half. `EngineStateBuilder::restored_positions` puts the engine's positions back unchanged,
    PnL, fees, carry and entering orders included, and `SystemBuilder::paper_venue` does it for you.
    `add_paper` refuses a checkpoint of another exchange, or one whose halves hold different
    positions on a cash-settled instrument (`EngineCheckpoint::check_positions_agree`).
  - A restored position is checked like a seed, with the new `PositionSeedError::UnknownAsset`
    for an asset the engine does not have.
  - An `EngineCheckpoint` carries one format version for both halves (`EngineCheckpoint::VERSION`,
    `version()`), and `add_paper` refuses another. Build one with `EngineCheckpoint::new`. In a
    self-describing format such as JSON, fields a later release adds read with defaults from an
    older checkpoint.
  - New `rustrade_execution::stored`: read a saved checkpoint or venue snapshot as a
    `Stored<T>` and call `into_current()` to be told the version it was written in
    (`StoredFormatError::UnsupportedVersion`) even when a later format changed its shape, which
    reading `T` itself reports only as a parse error. It needs a self-describing format such as
    JSON. Both types implement the new `FormatVersion` trait.
  - `Position`, `CashFlow` and the types they hold now also derive `Eq`, `Ord` and `Hash` where
    they did not, so a checkpoint can be an engine output.
- **The simulated venue can value each asset over a recent window of its price when it lends**
  (`rustrade-execution`, #829). Binance's cross margin borrow check values an asset the account
  owes at the highest price over a recent window, and every other asset at the lowest. A price
  that has just jumped lends no more at once, and one that has just fallen lends less at once.
  - `SpotMarginConfig::with_borrow_price_window(TimeDelta)` sets the window, and
    `borrow_price_window()` reads it. Off by default, when every asset is valued at its current
    price as before. A window that is not a positive whole number of milliseconds is refused with
    the new `SpotMarginConfigError::BorrowPriceWindowInvalid`. It serialises as
    `borrow_price_window_ms`, an integer, left out when off.
  - Each market observation the venue is fed adds to its instrument's window: the mid, else the
    last price, and the high and low of a bar it carries. The current price always counts. The
    venue keeps each price that could still be the window's lowest or highest, so in a market
    that only rises or falls it holds every observation inside the window.
  - An asset the account owes is valued at its highest for all the units it holds as well as
    for its debt. So is the asset being borrowed. Every other asset is valued at its lowest.
  - The venue lends the lesser of what the leverage limit allows at the window's prices and at
    the current ones. So the window only ever lends less, and a borrow the leverage limit allows
    still never leaves the account at its liquidation level.
  - It applies to orders that borrow and to `borrow_capacity`. The liquidation check and
    interest still use current prices. A venue no driver feeds the market has no window to look
    back on, and lends at the request's own price.
- **A charge on a new loan names the order that took the loan, and goes to the position that
  order opened or added to** (`rustrade-execution`, `rustrade`, #831). A margin venue charges
  interest when it lends to an order (`InterestTiming::OnBorrow`). Until now the engine placed
  such a charge by its time alone, which could give it to the wrong position: a resting order
  that borrowed at 10:05, while a different order opened the position at 10:10, had its charge
  applied to that position, and a borrowing order that filled in a later hour had its charge left
  out.
  - `CashFlow` gains `loan: Option<CashFlowLoan>`, set with `CashFlow::with_loan`: when the venue
    lent, and the order that borrowed (`order_id`, as its `Trade`s carry it, and `cid`).
    `CashFlow::new` is unchanged and names no loan. `#[serde(default)]`, so a stored flow still
    loads.
  - `Position` gains `orders_enter: Vec<OrderId>`: each order whose fills opened or added to the
    position, once. A flip's order opens the next position. A seeded position names none.
  - The engine applies a flow that names a loan only to the open position whose `orders_enter`
    holds the loan's order, whenever the flow is stamped. The order picks the position, so under
    `OmsMode::Hedging` such a flow is applied with several positions open, where one naming no
    loan returns `CarryUpdate::SeveralOpen`. Otherwise it returns the new
    `CarryUpdate::LoanOfOtherOrder` and logs a WARN, or a DEBUG for a flow from before the
    session. A flow that names no loan keeps the existing rules.
  - `BinanceMargin` holds the loan each order it places reports, up to 4096, and
    `fetch_margin_interest` links an `ON_BORROW` charge to the one held loan of the charge's
    asset whose principal is exactly the charge's, taken in the charge's hour (on the same pair,
    for an isolated client). A linked cross charge also names the order's instrument. A charge
    that fits several loans is linked to none, with a WARN. Linking only reads the held loans, so
    reading a charge again links it again. `ON_BORROW_CONVERTED` charges, in BNB, are not linked.
  - The held loans do not survive a restart. Persist `MarginPlacement::loan` (new) for each
    order that borrows, and hand the loans back with the new `BinanceMargin::recall_loans`.
    `OrderLoan` (new) is what both carry.
  - A cross charge read once linked and once not, as across a restart, names an instrument only
    the first time, so drop a cross client's charges by id within their asset, not their
    instrument.
- **A handle to each paper venue, to ask how much the paper account can borrow** (`rustrade`,
  `rustrade-execution`, #844). A strategy that sizes its shorts against borrow capacity asks a live
  margin client (`BorrowCapacityClient::fetch_borrow_capacity`). A paper venue answers the same
  question from its own lending rules, but `ExecutionBuilder::add_paper` kept no handle to it, so a
  paper run could not ask.
  - `ExecutionBuild::paper_venues` holds a cloneable `PaperVenue` for each venue `add_paper`
    added, by exchange. `Execution`, `SystemBuild` and `System` carry them on.
  - `PaperVenue::fetch_borrow_capacity` answers with what the venue's
    `SimulatedVenue::borrow_capacity` would, with the trait method's signature and errors. It is
    advisory, as on a live venue.
  - The handle places no orders and keeps no venue running. It holds the venue's request channel
    weakly, so a system shuts down as before, and a query to a stopped venue fails with
    `ConnectivityError::ExchangeOffline`.
  - `rustrade_execution::client::mock::request_borrow_capacity` is the request `MockExecution`
    sends, for a caller holding a mock exchange's request channel.

- **A client can process the account events the engine receives, each fill once**
  (`rustrade-execution`, `rustrade`, #835). A wrapper that keeps state over the fills, such as one
  that attributes them or tracks what the engine holds, had only `account_stream` and
  `fetch_trades` to work on. Those two paths overlap on purpose around a reconnect, so the wrapper
  saw some fills twice, and had to deduplicate and order them itself.
  - New provided method `ExecutionClient::process_account_events`, a stage over each open of the
    account stream. The `ExecutionManager` calls it on every open with that open's events after it
    has dropped repeated fills: the fills read for the span the stream was down, any gap, the
    snapshot, then the stream's updates. The default passes them on unchanged. Its rustdoc states
    the contract: keep the order, end only when the input ends, retry inside the stage, and report
    a fill given up on as a gap scoped to it rather than drop it.
  - New `FillRecoveryFailure::Processing`, the reason for such a gap.
  - New `AccountEventDeduper::record`, which marks a fill as seen without asking whether it was.
    The manager records every fill the stage passes on, so a fill the stage adds, which the venue
    sends later, is delivered once.
  - A wrapping client must forward `process_account_events` to its inner client, as it forwards
    the other provided methods.

### Changed

- **Breaking: IBKR account reads report a dropped TWS/Gateway connection as a transient
  `Connectivity` error** (`rustrade-execution`, `ibkr`, #855). The affected reads are
  `account_snapshot`, `fetch_balances`, `fetch_open_orders`, `fetch_trades` and
  `fetch_ended_orders`. They returned `UnindexedClientError::Internal`, which is never transient.
  They now classify a failure as contract resolution already did:
  - `ConnectivityError::Socket`: a connection reset or I/O error, a request refused while `ibapi`
    reconnects, or a listing cut short by the drop;
  - `ConnectivityError::Timeout`: a listing IB stops sending for 10 seconds, or a request for the
    login's accounts IB does not answer;
  - `Internal`, as before, for everything else. That includes a client that has given up
    reconnecting or has shut down, which a retry cannot help.

  `is_transient()` is therefore `true` for these failures. A caller matching `Internal` for them
  must match `Connectivity` instead.
  - `account_snapshot` fails at once too (#857). Until now it returned only once `ibapi`'s
    reconnect ended, which can take minutes, holding a blocking thread all that time: `ibapi`
    holds its request for the login's accounts until the connection is back. That request is now
    sent only while the client is connected. A drop between that check and the request can still
    wait.
  - `account_stream` is unchanged in practice: opening it sends nothing to IB, so it succeeds while
    `ibapi` reconnects.
- **Breaking: `BinanceMargin::fetch_collateral_ratios` returns all three of each asset's collateral
  ratios** (`rustrade-execution`, `binance`, #850). It now returns
  `HashMap<AssetNameExchange, CollateralRatios>`, where it returned each asset's liquidation tiers
  alone. The new `CollateralRatios` holds `liquidation`, `borrow` and `transfer_out`, each a
  `Vec<CollateralRatioTier>` in ascending minimum USD value, read from the endpoint's
  `collaterals`, `borrowCollaterals` and `withdrawCollaterals`. Still one request.
  - The borrow ratios govern how much the account can borrow, so a caller modelling borrowing no
    longer has to take them from Binance's Margin Data page.
  - A group missing its borrow or transfer-out set, or with an empty one, is an
    `UnindexedClientError::Internal`, as a missing liquidation set already was.
  - Migrate by reading `.liquidation` where the old tiers were used.
- **The engine logs a fill whose base-asset fee left the holding off the quantity step at DEBUG**
  (`rustrade`), where it logged it at INFO. On a venue that charges spot fees in the base asset,
  most fills do this, so INFO was noise. The fill is still counted on `TearSheet::fills_dust`.
- **The simulated venue's charge on a new loan names the order that took it, and that order's
  instrument** (`rustrade-execution`, #831). Its `InterestTiming::OnBorrow` cash flows now carry
  `CashFlow::loan`, lent at the charge, and `instrument: Some(..)`, where they had
  `instrument: None`. The engine therefore routes them to the order's instrument directly instead
  of through a `CashFlowAttributionStrategy`, and applies them by the rule above. Charges at a
  boundary (`InterestTiming::Periodic`) are unchanged.
- **Breaking: `Position` has a new public field, `orders_enter`** (`rustrade`, #831). Code that
  builds a `Position` literal must set it (`Vec::new()` for none). Its `Constructor` takes it
  after `trades`.
- **Breaking: `ExecutionBuild`, `Execution`, `SystemBuild` and `System` have a new public field,
  `paper_venues`** (`rustrade`, #844). Code that builds one of them as a literal, or destructures
  one without `..`, must name it. `SystemBuild::new` takes the `ExecutionBuild`'s `paper_venues`
  after `execution_build_futures`.

- **The `ExecutionManager` places its next missed-fill read from the events it receives, before
  the client's stage** (`rustrade`, #835). A fill the stage drops or holds still counts, and the
  stage's own delay does not skew the estimate of the venue's clock. The account snapshot is
  still checked to index when the stream opens, so one that cannot still fails the open, and it
  is indexed after the stage.

- **`ibapi` 5.2.0 → 5.5.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`, feature
  `ibkr`, #840). The bytes sent for every order this crate builds are unchanged. The changes that
  reach the compiled code:
  - While `ibapi` reconnects, a request is refused at once with a connection reset. Once the
    reconnect has given up, it is refused as a failed connection, and after a shutdown as shut
    down. The IBKR account reads classify these as described above (#855, #857).
  - An order status's filled and remaining quantities, and a position's quantity, are now
    required: a frame missing one is a parse error, where it read as zero before. This reaches
    the account stream and the IBKR position reads.
  - A one-shot historical fetch no longer fails on IB's notice that the historical data server
    connected (165); the bars that follow are returned. A bar with a missing or unparseable date
    is a parse error, where it read as the epoch before.
  - Dropping a market data subscription from before a reconnect, or one IB already ended, sends
    no cancel, so IB no longer answers with cancel errors for a stale id.
  - A reconnect refreshes the negotiated server version along with the next order id.
- **`databento` 0.63.0 → 0.64.0** (`rustrade-data`, `databento` feature, #839). It moves to DBN
  0.73.0, which adds the DBN version 4 record layout, and its live client gains `unsubscribe`. No
  change to this crate's API.
- **`vecmap-rs` 0.2.5 → 0.3.1** (`rustrade-data`, #842). `DynamicStreams`'s public fields
  (`trades`, `l1s`, `l2s`, `liquidations`, `candles`) are `vecmap::VecMap`s, so code that names
  their type needs `vecmap-rs` 0.3. Each holds one stream per exchange, so 0.3's change to how a
  duplicate key is resolved does not reach them.
- **`parquet` 60.0.0 → 60.1.0** (`rustrade-data`, `lse-parquet` feature, #841). Its decoder is
  stricter: a malformed LSE Parquet export that 60.0.0 read without complaint can now fail with an
  error. A well-formed file reads as before.

### Fixed

- **`BinanceMargin::fetch_collateral_ratios`'s rustdoc** (`rustrade-execution`, `binance`, #850)
  said that Binance documents no endpoint for the borrow ratios and that the endpoint's single
  ratio was observed, not documented, to be the liquidation one. Binance has confirmed that the
  endpoint returns all three sets, that tiers are progressive (each USD slice of a holding is
  weighted at its own tier's ratio), and that an open top tier has no `maxUsdValue` because it has
  no upper limit. The rustdoc now says so, as does `SpotMarginConfig`'s note on tiered ratios.

## [0.20.0] - 2026-11-02

### Added

- **An optional per-asset borrow cap on the simulated venue's spot margin** (`rustrade-execution`,
  #816). `SpotMarginConfig::with_max_borrow(asset, amount)` caps what the account may owe of
  `asset`, principal plus interest, counting the new loan. A borrow must fit both the leverage
  limit and the cap. A real venue caps each asset too (Binance's `maxBorrowable` `borrowLimit`),
  so a strategy sized to the leverage limit alone could be lent more in a backtest than live.
  - An order that would borrow past a cap tighter than the leverage limit is rejected, never
    clipped, with `ApiError::BorrowRejected` and `BorrowRejectReason::BorrowLimitExceeded`, as the
    Binance margin client reports Binance's `-3006`. Its message names the cap. For a sell,
    `BorrowReject::available` is how much more base the venue would lend. Where the leverage limit
    is the tighter, the rejection stays `BalanceInsufficient`.
  - The interest a new loan is charged when it is made is not counted, as the leverage limit does
    not count it. Binance does not document whether its limit counts interest; counting it is
    the simulated venue's own rule.
  - Serialised as a `max_borrow` map from asset to decimal string, left out when empty. A negative
    cap is refused with the new `SpotMarginConfigError::NegativeMaxBorrow`. A cap of zero lends
    none of the asset.
  - New `MarginDetails::owed` (principal plus interest) and `AccountState::owed`.
  - Breaking: `exchange::mock::account::AccountState::commit` takes a new `Lending` (the leverage
    limit's `borrowable`, `min_borrow` and `max_borrow`) in place of its `borrowable` and
    `min_borrow` arguments, and `BalanceInsufficient` has a new `max_borrow` field: the cap, when
    it is the limit that refused.
- **`MockExecution` implements `BorrowCapacityClient`** (`rustrade-execution`, #816).
  `fetch_borrow_capacity(&instrument, side)` asks the simulated venue how much more the account
  can borrow now: base for a sell, quote for a buy, as from a live margin client. The answer
  follows the venue's own lending rules, so a strategy can size its orders against it in a backtest.
  - `borrowable_now` is the lesser of what the leverage limit and the asset's borrow cap leave. It
    is zero when that is below the asset's minimum borrow, and while a liquidation is under way.
    The account's free balance is not added. `account_limit` is the asset's cap, when it has one.
  - The query carries no market, so only the markets the venue holds value the account. When they
    cannot value the asset, or any balance the account holds or owes, `borrowable_now` is `None`
    (unknown). The exception is a cap with no room left, or less than the minimum borrow: that is
    still zero. `account_limit` is the cap either way. A venue without its own markets
    (`SimulatedVenue::new`) can answer only for the valuation asset, on an account that holds
    nothing else.
  - `ApiError::InstrumentInvalid` for an instrument the venue does not trade, a cash-settled one,
    and every instrument on a venue without a `SpotMarginConfig`, which lends nothing.
  - New `SimulatedVenue::borrow_capacity`, `AccountState::cap_room`, and a
    `MockExchangeRequestKind::FetchBorrowCapacity` request (the enum is non-exhaustive).
- **Per-asset collateral ratios on the simulated venue's spot margin** (`rustrade-execution`,
  #829). An asset can now count for less than its full value as collateral, as Binance's Cross
  Margin Classic has weighted each asset by a collateral ratio since 2026-06-15 (BTC at 95 %, many
  smaller assets at 10 % to 80 %). Without them a backtest could lend far more against such
  assets than Binance does.
  - `SpotMarginConfig::with_borrow_collateral_ratio(asset, ratio)` weights `asset` in the
    leverage limit, and so in what the venue lends and in `fetch_borrow_capacity`.
    `with_liquidation_collateral_ratio(asset, ratio)` weights it in the margin level a
    `SpotMarginLiquidation` checks. Binance lists both per asset; its liquidation ratios are 100 %
    today, so only lending changes. Getters `borrow_collateral_ratio` and
    `liquidation_collateral_ratio` return one for an asset without one.
  - A ratio weights only what the account holds of an asset beyond what it owes of it. Holdings
    up to the debt count in full, and so do the holdings of an asset owed beyond them. Debt is
    never weighted.
  - Every ratio is one by default, so existing configurations lend and liquidate as before.
  - A ratio outside `[0, 1]` is refused with the new
    `SpotMarginConfigError::CollateralRatioOutOfRange`. A liquidation ratio below the asset's
    borrow ratio is refused with `LiquidationRatioBelowBorrowRatio`, which keeps a borrow the
    leverage limit allows from reaching the liquidation level.
  - Serialised as `borrow_collateral_ratio` and `liquidation_collateral_ratio` maps from asset to
    decimal string, each left out when empty.
  - Not modelled: Binance's tiers by holding size (one tier per asset today), and its borrow
    check's prices, the highest and lowest index price over a recent window.
- **`BinanceMargin::fetch_collateral_ratios`** (`rustrade-execution`, `binance`, #829) reads
  `GET /sapi/v1/margin/crossMarginCollateralRatio`: each asset's cross-margin collateral ratio
  tiers, as a map from asset to the new `CollateralRatioTier`s (`min_usd_value`, `max_usd_value`,
  `ratio`) in ascending minimum USD value. One unsigned request, 100 of Binance's per-IP weight.
  - Binance publishes three collateral ratios per asset (borrow, transfer-out and liquidation),
    and does not document which one the endpoint returns. On 2026-11-02 it returned a single
    open tier with a ratio of 1 for every asset, which matches the liquidation ratios and not the
    borrow ratios. The rustdoc records this as observed, not guaranteed.
  - An answer that cannot be read whole (a group without assets or tiers, a tier without its
    minimum or ratio, an unreadable decimal, an asset listed twice) is an
    `UnindexedClientError::Internal`, not a map missing entries.

## [0.19.0] - 2026-11-02

### Fixed

- **Breaking: the simulated venue reports a new loan's interest after the fill it pays for**
  (`rustrade-execution`, #821). A margin order that borrows is charged interest at once
  (`InterestTiming::OnBorrow`). The venue reported that `CashFlow` before the trade that opened the
  position. So a `CashFlowAttributionStrategy` found no position to attribute it to, and
  `route_to_base` returned `None` for the first charge of every short. The order is now
  `[balance.., trade, cash flow]`. The balances still come before the fill, and they already
  include the interest.

  An order that borrows when it rests on the book, or when it is held for a later bar
  (`MarketOrderTiming::NextBar`) or a fresh market (`StaleMarketPolicy::Wait`), has not traded
  yet. Its cash flow now waits:
  - It is reported after the order's first fill, or with the order's end if it never fills (a
    cancel, an expiry, or a release it cannot afford).
  - It is stamped at that instant, not when the charge was made, because the engine applies no
    flow stamped before the position it belongs to.

  The order's balance still shows the charge from the moment it rests. An order still open when
  a run stops has not reported it: cancel open orders at the end of a run to report it.

  Breaking: `exchange::mock::orders::Reservation` gains a public `unreported_interest` field,
  which holds that cash flow. Code that builds a `Reservation` must set it (`Vec::new()` for none).

- **A live venue's charge on a new loan, stamped at the start of its hour, now reaches the
  position the loan funds** (`rustrade`, `rustrade-execution`, #822). The engine applies no flow
  stamped before its position's `time_enter`. Binance stamps margin interest at the start of the
  hour it is for, so a short opened at 10:23 had its `ON_BORROW` charge stamped 10:00. Even when
  attributed, the charge never reached the short's carry.
  - `CashFlow` gains `period: Option<CashFlowPeriod>`, the period a flow is for, set with
    `CashFlow::with_period`. `time_exchange` keeps the venue's own stamp. `CashFlow::new` is
    unchanged and gives no period.
  - `BinanceMargin::fetch_margin_interest` gives each hourly charge (`PERIODIC`, `ON_BORROW` and
    their `_CONVERTED` forms) the hour from its stamp as its period.
  - The engine applies an `InterestTiming::OnBorrow` flow stamped before the open position's entry
    when the position entered within the flow's period, and no other position can have been held
    on the instrument in that period. That holds when the period starts at or after the session
    start and the instrument's last close or seed (the new
    `PositionManager::time_history_start`). Otherwise the flow is left out and returns the new
    `CarryUpdate::BeforeHistory`, logged at WARN, or at DEBUG for a position from before the
    session. A position a flip opened is left out this way too, since the position the flip
    closed was open in the same period.
  - Any other flow left out for predating its position (`CarryUpdate::BeforeEntry`) now logs at
    WARN when it is no older than the session start. It logged at DEBUG only.

  Breaking: `PositionManager` gains a private field, so it can no longer be built as a struct
  literal; use `PositionManager::new`.

## [0.18.0] - 2026-11-01

### Changed

- **Breaking: the strategy can attribute a cash flow on the account as a whole to a position**
  (`rustrade`, #800). A new strategy trait, `CashFlowAttributionStrategy`, has one method,
  `attribute_cash_flow`. `Engine::process` calls it for each account `CashFlow` whose
  `instrument` is `None`, such as cross-margin interest, before the flow updates the state or is
  recorded in the audit. It sees the engine state, the exchange and the flow:
  - `Some(instrument)` sets the flow's `instrument`, and the flow goes to that instrument's open
    position's carry, as a flow the venue attributed does. A state replica applies it the same way
    from the audit.
  - `None` leaves the flow on the account, as before.
  - An instrument the state does not track on the flow's exchange is ignored with a `warn!`.

  The engine asks in one place, so one rule serves live trading, `backtest` and `SimStepper`.
  Before, a flow could be attributed only before the event reached the engine, which none of those
  three let a caller do. The new `route_to_base` helper is one such rule, opt in: the only
  instrument on the exchange whose base asset is the flow's asset and that holds an open position.
  Every strategy used with the `Engine` must implement the trait; returning `None` keeps today's
  behaviour, and `DefaultStrategy` does that.

- **Breaking: a `SimStart` can open a simulated spot margin account already short, or owing a
  loan** (`rustrade`, #794). On a venue whose `MockExecutionConfig::spot_margin` is set:
  - A spot short seeds the venue with a loan of its base asset, holding none of it, and seeds the
    `Engine` with the short at its entry price, as a long is seeded. Spot positions on one base
    asset net, as a cross margin account nets them: a net long is held, a net short is borrowed.
  - `StartBalance` carries a loan, borrowed principal and interest owed, set with the new
    `StartBalance::with_loan`. That lets a start hold a long bought partly with borrowed quote,
    interest already owed, or a base loan larger than the net short. A listed base asset must hold
    its spot positions' net quantity net of its borrowed principal.
    `SimStartError::BaseBalanceConflict` reports that figure as `listed`, where it had a
    `balance` field. `StartBalance` is now `#[non_exhaustive]`: build it with
    `StartBalance::new`.
  - The short's proceeds are listed in `SimStart::balances`, as a long's leftover cash is.
    Interest on what the start owes is charged from the interest model's first boundary after the
    venue's clock first moves, with no charge for the borrow.
  - The start's debt may not exceed what the venue lends, `(max_leverage − 1) × equity`, valued
    at the start's own prices, since no market exists yet: the valuation asset at one, and an
    asset a spot position pairs with it at that position's entry price. An asset with no such
    price adds nothing to equity, and a debt in one is refused.

  A venue that does not lend still refuses a spot short (`SimStartError::SpotShort`), and refuses
  a loan with the new `SimStartError::LoanWithoutMargin`. Other new variants: `NegativeLoan`,
  `UnpricedDebt` and `OverLeveraged`, which names the assets held but valued at zero.

- **Breaking: `Balance::net_asset` deducts accrued interest** (`rustrade-execution`). It returns
  `total - borrowed - interest` for a margin balance, as Binance defines its margin accounts'
  `netAsset`, where it returned `total - borrowed`. The signature is unchanged, so a caller that
  subtracted `MarginDetails::interest` itself now subtracts it twice. Interest is owed as the
  principal is, so the figure falls as interest accrues, and a repayment out of the asset's
  holdings no longer moves it. `BalanceBasis::NetAsset` follows (`rustrade`): net-asset drawdown
  and end-of-session balance count interest as it accrues, rather than as a step when the loan is
  repaid, which the simulated venue's margin account showed. A cash balance (`margin: None`) still
  returns `total`, and `Balance::accrued` is not counted.

- **`binance-sdk` 77.0.0 → 77.2.0** (`rustrade-execution`, `binance` feature, #773). It adds the
  timestamp provider the clients now sign with (see Added). The three `binance_sdk::common`
  internals the margin user-data stream couples to hold, and the margin module is unchanged. Two
  changes reach the compiled code: a failed automatic reconnect of an SDK WebSocket connection is
  now retried with a backoff from 1 s to 60 s, where 77.0.0 only logged it, and still stops once
  the connection is closed; and spot symbol statuses gain `CANCEL_ONLY`, which these clients do
  not read.

- **Breaking: `OrderRules::check` takes the order's side, and checks a trailing order's offset**
  (`rustrade-execution`, #787). New `OrderRules::trailing_offset_above` and
  `trailing_offset_below` hold the range of a trailing offset, in basis points, for a trigger that
  trails above the market (a buy trailing stop) and below it (a sell). The pre-send check refuses
  an offset outside its side's range with `OrderError::OutOfBounds` on
  `OrderField::TrailingOffset`, naming the limit in the offset's own unit (percent for a
  `Percentage` offset); an `Absolute` offset is not checked. The Binance clients read them from
  `TRAILING_DELTA`. `OrderRules::new` keeps its four arguments and leaves the new parts off.

- **Breaking: IBKR times are read in the zone they name, or the gateway's, and never in a
  guessed one** (`rustrade-execution`, #775). `parse_ib_timestamp` takes the gateway's session
  zone as a second argument. A time that names a zone that is not a tz database name, or names
  none on a connection whose zone is unknown, no longer reads as UTC, which could misstate a fill
  by the zone's offset, hours ahead or behind: it does not read, and a fill with it is stamped with
  this host's time and marked `TimeSource::Host`. A time that names no zone is read in the
  gateway's zone from the connection handshake. A reading in a repeated daylight-saving hour is
  its earlier instant, rather than not read, and IB's `YYYYMMDD-HH:MM:SS` form is read as UTC.
  `IbkrClient::clear_stale_executions` ages an execution whose time does not read by when it was
  buffered, rather than clearing it at once, before its commission report could arrive.

- **Binance balance updates without a venue time are dropped** (`rustrade-execution`, #775). An
  `outboundAccountPosition` with neither its update time `u` nor its event time `E` readable was
  stamped with this host's time. The engine orders balances by time, so a host time ahead of
  Binance's held back the next genuine updates. It is now dropped with a `warn!`; the account's
  next update restates its balances.

- **Breaking: a dataset summary's variance and standard deviation are computed when read**
  (`rustrade`). `Dispersion` holds the range and the recurrence relation M only: its `variance`
  and `std_dev` fields are gone, and `Dispersion::update` no longer takes the count. Read them
  with `DataSetSummary::variance` and `DataSetSummary::std_dev`. A serialised summary no longer
  carries the two fields, and one serialised with them still loads. Each closed position used to
  take a `Decimal` square root, twice for a loss, though only `TearSheetGenerator::generate`
  reads the result. That was about 30% of a simulated step that fills an order.

- **Breaking: a `SimulatedVenue`'s instruments are fixed when it is constructed**
  (`rustrade-execution`, #813). Its public `instruments` field is now private. Read it with the
  new `SimulatedVenue::instruments` and `SimulatedVenue::instrument`; to trade a different set of
  instruments, construct a new venue. The venue now indexes its spot instruments by the two assets
  each one pairs, once, at construction. Valuing a spot margin account no longer scans every
  instrument for each balance, and neither does choosing a liquidation's trades. The valuation is
  what the leverage limit checks on each borrowing order, and what the liquidation check runs at
  the end of every market input and clock move while the account owes anything. A map changed
  after construction would leave the index stale, and the account valued wrongly with no sign of
  it. Which instrument values an asset is unchanged: the first by name that has a positive price.
  The new `sim_margin_valuation` benchmark measures one market input with the liquidation check
  on and off. The check's cost per input now grows with the assets held, not with the
  instruments traded. At 1,000 instruments and 100 assets held it fell from about 235 µs to
  about 6.4 µs.

- **`HistoricalClock` reads its instant without a lock** (`rustrade`, #768). Its instant is held
  in a sequence lock over the seconds and nanoseconds instead of a `parking_lot::RwLock`. A read
  that overlaps an advance retries rather than blocking it, and advances on clones serialise
  among themselves. An advance to an instant no later than the clock's stores nothing. Every
  `DateTime<Utc>` is still held exactly, from `MIN_UTC` to `MAX_UTC`, leap seconds included, and
  the clock still never moves backwards. The shared state is aligned to 128 bytes, so clocks used
  on different threads do not share a cache line. `process` now logs after storing rather than
  while holding the clock, and the `Debug` output shows `time_exchange_last` directly, without the
  lock around it.
  - A read takes about 5.4 ns instead of 8.6 ns, and a `process` at the clock's instant about
    7.1 ns instead of 9.4 ns.
  - A `SimStepper` step is about 2% faster when it only shows a bar, and about 4% faster when it
    also fills an order.
  - Clocks used on many threads at once no longer slow each other down. The previous clocks were
    allocated next to each other and could share a cache line, so their cost depended on where the
    allocator placed them. On 16 threads, an advance and three reads now take about 60 ns per
    thread, where the previous clock took up to 158 ns. Most of that gain is the alignment.

- **Breaking: `RiskRefused` no longer implements `Unrecoverable`, and its reason is a `String`**
  (`rustrade`). The type loses its `Reason` parameter: it is now `RiskRefused<T>`, with
  `reason: String`. `RiskManager::check` could only ever return a `String` reason, which is never
  unrecoverable, and the engine never asked. So the impl could not affect anything. A refusal
  concerns only the request it refuses: the engine does not send it, reports it, and carries on.
  To stop the strategy generating orders, send `TradingState::Disabled`, which still lets
  cancels and position closes through. The serialized form is unchanged.

### Added

- **The simulated venue can liquidate its spot margin account** (`rustrade-execution`, #803). Off
  by default. `SpotMarginConfig::with_liquidation(SpotMarginLiquidation)` sets a liquidation
  level (a margin level, the value of what the account holds over what it owes, at least 1) and a
  fee rate in `[0, 1)`.
  - The venue checks the margin level after every market tick and clock move, valued as the
    leverage limit values the account: mid, else last price, of a spot pair with the valuation
    asset. There is no index price. A debt it cannot value is not checked, with a `warn!` once.
  - At or below the level it sends an `AccountNotice` of `NoticeKind::Liquidation`, cancels every
    open order, and closes every debt: from each asset's own free balance first, then by selling
    the account's other assets for the valuation asset (in name order, as much as needed), then
    by buying back each other asset owed. Each forced trade fills as a market order on arrival
    would, as a taker, and is reported as a `Trade` with `TradeOrigin::Liquidation`, no client
    order id and no order snapshot.
  - The fee is the rate times the value of the debt repaid, charged in the valuation asset and
    reported as a new `CashFlowKind::LiquidationFee { rate, repaid }`.
  - A debt it cannot close at once (thin depth, no market, too little to sell) is left owed with a
    `warn!`, and the liquidation continues on later inputs without another notice. Each pass
    charges its fee on what it repaid, out of what the account holds after that pass's
    repayments, so a debt it leaves owed has that much less to be repaid from. There is no
    insurance fund: a fee the account cannot pay takes its free balance below zero.
  - While a liquidation is under way the venue lends nothing, so an order that would need a loan
    is rejected as unaffordable, and a held order whose fill would need one is cancelled. One the
    account can pay for itself is accepted, and cancelled by the next input if it is still open.
    A debt the venue cannot trade out of keeps lending off until the account repays it.
  - `SpotMarginLiquidation::with_margin_call(level)` also sends `NoticeKind::MarginCall` when the
    margin level falls to that level and `NoticeKind::MarginRestored` when it rises back above it,
    once per crossing.
  - `with_liquidation` refuses a level that an account borrowed to the leverage limit would
    already be at (`SpotMarginConfigError::LiquidationWithinLeverage`). CFD positions are not
    liquidated. Configurations without `liquidation` deserialise as before.

- **Binance signed requests are stamped on Binance's clock** (`rustrade-execution`, #773). Both
  clients read `GET /api/v3/time` and stamp each signed request with the earliest Binance's clock
  can read, counted on from the read on a monotonic clock, instead of with this host's clock. A
  host clock off Binance's by more than Binance accepts (1 s ahead, or `recvWindow`, 5 s, behind)
  no longer fails every signed request with `-1021`, and a wall-clock step between reads does not
  move the stamps.
  - The first request waits for one read. A failed read is logged at `warn`, and requests are
    stamped with this host's clock until one succeeds. A request that finds the last read 5
    minutes old starts another in the background, and one that finds the wall clock gone more
    than 1 s further than the monotonic clock since then, as after a suspend, waits for one.
  - A `-1021` reads again before the error returns, and the answer replaces the reading, so the
    caller's retry is stamped on the new one. The error itself is unchanged.
  - `BinanceSpot::host_clock_lead` and `BinanceMargin::host_clock_lead` report how far this host's
    clock leads Binance's. A read that finds them 1 s or more apart logs at `warn`.
  - The account streams also take the reads as a bound on Binance's clock, so fill recovery and
    balance restatement are placed on Binance's time before a stream's first event too.
  - `server_time_sync` on `BinanceSpotConfig` and `BinanceMarginConfig` (`true` by default, also
    `with_server_time_sync`) turns it off.

- **A Binance account's commission rates** (`rustrade-execution`, #789).
  `BinanceSpot::fetch_commission_rates` and `BinanceMargin::fetch_commission_rates` read
  `GET /api/v3/account/commission` for a symbol into `CommissionRates`: the standard, special and
  tax parts kept apart (`CommissionPart`, each with maker, taker, buyer and seller rates), and the
  BNB discount (`CommissionDiscount`, whose `multiplier` is Binance's `discount`, the share of the
  standard part charged). `CommissionRates::rate(side, liquidity)` sums the three parts' rates for
  a trade not paid in BNB; paid in BNB, only the standard part is discounted, as the rustdoc
  details. A missing or unreadable rate is an error, never zero. Margin has no commission endpoint
  of its own; the margin method reads the spot rates, which margin trades have been seen to pay.

- **The next hour's margin borrow rate for a list of assets** (`rustrade-execution`, #788).
  `BinanceMargin::fetch_next_hourly_interest_rates(assets)` reads
  `GET /sapi/v1/margin/next-hourly-interest-rate` on the client's cross or isolated margin, and
  returns each asset's rate per hour. Binance takes 20 assets a request, so a longer list is read
  20 at a time (100 request weight each), and one failed request fails the whole read. An asset
  Binance does not answer for is absent from the map.

- **Rounding onto an order rule's grid** (`rustrade-execution`, #786). `ValueRule::round_down`
  and `round_up` return the nearest multiple of the rule's step at or below, or at or above, a
  value, counted from zero as the pre-send check counts it; a value on the grid, or any value when
  there is no step, comes back unchanged. `OrderRules::round_quantity_down` and
  `round_quantity_up` take the order's kind: a market order's quantity rounds to the grid that
  `quantity` and `market_quantity`'s steps share. None of them clamps to the rule's range, so the
  result may still be refused, and each returns `None` only when a `Decimal` cannot hold the
  result.

- **The notional limits a venue applies to market orders** (`rustrade-execution`, #787).
  `OrderRules::market_notional` holds the part of `notional` that also holds for a market order,
  read on Binance from `NOTIONAL`'s `applyMinToMarket` / `applyMaxToMarket` or `MIN_NOTIONAL`'s
  `applyToMarket`. The pre-send check does not apply it: the venue measures a market order's
  notional at a price of its own, such as a reference or average price. Build rules with it with
  `OrderRules::with_market_notional`, and with trailing offset ranges with
  `OrderRules::with_trailing_offsets`.

- **`VenueClock::span_start`, `VenueClock::span_end` and `HostMoment`** (`rustrade-execution`,
  #774). Where a read of a span the venue stamped starts and ends, placed on the venue's clock as
  estimated: the start is the earlier of the venue's and this host's time at a moment, and the
  end the latest of both now and the start counted on on tokio's clock. A `HostMoment` pairs a
  wall-clock time with its instant on tokio's clock, built with `HostMoment::new` or
  `HostMoment::now`.

- **`Trade::time_source` and `TimeSource`** (`rustrade-execution`, #775). Whether a fill's
  `time_exchange` is the venue's, or this host's, filled in because the venue sent no readable
  time. `Trade::with_time_source` sets it, and a trade serialised before the field existed loads
  as `Venue`. `TimeSource` documents what each client does without a venue time.
  `IbkrClient::session_zone` returns the gateway's zone.

- **`EngineClock::instant` and `EngineInstant`** (`rustrade`, #771). A clock's monotonic reading,
  for measuring durations, beside `time()`, which stamps. The method has a default that reads
  `time()`, so existing implementations keep compiling. A custom clock that follows the host's
  wall clock should override it with a monotonic source. `EngineInstant` adds a `Duration`
  (`saturating_add`), measures the time since an earlier reading (`saturating_duration_since`),
  and orders. Readings of different clocks do not compare.

- **`VenueClock`** (`rustrade-execution`, `client::venue_clock`). It estimates the earliest a
  venue's clock can read at a given moment, from the times the venue stamped on its events. Each
  event's stamp is paired with the tokio `Instant` it arrived at, and the estimate counts on from
  there on that monotonic clock, so a step of this host's wall clock does not move it. The sample
  that bounds the venue's time tightest is kept, with an allowance of 100 ppm for drift between
  the two clocks. An old event delivered late, such as a replayed fill, never displaces a better
  sample. `host_lead` gives how far this host's clock can lead the venue's.

- **`AccountEventKind::InstrumentBalanceSnapshot`** (`rustrade-execution`). One asset's full
  balance in a pair's isolated sub-account, debt included, read over REST: the per-pair
  counterpart of `BalanceSnapshot`. A Binance isolated margin stream emits it for each pair's base
  and quote after it reconnects. The engine does not store it, as with `InstrumentBalanceUpdate`.

### Fixed

- **Binance spot fill recovery after a heartbeat timeout reaches back to the last frame**
  (`rustrade-execution`). The account stream checks for activity once every 30 s window and
  declares a timeout at the end of the first window without a frame, so the connection can have
  died almost 60 s before. Recovery after a heartbeat timeout started its gap only 30 s (plus a
  short margin) before the timeout, so fills from earlier in that span could be missed. It now
  reaches back two windows. Fills read twice are dropped by the stream's dedup, as before.

- **An IBKR good-till-date that names no zone is read in the gateway session's zone**
  (`rustrade-execution`, #797). Listing open orders, or reading how an order ended, reads back the
  good-till-date of an order this client did not place, or no longer tracks. A `yyyyMMdd HH:mm:ss`
  with no zone was read as UTC, but IB reads such a time in the TWS/Gateway session's zone, so the
  expiry came back off by that zone's offset (8 h on an `Asia/Singapore` session). It is now read
  in `IbkrClient::session_zone`, as execution and completion times already are. The dash form
  `yyyyMMdd-HH:mm:ss`, which this client sends, stays UTC, and a named zone stays that zone. A
  good-till-date that cannot be read in its zone is still read as UTC, with a `warn!`, so its order
  can be listed: an unknown zone, no session zone, or a time in the hour skipped as clocks go
  forward, in the named zone or the session's. The rustdoc now names each of these causes.

- **Binance REST balance reads are stamped no later than Binance's time when this host's clock
  leads** (`rustrade-execution`, #796). `fetch_balances` and `account_snapshot`, on spot and on
  cross and isolated margin, stamped each balance with this host's time before the request, less
  the 5 s REST lag allowance. The engine orders balance and debt state by that stamp, so one ahead
  of Binance's time had it drop the stream's balance and debt events until Binance's clock caught
  up. A host clock more than a second ahead used to fail every signed read, which kept the stamp
  within the allowance; since #773 such reads succeed. They now take the earlier of this host's
  time and the signing clock's estimate of Binance's time when the request was sent, as the
  balance restatement after a reconnect already did. That restatement now times its read at the
  request's send, after any rate-limit wait, rather than before. With `server_time_sync` off,
  balance reads are stamped from this host's time as before.

- **The clients' own fill recovery after a reconnect reads its span on the venue's clock**
  (`rustrade-execution`, #774). Alpaca, Binance Spot and Margin, and IBKR each recover the fills
  missed while their account stream was down, and bounded that span by this host's clock. A host
  clock ahead of the venue's by more than the client's lookback (1.5 s on Alpaca, 30 s on IBKR)
  started the read after fills the venue stamped during the outage, and a host clock stepped back
  before the reconnect ended a Binance gap early. Those fills were lost with no
  `FillRecoveryGaveUp`. (On Binance a host clock more than about a second ahead fails every
  signed request, so its recovery failed visibly.) Each stream now keeps a `VenueClock`, sampled from the times the venue
  stamped on the events it delivered: every Binance event's `E`, every Alpaca `trade_updates`
  event, and IBKR's executions. The span starts at the venue's or the host's time at the
  disconnect, whichever is earlier, less the lookback, and ends past the latest of the host's
  time, the venue's estimated time, and the disconnect counted on on a monotonic clock. A
  `FillRecoveryGaveUp` reports the span on the same clock. Before an Alpaca stream has seen an
  event, Alpaca's clock is unknown, and its read now starts 30 s further back.

- **A fill stamped with this host's time no longer skews the venue-clock estimate**
  (`rustrade`, `rustrade-execution`, #775). The `ExecutionManager`'s fill recovery, and the Binance
  clients' balance restatement after a reconnect, estimate the venue's clock from the fills
  delivered. A fill without a readable venue time was stamped with this host's time, unmarked, so
  a host clock ahead of the venue's read as a venue clock ahead too, and the recovery read after a
  reconnect started late. They now skip `TimeSource::Host` fills. Each client also falls back to
  another time the venue stamped before this host's: a Binance `executionReport` to its event time
  `E`, and an Alpaca `trade_updates` event to its order's `updated_at`. Every fill still stamped
  with this host's time, such as a Binance or Alpaca REST trade without one, is marked so.

- **The simulated venue's clock never moves back** (`rustrade-execution`, #772).
  `SimulatedVenue::advance_time` took whatever instant it was given. An instant earlier than one
  the venue had reached moved its clock back: it restamped every balance and stamped the fills
  of later requests earlier than what it had already reported, and the engine drops a balance
  older than the one it holds. That could happen when a request-priced `MockExchange` stamped
  requests from a wall clock that stepped back, or when a consumer driving the venue directly
  advanced it behind a later `apply_market` tick. Now:
  - `advance_time` holds an earlier instant at the latest one either input, `advance_time` or
    `apply_market`, has reached. It charges nothing again, and what follows is stamped at that
    instant. The venue clamps it itself, whichever driver calls it.
  - `apply_market` clamps its tick the same way. A tick behind that instant is applied at it, so
    the fills it causes, the balances they restate, the expiries it sweeps and the market it
    stores (`time_exchange`, `fresh_at`) are stamped no earlier than what the venue has already
    reported. Drivers that feed their ticks in order, as `SimRunner` and a market-driven
    `MockExchange` do, see no change.
  - The jump policy is documented on `advance_time` and the type's `# Holding costs`: a forward
    move, however large, charges every funding and interest boundary it crosses once each, at
    its own stamp, on what was held across it. A live paper venue whose host slept through
    several hours therefore charges each of them, as a running venue would have.

- **In-flight deadlines run on a monotonic clock, not the host's wall clock** (`rustrade`, #771).
  The engine measured an order's in-flight deadline from its `time_sent`, on `LiveClock`'s wall
  time. A step of the host's clock back delayed every `InFlightOverdue` by the size of the step,
  and one larger than a deadline lost the flag for orders sent after it. A jump forward of at
  least a deadline flagged every order in flight at once. Now:
  - The deadlines run on the new `EngineClock::instant` (see Added). `LiveClock` reads
    `std::time::Instant`, and `TokioClock` reads tokio's clock, so paused time still controls
    deadlines in a test. `HistoricalClock` and the default implementation read the clock's
    `time()`, so a backtest's deadlines stay in simulated time and an existing `EngineClock`
    implementation behaves as before.
  - `time_sent` stays the wall-clock stamp. `InFlightOverdue::elapsed` is now measured on the
    monotonic reading.
  - An order the engine started from already in flight is measured from its wall-clock age when
    first checked, as before, and on the monotonic reading after that.
  - `LiveClock`'s rustdoc states that its time follows the host's wall clock and can step back
    or jump forward.

- **Missed-fill recovery reads its span on the venue's clock, not this host's** (`rustrade`,
  #770). When the `ExecutionManager` reopened an account stream, the read of the fills it missed
  started from the host time the last event arrived, less up to `max_clock_skew`, and ended at
  the host's present. A host clock more than `max_clock_skew` + `overlap` ahead of the venue's,
  or any amount ahead before the first fill, started the read after fills the venue stamped
  during the outage. A host clock that stepped back before the reconnect ended it too early. In
  both cases those fills were lost with no `FillRecoveryGaveUp`. Now:
  - The read starts at the venue's time when the last event arrived, as a `VenueClock` estimates
    it from the fills delivered, or at the local time if that is earlier, less `overlap`.
  - It ends `max_clock_skew` past the latest of the local time, the venue's estimated time, and
    the local time of the last event counted on on tokio's clock, so a clock stepped back since
    then does not end it early, with or without a fill. A fill the read and the new stream both
    deliver is still delivered once.
  - A clock difference beyond `max_clock_skew` is logged as a warning at each reopening.
  - Until a fill has been delivered the venue's clock is unknown, so the read starts
    `max_clock_skew` before the local time instead of `overlap` before it.
  - A fill stamped `max_span` or more before it arrived is an old fill replayed, not a sample of
    the venue's clock. A younger replayed fill, such as one a venue replays on subscribing, is
    taken for one until a fill delivered on time replaces it: the reads in between start as far
    back as its stamp, and warn of the clock difference it implies.

- **Binance margin `fetch_trades` reads to an end past the local clock** (`rustrade-execution`).
  It used to cut the span's end to this host's clock, so a read placed on a venue clock ahead of
  this host's missed the fills stamped in between. The end is now cut only at one 23-hour
  window past the local clock. The `ExecutionClient::fetch_trades` rustdoc now states that `end`
  can lie past the present and must not be cut to the host's clock.

- **A balance read over REST is stamped no later than the state it describes**
  (`rustrade-execution`, #777). Every client stamped the balances from `fetch_balances` and
  `account_snapshot` with this host's time taken after the response arrived. The engine orders
  balance and debt state by that time, so a snapshot stamped later than its state shut out
  stream balance and debt events from between the two: they were judged stale and dropped, and
  the engine kept the snapshot's holdings until the next event. Two ways this happened:
  - **The REST view trailed the stream.** A Binance cross-margin account read straight after a
    fill has returned the pre-trade balances, so the fill's own balance and debt events were
    dropped.
  - **This host's clock ran ahead of the venue's.** Such a snapshot blocked every stream event
    for that long.

  Now each balance is stamped with this host's time taken before the request that read it was
  sent. On Binance that is the retry, for a request retried after a rate limit. On Binance spot
  and margin, cross and isolated, the stamp is also 5 s earlier, to cover the REST view trailing
  the stream. Alpaca, IBKR and Hyperliquid stream no balances, so they subtract nothing. The rule
  is stated on `ExecutionClient::fetch_balances` and `AssetBalance::time_exchange`. Erring early
  costs little: a stream event from between the stamp and the read that arrives after the
  snapshot applies over it. A host clock ahead of the venue's still carries into the stamp, and
  keeping the two within bounds is the caller's obligation.

- **A Binance account stream restates its balances after it reconnects by itself**
  (`rustrade-execution`, #778). The spot and margin streams recover the fills and order endings
  they missed while disconnected, but no balances. A balance update or margin debt change sent in
  the gap was lost, and the engine's balances and debt stayed wrong until the next REST snapshot,
  which a long-running process may never take.
  - **The read.** Once the gap's fills have been read, the stream now reads the account's balances
    over REST and delivers each of the assets it was opened for (all of them when that list is
    empty) as a `BalanceSnapshot`, debt included on margin. An isolated margin stream delivers
    each pair's base and quote as an `InstrumentBalanceSnapshot`. A gap whose fill read failed does
    not hold the read back, so the balances can include fills the stream delivers later.
  - **The stamp.** Each is stamped with the earlier of this host's time and the venue's time at
    the read's start, less 5 s. The venue's time comes from a `VenueClock` fed by the stream's own
    events, so a host clock ahead of the venue's does not carry into it. The read waits until the
    venue's clock is 5 s past the latest balance or debt event the stream delivered, and is never
    stamped earlier than that event, which the engine would otherwise keep.
  - **Failure.** A read that fails, or does not finish within 30 s (rate-limit waits included), is
    logged at `warn` and retried while connected, after 5 s and then twice as long each time, up
    to 2 minutes. It is never given up, and a later reconnect replaces it.
  - **Cost.** One account read per reconnect.
  - **Other clients.** Alpaca's, IBKR's and Hyperliquid's streams carry no balance events, so they
    lose none in a gap.

## [0.17.0] - 2026-10-28

### Added

- **The simulated venue can lend at least an asset's minimum borrow** (`rustrade-execution`,
  #749). `SpotMarginConfig::with_min_borrow(asset, min_borrow)` sets a per-asset minimum, read
  back with `SpotMarginConfig::min_borrow`, and serialised as a `min_borrow` map of decimal
  strings. A `MarginEffect::Borrow` order whose shortfall is below the minimum borrows the minimum,
  as Binance raises a `MARGIN_BUY` loan to the asset's `userMinBorrow`. The part above the
  shortfall stays free balance, owed. With `auto_repay_at_cancel` it is repaid with the rest of
  the loan if the order ends before it fills in full, and it stays owed once the order fills. An
  order whose minimum is more than the venue will lend is refused, and its reason names the
  minimum (`Minimum Borrow: …`) beside what the venue would lend. No asset has a minimum by
  default, so existing configurations lend as before.

- **Margin debt changes are streamed as `AccountEventKind::MarginDebt`** (`rustrade-execution`,
  `rustrade`, #755).
  - **The event.** A `MarginDebtUpdate` carries:
    - the asset;
    - the isolated pair it belongs to, if any;
    - the principal and interest owed after the change, both totals (`MarginDetails`);
    - a `MarginDebtKind` (`Borrow`, `Repay`, `Interest`, `Other`) and the venue's own name for the
      change;
    - the venue's time.
  - **`BinanceMargin`** forwards each asset a `liabilityChange` lists as one, instead of only
    logging the change (see the v2 stream under Changed).
    - Binance's principal and interest are the asset's totals after the change, as observed live
      (its docs do not say).
    - Binance has not been seen to send the event for an isolated pair, whose debt is therefore
      read from `account_snapshot`. One that did arrive would name its pair.
    - A change with no asset, or whose totals or time cannot be read, is dropped with a `warn`; the
      next account snapshot restates the debt.
  - **The engine** applies an update that names no instrument to the asset's `Balance::margin`,
    so `net_asset` follows debt between account snapshots.
    - Debt is ordered by its own time against earlier debt alone. A newer free/locked update does
      not block it, and an older balance snapshot no longer overwrites it.
    - An update for an asset with no balance yet opens one holding nothing, which the first
      statement of its holdings replaces, whatever that statement's time.
    - An update naming an isolated pair changes no engine state.
  - **`SimulatedVenue`** on a spot-margin account follows each balance restatement whose loan
    changed with the same event.

- **`OrderKind::ConditionalUnresolved` and `BinanceMargin::recall_order_kinds`**
  (`rustrade-execution`, `binance` feature for the method, #763).
  - **The kind.** A conditional order a venue reports without saying whether its trigger is fixed
    or trails. It carries a `ConditionalFamily` (`Stop`, `StopLimit`, `TakeProfit`,
    `TakeProfitLimit`) and the trigger price the venue reports, the activation price of a trailing
    order. It is only read back, never placed: every client refuses it with
    `OrderError::UnsupportedOrderType`. `OrderKind` is `#[non_exhaustive]`, so code matching it
    outside the crate keeps compiling.
  - **The method.** `recall_order_kinds` takes `(ClientOrderId, OrderKind)` pairs, such as after a
    restart, when the client has not seen its orders placed. A recalled kind is reported for its
    order where Binance's report leaves the kind unresolved and the client has learned no resolved
    kind itself. It is kept until the order is seen to end. The client persists nothing.

- **`EngineState::free_base` reads the base an account holds outside its spot positions**
  (`rustrade`, #764). For an asset on one exchange: the balance's `total`, less borrowed principal
  and interest, less the signed net quantity of every spot instrument there whose base it is,
  capped at `free`. A derivative's contracts are not taken out. It is signed, so a sell sized at a
  long plus it sells no more than the account holds, and with a short open it reads negative by
  the interest owed in base, so a buy sized at the short plus that also covers the interest. It
  is `None` with no
  balance for the asset. It
  does not take out an open the venue has not acknowledged, and does not cover isolated margin,
  whose balances the engine does not store. Its rustdoc says how a long-only account sweeps a
  base-asset fee's remainder (see the `ReduceOnly` entry under Changed), with an example, and that
  repaying debt is usually the better use while a cross-margin short of the asset is open.

### Changed

- **Breaking: a base-asset fee's sub-step remainder is held, not written off** (`rustrade`,
  #764). A spot fill whose base-asset fee leaves the holding off the quantity step still rounds
  the position toward zero to the step, but the remainder is no longer charged as part of the
  fill's fee. PnL is charged the venue's fee alone, so a position's PnL agrees with the account at
  the fill's price; what the remainder gains or loses afterwards is the account's.
  - `TearSheet::dust` is now `dust_value`: the remainder valued at each fill's price, signed
    (positive for base a long leaves out, negative for base a short still owes, which used to
    count zero). `TearSheet::dust_quantity` sums it in base. A tear sheet serialised with `dust`
    loads it as `dust_value`.
  - A spot buy from flat that holds less than one step now charges `fees_unattributed` its fee
    alone, and the rest it bought is dust.
  - The instrument table's "Dust Written Off" row is replaced by "Dust Held" and "Dust Held
    Value".

- **Breaking: `RequestOpen::reduce_only` is a `ReduceOnly`, which can also say to trade free
  base** (`rustrade-execution`, `rustrade`, #764). `No`, `Position` (the old `true`) or
  `PositionAndFreeBase`. A serialised `true` or `false` still loads, as `Position` or `No`.
  - **Venues.** Adapters send both reduce-only values the same intent or flag, through
    `ReduceOnly::is_reduce_only`: Alpaca's close intents and Hyperliquid's `reduce_only`.
  - **The engine** cuts a fill of either value so the position it reduces lands flat, as before.
    For `PositionAndFreeBase` on a spot instrument, it reads the excess as free base the order was
    sized to trade: a sell past a long, or from flat, sells it; a buy past a short, or from flat,
    buys base the account owes, such as a short's interest. A fill that only grows the position,
    a buy while long or a sell while short, is on the wrong side and stays a mistake. A free-base
    fill is logged at INFO instead of WARN, and counted on the new
    `TearSheet::fills_free_base_traded` and `free_base_traded` (summed on
    `TradingSummary::fills_free_base_traded`, shown as "Free Base Traded") instead of
    `fills_reduce_only_capped`. Its share of the fee still goes to `fees_unattributed`. On a
    derivative the excess is a mistake, as for `Position`.
  - `ReduceOnlyCapped` has new `reduce_only` and `trades_free_base` fields, and is emitted for a
    free-base trade too: a handler that treats a cut as a fault checks `trades_free_base` first.
  - `ReduceOnly` is `#[non_exhaustive]`; adapters read `is_reduce_only` rather than matching it.
    Its `Deserialize` takes a flag only in a human-readable format; a binary one reads the
    variant's index.
  - `EngineState::replay_account` takes `(TradeId, ReduceOnly)` pairs, so the audit replica counts
    each cut fill as the engine did. `Trade::holding_move` takes a `ReduceOnly`.
  - `ReduceOnlyBook::register` takes a `ReduceOnly`, `BookedOrder::reduce_only` is one, and a
    retired order keeps it. A book serialised with flags and bare retired venue ids still loads.

- **Breaking: `AssetState` has a new `debt_time` field** (`rustrade`, #755). It holds when the debt
  in `balance`'s `margin` was stated, so `AssetState::new` takes it as a fourth argument (`None`
  for a fresh state).
  - `AssetState::update_from_balance` now restates the holdings and the debt each as far as the
    snapshot is newer. Before, a snapshot older than the held balance changed nothing.
  - On a spot-margin `SimulatedVenue`, a restatement whose loan changed is now followed by an
    `AccountEventKind::MarginDebt`, so a consumer that reads the venue's events by position sees
    one more.

- **Breaking: `BinanceMargin`'s account stream reads Binance's v2 margin user-data stream**
  (`rustrade-execution`, `binance` feature, #759). Since 2026-10-14 Binance refuses the earlier
  margin streams' credentials (`POST /sapi/v1/userListenToken` and `POST
  /sapi/v1/margin/listen-key`) with `-3086` for new accounts and for accounts it has migrated,
  which it is doing gradually.
  - **One listen key, one stream.** `account_stream` gets a key from `POST
    /sapi/v2/margin/listen-key`, keeps it alive as each connection opens and every 30 minutes
    after, and reads
    `wss://fstream.binance.com/private/ws`, sending the key in a subscribe frame rather than in
    the URL. One key covers the cross account and every isolated pair, and each frame says which
    it is about, so a client keeps only the frames of the account it is configured for. An
    isolated client no longer opens one token and subscription per pair, and a cross client no
    longer also reads the Risk Data Stream.
  - **Event names.** Margin debt arrives as `liabilityChange` (was `USER_LIABILITY_CHANGE`) and
    margin notices as `marginLevelChange` (was `MARGIN_LEVEL_STATUS_CHANGE`), still delivered as
    `AccountEventKind::MarginDebt` and `AccountEventKind::Notice`.
  - **Isolated notices name no instrument.** A `marginLevelChange` does not say which pair it is
    about, so an isolated client delivers each with no instrument, logged at `warn`, whichever
    isolated pair of the account it is about, one the client is not configured for included.
    Before, it named the pair whose subscription carried it. A cross client does not receive an
    isolated pair's notice.
  - **Isolated debt is not streamed.** Binance has not been seen to send `liabilityChange` for an
    isolated pair, so an isolated client gets no `AccountEventKind::MarginDebt`; its debt comes
    from `account_snapshot`.
  - **Frames that do not say which account they are about.** An `executionReport` without it is
    kept by its symbol, with a one-time `warn`. A balance or debt frame without it is dropped
    with a `warn`.
  - **Key expiry.** When Binance says the key has expired (`listenKeyExpired`), the stream
    reconnects with a new one, which spends a reconnect attempt. The planned reconnect before a
    token's expiry is gone, and the key is not closed when the stream ends.
  - **Heartbeat.** The client pings the stream at each heartbeat check, since Binance sends on it
    only when the account changes, and the pong keeps a quiet connection alive.
  - **An empty trailing delta.** The stream sends `"d": ""` on every order that does not trail.
    It reads as no trailing delta, without a warning, so a stop or take-profit reported that way
    is the fixed-trigger order it is.

- **Binance margin's `-3116` refusal is `OrderError::UnsupportedOrderType`** (`rustrade-execution`,
  `binance` feature, #760). Since 2026-10-14 Binance margin refuses `STOP_LOSS` and
  `TAKE_PROFIT` orders "for this account", which hits a `BinanceMargin` `Stop`, `TakeProfit` and
  `TrailingStop`. The refusal used to come back as `OrderError::Rejected`, like any other; it now
  says the order type is the problem, as `-3111` already did, so a caller can place the limit form
  (`StopLimit`, `TakeProfitLimit`, `TrailingStopFixedLimit`) instead. Both variants are
  non-transient. The orders are still sent, so they go through again once Binance takes them.

- **Breaking: the simulated venue's minimum borrow changes its config error and ledger types**
  (`rustrade-execution`, #749).
  - `SpotMarginConfigError` is no longer `Copy`, and gains `NegativeMinBorrow { asset,
    min_borrow }`, returned by `with_min_borrow` and by deserialising a negative minimum.
  - `AccountState::commit` takes the paying asset's minimum borrow after `borrowable`.
  - `Committed` and `Reservation` have a new `excess_borrowed` field: what the minimum lent beyond
    the shortfall, which is free rather than held. `Committed::borrowed` stays the whole loan;
    `Committed::shortfall_borrowed` is the rest. `Reservation::loan` is what a cancel repays.
  - `BalanceInsufficient` has a new `min_borrow` field: the minimum, when it is what the venue
    would not lend.

- **`ibapi` 5.1.0 → 5.2.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`, feature
  `ibkr`). The bytes sent for every order are unchanged. Four changes reach the compiled code:
  - Another API client's order frames no longer reach this client's order placement or the
    account stream. Before, while an open-orders listing was read, another client's status for an
    IB order id this client had also used could reach this client's placement and answer it with
    that order's fill or cancel.
  - An order this client is placing is now included when `fetch_open_orders` or `account_snapshot`
    reads the open-orders listing at the same moment. Before, it could be missing from that listing.
  - `account_snapshot` ends with `ConnectivityError::Timeout`, which is transient, when
    TWS/Gateway does not answer its accounts request within 30 seconds. Before, it waited forever.
  - `account_stream` no longer reports a live execution that IB tags with another API client's ID,
    even one IB flags as a liquidation. IB is not known to send another client's executions live.
    Fill recovery and `fetch_trades` still read such an execution.

- **`binance-sdk` 76.0.0 → 77.0.0** (`rustrade-execution`, `binance` feature). The SDK's common
  layer, which the margin user-data stream couples to, and its spot module are unchanged, so the
  three internals hold as before. The margin module adds bindings for the v2 margin listen-key
  endpoints, which the margin account stream now uses (see below). The bump itself changes no
  behaviour.

### Fixed

- **`BinanceMargin` reports every live conditional order, and an isolated account's trailing
  orders as trailing** (`rustrade-execution`, `binance` feature, #763). Binance's margin REST
  order queries never say whether a `STOP_LOSS`, `STOP_LOSS_LIMIT`, `TAKE_PROFIT` or
  `TAKE_PROFIT_LIMIT` order trails, and an isolated account's stream sends `"d": ""` for every
  order, trailing or not.
  - `fetch_open_orders` and `account_snapshot` used to leave such a live order out. They now list
    it, so `account_snapshot` no longer reports those listings incomplete.
  - An isolated account's stream used to report a trailing stop with an activation price as a
    fixed `StopLimit` at that price, and to drop one without an activation price. It now reports
    it with the kind it was placed with.
  - Each now reports the kind the client knows the order by, from placing it (from the moment
    the order is sent, so a stream report that arrives before the answer takes it too), from a
    report that described it, or from `recall_order_kinds`, and otherwise
    `OrderKind::ConditionalUnresolved`, with a sampled `warn`. An ended order the client does not
    know, which `fetch_ended_orders` and the stream's reconnect check used to report with its fixed
    trigger, or not at all without one, is reported unresolved too.
  - A cross account's stream, whose order reports say they are not isolated, is unchanged: it
    reports the trailing delta. An order report with an empty `d` that does not say which account
    it is from is read as an isolated one is: its trailing delta unknown.

- **`MarginEffect::Borrow` states how much Binance lends** (`rustrade-execution`, #749). Its
  rustdoc said a `MARGIN_BUY` order borrows the shortfall, and only the shortfall. Binance lends
  the shortfall or the asset's minimum borrow (`userMinBorrow`), whichever is more, so a small
  order on an empty balance can borrow more than it pays. The `SpotMarginConfig` and
  `BinanceMargin` rustdoc now say the same.

- **A Binance order or cancel answer without a readable `transactTime` is logged** (#744).
  `BinanceMargin::open_margin_order` (and so `open_order`), `BinanceSpot::open_order` and
  `BinanceSpot::cancel_order` still read such an answer at the local time, but now log a `warn!`
  instead of doing so silently, as an execution report or a queried order without a time already
  is.

- **A Binance balance update without a readable update time falls back to its event time, with a
  warning** (`rustrade-execution`). `outboundAccountPosition` on `BinanceSpot` and `BinanceMargin`
  (cross and isolated) was silently stamped with the local clock when its `u` was missing or
  unreadable. It now uses the frame's event time `E`, and the local clock only when that is
  unreadable too, logging a `warn!` either way.

- **`BinanceMargin::cancel_order` reports Binance's cancel time** (#753). The cancel answer
  carries `transactTime`, but binance-sdk's response type has no field for it, so every margin
  cancel was stamped with the local receive time. The client now decodes the answer itself and
  uses its `transactTime`. An answer without one is read at the local time with a `warn!`, as the
  open paths do. The order id is accepted as a string, as Binance sends it in this answer, or as a
  number.

- **Binance execution reports for cancels, self-trade prevention and amends** (#751). These fixes
  apply to `BinanceSpot` and `BinanceMargin`, whose account streams share one converter:
  - A cancelled order's `OrderCancelled` now carries that order's client order id. A cancel report
    holds the cancel request's own id in `c`, which is random when the request sent none, and the
    order's id in `C`. Before, the event was keyed by the cancel request's id, so it did not reach
    the order it ended.
  - An order that self-trade prevention expires (`x=TRADE_PREVENTION`, order status
    `EXPIRED_IN_MATCH`) is reported as `OrderCancelled`, as an `EXPIRED` order is. Before, the
    report was ignored and the order stayed open in engine state. When prevention leaves the order
    live with less to fill (the `DECREMENT` mode), or the report names a status not known to end
    the order, a `warn!` is logged and no event is emitted.
  - An amend (`x=REPLACED`) no longer goes unnoticed. The order is still live, but the amend
    changes its quantity and, unless the amend named one, its client order id. This library sends
    no amends and the engine cannot follow the new id, so a `warn!` is logged and no event is
    emitted. The converter used to match `REPLACE`, which Binance never sends, and would have
    removed the still-live order.

## [0.16.0] - 2026-10-26

### Added

- **`BinanceMargin::open_margin_order` reports what an order borrowed** (#730). It returns the new
  `MarginPlacement`: the order, as `open_order` returns it, and `borrowed:
  Option<MarginBorrow>`, the asset and principal Binance lent the order when it was placed
  (`marginBuyBorrowAmount`, `marginBuyBorrowAsset`). `None` when the answer reports no loan: the
  order borrowed nothing, or was refused. When the order's outcome is unknown, `None` says nothing
  about a loan. Without it, a caller placing with `MarginEffect::Borrow` could tell the loan it
  owes from the balance it spent only by reading the account, which races the asset's other
  activity. `open_order` is unchanged and returns the same order.

### Changed

- **Breaking: an open whose outcome is unknown keeps its order in flight, and the
  `ExecutionManager` looks the order up at the venue** (`rustrade`, `rustrade-execution`, #726).
  - An open answered with `OrderError::Connectivity` (a timeout, or a transport or venue failure
    after which the order may be live) no longer ends the order. The engine keeps it
    `OpenInFlight`, so `has_requests_in_flight` stays true, and the venue's later report of it
    settles it. `OrderError::is_outcome_unknown` and `OrderState::is_outcome_unknown` say which
    answers these are. Such an answer is not counted as a rejected open.
  - The `ExecutionManager` then looks the order up by its client order id, with backoff, and
    forwards what it finds as an order snapshot: the order live, how it ended, or the new
    `OrderError::NotPlaced(NotPlacedReason::UnknownToVenue)`. It concludes that only after
    several `Unknown` answers in a row, each past a grace period; a failed lookup never counts.
    Lookups that run out forward nothing more, and the in-flight deadline flags the order.
    `NotPlaced` does not end an order the venue has already reported working, as when its report
    arrives just before the lookup's conclusion. The IBKR client keeps routing the account
    stream's status and fills of such an order while it is looked up.
  - The new `UnknownOutcomeLookup` sets the attempts, the first wait (each later one doubles),
    the `Unknown` answers that conclude, and the grace period. It is set per exchange with
    `AccountStreamOptions::with_unknown_outcome`; `ExecutionManager` gains an `unknown_outcome`
    field. Defaults: five lookups 1, 2, 4, 8 and 16 s apart; three `Unknown` answers from 5 s
    after the send conclude. Each lookup is given the manager's `request_timeout`.
  - **`OrderStatusClient` is now required** of a client run by the `ExecutionManager`
    (`ExecutionManager::init`, `ExecutionBuilder::add_live`, `add_live_with`). Every client in
    this crate implements it. It gains `fetch_order_status`, which answers with the new
    `VenueOrderStatus` (`Live`, `Ended` or `Unknown`). The provided method combines
    `fetch_ended_orders` and `fetch_open_orders`, and a client may override it. A decorator
    forwards it as well.
  - `InFlightDeadlines::deadline_for_request_timeout(request_timeout)` is replaced by
    `deadline_for(request_timeout, &unknown_outcome)`, which adds the longest the lookups can
    take. The builder's default deadlines grow accordingly.
  - A graceful drain also waits for the lookups in flight, which their policy bounds.
- **Breaking: `OrderError` gains `NotPlaced(NotPlacedReason)`**, an open known not to have been
  placed. `NotPlacedReason::NotSent` is returned by a client whose send provably failed before
  anything was sent:
  - Binance spot when no WebSocket API session could be connected;
  - IBKR when the API refuses `place_order` with `ConnectionReset`;
  - the mock client when its venue's channel is closed.

  These used to be `Connectivity` errors. A cancel that fails the same way is unchanged.

### Fixed

- **A live order could be left untracked after an open whose outcome was unknown** (#726). The
  engine retired the order on a timeout or connectivity error, so the venue's later report that
  the order was open was ignored as a late report. The order then rested and filled at the
  venue, but `Command::CancelOrders` sent no cancel for it. See the first entry under Changed.
- **Hyperliquid reported an open that may have reached the venue as rejected** (#728). Perp and
  spot mapped every error from placing an order to `OrderError::Rejected`, so the engine ended
  an order that could be live, and never looked it up. The SDK reports every failure after it
  signs the request with the same error variant, so its text now decides:
  - an HTTP 4xx is still a refusal, classified as before. A 429 is now
    `ApiError::RateLimit`;
  - anything else after the send (a failure to send or to read the answer, a 5xx, an answer that
    does not parse) is `OrderError::Connectivity`, so the order is kept in flight and looked up
    by its client order id;
  - an error from before the send (signing, an asset the SDK does not list, ...) is still a
    refusal;
  - an `ok` answer whose status is a bare `success`, or missing, is now an unknown outcome too.
    It used to be `Rejected("no order ID in response")`.

  A cancel is classified the same way, so a cancel that failed after the send is now
  `Connectivity` instead of `Rejected`. The order stays open either way.

  Perp and spot now answer `OrderStatusClient::fetch_order_status` with one `orderStatus`
  request (weight 2), which reports a live order as well as an ended one. The provided method
  also listed the open orders (weight 20 per DEX) whenever the order had not ended, which every
  lookup of an order the venue never received did.
- **An open whose outcome was unknown was remembered by the client as ended** (#728). Then a
  later account-stream report of the order as live did not add it back to the orders the client
  holds live, which a reconnect asks the venue about. Seen with IBKR since #726, and with
  Hyperliquid's unknown outcomes above.
- **`BinanceMargin` reported every order that borrowed as rejected while it was live** (#730).
  Binance answers an order placed with `MarginEffect::Borrow` (`MARGIN_BUY`) that borrowed with
  `marginBuyBorrowAmount` as a decimal string, which the SDK's response type reads as an
  integer. The answer failed to decode, and `open_order` returned `Rejected(OrderRejected)` for an
  order that was resting or filled. The order is now sent through the client's own request, whose
  answer reads only the fields the client uses. An order that borrowed nothing was not affected.
- **A Binance order or cancel answered with a success that cannot be read is an unknown outcome,
  not a refusal** (#730). An answer that does not decode, or has no `orderId`, now returns
  `OrderError::Connectivity` instead of `Rejected`: the venue acted on the request. An open then
  stays in flight and is looked up. A cancel is not looked up: the venue's later report of the
  order settles it. Applies to `BinanceMargin` and `BinanceSpot`, for opens and cancels.

## [0.15.0] - 2026-10-26

### Changed

- **Breaking: `BinanceMargin::fetch_margin_interest` returns a `CashFlowsRead`** in place of a
  `Vec<CashFlow>` (`rustrade-execution`, #718). Binance serves 90 days of interest history, and a
  read asked to start earlier starts at that limit. Its result looked the same as a complete one,
  so a caller adding up a position's whole interest could not tell part of it was missing. The
  new `CashFlowsRead::held_since` is where the read started when the limit cut into the span,
  and `None` otherwise. `resume` is always `None`, as the whole span is read in one call. The
  flows are in `flows`. The read logs the move at DEBUG rather than WARN, since the result now
  carries it.
- `CashFlowsRead` gains `held_since`, with the same meaning as `TradesRead::held_since`. It is
  `#[non_exhaustive]`, so `CashFlowsRead::new(flows, resume)` and `complete` still build one,
  with `held_since: None`; `with_held_since` sets it. Alpaca's `fetch_cash_flows` leaves it
  `None`.
- **Breaking: `StaleMarketPolicy::Wait` now holds limit orders too, and stops stale observations
  filling resting orders** (`rustrade-execution`, #667). Previously the policy held only market
  orders. A limit order that crossed the stale price still filled against it, however old: on a
  bar feed, a buy limit above the last close of an instrument with no bar now filled at that
  close.
  - Under `Wait`, every order arriving on a stale market waits for the instrument's next fresh
    observation and is decided as if it had arrived just after it. A limit order that market
    crosses fills as a taker at the fresh price, capped at its limit, and what the size there
    cannot fill rests at the limit. One it does not cross rests whole at its limit. A post-only
    one it crosses is cancelled. Whether the stale price crossed the order no longer matters.
  - An immediate-or-cancel or fill-or-kill limit order on a stale market is rejected naming the
    policy, as market orders already were, whether or not it crosses. It used to fill against the
    stale price or be cancelled unfilled.
  - While held, a limit order is `Open` with its limit, a cancel takes it back, and the venue
    holds what it would cost arriving now. One still held when the data ends expires.
  - Under `Wait`, an observation that is not fresh, such as a zero-volume bar, still moves the
    price but no longer fills a resting limit order it crosses. Without the policy nothing
    changes.

### Fixed

- **Each `rustrade-integration` feature builds on its own** (`rustrade-integration`). With
  `default-features = false`, enabling `error`, `protocol`, `stream` or `corporate-action` alone
  failed to compile, because those features did not enable the crates and features their code
  uses. Each now does. `stream::ExchangeStream` requires both the `stream` and `protocol`
  features; the rest of the `stream` module still needs only `stream`. CI now builds each feature
  alone.
- **The simulated venue rejects an order for a zero or negative quantity** (`rustrade-execution`).
  `SimulatedVenue::open_order`, and so `MockExecution` and the backtest, accepted one. It could
  rest on the book, or be held under `StaleMarketPolicy::Wait` until the next fresh observation
  cancelled it. It is now rejected on arrival with `ApiError::OrderRejected` naming the quantity,
  and moves nothing, as a live venue rejects it.

## [0.14.0] - 2026-10-25

### Added

- **Carry in the base asset and other assets on a position** (`rustrade`). A margin short borrows
  the base asset and the venue charges its interest in that asset, so the cost in quote is the
  interest times the price the asset is bought back at. A cash flow in an asset other than the
  instrument's quote asset used to be refused (`CarryUpdate::AssetMismatch`); it is now added to
  the open position:
  - `Position::carry_assets` and `PositionExited::carry_assets` (`AssetCarry`) hold the carry in
    the instrument's base asset (`base`, in units of the asset) and in any other asset (`other`,
    one entry per asset). `Position::carry` stays the quote asset's.
  - The base carry is valued at the price of the trade that closed the position, stored as
    `PositionExited::price_exit`. Carry in any other asset, such as BNB, has no price the engine
    knows, so it is kept as charged and is in no PnL figure or tear sheet.
  - `PositionSeed::with_carry_base` seeds the base carry. There is no seed for other assets.
  - `TearSheet::carry` and `pnl` include the valued base carry. A position removed without a
    closing trade, as a reverse split that rounds it to zero does, has no exit price: it counts
    with its quote carry alone, a `warn!` is logged and `TearSheet::positions_carry_unpriced`
    counts it.
  - **Breaking:**
    - `Position::pnl_realised_net` takes the price to value the base carry at (the mark price
      while the position is open).
    - `PositionExited::pnl_realised_net` returns `Result<Decimal, NetPnlError>`: `Overflow`, or
      `BaseCarryUnpriced` when there is base carry and no exit price. Use
      `PositionExited::carry_valued` for the quote-equivalent carry.
    - `Position::apply_carry` takes a `CarrySlot`, and `CarryUpdate::AssetMismatch` is removed.
    - `Position` and `PositionExited` gain fields, so `Position::new`, `PositionExited::new` and
      struct literals need them.
    - `EngineOutput::PositionExit` holds a `Box<PositionExited>`. This keeps `EngineOutput`, and so
      the per-tick audit copy, small. Boxing does not change how it serialises.
    - `From<Position> for PositionExited` is replaced by `Position::into_exited(price_exit)`, so a
      caller must say what price closed the position.
    - `TearSheet` and `PnLReturns` gain `positions_carry_unpriced`, and
      `InstrumentState::update_from_cash_flow` needs `AssetKey: Clone`.
  - `PositionExited` serialises with the two new fields; records written before them still load,
    with no non-quote carry and no exit price. A reader built before this change needs to ignore
    unknown fields to read a new record.
  - The base slot assumes a linear instrument settled in its quote asset. The engine's PnL is not
    modelled for an inverse or base-settled instrument, so check a base-asset carry on one.
- **`CashFlowKind::MarginInterest::timing`** (`rustrade-execution`). Says whether a margin interest
  charge is the first one, made when the loan is taken (`InterestTiming::OnBorrow`), or one for
  holding the loan over a charging period (`InterestTiming::Periodic`), with
  `InterestTiming::Other(SmolStr)` for a venue's own name for anything else. `None` where the venue
  does not say.
  - `BinanceMargin::fetch_margin_interest` reads it from the record's `type`. An `ON_BORROW`
    charge is stamped at the start of the hour the loan was taken in, so its time can precede the
    position it belongs to.
  - The simulated venue reports `OnBorrow` for a charge on a new loan and `Periodic` for one at a
    boundary. Alpaca does not say, so reports `None`.
  - **Breaking:** code that builds a `MarginInterest`, or names all its fields in a pattern
    without `..`, must add `timing`.
- **`SystemBuilder::paper_venue(config, options, &feed)`** (`rustrade`, #698). Adds a paper-trading
  venue (see `ExecutionBuilder::add_paper`) to a system, on the system's own clock. It is a builder
  method rather than an `ExecutionConfig` variant because `PaperOptions` holds models that cannot
  be serialised. `feed` must come from `PaperMarketFeed::tap` on the stream passed as
  `SystemArgs::market_stream`, or the venue never sees a price. A second venue on the same
  exchange, a `MarketOrderTiming::NextBar` config or a zero account-stream capacity fails
  `build`.
- **Paper trading on the simulated venue a backtest uses** (`rustrade`, `rustrade-execution`,
  #677). `ExecutionBuilder::add_paper(config, options, clock, &feed)` adds a venue that trades on
  a live market: limit orders rest and fill as the market crosses them, and spot margin, interest,
  holding costs, fees in a third asset and the stale-market policies behave as in a backtest of
  the same `MockExecutionConfig` and `SimVenueOptions`.
  - `PaperMarketFeed::tap(market_stream)` wraps the stream fed to the `Engine`. It yields every
    event unchanged and sends each instrument's market, folded as the backtest folds it, to the
    paper venues. A venue sees only its own exchange's instruments.
  - A request waits half of `latency_ms` before it is booked, against the market as it then
    stands, and its result arrives after the other half, as in a backtest. Order expiry, interest
    and holding-cost boundaries fall when they are due, in a quiet market too. Everything is
    stamped from `clock`, which the venue never lets move backwards.
  - A venue that falls behind the feed ends its account stream with a `StreamTerminated`; the
    manager reopens it and reads back the fills. A price that crossed a resting order only in the
    dropped observations, or while the market stream was reconnecting, fills nothing.
  - `MarketOrderTiming::NextBar` is refused, since a live feed cannot deliver a bar's fills ahead
    of the bar. The venue keeps its state in memory: a restart starts again from
    `initial_state`.
  - `PaperOptions` holds the `SimVenueOptions` and the account stream's capacity (default 4096).
    `MockExchange::new_market_driven` and `MarketFeedEvent` drive a market-driven venue without
    the builder. `TokioClock` is a live clock that moves with tokio's, for tests under paused
    time.
- **Fills missed while an account stream was down are read when it reopens** (`rustrade`, #675).
  `ExecutionManager` reads them with `fetch_trades`, from the last moment it knew it was in sync
  less an overlap, and delivers them as `Trade` events before the new `Snapshot`, so the snapshot
  is the state after them. A span it cannot cover (the venue no longer holds the fills, the budget
  ran out, or a call failed) is reported as `FillRecoveryGaveUp` and the stream still opens. Fills
  are deduplicated by instrument and trade id across the read, the new stream and earlier
  streams. `FillRecoveryConfig` sets the overlap, the clock-skew allowance, the time and call
  budget, and the longest span.
- **`AccountStreamOptions` and `ExecutionBuilder::add_live_with`** (`rustrade`, #675). Per venue:
  the reconnect backoff, the `FillRecoveryConfig`, and the `Clock` the read is measured on.
  `add_live` uses the defaults. A mock venue added with `add_mock` reads on the engine clock it
  is given, the clock it stamps its fills with, so a backtest's read spans simulated time.
- **`TradesRead::held_since`** (`rustrade-execution`, #675). Where a venue's retention limit cuts
  into the span a `fetch_trades` call read, so a caller can tell fills the venue no longer holds
  from fills that never happened. Hyperliquid sets it once a wallet's 10,000 retained fills all
  fall inside the span. IBKR's `fetch_trades` now reads the last 7 days' executions, not only the
  current day's, and sets it to 5 days ago, as far as that read is sure to reach, for a span
  starting earlier. Its ended-order lookup now counts a cancelled or expired order with no
  executions as unfilled only when this client placed it under 5 days ago, not 6, by the same
  bound.
- **`AccountEventDeduper`** (`rustrade-execution`, #675). A public bounded record of the fills
  already delivered, for a consumer that takes the same fill from more than one source. Clones
  share one record, keyed by instrument and trade id. Other event kinds are never reported as
  duplicates.
- **`FillRecoveryFailure::VenueRetention`, `SpanLimit` and `PageLimit`** (`rustrade-execution`,
  #675), for spans the venue no longer holds and spans the recovery's budget did not cover.
- **`ReduceOnlyBook`** (`rustrade-execution`, #689). A public record of which orders were sent
  reduce-only, for whoever needs a fill's flag after the request is gone, such as a tracker that
  cuts a reduce-only fill with `Trade::holding_move`. `register` it when the open request is sent,
  `acknowledge` the venue's order id, `retire` the order when it ends, and `lookup` a `Trade` to
  find its order by client order id or, for a fill carrying only the venue's id, by that. It
  keeps the last 64 retired reduce-only orders per instrument, oldest dropped first. Plain data,
  `Serialize` and `Deserialize`, no locking.
- **Orders are checked against the symbol's rules before they are sent** (`rustrade-execution`,
  #676). `BinanceSpot` and `BinanceMargin` read the symbol's `PRICE_FILTER`, `LOT_SIZE`,
  `MARKET_LOT_SIZE` and `NOTIONAL`/`MIN_NOTIONAL` from the spot `exchangeInfo` on its first order,
  refresh them hourly, and refuse an order that breaks them without sending it. Nothing is
  rounded.
  - A price or quantity off its tick or lot grid is `OrderError::InvalidPrecision` with the new
    `PrecisionLimit::NotOnGrid { step }`; one below a minimum or above a maximum is the new
    `OrderError::OutOfBounds(BoundsViolation)`, which carries the field, which bound, the limit
    and the value. `OrderField` gains `Notional`.
  - The check is the new venue-agnostic `OrderRules::check` (`rustrade_execution::rules`, with
    `ValueRule`), so another client can fill the rules from its own venue. A zero in a venue
    rule means the rule is off. A notional is checked only where the price is the order's own
    limit, never for a market or plain stop order, and a pass is not a guarantee: the venue's
    other filters still apply.
  - `BinanceSpotConfig::pre_send_rules` and `BinanceMarginConfig::pre_send_rules`
    (`PreSendRules::Enforce` by default, or `Off`, with `with_pre_send_rules`). A failed refresh
    keeps the old rules for up to 24 hours; a symbol with no rules is sent unchecked, with a
    warning.
  - `BinanceSpot::load_rules` and `BinanceMargin::load_rules` load a set of symbols ahead of
    their first order. Binance margin has no rules endpoint, so `BinanceMargin` uses the pair's
    spot rules.
  - **Behaviour change:** an order Binance would have rejected for its tick, lot or notional now
    comes back unsent as one of these errors. Set `pre_send_rules` to `Off` to keep the old
    behaviour.
- **A per-order margin effect** (`rustrade-execution`, #107). A new
  `MarginEffect { NoSideEffect, Borrow, Repay }` says what one order does to a margin account's
  loans, and `RequestOpen::margin_effect: Option<MarginEffect>` carries it, with a
  `with_margin_effect` builder. `None` takes the client's default.
  - `BinanceMargin` sends `NO_SIDE_EFFECT`, `MARGIN_BUY` (`Borrow`) or `AUTO_REPAY` (`Repay`). The
    client's default is `BinanceMarginConfig::margin_effect`.
  - `BinanceMarginConfig::auto_repay_at_cancel` (default `true`, as Binance's) is sent as
    `autoRepayAtCancel` on every `Borrow` order, and on no other.
  - The simulated venue applies the effect per order, including to a resting order's later fill:
    `Borrow` lends the shortfall when the order is placed and repays nothing from proceeds,
    `Repay` lends nothing and repays the received asset's loan, interest first, and
    `NoSideEffect` does neither.
  - `SpotMarginConfig::with_auto_repay_at_cancel` (default `true`) says whether the venue repays
    a loan its order no longer needs: the order was cancelled, expired or refused at its fill, or
    a held market order filled for less than was held. With it off the loan stays owed until a
    `Repay` order clears it.
  - `OrderError::UnsupportedMarginEffect(MarginEffect)` is how a client refuses, unsent, an
    effect it cannot honour. Binance spot and the simulated venue without `spot_margin` honour
    `Some(NoSideEffect)` only, and so does the simulated venue for a CFD order. Hyperliquid,
    IBKR and Alpaca refuse every `Some`, since margin is account-level there and Hyperliquid's
    portfolio margin borrows implicitly.
  - `BinanceMargin`'s rustdoc now says that a `Borrow` borrows when the order is placed, not when
    it fills, and that it weighs 1500 against the UID limit where the other effects weigh 6.
    Hyperliquid spot's rustdoc no longer says spot has no margin concepts.
- `ExecutionClient`'s rustdoc has a section on wrapping a client in a generic decorator
  (`rustrade-execution`, #678), with a compiled example that delivers only some of an account's
  fills.
  - The wrapper takes the inner client's `EXCHANGE` and `SUPPORTED_KINDS`, so one wrapper serves
    every venue client. It forwards every method, including the provided ones and the extension
    traits.
  - It must withhold a fill from `account_stream` and `fetch_trades` alike, by a rule both carry,
    since not every venue reports `Trade::client_order_id` on `fetch_trades`.
  - Two inner clients on one account deliver each fill twice.
  - A fill that reaches the engine moves its positions even when it matches none of its orders,
    so filtering belongs in the wrapper.

### Changed

- **Breaking in behaviour:** `MockExchange` sends every response through its ordered emission
  queue (`rustrade-execution`, #677). A fetch is answered after the account events booked before
  it, so a balance read while a fill is in flight is no longer older than the fill. A cancel's
  response follows its restatement and now waits `latency_ms`, as an open's does; it used to be
  sent at once. `MockExchange` has a private field, so it can no longer be built with a struct
  literal: use `new` or `new_market_driven`.
- **Breaking: `ExecutionManager::init` takes an `AccountStreamOptions`** in place of its
  `ReconnectionBackoffPolicy` (#675); `AccountStreamOptions::default().with_reconnect(policy)`
  keeps a custom policy. `TradesRead` gains a `held_since` field; it is `#[non_exhaustive]`, so
  `TradesRead::new(trades, resume)` and `complete` still build one. `lru` and `parking_lot` are
  now always dependencies of `rustrade-execution`, for `AccountEventDeduper`.
- **Breaking:** `InstrumentState::reduce_only_orders` and `retired_reduce_only_orders` are replaced
  by one field, `reduce_only: ReduceOnlyBook` (`rustrade`, #689). A struct literal supplies the
  one field. A state serialised before this loads with an empty book, so the reduce-only flags of
  orders in flight at the upgrade are not carried over: their fills are applied in full.
- **Breaking:** `MarginSideEffect` is replaced by `MarginEffect`, and `AutoBorrowRepay` is gone
  everywhere (`rustrade-execution`, #107, #684).
  - `BinanceMarginConfig`'s `side_effect` field is now `margin_effect` and defaults to
    `NoSideEffect`, so no order takes on debt unless asked. `BinanceMarginConfig::new` takes the
    effect and `auto_repay_at_cancel`. A `side_effect` key in a config file is ignored, and a
    `margin_effect` of `"auto_borrow_repay"` fails to parse.
  - `SpotMarginConfig::new(valuation_asset, max_leverage, margin_effect)` requires the effect,
    and the serialised field has no default, so an old configuration fails to parse instead of
    changing meaning. `with_side_effect` is removed, and `side_effect()` is now
    `margin_effect()`.
  - **No setting reproduces the old automatic repay.** The simulated venue used to repay a loan
    from whatever an order received. It now repays only for an order carrying
    `MarginEffect::Repay`, as on Binance: open with `Borrow`, close with `Repay`.
  - `MarginSideEffect::as_binance_str` and the `client::binance::MarginSideEffect` re-export are
    gone.
  - `AccountState` (the simulated venue's ledger) takes the order's effect in `commit` and
    `deliver`, a flag in `release_reservation`, and `enable_margin` takes nothing. `lends()` is
    removed. `Reservation` has an `effect` field.
  - `OrderError` has a new variant, `UnsupportedMarginEffect`.
  - `RequestOpen::new` leaves `margin_effect` as `None`.
- **Breaking:** `RequestOpen` is `#[non_exhaustive]` (`rustrade-execution`, #686), so a field can
  be added to it later without breaking a caller. Outside the crate it can no longer be built with
  a struct literal.
  - Build one with `RequestOpen::new(side, price, quantity, kind, time_in_force)`, which leaves
    `position_id` as `None`, `reduce_only` as `false` and `market` as `None`.
  - Set those with `with_position_id`, `with_reduce_only` and `with_market`.
  - The fields stay public, so reading them and assigning them on a request you hold still work.
- **Breaking in behaviour:** a Binance margin `TrailingStop` that the venue refuses as an order
  type it does not take is now `OrderError::UnsupportedOrderType` (`rustrade-execution`,
  `binance` feature, #682). A cross margin account answers a trailing `STOP_LOSS` with `-3111`
  ("Trailing stop order only supports limit type"), which used to arrive as
  `OrderError::Rejected(ApiError::OrderRejected(..))`. A caller that matched that refusal must
  match the new variant. It carries the venue's message, and like before it is not transient.
  - The client still sends the order and lets Binance decide, so an isolated account, which has
    accepted the trailing market form, is unaffected. On a cross account, place a
    `TrailingStopFixedLimit` (a `STOP_LOSS_LIMIT` with a `trailingDelta`): both account modes
    accept it.
  - `BinanceMargin`'s rustdoc said Binance margin accepts a `trailingDelta` on every conditional
    type. It now says a cross account refuses a trailing `STOP_LOSS`, and its "Trailing stops"
    section and `open_order` state the account-mode difference. `OrderError::UnsupportedOrderType`'s
    rustdoc now says a venue's refusal can also produce it, after the round trip.
  - `BinanceMargin::account_snapshot` and `fetch_balances` document a known limitation: balances
    read over REST straight after a fill can still be the pre-trade ones (current about 2 s later
    in a live check). Use the account stream's balance events, or read again after a short
    delay. The client adds no retry or delay of its own.

### Removed

- **`IndexedAccountStream` and `impl Indexer for AccountEventIndexer`** (`rustrade-execution`,
  breaking). Nothing used them: `ExecutionManager` indexes its account stream with
  `AccountEventIndexer::index_account_event`, which tells a balance for an unregistered asset
  apart from a lost event, and the `Indexer` impl could not. Call `account_event` or
  `index_account_event` on the indexer directly.
- **`rustrade_integration::stream::ext::indexed` (`IndexedStream`, `Indexer`) and
  `BarterStreamExt::with_index`** (`rustrade-integration`, breaking). Nothing used them since the
  account stream stopped indexing through `Indexer`. Map a stream's items with the combinators of
  `futures::StreamExt`.

### Fixed

- **`BinanceMargin::fetch_margin_interest` documents `rate` as a daily rate**
  (`rustrade-execution`). The method's docs called it the hourly rate for an hourly charge,
  contradicting `CashFlowKind::MarginInterest::rate`. Binance's `interestRate` is quoted per day
  even on an hourly charge, so an hourly charge is about `principal x rate / 24`. Documentation
  only; the value is unchanged.
- **IBKR fill recovery lost the fills from before IB's midnight** (`rustrade-execution`, #696).
  The read after a gap asked TWS for the current day's executions only, so a gap spanning IB's
  daily restart recovered nothing from the day before, and reported no failure. It now reads the
  last seven days, and when the gap starts before the part of that span IB surely holds (five
  days), it sends a `FillRecoveryGaveUp` with `FillRecoveryFailure::VenueRetention` for the part
  before it, after the recovered trades.
- **`AccountEventIndexer::order_request` rejects an instrument listed on another exchange**
  (`rustrade-execution`, #706). A request keyed to one exchange but naming an instrument of
  another used to resolve to that instrument's name and be sent to the wrong venue; it now fails
  with `KeyError::InstrumentKey`, which `ExecutionManager` treats as a set-up error and panics on.
- **An account snapshot with a balance for an unregistered asset failed startup** (`rustrade`,
  `rustrade-execution`, #703). Binance and other venues report every asset on the account, so a
  client that did not filter its balances made `ExecutionManager::init` fail, and every reconnect
  after it report a failed reinit that never recovered. The balance is now left out and the assets
  are logged once per snapshot at `warn!`. When no balance of a non-empty snapshot is registered,
  that is an `error!`, as the asset names are then likely to disagree with the venue's. Only
  top-level balances are skipped: an unregistered exchange, instrument, order or isolated-margin
  asset still fails the snapshot. New `AccountEventIndexer::snapshot_partitioned` returns the
  snapshot with the skipped assets, and `ExecutionClient::account_snapshot` documents that a client
  need not filter.
- **A balance for an unregistered asset was logged at `ERROR` on every event** (`rustrade`,
  `rustrade-execution`, #693). Binance pushes balances for every asset on the account, so one
  holding an asset the instrument index does not register, such as BNB held for fees, logged
  `ExecutionInstrumentMap does not contain` on every fill. The balance is still not tracked, but
  the first one for each asset on a stream is now a `warn!` naming the asset, and later ones are
  `debug!`. `AccountEventIndexer::index_account_event` fails with the new `AccountIndexError` to
  tell this case apart from an event lost to an unregistered exchange, asset or instrument,
  which stays at `error!`.
- **A multi-venue backtest fed every simulated venue every exchange's market** (`rustrade`,
  `rustrade-execution`, #699). The runner skipped a venue only when its instrument lookup failed,
  which never happens because the index holds every exchange's instruments. Two venues listing the
  same exchange-native name traded on each other's prices, and a resting order could fill on
  another exchange's tick. A venue now receives only the instruments listed on its own exchange.
  `ExecutionInstrumentMap::find_own_instrument_name_exchange` answers that question.
- **The mock client's account stream ended after a lag only once another event arrived**
  (`rustrade-execution`, #677). It delivered the `StreamTerminated` and then waited for the next
  broadcast event, which a quiet venue may never send, so the manager did not reopen it. It now
  ends on the poll after any `StreamTerminated` it delivers.
- **`BinanceMargin`'s default client borrowed without repaying** (`rustrade-execution`, `binance`
  feature, #684). Binance retired `AUTO_BORROW_REPAY` from 2026-10-14 and downgrades it to
  `MARGIN_BUY`, so a client left on the old default took loans that nothing repaid from proceeds.
  The client no longer sends it. Its default is `NoSideEffect`, and an order that should borrow
  or repay says so with `margin_effect`. The `BinanceMargin` and `SpotMarginConfig` rustdoc, which
  described the combined effect, is rewritten.

## [0.13.0] - 2026-10-20

### Added

- **Opt-in next-bar fills for market orders on the simulated venue** (`rustrade-execution`,
  `rustrade`, #627).
  - New `MockExecutionConfig::market_order_timing`. The default, `MarketOrderTiming::OnArrival`,
    is today's behaviour: on a bar feed with no latency, a market order fills at the close of the
    bar its sender has just seen. That is a common convention and an optimistic one.
  - `MarketOrderTiming::NextBar(NextBarPrice)` holds a market order until its instrument's next
    bar and fills it at that bar's `Open`. `AdverseExtreme` fills at the bar's high for a buy and
    its low for a sell. That is a deliberately pessimistic bound for stress tests, so don't
    combine it with slippage. The bar's price goes through the venue's `FillModel` and slippage,
    as for any taker fill.
  - While it is held, the order is accepted as open and can be cancelled. The venue holds its cost
    at the current price, recosts the fill at the bar, and cancels the order if the account can no
    longer afford it. Immediate-or-cancel and fill-or-kill apply when the bar fills it. Only a bar
    releases a held order: a trade or quote does not. An order still held when the data ends is
    retired as expired.
  - Bar data only. A market order on an instrument the venue has never been fed a bar for is
    rejected with a reason naming the setting. So is every market order on a venue with no market
    feed, such as `MockExchange`'s. Limit orders are unchanged.
  - `SimRunner` and `SimStepper` show the `Engine` a held order's fill **before** the bar that
    filled it, together with every other account event that bar caused, so the strategy sees the
    bar with its fill already booked. With latency back from the venue, the fill arrives after the
    bar, as any delayed fill does.
  - New `MarketBar` (open, high, low, close) in `rustrade_execution::market`, and
    `VenueInstrumentMarket::bar`, the latest bar a venue was fed.
  - New `VenueMarketUpdate::bar`. It supplies the bar an event carries, and is asked before the
    event is folded in. It defaults to `None`, and `DataKind` implements it for candles. A candle
    the engine's instrument state drops, such as a lookahead candle or one already seen, releases
    nothing.
  - New `SimulatedVenue::fills_ahead_of` and `SimulatedVenue::expire_held`, for drivers.
- **Opt-in stale-market policy for market orders on the simulated venue** (`rustrade-execution`,
  `rustrade`, #643).
  - New `MockExecutionConfig::stale_market`. The default, `StaleMarketPolicy::Off`, is today's
    behaviour: a market order fills against the last market the venue was fed, however old. On a
    bar feed, a market order on an instrument with no bar at the current instant fills at the
    close of its last bar, which may be hours or a weekend old.
  - `StaleMarketPolicy::Wait { max_age }` measures each instrument's market from its last fresh
    observation: a trade, a quote, or a bar something traded in. A bar reported with zero volume
    or zero trades, as a feed that fills gaps produces, still moves the price but not that
    instant. A market order arriving when that observation is more than `max_age` old waits,
    accepted as open with its cost held, and fills on the instrument's next fresh observation as
    if it had just arrived: at a trade's or quote's price, or a bar's close, after the resting
    fills that observation caused. Only an observation of that instrument releases it.
  - An immediate-or-cancel or fill-or-kill market order on a stale market is rejected, with a
    reason naming the policy. That includes the immediate-or-cancel orders that close positions.
  - With `MarketOrderTiming::NextBar`, a bar reported with zero volume releases nothing, and
    cancels the immediate-or-cancel and fill-or-kill orders held for it.
  - Turn it on for bar feeds, with a `max_age` a little over the bar interval. It stays off by
    default because the venue cannot know a feed's bar interval, and a quiet quote book is still
    a book. Market orders only: a marketable limit order still fills against the market the venue
    holds. A venue with no market feed, such as `MockExchange`'s, rejects every market order
    under the policy.
  - New `MarketObservation` in `rustrade_execution::market`: what a driver feeds
    `SimulatedVenue::apply_market` (see Changed). Its `fresh` flag is what the policy measures
    from.
  - New `VenueMarketUpdate::fresh`, asked before an event is folded in. It defaults to `true`, so
    a custom kind that supplies bars should override it.
    `DataKind` answers `true` for a trade, an L1 book or a candle the engine's instrument state
    keeps, unless the candle reports zero volume or zero trades. An unknown volume counts as
    fresh. L2 depth, liquidations and greeks are never fresh.
  - New `VenueInstrumentMarket::fresh_at`, the instant of the instrument's last fresh observation.
- `Instrument::quantity_step` (`rustrade-instrument`, #659): the step a position and its closing
  order are sized in. It is the spec's quantity increment, when the spec counts quantities in the
  unit a position is counted in: the base asset on spot, contracts on a derivative.
- Tear sheets count dust (`rustrade`, #659). `TearSheet::fills_dust` counts the fills whose
  base-asset fee left a remainder below the quantity step out of the position, and
  `TearSheet::dust` is the value written off for them. `TradingSummary::fills_dust` sums the count
  over the session, and the instrument table shows a "Dust Written Off" row.
- `Trade::holding_move` (`rustrade-execution`, #660, #661): how a fill moves the position it
  applies to, when that is not by its own side and quantity. It nets a spot fill's fee in the base
  asset from its quantity, cuts a reduce-only fill so it neither grows nor flips the position,
  then, if the move was not cut, rounds the resulting position toward zero to
  `Instrument::quantity_step`. It returns the move as a `HoldingMove`: side, quantity, the `dust`
  rounded off, and the `excess` cut off. It takes the instrument, the position before the fill,
  signed, and whether the fill's order was reduce-only. The engine applies fills with it, so a
  component that mirrors positions outside the engine, such as an execution client's ledger of
  forwarded fills, can call it and agree with the engine.
- `round_toward_zero_to_step` (`rustrade-instrument`, #660): a quantity rounded toward zero to a
  whole multiple of a step, the rounding the engine and `build_ioc_market_order_to_close_position`
  apply.
- Reporting for reduce-only fills the engine cuts (`rustrade`, #661; see Changed):
  - `EngineOutput::ReduceOnlyCapped`, carrying a `ReduceOnlyCapped`: the fill's trade and order
    ids, its position, the position before the fill, the excess, the excess's value and the fee
    charged to the tear sheet for it.
  - `TearSheet::fills_reduce_only_capped` counts the cut fills, and
    `TearSheet::reduce_only_excess` sums the excess's value. `TradingSummary` sums the count over
    the session, and the instrument table shows a "Reduce-Only Excess" row.
  - `EngineState::replay_account`: `update_from_account` for a replica of the engine's state,
    told which fills the engine cut. `StateReplicaManager` uses it, so it cuts the same fills.
- **The engine values a fee charged in a third asset** (`rustrade`, #620). A fill's fee in an
  asset that is neither the instrument's base nor its quote, such as BNB on a `BTCUSDT` fill with
  Binance's "pay fees with BNB" on, has no quote equivalent from the execution indexer, so PnL
  left it out. `EngineState::update_from_account` now values it before applying the fill:
  - **The price** is that of a spot instrument the engine trades or prices pairing the fee asset
    with the fill's quote asset, on the fill's exchange: `BNBUSDT`, or the reciprocal of a
    `USDTBNB`. Of several, the lowest `InstrumentIndex` is used. It is the price held when the
    fill is applied. Cross rates through a third asset are not used.
  - **With a positive price,** the fee's `fees_quote` is its amount times that price, and PnL
    counts it as it counts a fee in quote. Subscribe the pricing instrument's market data to have
    fees valued.
  - **Without one,** the fee is left out of PnL as before, and the fill is still applied.
  - **Every such fill is reported** as `EngineOutput::FeeConversion`, carrying a `FeeConversion`:
    the fill's instrument and trade id, the fee asset and amount, and a `FeeConversionOutcome`,
    `Converted` with the pricing instrument, the price and the quote value, or `NoPricingInstrument`
    or `NoPrice`. It is emitted before the fill's `ReduceOnlyCapped` or `PositionExit`, and is also
    on `FillsApplied::fee_conversion`. A zero fee is valued at zero and not reported.
  - `TearSheet::fills_fee_unconverted` counts the fills whose fee was left out of PnL, and
    `TradingSummary::fills_fee_unconverted` sums it over the session.
  - Only the fee is valued. The fee asset's balance is not, since the engine keeps no equity
    across assets. The simulated venue can charge fees in a third asset too (see the next entry).
- **Opt-in fees in a third asset on the simulated venue** (`rustrade-execution`, #621), as
  Binance's "pay fees with BNB" charges them.
  - New `MockExecutionConfig::fee_asset`, a `FeeAssetConfig` of an asset and a discount
    (`FeeAssetConfig::new(asset, discount)`, `0.25` for a quarter off; a discount outside 0 to 1
    is refused, including when deserialised). The default, `None`, is today's behaviour.
  - A spot fill's fee is the fee model's fee in quote, less the discount, converted at the venue's
    price for the asset in the fill's quote: the mid, else the last price, of a spot instrument the
    venue trades pairing the two, in either direction. It is taken from the asset's free balance
    when the fill settles, apart from the two assets the fill exchanges, which then move free of
    fee. The fill reports its fee in that asset, as a live venue does, and restates its balance.
    Nothing is reserved for it while an order rests.
  - The fill falls back to the undiscounted fee under `spot_fee_asset`, whole, when the asset's
    free balance is short of the fee, the venue has no price for it, the instrument trades the
    asset itself (`BNBUSDT`, `ETHBNB`, which a live venue discounts too), the fill is a CFD's, or
    its fee is zero or negative. A margin account never lends the asset for a fee.
  - The account-event indexer gives such a fee no quote equivalent, as a live one, so a backtest
    counts it in PnL exactly when the engine prices the asset (see the entry above), as live.
- **Opt-in spot margin on the simulated venue** (`rustrade-execution`, #623).
  - New `MockExecutionConfig::spot_margin`. The default, `None`, is today's cash account: a spot
    order is paid for with what the account holds, so a sell of base it lacks is refused.
  - A `SpotMarginConfig` makes the venue a cross margin account. Under
    `MarginSideEffect::AutoBorrowRepay` it lends an order the shortfall, and only the shortfall,
    of the asset it pays with: base for a sell, quote for a buy. It lends when it accepts the
    order, so a resting limit order or a held market order is lent its shortfall at once, and an
    asset the account has never held is opened with the loan. An order that is cancelled or
    expires unfilled repays what it borrowed, and a held order that fills for less than was held
    repays the part of its loan it no longer needs.
  - Whatever a fill delivers into an asset the account owes repays that loan, interest first, then
    principal, and only the rest becomes free. A buy delivers its quantity less any fee charged
    in base, so a buy of exactly what is owed, with a base fee, leaves a fee-sized loan.
  - A borrow is allowed while the account's debt stays within `max_leverage − 1` times its
    equity, both valued in a configured valuation asset at the mid or last price of an instrument
    on the venue that pairs each asset with it. An asset the venue cannot value, or prices at
    zero, counts as no equity and is not lent, and a debt it cannot value stops it lending. An
    order needing more is rejected as unaffordable, with a reason that says how much the venue
    would lend.
  - Every balance reports its loan in `Balance::margin`, as Binance's margin account does, and the
    account's holding of an asset is its `total` less what it owes.
    `MarginSideEffect::NoBorrow` reports loans but lends and repays nothing.
  - **Margin interest**, opt-in through `SimVenueOptions::margin_interest` or
    `SimulatedVenue::with_margin_interest`, which take a `MarginInterestModel`. The venue charges
    each loan when it is taken, on the amount lent, stamped when the order is accepted, and at
    each of the model's boundaries while principal is owed in the asset, on that principal.
    Interest earns no interest. Each charge is added to the loan's interest, which a fill repays
    first, and is reported after the balance it restates as a `CashFlowKind::MarginInterest` in
    the borrowed asset, with no instrument. `SimRunner` wakes the venue for each boundary. The
    builder refuses a model for a venue without `spot_margin`.
  - `PeriodicMarginInterest` is the built-in model: one period at borrow, then one at each whole
    period since the Unix epoch (on the hour, for an hourly period), at an annualised rate per
    asset from a `RateSeries` on a `DayCount` basis, each charge rounded up to the asset's unit
    (`1e-8` by default). Each charge pays in advance for the period it falls in. A negative rate
    is refused when the rates are given. `InterestSchedule::AtBorrowOnly` charges the borrow
    alone. A venue's daily rate is an annual rate of `daily × 365` on `DayCount::Act365`.
  - Not modelled: liquidation, isolated margin, per-asset borrow limits and the venue's lending
    pool. CFD orders are not lent their margin.
- `DayCount::accrue_span` (`rustrade-execution`): an annual amount accrued over a span of time,
  such as an hour's interest.

### Changed

- **`binance-sdk` 75.0.0 → 76.0.0** (`rustrade-execution`, `binance` feature, #641). The three
  `binance_sdk::common` internals the margin user-data stream couples to were re-verified, and
  hold. The SDK changes that reach the compiled code:
  - A disconnected and dropped WebSocket connection is now freed. 75.0.0 kept two background tasks
    and the connection's state alive for good, one set for each spot order session reopened and
    each spot or margin account stream reconnected, so a long-running process accumulated them.
    New tests pin that no task is left behind, whether the connection is disconnected or only
    dropped, which also pins that a closed connection stays closed.
  - Dropping an SDK connection without disconnecting it now closes its socket, without waiting
    for pending requests. The clients still disconnect a connection they drop, which waits for
    them.
  - An error on a connection that a scheduled renewal has already replaced no longer starts a
    second reconnect. A renewed connection that fails now reconnects; 75.0.0 left it closed.
- **`MarginSideEffect` is venue-agnostic** (`rustrade-execution`, #623). It moves to
  `rustrade_execution::margin`, where the simulated venue's spot margin uses it too, and is still
  re-exported from `client::binance`. It now derives `PartialOrd`, `Ord` and `Hash`.
- **Breaking in behaviour:** the engine enforces `RequestOpen::reduce_only` on fills (`rustrade`,
  #661). It used to apply every fill in full, so a reduce-only fill larger than the position it
  reduced flipped it and left a small position on the other side. A margin repayment sized to
  cover interest does that every time. Now, once a base-asset fee is netted:
  - A reduce-only fill larger than the opposite position is cut so the position lands flat. One
    against a flat position, or one on its own side, is applied to none.
  - The excess is applied to no position. Its value is reported, not charged to PnL.
  - The fill's fees are split in proportion: the position is charged the share of the move it
    took, and the tear sheet's unattributed fees the excess's share.
  - Each such fill is logged at WARN, counted on the tear sheet and emitted as
    `EngineOutput::ReduceOnlyCapped`.

  The engine knows an order is reduce-only from the request it sent, and finds a fill's order by
  `Trade::client_order_id`, or by the venue's order id, while the order is tracked and for its
  last 64 retirements per instrument. A fill that names no client order id and arrives before
  its order is acknowledged is still applied in full. So is a fill of an order the engine did not
  send in this session.
- **Breaking:** `InstrumentState::update_from_trade`, `InstrumentState::update_from_order_snapshot`
  and `EngineState::update_from_account` return a `FillsApplied`, the position a fill closed plus
  the reduce-only fills cut, instead of an `Option<PositionExited>` (`rustrade`, #661). Read the
  old value from `FillsApplied::exited`. `UpdateFromAccountOutput::PositionExit` is replaced by
  `UpdateFromAccountOutput::FillsApplied`.
- **Breaking:** `InstrumentState` has new public fields, `reduce_only_orders` and
  `retired_reduce_only_orders`, so a struct literal must supply them (`rustrade`, #661). Serialised
  states without them still load.
- **Breaking:** `SimulatedVenue::apply_market` takes a `MarketObservation` in place of its
  `snapshot` and `depth` arguments: `apply_market(instrument, observation, time_exchange)`
  (`rustrade-execution`, #627, #643). Build one with `MarketObservation::new(snapshot)`, adding
  `with_depth`, `with_bar` and `with_fresh` as the feed allows. `new` alone keeps today's
  behaviour.
- **Breaking:** `MockExecutionConfig` has new fields, `market_order_timing`, `stale_market`,
  `spot_margin` and `fee_asset`, so a struct literal or a `MockExecutionConfig::new` call must
  supply them, and `VenueInstrumentMarket` has new public fields, `bar` and `fresh_at`
  (`rustrade-execution`). A serialised configuration without them still loads, as `OnArrival`,
  `Off`, `None` and `None`.
- **Breaking:** the simulated venue's ledger types carry loans (`rustrade-execution`, #623):
  `AccountState::commit` takes the most it may lend, `Committed` has a new `borrowed` field,
  `Reservation` a new `borrowed` field, and `BalanceInsufficient` a new `borrowable` field, so a
  struct literal must supply them.
- **Breaking:** `build_ioc_market_order_to_close_position` takes the instrument's quantity step
  and returns an `Option` (`rustrade`, #659). It rounds the close toward zero to the step, and
  returns `None` for a position smaller than one step, which no order can close. Pass
  `instrument.quantity_step()`, or `None` to send the exact quantity as before.
  `close_open_positions_with_market_orders` passes the step, and logs a position below one step
  at WARN instead of sending an order for it.
- **Breaking:** `TearSheet`, `TearSheetGenerator` and `TradingSummary` have new public fields for
  dust, for reduce-only fills cut and for third-asset fees left unconverted (see Added), so a
  struct literal must supply them (`rustrade`). Serialised ones without them still load.
- **Breaking in behaviour:** PnL now counts a third-asset fee the engine can price (`rustrade`,
  #620; see Added). A run paying fees in BNB with `BNBUSDT` market data reports lower PnL than
  before, by those fees.
- **Breaking:** `EngineState::update_from_account`, `EngineState::replay_account` and
  `Engine::update_from_account_stream` require `InstrumentData: InstrumentDataState`, where they
  required only that it process account events (`rustrade`, #620). They read the price of the
  instrument that values a third-asset fee.

### Fixed

- **A spot position netted for a base-asset fee could never close to flat** (`rustrade`, #659).
  A buy of `q` with a base fee `f` holds `q − f`, which is usually off the venue's quantity step,
  so a full close left a remainder the venue would not sell and the position stayed open. When the
  instrument has a quantity step, the engine now rounds such a position toward zero to the step.
  The remainder stays in the account's balance, out of the position:
  - A long's remainder is written off at the fill's price as part of the fill's fee, so PnL still
    totals what the fill paid.
  - A short's remainder is base still owed on the loan. The position books it as bought back at
    the fill's price, so nothing is written off.
  - Each such fill is logged at INFO and counted on the tear sheet.
  - **Breaking in behaviour:** such a position is now smaller by its remainder than in earlier
    releases, and a long's remainder is a cost in its PnL instead of part of the position.

  Remainders are rounded off fill by fill, so the balance can gather more than one step of them
  over many fills. An instrument without a step in the position's unit keeps the exact quantity.

## [0.12.1] - 2026-10-17

### Fixed

- **A venue that accepts each connection and then drops it or goes silent now exhausts the
  account stream's reconnect budget** (`rustrade-execution`).
  - `BinanceMargin`, cross and isolated, and `AlpacaClient` cleared their reconnect failures as
    soon as a connection was set up. Against a venue that accepts each connection and drops it
    straight away, the stream reconnected every second without end and never reported a
    `StreamTerminated`.
  - `BinanceSpot` and `BinanceMargin` also cleared them at the first heartbeat check of each
    connection, 30 s in, even when nothing had arrived. Against a venue that accepts each
    connection and then sends nothing, the stream reconnected about once a minute without end.
  - Each now clears the failures only once a connection proves live: on Binance, at a heartbeat
    check that finds a frame or ping, the subscribe's answer aside; on Alpaca, at a frame
    received 35 s or more after connecting. A connection dropped or silent before that counts
    as a failed reconnect, so the waits grow and the stream ends with
    `ReconnectBudgetExhausted` once 10 reconnects in a row have failed. The first heartbeat
    check on Binance still grants a silent connection a grace before it reconnects.
  - The rustdoc now states each client's reconnect budget, backoff and how the stream ends. It
    also says that Hyperliquid's SDK retries a lost connection every second without limit, so a
    lost connection never ends that client's stream.

## [0.12.0] - 2026-10-16

### Added

- **Step a simulation from outside, one instant at a time** (`rustrade`, #626).
  - New `SimStepper`, a synchronous driver for the simulated venues for gym-style loops: feed a
    bar, observe the `Engine`, act, feed the next. It drives the same venues in the same order as
    `SimRunner` does for a backtest, through the same `Engine` booking path. Every call is a plain
    synchronous call that spawns nothing, so it can run inside `spawn_blocking`. A `SimStepper` is
    `Send` and holds no global or thread-local state, so many can run in one process.
  - `step(&mut engine, time, events)` takes every event at one instant. It books the requests
    the `Engine` sent since the previous call, delivers what came due in between, hands the bars
    to the venues (resting orders are matched against them), and returns once every fill,
    rejection and balance update due at the instant is in the `Engine`'s state. It returns the
    `Engine`'s audit of each event. An instant may carry bars for only some instruments.
  - `settle(&mut engine)` books orders sent after a step, for example through `Engine::action`,
    at the current instant, so they fill against the bar just delivered before the next one
    exists. It can be called several times at one instant, each call seeing the previous fills.
  - `finish(&mut engine)` ends the session as a backtest ends. Dropping a stepper without it is
    safe. Shutting the `Engine` down instead abandons what is still scheduled, and the call that
    observes it fails with `SimStepError::Finished`.
  - At zero latency an order fills against the bar it was sent after, which the rustdoc calls an
    optimistic idealisation. With latency, a delayed fill lands in the first step that reaches it.
    A market order on an instrument with no bar at the current instant fills at its last price,
    a documented gap between simulation and trading (#643 proposes an opt-in alternative).
  - Every failure is an `Err`, never a panic, including the misconfigurations `SimRunner` panics
    on, and any `Err` ends the session: later calls return it again. New `SimStepError`, and
    `BarterError::SimStep`. The first call checks that the `Engine` was built with the stepper's
    clock and holds the positions its venues were started with.
  - New `SimEngine` and `StepAudit` type aliases name the `Engine` a stepper drives and what each
    call returns. New example `sim_stepper`.
- **One starting state for a simulated venue and its `Engine`** (`rustrade`, #626).
  - New `SimStart`: cash balances plus positions held at an entry price. New
    `SimExecutionBuilder::add_venue_with_start` derives the venue's opening account from it: a
    spot long credits its base asset, and a CFD position is held at its entry price. An asset the
    venue trades that the start does not list opens at zero. New
    `SimExecutionBuild::position_seeds` returns the positions for
    `EngineStateBuilder::positions`, so the two sides cannot disagree. A reset is a rebuild from
    the same `SimStart`.
  - It is refused with a `SimStartError` (`BarterError::SimStart`) for a spot short, an
    instrument the venue does not trade, two positions in one instrument, a negative balance, a
    base balance that contradicts a spot position, or a configuration that already carries an
    `initial_state`.
  - **Breaking:** `SimVenue` has a new public field, `position_seeds`, and `BarterError` has two
    new variants.

- **Slippage on the simulated venue, and custom fill models** (`rustrade-execution`, `rustrade`,
  #625).
  - New `MockExecutionConfig::slippage`, a `SlippageConfig`. It moves every taker fill against the
    order, as a fraction of the price the fill model gave: a buy at `price × (1 + s)`, a sell at
    `price × (1 − s)`. `SlippageConfig::fixed(rate)` uses one rate for every fill.
    `SlippageConfig::uniform(low, high, seed)` draws a fresh rate for each fill, uniformly from
    `[low, high]`, from its own generator seeded by `seed`, so a run is reproducible from its
    seed. The default, `SlippageConfig::none()`, leaves prices as they were.
  - It applies after any fill model, before a limit order's clamp, so a limit order is never
    filled past its limit. A resting order that the market reaches still fills at its own limit,
    unslipped. A slipped fill is not capped at the bar's or the book's range.
  - Rates must satisfy `0 ≤ low ≤ high < 1`. The constructors and deserialisation refuse anything
    else with a `SlippageConfigError`.
  - One draw per fill that trades. An order that is refused, cancelled on arrival or rests
    without trading takes none, and a range of one rate makes no draw. The generator is
    xoshiro256++, which `rand` documents as portable. A drawn rate is rounded to 12 decimal
    places and kept within the range.
  - A custom `FillModel` can now be plugged in, with `SimulatedVenue::with_fill_model` or
    `SimVenueOptions::with_fill_model` (`rustrade`). `FillContext` gains `quantity`, the order's
    quantity, so a model can price by size. A custom model is not part of the serialisable
    configuration, so the async `MockExchange` driver, which builds its venue from that
    configuration, cannot take one.
  - **Breaking:** `MockExecutionConfig` has a new field, so a struct literal or a
    `MockExecutionConfig::new` call must supply it. A serialised config without it still loads,
    as no slippage. `FillContext::new` takes the quantity. `FillModel` now requires
    `Debug + Send + Sync`. `SimulatedVenue::fill_model` is no longer a public field: set it with
    `with_fill_model`.
  - `FillModel`'s rustdoc now says that the venue may call it more than once per order, so it
    must be a pure function of its context. It also says that a taker fill at the market as it
    stands, on bars the close just seen, is optimistic rather than look-ahead.

- **The simulated venue can charge a spot buy's fee in the base it receives**
  (`rustrade-execution`).
  - New `MockExecutionConfig::spot_fee_asset`, a `SpotFeeAsset`, beside `fee_model`, and the
    matching `SimulatedVenue::spot_fee_asset`. It says which asset a spot fill's fee is charged in;
    the amount still comes from the fee model. `Quote`, the default, charges it in quote on both
    sides, as before. `Received` charges a buy's fee in base, out of the quantity it receives,
    converted at the fill price, and a sell's in quote, out of its proceeds. That is Binance
    spot's default with BNB fee payment turned off. The fill reports the fee in the asset charged.
  - A fill whose fee exceeds what it receives, which only a large per-unit fee on a small fill can
    produce, takes the excess from that asset's balance and is refused, or cancelled if it was
    resting, when the balance cannot cover it. A buy at a price that is not positive is charged in
    quote.
  - **Breaking:** `MockExecutionConfig` has a new field, so a struct literal or a
    `MockExecutionConfig::new` call must supply it. A serialised config without it still loads,
    as `Quote`.

- **`Shortability::delisting_at`: when the venue will stop lending an instrument or trading it on
  margin** (`rustrade-execution`, #608).
  - A new optional field, with `with_delisting_at`. A short still open at that time may be closed
    by the venue. A time already passed means the instrument is no longer shortable.
  - `BinanceMargin::fetch_shortability` reads Binance's margin delisting schedule
    (`/sapi/v1/margin/delist-schedule`). On cross margin, a pair is delisted with the first of
    its base and quote assets; on isolated margin, by its own symbol. A pair whose delisting time
    has passed is now `shortable: false`. Before, it read shortable until Binance cleared its
    flags. The query now costs 202 of Binance's per-IP request weight on cross margin and 211 on
    isolated, up from 102 and 111.
  - `SimulatedVenue::with_shortability` refuses a short with `NotShortable` from the
    provider's `delisting_at` on, even if the provider still says the instrument is shortable.
  - `AlpacaClient` and `IbkrClient` leave it unknown: neither venue reports one.

### Changed

- **`binance-sdk` 74.1.1 → 75.0.0** (`rustrade-execution`, `binance` feature). The three
  `binance_sdk::common` internals the margin user-data stream couples to were re-verified before
  merge, and hold: `send_message` and `send_request` are unchanged, and the event emitter still
  runs each callback sequentially. The SDK changes that reach the compiled code:
  - A disconnected WebSocket connection stays closed. 74.1.1 reopened it about 23 hours after it
    first opened, through its scheduled renewal, and completed a reconnect that was pending when
    the disconnect was called. The reopened socket stayed open, idle, for the life of the
    process.
  - The SDK's rate-limit errors now carry Binance's requested wait, which `BinanceSpot` and
    `BinanceMargin` now read (see the entry below).
  - Support for signed WebSocket streams, which the `binance` feature does not use.

- **Binance reports and honours the wait it sends with a rate limit** (`rustrade-execution`,
  `binance` feature, #590).
  - `ApiError::RateLimit`'s `retry_after` is now filled for `BinanceSpot` and `BinanceMargin`: from
    a REST 429's or 418's `Retry-After`, or from the WebSocket API's `retryAfter`, the time a ban
    lifts. That time is on Binance's clock and is measured against the local one, plus 1 s of
    slack, since the SDK does not expose Binance's own time. The wait is not capped: a ban lasts
    from minutes to days.
  - **Behaviour:** every refusal pauses the client's REST calls, orders and cancels for that wait,
    or 10 s when Binance named none (or a zero wait), the last refusal of a retried call included.
    The account stream honours it too (see the entry under Fixed, #639). Before, the pause was a
    fixed 1–4 s backoff, and the last refusal set none.
  - **Behaviour:** a request facing more than 10 s of that pause is not sent. It fails at once
    with `ApiError::RateLimit` carrying the time left. Before, every REST call slept through the
    pause, which is harmless at 10 s but would hang it for the length of a ban.
  - **Behaviour:** `BinanceSpot` orders and cancels on an open WebSocket API session honour the
    pause too. Before, only opening a session checked it, so each order sent during a ban
    lengthened it.
  - **Behaviour:** a REST call is retried in place no sooner than Binance's wait, and not at all
    on a 418 (an IP ban) or when the wait is over 10 s.
  - Callers that retry on `RateLimit` should wait `retry_after()` when it is `Some`. The check of
    how orders ended while disconnected already does.

- **Breaking: balances carry accrued interest, and IBKR reports one balance per currency it
  holds** (`rustrade-execution`, #561).
  - **Breaking:** `Balance` gains `accrued: Option<Decimal>`: carry the venue has accrued and not
    yet posted to `total`, signed positive when the account will receive it, so the cash the
    account will hold once it posts is `total + accrued`. `None` means the venue reports none. It
    is kept, like margin debt, when a stream update is applied (`Balance::apply_stream_update`),
    and a stored balance without it still loads. `Balance` is now `#[non_exhaustive]`: build it
    with `Balance::new` or `Balance::new_margin`, plus the new `with_accrued`, and match it with
    `..`. Later fields will not break that code.
  - **Breaking in behaviour:** `IbkrClient` read balances from the account summary in base
    currency only. It reported one balance, named for the base currency, that already included the
    other currencies converted into it. It now reads IB's per-currency ledger, so each currency the
    account holds is its own balance, in that currency. Code that took the single balance as
    the whole account's cash must now convert and sum the currencies itself.
  - IBKR's `total` is a currency's `TotalCashBalance` (else `CashBalance`), and `accrued` its
    `AccruedCash`: interest accrued this month, posted to cash at the month's end or early in the
    next. IB does not document whether stock borrow fees accrue in it. `free` is `total`, capped at
    the account's `AvailableFunds` converted into the currency. It used to be `AvailableFunds`
    itself, which can exceed `total`. IB reports `AvailableFunds` for the whole account only, so
    every currency is capped by the same funds. With several accounts, each currency is summed
    over them, each account capped by its own funds first. Without a rate to convert the funds,
    `free` is `total`, logged at WARN.

- **`ibapi` 5.0.0 → 5.1.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`, feature
  `ibkr`). The bytes sent for every order are unchanged. Two changes reach the compiled code:
  - `disconnect` on `IbkrClient`, `IbkrMarketStream` and `IbkrHistoricalData` now closes the TCP
    connection even while clones of the client or their subscriptions are still alive. Before,
    `ibapi` shut down only the read side and kept the connection open until the last clone was
    dropped, so TWS/Gateway refused a reconnect under the same client ID with error 326 until then.
    The ID is now freed once TWS/Gateway has processed the close, which can take a moment, so a
    reconnect right after `disconnect` may need a retry. The rustdoc said to drop every clone
    first; it no longer does.
  - An IBKR historical bar request whose response closes before IB's end marker is now a
    `DataError::Socket` instead of a silently complete set of bars.

- **`IbkrMarketStream` ends cleanly after its own `disconnect`** (`rustrade-data`, feature
  `ibkr`). Each subscription used to end with a `DataError::Socket` carrying `ibapi`'s shutdown
  error, logged at ERROR, even when the caller had asked for the close. A consumer that treats a
  stream error as a reason to reconnect would reconnect a stream it had just closed. After
  `disconnect` the stream now ends with `None` once its workers exit, logged at DEBUG.
  A shutdown `ibapi` or TWS/Gateway causes, such as reconnection given up or the API session
  ended, still reaches the stream as a `DataError::Socket` per subscription, logged at ERROR,
  unless it reaches a worker only after the caller's `disconnect`.

- **The IBKR rustdoc states what a fill's fees include** (`rustrade-execution`, feature `ibkr`,
  #619). A fill's `Trade::fees` is the commission IB reports for its execution, unchanged. That
  figure includes the regulatory fees IB passes through and any tax IB charges on the commission,
  such as GST. Taxes IB bills separately from commissions, such as stamp duty or a financial
  transaction tax, are not known to be included.

### Fixed

- **A Binance account stream no longer reconnects into a rate-limit ban** (`rustrade-execution`,
  `binance` feature; `rustrade-data`; `rustrade`; #639).
  - **Behaviour:** the `BinanceSpot` and `BinanceMargin` account streams, cross and isolated, no
    longer open or reconnect during the client's rate-limit cooldown. One of 10 s or less is
    waited out without spending a reconnect attempt. A longer one ends a running stream at once
    with the new `StreamTerminationReason::RateLimited { retry_after }`, the time left, and fails
    an `account_stream` call with `ApiError::RateLimit` carrying it, unsent. Before, each
    reconnect during a ban was refused and spent an attempt, so the stream ended with
    `ReconnectBudgetExhausted` after about 3 minutes, and each attempt could lengthen the ban.
  - **Behaviour:** a stream's handshake refused with 429 or 418, or a user-data subscribe refused
    for a rate limit (`-1003`), starts the cooldown, as an order's refusal does, so REST calls and
    orders back off too. A subscribe refusal's ban time is honoured. A refused handshake names no
    wait (the SDK drops its `Retry-After`), so a 429 starts the 10 s default and a 418, an IP ban,
    Binance's shortest ban, 2 minutes. The same applies to `BinanceSpot`'s order session: a 418
    on its handshake used to start the 10 s default.
  - **Behaviour:** `ExecutionManager` re-opens an ended account stream no sooner than the
    `retry_after` its failed attempt carried, even when its backoff policy is shorter. New
    `ReconnectingStream::with_reconnect_backoff_reporting_hinted` takes that wait from each
    failure; `with_reconnect_backoff_reporting` is unchanged.
  - New `ClientError::retry_after` and `AccountStreamInitError::retry_after`.

- **The simulated venue ignores a price sent with a market order** (`rustrade-execution`).
  `RequestOpen::price` is documented as `None` for a market order, but nothing enforced it. A
  market order that carried a price anyway was filled at that price when the venue had no market
  to price it from, instead of being rejected as unpriceable. Only a limit order's price now
  prices or bounds a fill, as with the live clients that accept market orders (Binance spot and
  margin, IBKR, Alpaca), which drop such a price.

- **A dropped Binance stream or client closes its WebSocket connection** (`rustrade-execution`,
  feature `binance`).
  - Dropping a `BinanceSpot` or `BinanceMargin` account stream aborted its connection task, and
    binance-sdk keeps each socket open in background tasks that answer the server's pings until
    it is disconnected. So the socket stayed open, and the account's user-data subscription live,
    for as long as the Tokio runtime ran. The spot client's order session was never closed
    either.
  - A connection is now closed when its owner is dropped or aborted, in fill recovery, a
    reconnect or a backoff alike. The account stream's socket closes when the stream is dropped,
    and the spot order session closes when the last clone of its `BinanceSpot` is dropped. The
    close runs in the background on the current runtime, and a failure is logged at WARN. A
    connection dropped outside a Tokio runtime cannot be closed; that is logged at WARN too.
  - A dropped account stream also stops its event callback. It used to run for the life of the
    runtime, holding the stream's state.
  - A closed connection stays closed, now that binance-sdk 75.0.0 (see Changed) no longer
    reconnects it.

- **A spot position nets a fee paid in its base asset** (`rustrade`).
  - **Breaking in behaviour:** a spot fill whose fee the venue charged in the instrument's base
    asset moved the engine's position by its full quantity, so the position held more than the
    account did. Binance spot takes a buy's fee out of the base it delivers unless BNB pays it, so
    every such long was overstated by its fee, and a full-size close, `ClosePositions` included,
    asked to sell more than the account held. On a `Spot` instrument, spot margin included, the
    position now moves by the fill's signed quantity less the fee, on either side: a buy of 1 with
    a fee of 0.001 in base holds 0.999. A rebate adds to it. PnL is still charged the fee's quote
    equivalent, so a round trip's realised PnL is what the account made.
  - Derivatives are unchanged: their positions count contracts, and an inverse contract pays its
    fees in the settlement coin. So is a fee in quote or in a third asset such as BNB.
  - The holding is exact, not lot-sized, so a full-size close on a venue with a lot step can leave
    a remainder below one lot. Rounding a close to the lot step is the strategy's concern. A
    spot-margin short closed by a buy keeps the fee as a residual short.
  - A base fee larger than the fill's quantity moves the holding the other way. A fill that nets
    to zero charges its fee to the open position. From flat it opens no position, as does any fill
    of zero quantity, which used to open an empty position.
  - **Breaking:** such a fill's fee is still counted. Its quote equivalent is charged to the
    instrument's tear sheet, in a new field `TearSheet::fees_unattributed` (also on `PnLReturns`),
    with a WARN. `TearSheet::pnl` and the PnL drawdowns include it; the returns, ratios, win rate
    and profit factor, which are per closed position, do not. A consumer that totals PnL from
    `PositionExit` events alone does not see it.
  - **Breaking:** `PositionManager::update_from_trade` and `update_from_trade_with_id` return a
    `#[must_use]` `TradeOutcome` instead of `Option<PositionExited>`: `Applied { exited }` for a
    fill that moved a position, or `Unapplied { fees }` for one that opened none, whose fees reached
    no PnL and are the caller's to book. Match `Applied { exited: Some(..) }` where the old code
    matched `Some(..)`. The manager no longer logs such a fill.
  - Only the fee the venue reported is netted. A `FeeModelConfig` fee the engine adds is in quote
    and reaches PnL alone.
  - **Breaking:** `InstrumentState::update_from_trade`, `update_from_order_snapshot` and
    `update_from_account_snapshot` now require `AssetKey: PartialEq`.

- **Binance isolated margin reports a balance frame that lists one asset** (`rustrade-execution`,
  feature `binance`).
  - Binance's isolated `outboundAccountPosition` lists only the assets whose balance changed, so a
    frame can carry the pair's base or its quote alone. `InstrumentBalanceUpdate` required both,
    and such a frame was dropped with a WARN, leaving that side's live `free`/`locked` stale until
    the next REST snapshot.
  - **Breaking:** `InstrumentBalanceUpdate` now carries one asset, `{ instrument, balance }`, in
    place of `base` and `quote`, like `BalanceStreamUpdate` on the cross path. A frame yields one
    event per listed asset of the pair: one or two. Apply each to the `(instrument, asset)` it
    names and keep the pair's other asset as it was. To tell base from quote, compare
    `balance.asset` with the instrument's base and quote.
  - An asset on the frame that is neither the pair's base nor its quote is skipped at DEBUG; it
    was skipped silently before. A frame listing none of the pair's assets yields no event.
    An entry with an unparseable `free`/`locked` is skipped with a WARN and no longer drops the
    pair's other asset.

- **The simulated venue credits what a spot fill receives** (`rustrade-execution`).
  - **Breaking in behaviour:** `SimulatedVenue` debited the asset a spot fill paid with and
    never credited the one it received. A buy took quote and delivered no base, and a sell took
    base and paid no proceeds. So its spot balances tracked cash committed rather than holdings,
    and anything valued from them, such as a backtest's per-asset balances and their drawdowns,
    was wrong after the first fill. A buy now credits the base it bought, and a sell credits its
    proceeds in quote.
  - **Breaking in behaviour:** the fee is charged in quote on both sides: on top of what a buy
    pays, and out of what a sell receives. A sell used to pay its fee in base, converted at the
    fill price, while its `Trade` reported the fee in quote. The base a fill moves is now exactly
    its quantity, which is what the engine's position counts. A per-unit fee
    (`PerContractFeeModel`) on a spot sell is now charged as quote. A sell whose fee exceeds its
    proceeds takes the excess from quote, and is refused, or cancelled if it was resting, when
    quote cannot cover it.
  - **Breaking in behaviour:** a spot fill reports `[paid balance, received balance, trade]`,
    one restatement per asset it moved, where it reported `[balance, trade]`. A resting fill
    then reports its terminal order, as before.
  - The asset a fill receives is created at zero if the account never held it, so a backtest
    needs to fund only what its orders pay with.
  - **Breaking:** `AccountState::commit` takes the fill's credit as an `Option<&Credit>`, where it
    took a `Decimal` paid back into the paying asset. `Credit` is either `PaidBack`, what a CFD
    close pays back into the asset the order paid with, or a `Delivery` in another asset, what a
    spot fill receives. `commit` returns `Committed`: the paid balance, and the received one for a
    delivery. New `AccountState::deliver`, unchecked like `charge`. `BalanceInsufficient` gains the
    `asset` that was short and is no longer `Copy`.

- **A fill is no longer dropped because its fee asset is unknown** (`rustrade-execution`,
  `rustrade-instrument`, `rustrade`).
  - `AccountEventIndexer` failed a whole trade when its fee asset was not in the instrument map,
    and the engine's account stream dropped it. The engine then held a position the venue did
    not. This hit every Binance spot fill with "pay fees with BNB" turned on, and every fill with
    the `"UNKNOWN"` fee placeholder (IBKR with no commission report, Binance with no
    `commissionAsset`).
  - Such a trade is now kept with its fee zeroed: `0` in the instrument's quote asset, with
    `fees_quote: None`. A WARN names the fee's asset and amount.
  - New `IndexedInstrumentsBuilder::add_asset` registers an asset that no instrument implies,
    such as BNB, so its fees and balances index for real. Before, there was no way to register
    one, so a BNB balance update was dropped too. The engine keeps its balance and values
    nothing in it.
  - **Breaking in behaviour:** a fee with no quote equivalent (`fees_quote: None`: a third-party
    asset such as BNB, or a zeroed one) is now left out of `Position` PnL, realised and unrealised.
    Before, its raw amount, in another asset, was subtracted from quote PnL. The raw amount stays
    in `fees_enter` / `fees_exit`. PnL therefore overstates a position whose fees were paid in a
    third asset, by those fees, until the consumer prices them (#620). The simulated venue charges
    fees in quote, so a backtest counts them (#621).
  - **Breaking in behaviour:** a position's `fees_enter.fees_quote` / `fees_exit.fees_quote` total
    is now the sum of the quote equivalents its fees had, the figure PnL charged. It is `None`
    only while no fee had one. Before, one fee without a quote equivalent made the total `None`.
    That also made the unrealised PnL's exit-fee estimate drop every entry fee.
  - A `FeeModelConfig` fee now reaches PnL on a fill whose own fee has no quote equivalent. Before,
    it was dropped there.

## [0.11.0] - 2026-10-12

### Added

- **`Trade::client_order_id`: the client order id of the order a fill belongs to**
  (`rustrade-execution`, #605).
  - A fill now carries the client order id its order was placed with, where the venue reports
    one, as `Option<ClientOrderId>`. It is set with the new `Trade::with_client_order_id`, and a
    stored trade without it still loads. `Trade` is `#[non_exhaustive]`, so the field is additive.
  - Reported by the Binance Spot and Margin streams (`c`), Alpaca's `trade_updates`, IBKR (the
    order reference), Hyperliquid (from the order's cloid) and `SimulatedVenue`. Binance fill
    recovery after a disconnect now also reads each recovered fill's order for it: one more
    request per order (Spot `GET /api/v3/order`, weight 4; Margin `GET /sapi/v1/margin/order`,
    weight 10), under the recovery's existing time limit. Binance `fetch_trades` and Alpaca's
    activity reads report none.
  - Venues' account streams report every fill on the account, whoever placed the order, and in
    `OmsMode::Netting` the engine applies each one to the position. The docs now say so, on the
    engine's `InstrumentState::update_from_trade` and on the Binance clients. A consumer that
    trades the account outside the engine must keep those fills from it, and can now recognise
    them by their client order ids.
- **`AccountEventKind::CashFlow`: cash moved into or out of an account other than by a trade**
  (`rustrade-execution`, #549).
  - A `CashFlow` carries what it is for (`CashFlowKind`: `Funding`, `BorrowFee`,
    `MarginInterest`, `Financing`, `Rebate` or `Other`, each with the venue's figures where it
    reports them), the asset, the amount signed positive when received, the instrument when the
    venue attributes it to one, the venue's time, and the venue's id when it gives one. `CashFlow`
    and `CashFlowKind` are `#[non_exhaustive]`. `Financing` is a leveraged position's overnight
    financing, such as a CFD's, charged on the position rather than on a loan.
  - `HyperliquidClient`'s account stream now reports each hourly funding payment as one, from the
    `userFundings` subscription, with the funding rate and the signed position it was charged on.
    The subscription's snapshot of recent payments is sent too, and the repeat of it after each
    reconnect is deduplicated, as fills are.
  - The engine adds a flow attributed to an instrument to its open position's carry (see the next
    entry), and applies none to balances: the venue's balances already include what it has posted.
- **Carry on positions, kept apart from realised PnL** (#551).
  - **Breaking:** the engine's `Position` and `PositionExited` gain `carry: Decimal`: funding,
    interest and borrow fees the venue posted while the position was open, signed positive when
    received, in the instrument's quote asset. `pnl_realised` stays fill-based, and the new
    `pnl_realised_net()` on both adds the two. Both types have public fields and a derived
    constructor, so code that builds them needs the new field.
  - The engine applies a `CashFlow` attributed to an instrument through the new
    `InstrumentState::update_from_cash_flow`, which returns a `CarryUpdate`. It applies a flow
    only when it can attribute it without guessing. It leaves a flow out when the instrument has no
    open position, has several (`OmsMode::Hedging`), the flow predates the position's entry, or
    the flow is not in the quote asset. Each case is logged at WARN, except a flow that predates
    the position, or one for a flat instrument that predates the session start, which is logged at
    DEBUG. Hyperliquid's stream opens by replaying recent payments, which would otherwise WARN at
    every start. The instrument's `InstrumentData` now processes the flow event too, as it does a
    trade.
  - **Breaking:** the venue `Position` (`rustrade-execution`) gains `carry: Option<Decimal>`, the
    carry the venue reports since the position opened. `HyperliquidClient` fills it from
    `cumFunding.sinceOpen`, with the sign flipped to match. `PositionSeed` gains `carry` and
    `with_carry`, and `PositionSeed::from_venue_position` copies the venue's carry, so a position
    held across a restart keeps the funding it accrued before.
  - **Breaking:** the trading summary is net of carry. `TearSheet::pnl` and every return, ratio
    and drawdown are computed from realised PnL plus carry. The new `TearSheet::carry` and
    `PnLReturns::carry` report the total, and the summary table shows it. Without cash flows,
    which the simulated venue produces only when given holding costs (see below), carry is zero
    and nothing changes.
- **Why a fill happened: `Trade::origin`** (`rustrade-execution`, part of #552).
  - **Breaking:** `Trade` is `#[non_exhaustive]` and gains `origin: TradeOrigin`, with
    `#[serde(default)]` so stored trades still load, as `Order`. Outside `rustrade-execution`, build
    one with `Trade::new`, which keeps its arguments and gives `Order`, then `with_origin`, and
    change a copy by assigning its fields: struct literals and `..trade` updates no longer compile.
  - `TradeOrigin` (`#[non_exhaustive]`): `Order`, `Liquidation`, `Adl`, `Assignment`, `Exercise`,
    `Expiry` and `External`. `Order` means no other origin was reported, not that the client placed
    the order; its rustdoc lists what each venue reports. Binance, Hyperliquid and the simulated
    venue report `Order` only, and Alpaca does too except in `fetch_option_events` (below), which
    reports `Expiry`, `Exercise` and `Assignment`. `is_forced()` is true for `Liquidation`, `Adl`
    and `Assignment`. A `Trade`'s `Display` shows its origin when it is not `Order`.
  - `IbkrClient` reports a fill IB flags as an IB-initiated liquidation as `Liquidation`, whichever
    API client placed the order; it was dropped when another client had. Fill recovery and
    `fetch_trades` now ask IB for every client's executions so that they can find one. A fill of
    an order the client's id placed is reported even when the client no longer tracks the order,
    such as after a restart; it was dropped. For a client connected as id 0 that includes orders
    entered in TWS, which IB reports under client id 0. A correction keeps the origin of the
    execution it corrects. An execution in a contract the client has not registered is still
    dropped, now with a WARN on the account stream unless it is another client's.
  - **Breaking:** `IbkrConfig` is `#[non_exhaustive]`, so a setting can be added later without
    breaking callers. Build one with `IbkrConfig::new(host, port, client_id, account)` and
    `with_contracts` / `with_other_clients_fills`; a deserialised config is unaffected.
  - **Breaking:** `IbkrConfig` gains `other_clients_fills: bool`, `#[serde(default)]` and off. Set,
    fill recovery and `fetch_trades` report other API clients' executions too (IB does not send
    them to a connection live, so the stream reports one only through its recovery), each as
    `External`, under the order id `perm:` and IB's permanent id for the order
    (`client:<client id>:<order id>` when it has none). Leave it off when several API clients each
    feed an engine from one account: each would apply the others' fills.
  - **Breaking:** `ibkr::execution::ExecutionBuffer::add_execution` is no longer public.
  - The engine's expiry settlement trade is `Expiry`. The engine applies a fill of any origin, logs
    a forced one at WARN and counts it in the new `TearSheet::fills_forced` and
    `TradingSummary::fills_forced`, and logs other non-`Order` fills at INFO. In `OmsMode::Hedging`
    a fill whose origin is not `Order` is no longer queued behind an order awaiting its ack, where
    it waited for an ack that could not come. A fill of another origin the venue did not force is
    routed as an unmatched fill; how a forced one is routed is in the next entry.
- **In `OmsMode::Hedging` a forced fill reduces the position it closed** (`rustrade`,
  `rustrade-execution`, #567).
  - A forced fill (`TradeOrigin::is_forced`) that matches none of the engine's orders reduces the
    one open position on the side opposite its own: a forced sell reduces a long. It opened a
    position of its own before, leaving the engine holding the closed position and an opposite
    one.
  - The engine opens nothing for a forced fill it cannot place without guessing: one whose side
    holds no open position or several, or one whose venue names the side it would grow. For a
    fill larger than the position it reduces, the excess is likewise not applied. Each case is
    logged at ERROR and counted in the new `TearSheet::fills_unallocated` and
    `TradingSummary::fills_unallocated`. Non-zero means the engine's positions no longer
    match the venue's.
  - `Trade` gains `position_side: Option<Side>` (`#[serde(default)]`) and `with_position_side`,
    for a venue in hedge mode that names the position a fill belongs to. The engine checks a
    forced fill against it: it can only confirm the side the fill reduces, not choose among
    several positions on that side. No client in this crate sets it yet.
  - **Breaking:** `TearSheet`, `TearSheetGenerator` and `TradingSummary` gain `fills_forced`
    and `fills_unallocated`, and `TearSheet` and `PnLReturns` gain `carry` (all above). They have
    public fields, so code that builds one with a struct literal needs the new fields.
- **Margin calls and liquidation warnings: `AccountEventKind::Notice`** (`rustrade-execution`,
  part of #552).
  - An `AccountNotice` carries what the venue reported (`NoticeKind`: `MarginCall`,
    `LiquidationWarning`, `Liquidation`, `MarginRestored` or `Other`), the venue's status verbatim,
    the instrument when the venue scopes the notice to one, the venue's time, and its margin level
    when it reports one. `AccountNotice` and `NoticeKind` are `#[non_exhaustive]`;
    `NoticeKind::is_escalation()` is true for the first three. The new variant is additive, since
    `AccountEventKind` is `#[non_exhaustive]`.
  - `BinanceMargin`'s account stream reports Binance's `MARGIN_LEVEL_STATUS_CHANGE` as one:
    `MARGIN_CALL`, `PRE_LIQUIDATION` and `FORCE_LIQUIDATION` map to the first three kinds, `NORMAL`
    and `EXCESSIVE` to `MarginRestored`. It was only logged.
  - Binance's SDKs read that event from the margin Risk Data Stream, and whether the
    `userListenToken` stream sends it too is undocumented. A cross-margin account stream now reads
    both, through a second socket with its own listen key (`/sapi/v1/margin/listen-key`, kept alive
    every 30 minutes), and delivers a notice sent on both once. The Risk Data Stream never ends the
    account stream: a failure is logged at WARN and retried with backoff. An isolated stream reads
    only the `userListenToken` stream, and attributes a notice to the pair whose subscription it
    came on.
  - The engine logs a notice, at WARN when it is an escalation and at INFO otherwise, and changes
    no state. A notice sent while a stream is disconnected is not recovered.
  - `BinanceMargin` logs each `executionReport`'s client order id, order type and execution type
    at DEBUG, as evidence for a future margin-liquidation marker, which Binance does not document.
- **Refused borrows get their own error: `ApiError::BorrowRejected`** (`rustrade-execution`,
  #550).
  - It carries a `BorrowReject`: why (`BorrowRejectReason`: `NotShortable`, `BorrowDisabled`,
    `InventoryUnavailable`, `BorrowLimitExceeded` or `Other`), the venue's code where it gave one,
    for diagnostics only, and the venue's message. `BorrowReject` and `BorrowRejectReason` are
    `#[non_exhaustive]`. It is not transient. A borrow can be refused for a leveraged long too,
    hence "borrow" rather than "short".
  - **Breaking, in behaviour:** these refusals no longer arrive as `OrderRejected` or
    `BalanceInsufficient`. Code matching on those for a refused short or borrow must match
    `BorrowRejected` too. `ApiError` is `#[non_exhaustive]`, so the variant is additive at compile
    time. Likewise, the Binance shortfalls below that are now `BalanceInsufficient` (`-3023`, and
    an `executionReport` with status `REJECTED`) no longer arrive as `OrderRejected`.
  - `BinanceMargin` maps by code: `-3006` → `BorrowLimitExceeded`; `-3008`, `-3012` and `-3014` →
    `BorrowDisabled`; `-3045` → `InventoryUnavailable`. All five were `OrderRejected` before.
  - Binance's `-3041` and `-3023` are now `BalanceInsufficient` by code; `-3023`'s wording was
    `OrderRejected` before. `-3013`, `-3021` and `-3022` stay `OrderRejected`.
  - `BinanceSpot` and `BinanceMargin` now classify an `executionReport` with status `REJECTED`
    the way they classify a synchronous rejection, so a balance shortfall arriving that way is
    `BalanceInsufficient` rather than `OrderRejected`.
  - `AlpacaClient` reads a 422, or a 403 with a code, by its text: "account is not allowed to
    short" → `BorrowDisabled`, and "cannot be sold short" → `NotShortable`. Alpaca's "fractional
    orders cannot be sold short" stays `OrderRejected`, since the asset may be shortable in whole
    shares. Other clients still report such refusals as `OrderRejected`.
- **The simulator charges what holding a position costs: funding, borrow fees and overnight
  financing** (part of #553).
  - `HoldingCostModel` (`rustrade-execution`) prices holding a position over time, as `FeeModel`
    prices a fill: it names its next boundary in time for an instrument, and what the position
    held across that boundary is charged there. Built in:
    - `FundingModel`: a perpetual's funding at a fixed interval, on whole intervals since the
      epoch (hourly on the hour, 8-hourly at 00:00, 08:00 and 16:00 UTC).
    - `BorrowFeeModel`: a short's borrow fee at a daily cutoff, from an annualised rate.
    - `FinancingModel`: a CFD's overnight financing at a daily cutoff, at separate long and short
      rates.
  - Rates are a `RateSeries`, a step function of time that refuses unsorted points, so one type
    holds a constant rate or a replayed history. A daily charge is timed by a `DailyAccrual`:
    a local cutoff in any `chrono` time zone, a cutoff every calendar day or on business days
    only (`AccrualDays`), and an Act/360 or Act/365 basis (`DayCount`). On business days, a
    charge covers the calendar days until the next one settles, with a settlement lag, so a T+1
    short held over Thursday's cutoff pays three days, and four before a Monday holiday. Business
    days come from a `SettlementCalendar`: `WeekendsOnly`, or a `HolidayCalendar` of the caller's
    holidays. No market's holidays are bundled.
  - `SimulatedVenue::with_holding_costs` charges each open CFD position at every boundary its
    clock reaches, before anything else at that instant, so a position opened at a boundary is
    not charged for it and one closed there is. Nothing is charged for part of a period. A clock
    move over several boundaries charges each once, in time order. Charging starts where the
    clock first moves, so a seeded position is never charged for time before the run.
  - Each charge is reported as the restated balance, then a `CashFlow` attributed to the
    instrument, both stamped at the boundary and in the quote asset, with an id from the venue's
    own sequence. The engine adds it to the position's carry, as it does a live venue's. A
    position is valued at the venue's mid, else its last price, else, with a WARN once per venue,
    its entry price. A charge the account cannot cover is still made, and takes `free` below zero,
    with a WARN when it first does, since the venue models no liquidation.
  - `rustrade`'s `SimVenueOptions` carries a venue's models (shared, as `Arc`s, so one rate
    history can serve a whole sweep), through the new `SimExecutionBuilder::add_venue_with_options`.
  - **Breaking:** `BacktestArgsConstant` gains `venue_options`, the options for each simulated
    venue by the exchange it mocks; `Default::default()` is every venue as configured. Options for
    an exchange that no execution configuration mocks are refused with
    `BarterError::ExecutionBuilder`.
- **The simulator can refuse a CFD short it would not lend: locates and the short-sale
  restriction** (part of #553).
  - `Shortability` (`rustrade-execution`, `#[non_exhaustive]`) describes what a venue says about
    lending an instrument: whether it is shortable, whether it is easy to borrow, how much there is
    to lend in total, and the annualised borrow fee. Every field is optional, and the values are
    advisory: a venue can still refuse a short its flags allow. It is also the type
    `ShortabilityClient::fetch_shortability` returns (#572, below).
  - `ShortabilityProvider` gives a simulated venue the `Shortability` of an instrument at any
    instant, and says separately whether a short-sale restriction is in effect.
    `ShortabilityTable` is a built-in provider from per-instrument step histories and restriction
    windows. Missing data allows the short.
  - `SimulatedVenue::with_shortability` checks every order that would open or increase a CFD
    short, on arrival and before the ledger moves, and refuses it with `ApiError::BorrowRejected`:
    `NotShortable` when the provider says so; `InventoryUnavailable` when the short would exceed
    what is available, counting the account's own short and its resting sells as filled; and the
    new `BorrowRejectReason::ShortSaleRestricted` when a restriction is in effect and the order is
    marketable (a market order, or a sell limit at or below the bid). A limit above the bid rests.
    A flip is checked on the short it opens only, and a buy, or a sell that only reduces a long,
    is never refused. A spot short is still refused for want of balance.
  - `BorrowReject` gains `available` and `with_available`: what the venue could still have lent,
    where known, shown by its `Display`. The simulated venue sets it on `InventoryUnavailable`.
    `BorrowReject::new` is unchanged.
  - `rustrade`'s `SimVenueOptions` gains `shortability` and `with_shortability`.
- **Ask a live venue what it would lend for a short sale, and how much this account can borrow**
  (`rustrade-execution`, #572).
  - `ShortabilityClient::fetch_shortability(&instrument)` returns the `Shortability` a simulated
    venue already reads. It is a capability trait, like `OrderStatusClient`: a client whose venue
    does not report it does not implement it. The answer is advisory, so a short sale must still
    handle `ApiError::BorrowRejected`, and each implementation states what its requests cost.
  - `BorrowCapacityClient::fetch_borrow_capacity(&instrument, side)` returns a `BorrowCapacity`:
    the asset an order on that side would borrow (the base for a sell, the quote for a buy), how
    much more of it this account can borrow now, and the account's limit. It is a separate type
    from `Shortability` because it is net of the account's collateral and borrows: replayed into a
    simulated venue as the lender's total, it would count the account's own short twice.
  - `AlpacaClient` implements `ShortabilityClient` from `GET /v2/assets/{symbol}`: shortable, easy
    to borrow, and a zero fee for an easy-to-borrow stock, which Alpaca charges nothing to borrow.
    Alpaca publishes no hard-to-borrow rate, so that fee is unknown, and its flags may be a day old.
  - `BinanceMargin` implements both, for its cross or isolated margin. A pair is shortable when it
    is traded on margin, may be sold and its base asset may be borrowed; Binance's delisting
    schedule is not read, so a pair due to be delisted reads shortable until Binance clears those
    flags. The fee is the base asset's next hourly interest rate times 24 × 365. A query costs
    102 of Binance's per-IP request weight on cross margin and 111 on isolated, almost all of it
    the interest rate; the borrow capacity costs 51 and 60. Binance does not say how much it has
    to lend in total, so `available` is unknown there.
  - `IbkrClient` implements `ShortabilityClient` from IB's shortable ticks, through a streaming
    market data request for generic tick 236: tick 46's level gives shortable and easy to borrow,
    and tick 89 the shares IB has to lend. IB reports no borrow fee to the API, so the fee is
    unknown. A stock that is shortable but not easy to borrow needs a locate: IB holds a short
    sale of it while it looks for shares (code 404), and may never find them. The request holds
    one of the account's market data lines until both ticks arrive or the new
    `IbkrConfig::shortability_timeout` runs out (10 s by default; set it with
    `with_shortability_timeout`, or `shortability_timeout_ms` in a config file), and returns what
    arrived. Once tick 46 has arrived, tick 89 is waited for at most 2 s more: IB can send none
    for a stock it has few shares of, which then comes back with `available` unknown. The request
    asks for IB's delayed market data, which IB serves only where the account has no live
    subscription for the stock, so an account without one, such as a paper account, still gets
    the ticks. Nothing arriving is an error: `ConnectivityError::Timeout`, or
    `ApiError::RequestRejected` carrying IB's notices; a notice that the account may not have the
    stock's market data, live or delayed, ends the wait at once. With every market data line in
    use, by this client, another API client or TWS, it is the new `ApiError::CapacityExceeded`. A
    contract that is not a stock, or not registered, is `ApiError::InstrumentInvalid`.
  - `ApiError::CapacityExceeded(String)`: the venue refused because a cap on something held at
    once is full, such as IB's market data lines. Waiting does not clear it, releasing something
    does, so unlike `RateLimit` it is not transient.
  - An option, and a symbol the venue does not know, is `ApiError::InstrumentInvalid`.
  - `Shortability::fee_rate` now states its convention: simple, on the venue's own year basis.
- **`PerpCoin::sz_decimals`: a Hyperliquid perpetual's size precision** (`rustrade-instrument`,
  #536). It is read from `meta`'s `szDecimals`, as `SpotPair::base_sz_decimals` is from
  `spotMeta`, so `rustrade-data`'s `HyperliquidMeta` now gives a perpetual's order precision
  without an execution client. **Breaking:** a `meta` deserialized into `Perps` must now carry
  `szDecimals`, which Hyperliquid sends for every perpetual.
- **Binance margin: read the interest charged and the forced liquidations** (`rustrade-execution`,
  #560, #565).
  - `BinanceMargin::fetch_margin_interest(start, end)` reads Binance's interest history and
    returns each charge as a `CashFlow` of `MarginInterest`: a negative amount, the rate and
    principal, and Binance's transaction id as the flow's id. Binance adds interest to the loan
    rather than taking it from the free balance, so a flow is the cost charged, not a balance that
    moved. An isolated client reads each configured pair and attributes its charges to it.
    Binance serves 90 days of history: an earlier `start` is moved up, and logged at WARN when
    it is more than a minute earlier.
  - The engine adds interest to a position's carry only when it is in the instrument's quote
    asset. Interest on a short's borrowed base asset is left out until the caller converts it.
  - `BinanceMargin::fetch_forced_liquidations(start, end)` reads the orders Binance placed to
    liquidate the account, as `MarginForcedLiquidation`s: order id, pair, side, price, quantity,
    filled quantity, average price and time. Binance marks no liquidation on the account stream,
    so a caller can match these order ids against its fills, though Binance does not document
    that they match.
  - Neither is streamed: the caller decides when to read, and drops what it has already read.
- **Alpaca: read interest, fees and pass-through charges and rebates as `CashFlow`s**
  (`rustrade-execution`, #559).
  - `AlpacaClient::fetch_cash_flows(start, end)` reads the account's `INT`, `FEE`, `PTC` and `PTR`
    activities, which Alpaca does not stream, and returns them as a `CashFlowsRead`: the flows,
    and where to read on from when the call stopped at its bound of 5,000 activities, as
    `fetch_trades` does.
  - Margin interest becomes `MarginInterest`, with no rate or principal because Alpaca reports
    neither. A pass-through rebate becomes `Rebate`. Fees, pass-through charges and credit
    interest become `Other`, named by Alpaca's type and sub-type, such as `FEE.TAF`.
  - Each flow carries Alpaca's signed `net_amount`, the activity's currency and symbol, its
    creation time and its id. A canceled activity, or one without a creation time, is left out.
    A `correct` activity is returned as it is, and may count cash twice beside the one it
    corrects. The caller polls, and drops the ids it has already applied. Read spans that fit one
    call: the resume assumes Alpaca serves these activities in order of creation, which it does
    not document.
  - `CashFlowsRead` is new in `rustrade_execution::cash_flow`.
  - The fill reads (`fetch_trades` and the reconnect's fill recovery) now ask for `FILL`
    activities by Alpaca's documented `activity_types` parameter, not the undocumented
    `activity_type`.

- **The venue can settle an expiring contract instead of the engine** (#566).
  - `AlpacaClient::fetch_option_events(start, end)` (`rustrade-execution`) reads the trades
    Alpaca made when an option was exercised, assigned or expired, as a `TradesRead`. Each
    `OPEXP`, `OPEXC` and `OPASN` activity becomes a trade on the contract at a price of 0, with
    origin `Expiry`, `Exercise` or `Assignment`. Each `OPTRD`, the shares an exercise or
    assignment traded at the strike, becomes a trade on the underlying with the origin of the
    exercise or assignment it pairs with: same date, root symbol and strike, and the side the
    contract implies, preferring the one whose contracts deliver its shares at 100 a contract.
    An `OPTRD` that pairs with none is `External`, logged at WARN. The read covers the whole UTC
    days of the span, so both legs are read together. An activity without a creation time is
    returned by its date, by every read that covers that day. A read that stops at its 5,000
    activity cap can return an `OPTRD` as `External` before its pair is read, and more than 5,000
    option activities in one UTC day cannot be read through; the rustdoc says how to handle both.
  - The new `ExpiryHandling` (`Engine`, the default, or `Venue`) says who settles an instrument's
    positions at expiry. Set it per exchange with `EngineStateBuilder::expiry_handling` or
    `SystemBuilder::expiry_handling`. **Breaking:** `InstrumentState` gains the public
    `expiry_handling` field (serde default `Engine`), so code that builds one needs it.
  - With `Venue`, a `ContractExpiry` still cancels the instrument's orders and marks it processed,
    but synthesises no settlement trade and needs no settlement price. The open positions are left
    for the trades the venue reports for the expiry, exercise or assignment, so a position the
    venue settles physically is not also closed by the engine at intrinsic value. The audit replica
    follows the same rule. With `Engine`, expiry is cash-settled as before, which keeps backtests
    unchanged.
  - In `OmsMode::Hedging`, a fill the venue reports for an expiry, exercise or assignment that
    matches none of the engine's orders is now routed as a forced fill is (see the #567 entry):
    on the contract, it reduces the one open position on the side it closes, rather than opening a
    position of its own. The share leg of an exercise or assignment, on an instrument that never
    expires, can also open a position, as a put assignment buys shares the account did not hold.
    With nothing on the side it closes, it opens one under its order id; with several positions
    there, it is applied to none. Such fills are counted in `fills_unallocated` too.

### Changed

- **`binance-sdk` 74.0.0 → 74.1.1** (`rustrade-execution`, `binance` feature). The three
  `binance_sdk::common` internals the margin user-data stream couples to were re-verified before
  merge, and hold by construction: `common/` is byte-identical to 74.0.0. The one change that
  reaches the compiled code is that the margin stream's execution report now types `d`, `D`, `j`,
  `J`, `u`, `U`, `a` and `v` as integers rather than strings, matching spot and Binance's docs.
  Neither client decodes that report through the SDK type, so behaviour is unchanged. The other
  changes are in modules the `binance` feature does not compile.

- **Breaking: trailing stops take an activation price, and Binance's fixed-limit trailing stop has
  an `OrderKind`** (`rustrade-execution`, #539, #540).
  - **Breaking:** `OrderKind::TrailingStop` gains `activation_price: Option<Decimal>`: the price
    the market must reach before the stop starts trailing, or `None` to trail from the next trade,
    as before. Code that builds one, or matches it without `..`, needs the field. Which way the
    market must reach it is the venue's: on Binance spot and margin, a sell starts trailing once
    the market is at or below it, and a buy once at or above it.
  - New `OrderKind::TrailingStopFixedLimit { offset, offset_type, activation_price }`: a
    trailing stop whose limit price is fixed when it is placed, in the request's `price`. Only the
    trigger trails. It is Binance's `STOP_LOSS_LIMIT` with `trailingDelta`. `TrailingStopLimit`,
    whose limit follows the stop, is unchanged.
  - `BinanceSpot` and `BinanceMargin` send an activation price as `stopPrice`, and a
    `TrailingStopFixedLimit` as `STOP_LOSS_LIMIT` with `trailingDelta`, `price` and a stop-limit's
    time in force. They refuse unsent, as `OrderError::Rejected`, an activation price that is not
    positive and a `TrailingStopFixedLimit` without a positive `price`.
  - Reading orders back (`BinanceSpot` everywhere; `BinanceMargin` on its account stream, as its
    REST order queries still leave conditional orders out), they now report a trailing
    `STOP_LOSS`'s activation price, and a trailing `STOP_LOSS_LIMIT` as a
    `TrailingStopFixedLimit` with its limit price. Both used to be dropped or
    reported without the price, with a warning. A trailing order whose `stopPrice` does not parse,
    and a trailing take-profit, are left out with a warning.
  - `Display` of both trailing kinds shows the activation price, as
    `TrailingStop(1, Percentage, activation: Some(105))`. JSON stored before the field existed
    still loads, as `None`; a positional serde format does not.
  - Alpaca, IBKR and Hyperliquid have neither order. They reject an activation price and
    `TrailingStopFixedLimit` with `UnsupportedOrderType`, as the simulated venue does any
    conditional order.
- **`SimRunner` reaches a simulated venue's deadlines at their own instants** (`rustrade`, part of
  #553).
  - A good-till-date order was retired at the first market event or request to reach its venue
    after its deadline; it is now retired at the deadline itself, between market events if that
    is where it falls, and before a market event at the same instant. The same wake-up charges
    holding costs when they fall. A backtest with good-till-date orders can therefore give a
    different result: an expiry is stamped, and its released hold is free, earlier.
  - A deadline after the last market event is still never reached, and a seeded order already
    past its deadline is retired at the session start.
  - `SimulatedVenue::next_deadline` reports the earliest open order's deadline or held position's
    holding-cost boundary, for any driver that wants the same.
- **A Binance query rejection names the pair it asked about** (`rustrade-execution`). When a
  `BinanceSpot` or `BinanceMargin` query about one instrument is refused, the
  `ApiError::RequestRejected` message now starts with its symbol, as Binance's own text often does
  not say which: `BTCUSDT: -11001 Isolated margin account does not exist.` **Breaking, in
  behaviour:** code that matches the message's start needs updating; the Binance code is still in
  it.

- **The check of how orders ended while disconnected stops when the venue limits requests**
  (`rustrade-execution`). Closes #529.
  - After a reconnect, Alpaca, Binance spot and margin, Hyperliquid and IBKR clients list the
    orders held as live and look up those no longer listed. A lookup that failed charged only its
    own instrument, and every other listing and lookup still ran, including after the venue
    refused one for its rate limit (Binance escalates ignored HTTP 429s to an IP ban).
  - A listing or lookup refused with `ApiError::RateLimit` now stops the whole check: once the
    refusal is read no further request starts, those already sent are settled as they answer, and
    every instrument not settled is retried later with the usual backoff, as a failed one always
    was. A refusal that outlasts the backoff (about 31 minutes) gives up on those instruments with
    the usual ERROR. Any other failure still charges only its own instrument.
  - Such a pass ends with one WARN, `Order check stopped: the venue is limiting requests…`,
    carrying how many instruments it deferred, in place of the INFO `Order check complete`; each
    instrument's retry is logged at DEBUG instead of WARN.

- **Kraken, Bitfinex and Massive name the subscriptions they left unacknowledged**
  (`rustrade-data`, #514).
  - Kraken implements `Connector::acknowledged_subscription` from the channel and symbol its
    confirmation echoes, so a failed batch names only the subscriptions Kraken did not confirm.
  - `BitfinexWebSocketSubValidator` and Massive's subscriber now fail with
    `SocketError::Unacknowledged`, carried into `DataError::SubscriptionsUnacknowledged`, where
    they returned `SocketError::Subscribe`, flattened to `DataError::Socket`. **Breaking, in
    behaviour:** a caller matching `DataError::Socket` for these failures must match the new
    variant. Bitfinex's error event names the channel and symbol it refused, and the reason now
    quotes them. Massive's refusal names none, so the refused subscription is among those it
    lists. The subscriptions are listed in the error's field rather than in its reason, so the
    reason texts changed: Massive's timeout no longer says `never confirmed: ...`.

- **Breaking: `ApiError::RateLimit` carries the venue's wait** (`rustrade-execution`, #585).
  - It is now `RateLimit { retry_after: Option<Duration> }`, `#[non_exhaustive]`: match it as
    `RateLimit { .. }` and build it with `ApiError::rate_limited(retry_after)`. The new
    `ApiError::retry_after()` reads the wait, and the message adds `; retry after <wait>` when
    there is one. Its serialized form changes from the unit variant's string to an object.
  - `retry_after` is the venue's minimum wait, measured from when the client read the refusal.
    `None` means the venue gave none or the client cannot read it, not that a retry may follow at
    once. The variant stays transient.
  - `AlpacaClient` fills it from a 429's `Retry-After`, or else `X-RateLimit-Reset`, once its own
    retries are exhausted, capped at Alpaca's one-minute window. The last refusal now also pauses
    the client's later requests for that wait, or 60 s without one, as the earlier refusals did;
    before, the next request went out at once.
  - Binance (`binance-sdk` drops the response headers from its rate-limit errors) and Hyperliquid
    (its SDK keeps none) always report `None`.
  - The check of how orders ended while disconnected retries no instrument, whatever its failure,
    before the longest wait the venue's refusals in that check asked for, and its WARN reports it
    as `venue_wait_ms`.
  - `rustrade-data`'s Alpaca REST client reads a 429 by the same rule: it now also honours
    `X-RateLimit-Reset` when Alpaca sends no `Retry-After`, instead of waiting a fixed 60 s, and
    waits no longer than the window however large a header says.
  - Hyperliquid recognises a rate limit by the SDK's HTTP 429 status rather than by `429`
    appearing anywhere in the message, so an error whose text merely holds those digits (an order
    id, a price) is no longer reported as one.

- **Breaking: a debug build of `rustrade-data` needs about a quarter of the memory**
  (`rustrade-data`, #387).
  - The reconnecting market stream boxes each exchange stream it opens, and the stream of
    connection attempts, before wrapping them. Unboxed, the debug info named the whole stream type
    at every layer of the reconnect machinery, once per exchange and subscription kind. That made
    up almost all of the crate's debug info.
  - Building the library with full debug info and all features, without incremental compilation
    (how Cargo builds a dependency), peaked at about 7 GB in one `rustc` and now peaks below 2 GB.
    Its debug info shrinks about twentyfold, as does the debug info of a binary that uses many
    exchanges. The `[profile.dev.package.rustrade-data] debug = "line-tables-only"` workaround
    the README suggested is no longer needed.
  - The cost is one allocation per connection attempt and a dynamic call per poll of the stream.
  - `streams::consumer::init_market_stream` now requires `Exchange: Send + Sync + 'static`,
    `Instrument: 'static` and `Kind: Send + Sync + 'static`. A caller that spawns the stream, as
    the stream builders do, already meets them. The stream it returns is still `Send` but no
    longer `Sync`.

### Fixed

- **Breaking: `DynamicStreams` serves Hyperliquid spot** (`rustrade-data`, `hyperliquid` feature).
  Fixes #600. The support matrix and router had arms for `HyperliquidPerp` only, so every
  `HyperliquidSpot` subscription was refused with `SocketError::Unsupported`, though the typed
  `HyperliquidSpot` connector serves it. `HyperliquidSpot` now streams `PublicTrades` and
  `OrderBooksL2` for `Spot` through `DynamicStreams`, as the typed connector does.
  - **Breaking:** `exchange::hyperliquid::market::HyperliquidInstrument` now names both markets.
    `hyperliquid_market` is renamed `hyperliquid_perp_market`, and a new required
    `hyperliquid_spot_market` gives the spot coin. One blanket `Identifier` impl per connector
    replaces the three concrete `HyperliquidSpot` impls. Only a type that implements the trait
    itself needs changes; the instrument types this crate provides already implement both
    methods.
- **A typed subscription no longer claims spot support for an exchange that serves none**
  (`rustrade-data`, #598). `exchange_supports_instrument_kind` granted `Spot` to every exchange not
  denied by name, so a non-spot connector added without an edit there would claim spot. It now
  grants `Spot` to each exchange whose connector serves a spot market, and denies it to every
  other, as it does the other kinds. **Breaking, in behaviour:** `HyperliquidPerp`, which serves
  perpetuals only, was granted `Spot` by the old default and is now refused it. So is every
  `ExchangeId` with no connector.
- **Breaking: Kraken subscriptions made from base and quote assets work; the connector now speaks
  Kraken's WebSocket v2** (`rustrade-data`). Fixes #588.
  - On Kraken's v1 API, which the connector used, every subscription built from a
    `MarketDataInstrument` failed: the pair was spelled in lower case (`btc/usd`), which v1
    refuses. v1 also renames bitcoin `XBT`, so a `BTC/USD` subscription was confirmed, but its
    data never reached it.
  - The connector now uses `wss://ws.kraken.com/v2` (`BASE_URL_KRAKEN`). Symbols are `BASE/QUOTE`
    in upper case (`BTC/USD`), and Kraken echoes them as sent. A subscription built from base and
    quote assets is spelled that way.
  - **Breaking:** a `MarketInstrumentData` whose `name_exchange` holds a v1 spelling, such as
    `XBT/USD` or `XDG/USD`, is now refused. Spell it as v2 does (`BTC/USD`, `DOGE/USD`). Kraken
    refuses each symbol on its own, so a failed batch names only the refused subscriptions, and the
    reason quotes the symbol.
  - `OrderBooksL1` comes from v2's ticker channel, which updates on each change to the best bid or
    offer and opens with the current top of book. It replaces v1's `spread` channel.
  - A Kraken `PublicTrade`'s `id` is now Kraken's trade id. It used to be built from the trade's
    time, side, price and amount.
  - An error Kraken sends once the stream is running, refusing a request, now reaches the
    caller as a stream error quoting Kraken's text, as does a data message the connector refuses,
    such as one whose items name two symbols. v1 dropped such errors without a trace. A data
    message the connector refuses that arrives while the subscriptions are being confirmed is
    logged at WARN and dropped.
  - The message types follow v2's shapes. `KrakenTrades` and `KrakenOrderBookL1` are
    `KrakenMessage<KrakenData<_>>` over `KrakenTrade` and `KrakenTicker`, replacing
    `KrakenTradesInner`, `KrakenOrderBookL1Inner` and `KrakenSpread`. `KrakenSubResponse`,
    `KrakenEvent` and `KrakenError` changed with them, and `KrakenChannel::ORDER_BOOK_L1` is
    `"ticker"`.

- **`AlpacaClient` no longer reports Alpaca's business refusals as `Unauthenticated`**
  (`rustrade-execution`). Fixes #570.
  - Every HTTP 403 was mapped to `ApiError::Unauthenticated`, whose contract tells callers to stop
    trading. Alpaca also uses 403, with code `40310000`, to refuse an order on a business rule:
    "insufficient buying power", "insufficient qty available for order", "account is not allowed
    to short", "account is restricted to liquidation only". `40310100` is pattern-day-trader
    protection.
  - The client now reads the error body's `code`. A 403 with a code is a refusal:
    `BalanceInsufficient` when its message says "insufficient", otherwise `OrderRejected`. A 403
    without one, Alpaca's `{"message": "forbidden."}` to a wrong key, secret or host, is still
    `Unauthenticated`.
  - A refusal's message now starts with the body's code when it has one, e.g.
    `40310000 insufficient buying power`. That covers every 4xx except a 404 and the
    `Unauthenticated` ones, and changes the text of 422 refusals too.
  - **Breaking, in behaviour:** a 403 with a code no longer arrives as `Unauthenticated`. Code
    that stops trading on it, or matches a refusal's message text, needs updating.
- **`IbkrClient` no longer reports an order held for a short-sale locate as rejected**
  (`rustrade-execution`). Fixes #569.
  - TWS code 404 ("Shares for this order are not immediately available for short sale. The order
    will be held while we attempt to locate the shares.") means IBKR keeps the order working until
    shares are found or its time in force ends. Placement reported it as `OrderRejected`, so a
    caller treated a live order as dead while it could still fill.
  - It is now handled like code 399 (held until the session opens): placement reports the order
    open with nothing filled, and the account stream carries its later status. When the notice is
    the first thing TWS sends about the order, the hold is logged at WARN with the order id and
    TWS's text.
  - **Breaking, in behaviour:** placement no longer returns `OrderRejected` for code 404. Code
    that treated it as dead must expect the order to stay open and possibly fill.
- **`HyperliquidClient` and `HyperliquidSpotClient` report a shortfall of funds as
  `BalanceInsufficient`** (`rustrade-execution`). Fixes #571.
  - Before, every Hyperliquid refusal was `OrderRejected`, so a caller could not handle a shortfall
    the way it does on other venues.
  - "Insufficient margin to place order." and the `perpMarginRejected` order status, and "Order has
    insufficient spot balance to trade" and the `insufficientSpotBalanceRejected` status, are now
    `BalanceInsufficient(None, <venue text>)`. Hyperliquid does not name the asset that ran short.
    This covers the placement response, the account stream's order updates, and order-status
    lookups.
  - Other refusals (minimum notional, reduce-only, open-interest caps, oracle, margin-tier limit)
    stay `OrderRejected`.
  - **Breaking, in behaviour:** a shortfall of funds no longer arrives as `OrderRejected`. Code
    matching on it for a shortfall must match `BalanceInsufficient` too.

- **Bitfinex subscription validation could wait for ever, or fail a healthy batch**
  (`rustrade-data`, part of #514).
  - `BitfinexWebSocketSubValidator` re-armed its timeout on every message, so a subscription
    Bitfinex never answered was not reported while another subscription in the batch kept
    streaming. The timeout is now one deadline for the whole validation, as it already was for
    the shared `WebSocketSubValidator`.
  - It counted every data frame after the first acknowledgement as an initial snapshot, and
    waited for exactly one per subscription. A heartbeat or update arriving before the batch's
    last acknowledgement overshot the count, and the batch failed at the timeout. It now counts a
    channel's first frame other than a heartbeat, once per channel.

## [0.10.1] - 2026-10-09

### Changed

- **Position PnL and the execution clients' balances now document what carrying costs they leave
  out** (`rustrade`, `rustrade-execution`; documentation only, no behaviour change). Fixes #548.
  - `Position`'s PnL is computed from fills and fees alone. It excludes perpetual funding, margin
    interest and stock borrow fees, so it overstates a position that pays carry.
  - Each client now says what its balances include and how fresh they are. Hyperliquid's
    standard-mode balances include funding, but position PnL does not. Binance margin debt and
    accrued interest are only as fresh as the last REST read. IBKR's `TotalCashValue`, as IB
    documents it, leaves out interest accrued during the month until it is posted; IB does not
    document how stock borrow fees are treated. Alpaca reads only fill activities, and its
    trades report zero fees.
  - `SimulatedVenue` charges no carry, lends no stock, and models no locate or short-sale
    restriction.

### Fixed

- **`BinanceMargin` logs its borrow/repay and margin-level stream events** (`rustrade-execution`). Fixes #547.
  - The user-data stream matched `userLiabilityChange` and `marginLevelStatusChange`. Binance
    documents these events as `USER_LIABILITY_CHANGE` and `MARGIN_LEVEL_STATUS_CHANGE`, so
    documented frames were dropped at trace level, including the liquidation-risk warning.
  - Both spellings are now accepted until a live frame confirms which one the `userListenToken`
    stream sends. The events are still logged only, never applied to balance state (#108).
- **`BinanceSpot` and `BinanceMargin` warn about user-data event types they do not handle**
  (`rustrade-execution`). Before, any such event was dropped at trace level. Now the first event of
  each unhandled type is logged at WARN, as is every 1,000th unhandled event per venue, so a
  frequent type cannot hide a rarer one. Event types the clients ignore on purpose (`listStatus`,
  and `externalLockUpdate` on spot) are still logged at trace.

## [0.10.0] - 2026-10-08

### Added

- **`BinanceMargin` places trailing stops** (`rustrade-execution`). Closes #106.
  - A `TrailingStop` with a `BasisPoints` or `Percentage` offset is sent as a `STOP_LOSS` with
    `trailingDelta`, as `BinanceSpot` does. `Absolute` offsets and `TrailingStopLimit` are still
    unsupported: Binance's trailing `STOP_LOSS_LIMIT` keeps a fixed limit price, where
    `TrailingStopLimit`'s limit follows the stop (#540).
  - Binance has no margin testnet, so the mapping is verified against the request binance-sdk sends
    (wiremock), not against the venue.
- **`OrderField::TrailingOffset`** (`rustrade-execution`), named by the `PrecisionViolation` of a
  refused trailing offset.

### Changed

- **`BinanceMargin` leaves conditional orders out of its REST listings** (`rustrade-execution`).
  **Breaking:** `STOP_LOSS_LIMIT` and `TAKE_PROFIT_LIMIT` orders, which these listings returned as
  `Limit` orders, are no longer in them.
  - Binance margin accepts a `trailingDelta` on every conditional type (`STOP_LOSS`,
    `STOP_LOSS_LIMIT`, `TAKE_PROFIT`, `TAKE_PROFIT_LIMIT`), and the REST order queries the client
    reads (`openOrders` and `order`) do not report it: Binance returns neither `trailingDelta` nor
    `trailingTime` there (#541). A conditional row could therefore be a fixed or a trailing order,
    so `fetch_open_orders` and `account_snapshot` now leave it out, with a warning.
    `account_snapshot` reports such a listing incomplete; `fetch_open_orders` returns no
    completeness flag, so there only the warning shows it. `STOP_LOSS` and `TAKE_PROFIT` rows were
    already left out.
  - The account stream reports these orders in full.
  - `fetch_ended_orders`, and the stream's check after a reconnect, still report such an order
    ended, so a stop that fired is not held as live. It is reported with the kind the client
    holds it with, which covers every order it placed, listed or saw live on its stream. An order
    it does not hold is reported with its fixed-trigger kind at `stopPrice`; one of those without
    a positive `stopPrice` cannot be described and reads as not ended, with a warning.

### Fixed

- **Binance conditional orders were read back as the wrong kind, or not at all**
  (`rustrade-execution`).
  - `STOP_LOSS` and `TAKE_PROFIT` orders were dropped from spot listings and from both clients'
    account-stream snapshots, and `STOP_LOSS_LIMIT` and `TAKE_PROFIT_LIMIT` were reported as
    `Limit`. They now read back as `Stop`, `TakeProfit`, `StopLimit` and `TakeProfitLimit` with
    their trigger price, and a `STOP_LOSS` with a trailing delta as a `TrailingStop` in basis
    points, whatever offset type it was placed with. A REST row of a kind that carries no limit
    price reports no price instead of zero, as the stream already did.
  - A trailing order `OrderKind` cannot describe (a trailing `STOP_LOSS_LIMIT`, a trailing
    take-profit) is left out with a warning, and its listing reported incomplete. A trailing stop's
    activation price is not represented yet (#539); one placed with an activation price is reported
    without it, with a warning.
- **`BinanceMargin` could drop every account-stream report for some orders** (`rustrade-execution`).
  binance-sdk's margin `ExecutionReport` declared `d`, `D`, `j`, `J` and `v` strings until 74.1.1,
  where its spot model and Binance's documentation have numbers
  (binance/binance-connector-rust#108). A report carrying one as a number failed to decode and was
  dropped whole, fills included: every report of a trailing order, of an order placed with a
  strategy id, or of a self-trade-prevention expiry.
  Both clients now decode `executionReport` into their own type, which reads only the fields it
  uses and takes the trailing delta as a number or a string. The wire type is not confirmed on
  margin, which has no testnet; the new type handles either.
- **Binance trailing offsets were truncated to whole basis points** (`rustrade-execution`).
  **Breaking.** A `Percentage` offset of `0.155` was sent as a 15 basis-point trail. An offset that
  does not come to a positive whole number of basis points is now refused with
  `OrderError::InvalidPrecision`, before anything is sent, rather than trailing by a different
  distance than asked. An offset too large to send, which `BinanceSpot` reported as
  `OrderError::UnsupportedOrderType`, is now `InvalidPrecision` too.
- **`HyperliquidSpotClient` accepted a spot instrument spelled in another case, then failed to
  place it** (`rustrade-execution`). Closes #535. `KPEPE-USDC-SPOT` passed the precision check
  against the pair Hyperliquid spells `kPEPE/USDC`, but went out as `KPEPE/USDC`, which the
  Hyperliquid SDK does not know, so the order failed with what read as a venue error. Every report
  names the pair as Hyperliquid spells it, so `open_order` now matches the pair exactly and refuses
  any other spelling unsent, with `ApiError::InstrumentInvalid` naming the one to use, as the
  perpetuals client already does. `order_precision` returns `None` for such a name.
- **Binance account streams read an order report without an order type as a `Limit` order**
  (`rustrade-execution`). An `executionReport` missing `o` produced an order snapshot of kind
  `Limit`, without a warning. Its snapshot is now dropped with a warning, as a REST order row
  without a type already is. A fill the report carries is still emitted.
- **Binance account streams logged an undecodable event without its content**
  (`rustrade-execution`). The warning for a user-data event that fails to decode, such as an
  `executionReport` with a key in an unexpected shape, now includes the first 200 characters of
  the event, as the warning for an unrecognised frame already did.

## [0.9.0] - 2026-10-08

### Added

- **The engine flags an order whose request stays in flight past a deadline** (`rustrade`,
  `rustrade-execution`). `ExecutionManager` answers every request within its `request_timeout`, so
  an order still `OpenInFlight` or `CancelInFlight` well after that was stranded some other way, by
  the manager task dying or a bug, and nothing noticed. While it stays, `has_requests_in_flight`
  stays true, and in Hedging mode fills that match no order are held back. Closes #494.
  - The engine records when it sends each open and cancel, by its `EngineClock`, and checks after
    each event it processes, except a `Shutdown` and a `Command` whose action hit an unrecoverable
    error, for an order whose request has passed its exchange's deadline. With nothing in flight
    it does not read the clock. It logs an `error!` and emits the new `EngineOutput::InFlightOverdue`, naming the order key, which
    request, when it was sent and how long it has been in flight. It does not settle the order:
    the venue may hold it live, and settling and reconciling are the caller's decision.
  - Each request is flagged once: an order flagged while `OpenInFlight` is flagged again only for a
    later cancel, from that cancel's own send. A cancel resent while one is in flight keeps the
    first one's send time, so re-cancelling on every event cannot keep an order from being
    flagged. A restored engine flags an already-overdue order
    once more. An order sent during a backward step of the live clock larger than its deadline
    can be missed.
  - Deadlines are per exchange (`InFlightDeadlines`, keyed by `ExchangeIndex`, with `insert`,
    `with`, `get` and `remove`). `ExecutionBuilder::add_live` derives one from the
    `request_timeout` plus `InFlightDeadlines::REQUEST_TIMEOUT_MARGIN` (5 s), exposed as
    `ExecutionBuild::in_flight_deadlines` and `Execution::in_flight_deadlines`, and
    `Engine::in_flight_deadlines` reads the ones in use. Mock and simulated venues get none by
    default: the engine measures a deadline on its own clock, which in a backtest is simulated
    time. A deadline must be non-zero: `InFlightDeadlines::insert` and `with` panic on zero, which
    could never be flagged.
  - `SystemBuilder::in_flight_deadline(ExchangeId, Option<Duration>)` overrides one exchange's
    deadline over the derived ones: `Some` sets it, for example to check a mock paper-trading on a
    live clock, and `None` removes it. `build` returns the new
    `BarterError::InFlightDeadline(InFlightDeadlineError)` for an exchange without an execution
    client or a zero deadline, rather than letting the override do nothing.
  - **Breaking:**
    - `Engine::new` takes the `InFlightDeadlines` after the execution transmitters. Pass
      `Execution::in_flight_deadlines`, or `InFlightDeadlines::default()` to check nothing.
    - `OpenInFlight` and `CancelInFlight` carry a `time_sent`, so their serialised form changes,
      in audit streams and `EngineState` snapshots alike. `CancelInFlight` no longer implements
      `Default`, and `ActiveOrderState::time_sent` reads either.
    - `Order::from(&OrderRequestOpen)` is replaced by `Order::open_in_flight(request, time_sent)`.
    - Every `InFlightRequestRecorder` method takes the `time_sent`, so a custom
      `InstrumentDataState` implementation must add the parameter.
    - `Engine` no longer implements `Copy`.
    - `BarterError` gains `InFlightDeadline`, so an exhaustive match needs the arm.
- **`ExecutionClient::validate_config`** (`rustrade-execution`). A client can now check its config
  against the instruments it is about to trade before it is constructed. `ExecutionBuilder` calls
  it after `SUPPORTED_KINDS`, with the instruments executed on the client's exchange, as
  `ClientInstrument`s carrying each one's `name_exchange` and kind, and fails the build with
  `BarterError::ExecutionBuilder` on an `Err`. The default accepts every config, so existing
  implementations are unaffected. A client constructed by calling `new` directly is not checked.
- **`System::feed_depth`: how many events wait in the engine's feed** (`rustrade`). The feed is
  unbounded, so a live venue's read loop never waits on the engine, but an engine slower than its
  inputs fell behind with no signal. `feed_depth` returns a cloneable `FeedDepth` handle whose
  `current()` counts the events sent by the market and account forwarders and through `feed_tx`
  that the engine has not yet taken. It can be polled from another task and outlives the `System`.
  What depth calls for action is left to the caller. For the lag in time, compare an audit tick's
  `EngineContext::time` with the event's `time_received`. Closes #220.
  - `UnboundedRx::len` and `is_empty` (`rustrade-integration`), approximate while senders run.
    For a receiver the caller holds itself, such as the audit updates `System::take_audit` hands
    out, these read the backlog directly.
- **`OrderStatusClient`: how an order ended at the venue** (`rustrade-execution`). A new
  supertrait of `ExecutionClient`, implemented only by clients that can do the lookup.
  `fetch_ended_orders(&[UnindexedOrderKey])` returns how each order that has ended did end
  (filled, cancelled with what filled before, expired, or rejected after acceptance), under the
  key it was asked for. It omits an order still live or unknown to the venue, and returns `Err`
  rather than a partial list. An empty slice returns nothing, not every order. It is the lookup
  that recovering order lifecycle events after a reconnect needs (#370). It is by order rather
  than by time because Binance's `allOrders` and Alpaca's closed-order list both filter on
  creation time, so a window opening at a disconnect cannot see an order placed before it and
  cancelled during it. `MockExecution` implements it from the simulated venue's ledger, and
  `BinanceSpot` and `BinanceMargin` by client order id (below).
  - `Order::map_state`, which replaces an order's state and keeps every other field, and the
    `UnindexedInactiveOrder` and `UnindexedInactiveOrderState` aliases.
- **Binance Spot reports how orders ended while its account stream was disconnected**
  (`rustrade-execution`). Until now a reconnect recovered the missed fills only, so an order
  cancelled, expired or rejected meanwhile stayed live in engine state until a complete snapshot
  dropped it, and even then nobody learned how it ended. `BinanceSpot` now holds the orders it has
  seen live: from placing them, from `account_snapshot` and `fetch_open_orders`, and from the
  stream, until it sees them end. It holds up to 4,096. After a reconnect, for each instrument the
  stream was opened with, and once that instrument's missed fills are recovered, it lists the
  instrument's open orders. It then looks
  up each held order the listing no longer shows with `GET /api/v3/order` by client order id, and
  sends each that ended as an `OrderSnapshot` of its inactive state, under `StrategyId::unknown()`.
  Each instrument is settled as its check ends, and one that fails is retried on the fill gaps'
  schedule. An order Binance does not know stops being held. `BinanceSpot` also implements
  `OrderStatusClient` with the same lookup: `FILLED` with its average price (none where Binance
  reports the quote traded as negative, its sign for "not available"), `CANCELED` and
  `EXPIRED`/`EXPIRED_IN_MATCH` with what filled before, `REJECTED` as `OpenFailed`, and an order
  unknown under the key's symbol (`-2013`, `-1121`) omitted. Refs #370. Binance Margin and Alpaca
  do the same (below).
- **Binance Margin reports how orders ended while its account stream was disconnected**
  (`rustrade-execution`), as Binance Spot does (above), on both the cross and the isolated
  stream. `BinanceMargin` holds the orders it has seen live: from placing them, from
  `account_snapshot` and `fetch_open_orders`, from a successful cancel, which ends one, and from
  the stream. After a reconnect, for each of the stream's instruments (`instruments` on cross,
  `isolated_symbols` on isolated) and once its missed fills are recovered, it lists the
  instrument's open orders with `GET /sapi/v1/margin/openOrders` and looks up each held order the
  listing no longer shows with `GET /sapi/v1/margin/order` by client order id, both weight 10 and
  in the configured account. Each that ended is sent as an `OrderSnapshot` of its inactive state,
  under `StrategyId::unknown()`, and a failed check is retried on the fill gaps' schedule.
  `BinanceMargin` also implements `OrderStatusClient` with the same lookup, read as on spot.
  `account_stream` no longer tells callers they must call `fetch_open_orders` after each
  reconnect; that stays the way to reconcile orders placed outside the client. Refs #370.
- **Alpaca reports how orders ended while its account stream was disconnected**
  (`rustrade-execution`), as Binance does (above). `AlpacaClient` holds the orders it has seen
  live: from placing them (bracket parents included), from `account_snapshot` and
  `fetch_open_orders`, and from the stream. A cancel Alpaca has only accepted (its 204) does not
  end one. After a reconnect, once fill recovery has finished or given up, it lists the open
  orders of every instrument it holds one on, among the stream's `instruments` (all of them when
  that list is empty), in one `GET /v2/orders?status=open&symbols=…`. It then looks up each held
  order the listing no longer shows with `GET /v2/orders:by_client_order_id`, and sends each that
  ended as an `OrderSnapshot` of its inactive state, under `StrategyId::unknown()`. A failed check
  is retried while connected 1, 2, 4, 8 and 16 minutes later, then given up with an `error!`.
  `AlpacaClient` also implements `OrderStatusClient` with the same lookup: `filled` with
  `filled_avg_price`, `canceled` and `replaced` as cancelled with what filled before, `expired`,
  `rejected` as `OpenFailed`, and a 404 or an order on another symbol than the key's omitted.
  `done_for_day` and the other working statuses are not ended. Refs #370.
- **Hyperliquid reports how orders ended while its account stream was disconnected**
  (`rustrade-execution`), as Binance and Alpaca do (above), for perpetuals and spot. The SDK
  reconnects the socket itself and resubscribes, and `orderUpdates` opens with no snapshot, so an
  order cancelled or rejected meanwhile was never reported. `HyperliquidClient` and
  `HyperliquidSpotClient` now hold the orders they have seen live: from placing them, from
  `account_snapshot` and `fetch_open_orders`, from a successful cancel, which ends one, and from
  the stream. The stream reads the SDK's drop notice followed by the resubscribed `userFills`
  snapshot as a reconnect. Once that snapshot's fills are sent on, it lists every open order with
  one `openOrders` request and looks up each held order the listing no longer shows with
  `orderStatus`, by its cloid. Each order that ended is sent as an `OrderSnapshot` of its inactive
  state, under `StrategyId::unknown()`. A failed check is retried while the stream is open 1, 2,
  4, 8 and 16 minutes later, then given up with an `error!`. The snapshot is the only fill
  recovery, and Hyperliquid does not say how far back it reaches, so after a long outage an order
  can be reported filled before, or without, its older fills; `fetch_trades` reads those. Both
  clients also implement `OrderStatusClient` with the same lookup. `filled` is fully filled, with
  no average price, since the record carries none. Every `…Canceled` status and `scheduledCancel`
  is cancelled, with what filled before. Every `…Rejected` status is `OpenFailed`. Omitted: an
  order the venue does not know (`unknownOid`), one on another instrument than the key's, and an
  id that is neither a canonical UUID nor an oid. An order placed without a cloid, which the
  clients report under its oid, is looked up by that oid. Refs #370.
- **IBKR reports how orders ended while its account stream was disconnected, implements
  `OrderStatusClient`, and lists open orders in its account snapshot** (`rustrade-execution`,
  feature `ibkr`), as the other venues do (above). Closes #370 and #371. The **Breaking** changes
  that came with it (client order id limits, and an account stream that no longer ends when fill
  recovery keeps failing) are listed under Changed.
  - Every order, bracket legs included, now carries its client order id as its IB order
    reference, which IB lists with the order, its executions and its completion. So
    `fetch_open_orders` and `account_snapshot` list an order this client does not track, such
    as one placed before a restart, under the id it was placed with, and track it from then on:
    its fills and status reach the account stream, and it can be cancelled. An order without a
    reference, such as one placed by an earlier version, is still listed under its IB order id,
    and so is one whose reference names another order this client tracks.
  - `account_snapshot` returns each instrument's open orders of this API client, from one
    listing of the account's open orders. An instrument's `orders_complete` is `true` when IB
    listed every open order and each of the instrument's was read back under the id it was
    placed with and with its status. An instrument with an open order is reported even with no
    position. If the listing cannot be read, the snapshot is still returned, with no
    instrument's orders complete and a warning.
  - `IbkrClient` holds the orders it has seen live: from placing them, from `account_snapshot`
    and `fetch_open_orders`, and from the stream. After a gap in event delivery, once fill
    recovery has finished or given up, the stream lists the open orders once and looks up each
    held order the listing no longer shows in IB's completed orders. Each that ended is sent as
    an `OrderSnapshot` of its inactive state, under `StrategyId::unknown()`, and its client
    order id is freed. A failed check is retried while connected 1, 2, 4, 8 and 16 minutes
    later, then given up with an `error!`.
  - `IbkrClient` implements `OrderStatusClient` with the same lookup, by order reference, so it
    finds orders placed before a restart too. `Filled` is fully filled, with no average price. A
    `Cancelled` order is cancelled or expired by the rule the stream applies, with the fill its
    executions over the last seven days show: nothing when they show none and this client placed
    the order under six days ago, otherwise unknown (`None`). IB lists a placement it accepted
    and then rejected as `Cancelled`, saying so in its completion text; it is `OpenFailed`, and
    so is an `Inactive` order. An order on another instrument than the key's, or none under the
    id, is omitted. IB lists orders completed before a Gateway restart under API client id 0, so
    those count as this client's: client order ids must be unique across the API clients on an
    account. When several completed orders carry one id, the one that completed last is
    reported, and one that completed more than 5 seconds before this client began tracking the
    order now under the id is taken as an earlier order's, with a warning.
  - IB answers every open-orders and completed-orders request with every listing in flight, so
    the client and its clones now read these listings one at a time. Two `fetch_open_orders`
    calls at once could each stop at the other's end of the listing.
- **The Hyperliquid perpetuals client trades builder-deployed (HIP-3) perpetuals**
  (`rustrade-execution`, `hyperliquid` feature). **Breaking.** It placed and cancelled only on the
  default DEX: the SDK knows no HIP-3 asset ids, and a HIP-3 DEX's positions and open orders are
  listed only when asked for that DEX.
  - New `HyperliquidConfig::dexes` names the HIP-3 DEXs to trade besides the default one (`xyz`,
    `flx`), set with `with_dexes` or the `HYPERLIQUID_DEXES` environment variable
    (comma-separated). `HyperliquidClient::connect` reads each one's markets and collateral token
    from `perpDexs`, `spotMeta` and its `meta`, and adds their asset ids to the SDK's.
  - `account_snapshot`, `fetch_open_orders` and the reconnect check read each DEX traded, with one
    `clearinghouseState` and one `openOrders` request per DEX, the default one included. Fills
    need no extra request.
  - **Breaking:** every perpetual is named after its DEX's collateral token,
    `{coin}-{collateral}-PERP`: `BTC-USDC-PERP` (was `BTC-USD-PERP`), `xyz:TSLA-USDC-PERP`,
    `flx:TSLA-USDH-PERP`. An order, cancel or filtered read on any other name, a perpetual on an
    unconfigured DEX included, is refused with `ApiError::InstrumentInvalid`. Fills and orders on
    an unconfigured DEX are left out, logged once per DEX. A fill's `fees_quote` is now set
    whenever the fee is in the DEX's collateral, not only for USDC.
  - **Breaking:** `HyperliquidConfig.testnet: bool` is replaced by
    `network: rustrade_instrument::hyperliquid::Network` (re-exported as
    `client::hyperliquid::Network`), and `from_private_key` and `new` take a `Network`.
    `HYPERLIQUID_TESTNET` is read as before. `HyperliquidConfigFile.testnet` is likewise replaced
    by `network` (`"mainnet"` or `"testnet"`, absent ⇒ testnet), and the file gains `dexes`. An
    unknown field, such as the old `testnet`, now fails to load rather than being ignored.
  - **Breaking:** `HyperliquidClient::connect` returns the new `HyperliquidConnectError`:
    `Connectivity`, `UnknownDex` for a DEX Hyperliquid does not list, or `Metadata` for one whose
    markets cannot be read. `HyperliquidSpotClient::connect` is unchanged and ignores `dexes`.
  - **Breaking:** `client::hyperliquid::common::perp_coin_to_instrument` and
    `instrument_to_perp_coin` are removed: a perpetual's name now depends on its DEX's metadata.

  A perpetual listed after the client connects cannot be ordered until it connects again, as the
  SDK's asset ids are read once. Closes #503.
- **A given-up fill recovery is reported on the account stream, not only in the log**
  (`rustrade-execution`). Before, when fill recovery gave up on a span of fills, those fills never
  reached the consumer and the only trace was an `error!` line. The new
  `AccountEventKind::FillRecoveryGaveUp(FillRecoveryGap)` is sent once per failed read and the
  stream carries on. The event carries:
  - `scope`: a `FillRecoveryScope`, either `Instruments(..)` or `AllInstruments`;
  - `start` and `end`, both inclusive;
  - `attempts`;
  - `reason`: a `FillRecoveryFailure`, which is `Request`, `TimedOut` or `Truncated`.

  Binance Spot and Margin send it for each instrument's gap once its first read and five
  retries have failed. Alpaca sends one per failed recovery read, since its read covers the
  whole account. It names the stream's instruments, or `AllInstruments` when the stream was
  opened without a list. A read truncated at 5,000 fills delivers what it read first and
  reports only the span from the millisecond of the last fill read. The engine logs the event at
  `error!` and changes no state. Reconcile with
  `fetch_trades(start, end, scope.instrument_filter())`, reading on from each call's `resume`
  until it is `None`, and match the result against fills already seen by instrument and
  `TradeId`. Closes #470.

- **A busted or corrected trade is reported on the account stream** (`rustrade-execution`,
  `rustrade`). Before, Alpaca's `trade_bust` and `trade_correct` events were dropped at `trace!`,
  so a busted fill stayed on the stream as a `Trade` and a corrected one stayed at its first price
  and quantity. The new `AccountEventKind::TradeAmended(TradeAmendment)` carries:
  - `instrument`, `order_id` and `time_exchange`;
  - `original`: the `TradeId` of the trade amended, or `None` when the venue did not name it;
  - `kind`: a `TradeAmendmentKind`, which is `Busted { quantity }`, `Corrected { replacement }`
    (a full replacement `Trade` with its own `TradeId`), or `CorrectedUnresolved` when the
    venue's notice lacked what a replacement needs.

  The earlier `Trade` is not withdrawn: find it by instrument and `original`, reverse it, and
  apply any replacement, idempotently, as the library does not deduplicate Alpaca's amendments.
  The engine logs the event at `error!` and changes no state. IBKR reports its corrected
  executions with this event too (see Fixed). Alpaca's
  frames are read per its Broker API schema (`previous_execution_id` names the fill amended),
  since the Trading API documents neither event; each is also logged whole at `warn!`. Known
  limitations: an order's cumulative fill is not lowered by a bust, and an Alpaca amendment sent
  while the stream was disconnected is not reported, as its fill recovery reads fills only. Alpaca also
  no longer drops a fill that, after a bust, takes its order back to a cumulative an earlier
  fill reached: the stream and recovery now recognise a fill by its execution id. Closes #483.

### Changed

- **`IbkrClient::connect_sync` fails when a configured contract cannot be registered, and the
  new `connect_sync_lenient` reports the ones it skips** (`rustrade-execution`, feature `ibkr`).
  **Breaking.**
  - A contract in `IbkrConfig::contracts` that could not be built, resolved or registered was
    skipped with only a `warn!`, and the client connected without it. Orders for it were then
    refused as unregistered, possibly long after startup.
  - `connect_sync` now returns `Result<IbkrClient, IbkrConnectError>`. `IbkrConnectError` is
    `Connect(UnindexedClientError)` when TWS/Gateway cannot be reached, or
    `Contracts(Vec<SkippedContract>)`, listing every contract that failed, not just the first.
    On `Contracts`, the connection is dropped, so its client ID is free again.
  - New `connect_sync_lenient` returns `ConnectOutcome { client, skipped }`: it connects without
    each contract that fails, and returns those in `skipped`.
  - `SkippedContract { name, reason }` carries a `ContractSkipReason` of `Config`, `Resolve` or
    `Register`, wrapping the error of the step that failed. `SkippedContract::new` builds one, for
    testing code that handles skips without IB. `is_transient()` is true only for a
    transient `Resolve` failure, such as a dropped connection. The library does not retry. To
    retry one contract, call `resolve_contract` and `register_contract` on the connected client.
  - `ExecutionClient::new`, which `ExecutionBuilder` calls, uses `connect_sync`, so it now panics
    on a configured contract that cannot be registered, as it already did on a failed
    connection.

- **`ConnectivityError::Timeout` displays as "request timed out"** (`rustrade-execution`). It said
  "ExecutionRequest timed out", which read wrongly for the requests besides order placement that
  report it, such as IBKR contract resolution.

- **IBKR client order ids are at most 128 ASCII characters, and a failing fill recovery no longer
  ends the account stream** (`rustrade-execution`, feature `ibkr`). **Breaking.**
  - An order's client order id is sent as its IB order reference, which IB rejects when it is
    not ASCII (error 10363) and echoes back whole only up to 128 characters. An open, or a
    bracket any of whose leg ids (the parent's plus `_tp` and `_sl`) is empty, longer, or not
    ASCII, is refused before anything is sent, with the new
    `OrderMappingError::InvalidClientOrderId`. `OrderMappingError` is now `#[non_exhaustive]`,
    so a match on it needs a wildcard arm.
  - When reading a gap's fills fails three times, the account stream sends
    `AccountEventKind::FillRecoveryGaveUp` covering every instrument, from the start of the gap
    to when it gave up, and stays open. It ended with `StreamTerminated`, leaving its reader
    thread blocked and `account_stream` failing until TWS sent another event. Read the span with
    `fetch_trades`.

- **A client order id names one live order at a time: an open under one in use is rejected**
  (`rustrade-execution`, `rustrade`). **Breaking:** the simulated venue's behaviour changes. A
  venue refuses a second order under an id its live order holds, but `SimulatedVenue` replaced the
  resting order, the IBKR client overwrote its id mapping, and the engine overwrote its record of
  the order before the venue's answer arrived. The new `ApiError::DuplicateClientOrderId(String)`
  reports the refusal, which concerns the request alone: the order holding the id is unaffected.
  - `SimulatedVenue` rejects an open, of any kind, whose id names a resting order. The check runs
    after the kind, time-in-force and instrument checks and before the ledger moves. Once an order
    has ended its id is free, and the venue reports the latest order under each id
    (`orders_ended`, a cancel's rejection, `account_snapshot`).
  - The IBKR client refuses such an open, or a bracket any of whose three ids is in use, before
    anything reaches TWS, which never sees a client order id. An order holds its id until the
    account stream reports it `Filled`, `Cancelled` or `Inactive`, or `clear_stale_order_ids`
    reaps it. A `Filled` order frees its id at once and keeps its IB-id entry, so late executions
    still resolve, and a status IB re-sends for it after its id names a later order is dropped
    rather than read as that order's. So cancelling a filled order's id is now refused locally as
    not found, rather than at TWS. Without a running account stream, an id is held until reaped,
    and so is the id of an `open_order` whose future was dropped mid-flight: retry under a fresh
    id.
  - Binance spot and margin report Binance's `"Duplicate order sent."` as the new variant, rather
    than `OrderRejected`. Alpaca and Hyperliquid still report a duplicate as `OrderRejected`
    until their messages are confirmed.
  - The engine rejects an open under an id an order it tracks for that instrument holds, or that
    an earlier open in the same batch names, before sending it, as the new
    `RecoverableEngineError::DuplicateClientOrderId` in the action output's `errors`. A
    `DuplicateClientOrderId` refusal no longer retires the tracked order holding the id, unless
    that order is the refused request's own, still in flight. `Orders` and `EngineState` keep an
    order already tracked when an open is recorded under its id, rather than replacing it.
  - **Breaking:**
    - `OpenOrders::insert` returns `Result<(), AlreadyResting>`, handing a refused order and its
      reservation back, instead of replacing the resting order and returning its reservation.
      `OpenOrders` no longer implements `FromIterator`; `OpenOrders::contains` is new.
    - `AccountState::orders_mut` is removed, so an order cannot reach the book past the id rule:
      `AccountState::book` books one and `AccountState::remove_order` takes one off.
    - `AccountState` converts from an `UnindexedAccountSnapshot` with `TryFrom`, failing with the
      new `DuplicateSeededOrder` on an id listed twice among the open and cancelled orders it
      seeds, instead of `From`, where the last such order won in a release build. The
      `SimulatedVenue` constructors panic on it, as they do on other invalid `initial_state`.
    - `ibkr::order::OrderIdMap::register` returns `Result<(), ClientOrderIdInUse>`. The new
      `register_all` registers several orders, all or none, `release_client_id` frees a filled
      order's id, and `names_other_order` tells whether an id has since been reused. `len` counts
      live orders only.
    - The engine's `send_open_requests` callers, `GenerateAlgoOrders` and `ClosePositions`,
      require the state to implement the new `TracksOrder` and the instrument key `PartialEq`.
    - `ApiError` and `RecoverableEngineError` gain a variant each; both are `#[non_exhaustive]`.

- **`ibapi` 4.2.0 → 5.0.0** (`rustrade-execution`, `rustrade-data`, `rustrade-instrument`,
  feature `ibkr`). **Breaking.** A caller using `ibapi` types directly meets its own breaking
  changes; see its [migration guide](https://github.com/wboayue/rust-ibapi/blob/main/docs/migration-5.0.md).
  In rustrade:
  - `ibkr::order::build_ib_bracket_with_oca` returns a `Result`. `ibapi` 5 rejects a non-finite
    price, or a take profit or stop loss on the wrong side of the entry, as the new
    `OrderMappingError::InvalidBracketPrices`, and the client rejects such a bracket before
    sending anything to IB.
  - `IB_MARKET_DEPTH_RESET_CODE` is removed. `ibapi` 5 delivers IB's depth reset (317) as
    `MarketDepths::Reset` data, which `DepthAggregator::update` turns into the emptied book. A
    caller driving its own depth loop no longer matches the notice.
  - The orders rustrade sends are unchanged: stop-limit and trailing-stop-limit orders, whose
    `ibapi` builders were removed, are built with the same fields.

- **IBKR `account_snapshot` returns once IB has listed every position** (`rustrade-execution`,
  feature `ibkr`). It waited for 5 s without a position update, so every call took at least
  5 s; it now stops at IB's end-of-listing marker, which took about 130 ms against a paper
  gateway. It reads each account the login manages with IB's positions-multi request, whose
  replies carry their request's ID, so concurrent calls never read each other's listing; IB
  documents the account as optional only for a single-account login. 5 s without a report before
  an account's marker still ends that read, without reporting unlisted instruments flat.
  Closes #408.

- **`binance-sdk` 70.2.0 → 74.0.0** (`rustrade-execution`, `binance` feature). The three
  `binance_sdk::common` internals the margin user-data stream couples to were re-verified before
  merge, and hold by construction: `common/` is byte-identical to 70.2.0. The one change that
  reaches us is that the spot WebSocket API's execution report now declares the commission asset
  (`N`) nullable, distinguishing an absent key from `null`. Both still read as no commission asset,
  as before. The margin stream's report is unchanged. 74.0.0 changes only the dual-investment
  module, which the `binance` feature does not compile.

- **`databento` 0.62.0 → 0.63.0** (`rustrade-data`, `databento` feature). Its live client decodes
  records in batches, and it moves to DBN 0.71.0 and zstd 0.14. No change to this crate's API.

- **A reconnect's check of the orders it holds reads each instrument's own orders**
  (`rustrade-execution`). The known-live orders are indexed by instrument, so the check no longer
  scans every held order for each instrument it covers. No API change. Closes #468.

- **An Alpaca fill's `TradeId` is Alpaca's execution id on every path** (`rustrade-execution`).
  **Breaking.** The account stream and reconnect recovery gave a fill the id
  `"{order_id}:{cumulative filled}"`, while `fetch_trades` gave it the FILL activity's `id`, so a
  consumer reconciling with `fetch_trades` could not match fills by `TradeId`. Every path now uses
  the execution id: the stream's `execution_id`, and the part of the activity `id` after `::`,
  which is the same id. A stream fill whose `execution_id` is missing, null or empty keeps the
  old form and logs a warning. Anyone who stored Alpaca `TradeId`s must re-key them. Closes #479.

- **`ExecutionClient::fetch_trades` reads a span, in bounded calls the caller resumes**
  (`rustrade-execution`). **Breaking.** It took `time_since` and returned `Vec<Trade>`. It now
  takes `start` and `end`, both inclusive, and returns `TradesRead { trades, resume }`:
  - `resume: None` means the span was read to its end.
  - `Some(t)` means the call stopped at the venue's bound. Read on with `start = t`, and match
    the fills read again by instrument and `TradeId`.

  Alpaca's `fetch_trades` failed with `ClientError::Truncated` and returned no fills when more
  than 5,000 lay after `time_since`, so a busy span could not be read at all. It now returns up
  to 5,000 per call with a `resume`. `ClientError::Truncated { limit }`, which counted pages,
  becomes `Truncated { fills_read }`, returned only when a read cannot get past its start.
  Binance, IBKR, Hyperliquid and the mock client read a span whole, so they always return
  `resume: None`. The mock client now honours `instruments`, and
  `MockExchangeRequestKind::FetchTrades` and `MockExchangeRequest::fetch_trades` carry `start` and
  `end` instead of `time_since`. `hyperliquid::common::user_fills` is replaced by
  `user_fills_by_time`. To migrate, pass an `end` such as `Utc::now()`, and call again while
  `resume` is `Some`. Closes #481.

- **`SimulatedVenue` keeps each filled order whole** (`rustrade-execution`). **Breaking.**
  `AccountState::ack_filled` takes the filled `Order` instead of its client order id, so that
  `AccountState::order_ended` and `SimulatedVenue::orders_ended` can report a fill's total and
  average price. `MockExchangeRequestKind` gains `FetchOrdersEnded` and is now
  `#[non_exhaustive]`, since only the venue's own driver matches on it, so a later request kind is
  not another break.

- **`System::feed_tx` is now a `FeedTx`** (`rustrade`, new module `system::feed`). **Breaking**
  for code that named its type `UnboundedTx` or reached its inner sender through the public `tx`
  field. That field is gone, so that no send bypasses the count in `feed_depth`. `FeedTx`
  implements `Tx` and `Sink` as `UnboundedTx` did, both counted, so `send` and `forward` are
  unchanged.

- **`Engine::execution_txs` is private** (`rustrade`). **Breaking.** The public field let a caller
  send an order request straight to an exchange, for example
  `engine.execution_txs.find(..)?.send(..)`, without the engine rejecting an untracked instrument,
  stamping an open with the current market, or recording the request as in flight. The engine's
  state then did not know the order existed. Construct an `Engine` with `Engine::new`, which
  already takes the transmitters, and send orders through the engine's actions such as
  `Command::SendOpenRequests` and `Command::SendCancelRequests`. Code that built an `Engine` with
  a struct literal must switch to `Engine::new`.
- **`ConnectivityStates::global()` is computed instead of cached** (`rustrade`). It was a stored
  aggregate over the per-venue states, kept in step by every update path, and each new path was a
  chance for the two to disagree. It is now computed on each call, with the same rule: `Healthy`
  iff at least one venue is tracked and every venue is healthy on the dimensions its role
  declares. The serialised form is unchanged, `global` and then `exchanges`, in self-describing
  and positional formats alike. Deserialising reads the payload's `global` and discards it,
  computing it from `exchanges`, so a payload whose `global` disagrees with its venues now reads as
  its venues say. `update_from_account_event` no longer returns early while `global` is `Healthy`,
  so an out-of-range `ExchangeIndex` now panics on every call rather than only while some venue is
  unhealthy.
- **`stream_blocking_iter` decodes in chunks and needs a `Send + 'static` iterator**
  (`rustrade-data`). **Breaking.** Each chunk of up to `chunk_size` items is decoded on its own
  `spawn_blocking` task, which returns and gives its thread back. The stream starts the next chunk
  when one arrives, and no further chunk until it is drained, so the decoder runs at most two chunks
  ahead of its consumer (it was one channel's capacity); a merge of N streams holds up to N times
  that. Nothing starts until the first poll, so `init`, and an error opening the source, now happen
  then rather than at the call, and the first poll needs a Tokio runtime where the call used to. The
  iterator moves between tasks, so it must be
  `Send + 'static`, and a decoder with `!Send` internals is no longer accepted.
  `DEFAULT_BLOCKING_CHANNEL_CAPACITY` is renamed `DEFAULT_BLOCKING_CHUNK_SIZE`, keeping its value of
  1024. A dropped stream finishes the chunk in progress, rather than stopping at the next item.

### Removed

- **The public `SendRequests` trait** (`rustrade`). **Breaking.** Its two methods,
  `send_requests` and `send_request`, sent order requests exactly as given: without the engine's
  rejection of a request for an instrument it does not track, without stamping an open with the
  current market, and without recording the request as in flight, so the engine's own state did
  not know the order existed. The engine no longer used either internally. Send orders through the
  engine's actions instead, such as `Command::SendOpenRequests` and `Command::SendCancelRequests`,
  which reject an untracked instrument, stamp each open with the current market, and record each
  request they send as in flight. `SendRequestsOutput` and `SendCancelsAndOpensOutput` are unchanged.

### Fixed

- **Hyperliquid orders were rounded to 5 significant figures before sending, which could change
  the order or get it rejected** (`rustrade-execution`, `rustrade-instrument`). Closes #528.
  **Breaking.**
  - Both Hyperliquid clients passed quantity, limit price and trigger price through 5-significant-
    figure rounding. A size Hyperliquid caps at the asset's `szDecimals` decimal places, not at
    significant figures, so a quantity such as `123456` went out as `123460`, and `1.234` on an
    asset with `szDecimals` 2 was rejected by the venue. Prices also ignored the venue's decimal-
    place cap (`6 - szDecimals` for perpetuals, `8 - szDecimals` for spot), and an integer price,
    which Hyperliquid always accepts, was rounded too.
  - The clients now never round. An order whose quantity, price or trigger price breaks
    Hyperliquid's rules is refused before anything is sent, with the new
    `OrderError::InvalidPrecision(PrecisionViolation { field, value, limit })`. `OrderField` names
    the value, and `PrecisionLimit` the rule it broke: `DecimalPlaces`, `SignificantFigures`,
    `NotRepresentable` for a value the SDK's `f64` wire format would change, or `NotPositive` for
    a zero or negative value. The error is not transient. Valid values are sent exactly as
    requested.
  - Read the rules with the new `HyperliquidClient::order_precision` and
    `HyperliquidSpotClient::order_precision` (async: it reads `spotMeta` again for a pair listed
    since), which return the new `OrderPrecision`. It checks values with `check_quantity`,
    `check_price` and `check_trigger_price`, and rounds them with `round_quantity` and `round_price` in the direction you
    pass, so the rounding policy stays with the caller.
  - `SpotPair` gains `base_sz_decimals()`, read from `spotMeta`, and the HIP-3 DEXs' `meta` now
    supplies each perpetual's `szDecimals`. Both responses must now carry `szDecimals`, which
    Hyperliquid always sends: a `spotMeta` deserialized into `SpotPairs` without it fails, as it
    already did in the SDK. An order on a perpetual listed after the client
    connected is refused with `ApiError::InstrumentInvalid`, as the client has no `szDecimals`
    for it. Reconnect to trade it.
  - The public `hyperliquid::common::round_to_5_sig_figs` is removed.

- **IBKR rejected every trailing stop-limit order: `OrderKind::TrailingStopLimit` had no initial
  stop** (`rustrade-execution`). Closes #518. **Breaking:** the kind has a new required field,
  `stop_price: Decimal`.
  - IB requires a TRAIL LIMIT order's initial stop price. The kind had no field for it, so the
    IBKR client sent a stop of 0 for an absolute trail, which IB acknowledges and then rejects
    with `Inactive` ("Invalid Price"), and none for a percentage trail, which IB refuses outright
    (error 321). No IBKR trailing stop-limit order could work.
  - `stop_price` is the stop at submission, which then trails the market by `offset`. It must be
    positive. On IBKR paper, a stop within `offset` of the market was kept as placed, and one
    further away moved to `offset` from the market within seconds of IB accepting the order. So
    an order read back from a venue listing may report the stop after it has trailed, not the one
    it was placed with. The limit price follows from the stop and `limit_offset`. The kind's
    `Display` now includes the stop: `TrailingStopLimit(offset, offset_type, stop_price,
    limit_offset)`.
  - The IBKR client sends `stop_price` as IB's `trail_stop_price` for both absolute and
    percentage trails. It refuses a zero or negative stop with the new
    `OrderMappingError::NonPositiveStopPrice`, and a `RequestOpen::price` given for this kind
    with the new `OrderMappingError::UnexpectedLimitPrice`, before anything is sent. An order it
    did not place, or no longer tracks, is read back with its stop from IB's `trail_stop_price`.
  - The rustdoc of `RequestOpen::price` and of the IBKR order mapping said `TrailingStopLimit`
    requires a limit price. It takes none.
  - Binance, Alpaca and Hyperliquid still reject the kind, as before.
  - An `OrderKind::TrailingStopLimit` serialised without `stop_price` no longer deserialises.

- **A failing account-stream re-initialisation was retried forever in silence, and the engine
  marked an account link up on events that showed it down** (`rustrade`, `rustrade-execution`,
  `rustrade-data`). Closes #515.
  - After the account stream ends, `ExecutionManager` re-initialises it with backoff. Each failed
    attempt was logged with `warn!` and discarded, so the consumer received one
    `Event::Reconnecting` and then nothing, and a reconnect that would never succeed, for example
    after credentials were revoked, looked like one still in its backoff. Each failed attempt is
    now sent in-band, in order with the account events, as the new
    `AccountEventKind::ReinitFailed(AccountReinitFailure { attempt, error })`, where `attempt`
    counts consecutive failures from 1. No further `Reconnecting` follows it. The manager keeps
    retrying: when to give up is the caller's decision.
  - `error` is the new `AccountStreamInitError`: `Client(ClientError)` when the client failed to
    fetch the snapshot or open the stream (see `ClientError::is_transient`), or `Index(IndexError)`
    when the snapshot named something not indexed. `AccountEventIndexer` indexes it with the new
    `account_stream_init_error` and `reinit_failure`.
  - The engine logs `ReinitFailed` at `error!` and changes no state. It no longer marks the
    account link `Healthy` on a `ReinitFailed` or a `StreamTerminated`, both of which arrive while
    the link is down.
  - The new `ReconnectingStream::with_reconnection_events_reporting` turns the attempts from
    `with_reconnect_backoff_reporting` into reconnect events, making one item of each failure.
    Market streams and the account stream both use it.
  - **Breaking:** `ExecutionError::Client` and `ExecutionError::Index`, which only account-stream
    initialisation produced, are replaced by `ExecutionError::AccountStreamInit(AccountStreamInitError)`.
    `ExecutionManager::init` returns it when the first attempt fails.

- **An IBKR contract registered without its IB contract id lost every fill, order listing and
  position for it** (`rustrade-execution`, feature `ibkr`; `rustrade-instrument`, feature `ibkr`).
  **Breaking:** registration is fallible. `IbkrClient::register_contract` accepted a contract IB
  had not resolved, such as `stock_contract("AAPL", "SMART", "USD")`, which has contract id 0.
  Orders on it were placed, because placement looks contracts up by name. But IB reports
  everything by contract id, so the client dropped the contract's stream and recovered fills, its
  `fetch_trades` and `fetch_open_orders` entries and its `account_snapshot` positions, logging
  only at `debug!`.
  - `IbkrClient::register_contract` and `ContractRegistry::register` return
    `Result<(), ContractRegistryError>`. They refuse a contract with no IB contract id
    (`Unresolved`), and one whose id is already registered under another name
    (`ContractIdTaken`), which used to move the id's reports to the new name. Either refusal
    leaves the registry unchanged.
  - New `IbkrClient::resolve_contract` resolves a contract description on the client's own
    connection. Its error, the new `contract::ResolveContractError`, says whether a retry can
    help (`is_transient`):
    - `NoMatch` when no IB contract matches the description;
    - `Ambiguous` when several do, carrying the matches;
    - `Refused { code, message }` when IB answers with another error;
    - `Connectivity(ConnectivityError)`, the transient case, when the connection drops or IB
      sends nothing for 10 seconds;
    - `Failed` otherwise, as for a client that has shut down or given up reconnecting.
  - `IbkrClient::connect_sync` resolves `IbkrConfig::contracts` the same way. It used to register
    the first of several matching contracts, which could be the wrong one, and skipped one with
    no match without a warning. Both now count as a contract that failed to resolve, which fails
    the connection: see the `connect_sync` entry under Changed.
  - New `ContractRegistry::register_by_name_only` keeps the old behaviour for uses that only look
    contracts up by name. `rustrade-data`'s `IbkrMarketStream` is one: IB resolves each market
    data request's contract itself. A contract registered this way is never found by contract id.

- **`IbkrClient::disconnect`'s rustdoc said it released the API client ID** (`rustrade-execution`,
  feature `ibkr`). It does not: `ibapi` keeps the connection open until the last clone of the
  client is dropped, and until then TWS/Gateway refuses a reconnect under the same ID with error
  326. The rustdoc now says so: drop every clone before reconnecting under the same ID.

- **IBKR warned at every lookup of a client order id reused after its order ended**
  (`rustrade-execution`, feature `ibkr`). IB keeps the earlier order's completion in its listing,
  so each `fetch_ended_orders` call and each reconnect check repeated the warning that the
  completion predates the order now under the id. It is now warned about once per completion,
  and logged at `debug!` after that. The warning names the usual cause, a reused client order id,
  ahead of the rare one, IB's clock lagging this host's.

- **Hyperliquid reported a cancel it had not applied as cancelled** (`rustrade-execution`, feature
  `hyperliquid`). Hyperliquid answers such a cancel with a top-level `ok` and puts the error in the
  order's own status, for example "Order was never placed, already canceled, or filled.".
  `HyperliquidClient` and `HyperliquidSpotClient` read only the top level. So a cancel of an order
  that had already filled was reported as `Ok(Cancelled)`, and the reconnect check then stopped
  asking about that order. `cancel_order` now reports `Cancelled` only for a `success` status. An
  error status, or an answer with no status for the order, is an `ApiError::OrderRejected` carrying
  the reason, and the order stays tracked until the account stream or a lookup says how it ended.
  The rejection is not reported as `OrderAlreadyCancelled` or `OrderAlreadyFullyFilled`: Hyperliquid's
  message does not say which of "never placed, already canceled, or filled" happened, so the order
  may already have ended either way.

- **IBKR fills never advanced the engine's orders, and IBKR order reads misreported orders, fees
  and other API clients' activity** (`rustrade-execution`, feature `ibkr`). **Breaking:** what
  these methods return changes.
  - A `Trade`, and a `TradeAmended`, now carry the IB order id in `order_id`, the id the order's
    `Open` state carries. They carried the client order id, so the engine never matched an IBKR fill
    to its order: neither its strategy routing nor its fill progress came from the fill.
  - `fetch_trades` pairs each execution with the commission report IB sends with it, so trades
    carry their real fees. They were always zero in an `"UNKNOWN"` asset. An execution IB sends no
    report for keeps that placeholder, now `execution::UNKNOWN_FEE_ASSET`, with a warning.
  - `fetch_open_orders` reports each order's kind, limit price and time in force. It reported every
    order that was not a plain limit as `Market`, with time in force `GoodUntilCancelled`, and a
    filled quantity of zero. An order this client tracks keeps what it was placed with; any other
    is read back from IB's listing, and one whose type or time in force this client never sends is
    left out with a warning. The filled quantity is the one IB lists with the order.
  - IB numbers orders per API client, so `fetch_open_orders`, `fetch_trades`, the account stream
    and fill recovery now keep only this API client's orders and executions. Another client's, or
    an order entered in TWS, could carry an order id this client also uses, and be reported as
    this client's order.
  - IB reports orders entered in TWS under API client id 0, so a client connected as 0 still
    sees them.
  - A good-till-date order IB cancels at its expiry is reported `Expired`, not `Cancelled`. One
    cancelled outside this client, as in TWS, within 5 seconds of its expiry reads as expired too.
  - `fetch_balances`, `fetch_open_orders` and `fetch_trades` fail if IB sends nothing for 10
    seconds before the end of a listing, or the connection drops during it. They blocked until IB
    answered, or returned what they had read as if complete. `fetch_trades` returns trades in time
    order.
  - `ExecutionBuffer::add_execution` no longer takes a client order id.

- **A market stream's failed re-initialisation reached only the logs, and a failed subscription
  batch did not say which subscription failed** (`rustrade-data`, `rustrade-integration`). Closes
  #506.
  - When a venue does not acknowledge every subscription in a batch, for example Hyperliquid
    dropping the connection on a coin it does not know, the error now names the subscriptions left
    unacknowledged: the new `SocketError::Unacknowledged { reason, unacknowledged }`, carried into
    `DataError::SubscriptionsUnacknowledged` instead of being flattened to `DataError::Socket`.
    These are candidates, not proof of rejection: a venue that drops the connection also leaves
    the subscriptions sent after the bad one unanswered. A venue names its acknowledgements through
    the new `Connector::acknowledged_subscription`, which defaults to `None`, and Hyperliquid
    (perpetuals and spot) implements it. Every other venue, and a response that names no
    subscription in the batch, reports the whole batch.
  - After a stream has started, each failed re-initialisation now yields
    `Event::Item(Err(DataError::ReinitFailed { attempt, error }))`, where `attempt` counts
    consecutive failures from 1. Before, the consumer received one `Event::Reconnecting` and then
    nothing while the stream retried forever. A failed attempt is yielded at once, then the backoff
    runs; no further `Reconnecting` follows it. The stream keeps retrying: when to give up, or to
    rebuild without a subscription the venue no longer accepts, is the caller's decision.
  - The new `ReconnectingStream::with_reconnect_backoff_reporting` yields each failure as a
    `ReinitFailure { attempt, error }`; `with_reconnect_backoff` still logs and discards them.
  - Subscription validation's timeout was re-armed by every message it read, so it never fired
    while an acknowledged subscription kept streaming events. It now runs from the start of
    validation.
  - **Breaking:** `SocketError` is not `#[non_exhaustive]`, so an exhaustive match on it needs an
    arm for `Unacknowledged`. A consumer's `with_error_handler` now also receives `ReinitFailed`.

- **An IBKR order whose id was reused lost its mapping** (`rustrade-execution`, feature `ibkr`).
  When an earlier order under the id ended, or was reaped by `clear_stale_order_ids`, it removed
  the id's mapping even though it named the later order, so that order's cancel and status
  updates no longer resolved. A removal now only removes a mapping that still names the order
  removed.

- **The IBKR account stream did not end when the client shut down** (`rustrade-execution`,
  feature `ibkr`). Its reader thread stayed blocked until the process exited, holding `ibapi`'s
  only order-update slot, and `account_stream` on a client that had already shut down returned a
  stream that never ended. With `ibapi` 5 the stream ends with `StreamTerminated` as soon as the
  client shuts down, its thread exits, and `account_stream` on a shut-down client fails. Closes
  #409.

- **IBKR `fetch_open_orders` could return stale orders, and calls failed after a reconnect**
  (`rustrade-execution`, feature `ibkr`). `ibapi` 4.2.0 shared one reply queue per request type
  across calls; `ibapi` 5 gives each call its own.

- **IBKR option greeks IB had not computed came through as `-1` or `-2`** (`rustrade-data`,
  feature `ibkr`). They are now `None`.

- **`rustrade-integration`'s `channel` feature did not build on its own.** It now enables
  `futures`, which the module imports.

- **`UnboundedRx`'s `Iterator` spun a CPU core while its channel was empty**
  (`rustrade-integration`, `channel` feature). `next` retried `try_recv` in a loop, so an engine run
  in `EngineFeedMode::Iterator` kept a core busy whenever no event was waiting. `next` now returns
  a waiting message at once and otherwise blocks the thread until one arrives. Like Tokio's
  `blocking_recv`, it panics if it has to wait inside an asynchronous context; the system builder
  already runs the iterator engine on a `spawn_blocking` thread.
- **docs.rs documented none of `rustrade-data`'s providers, nor `rustrade-integration`'s
  `channel` and `metric` modules**, which are behind non-default features. Both crates now build
  their docs with all features, as `rustrade-execution` already did.
- **An order request could go unanswered, leaving the order in flight forever** (`rustrade`,
  `rustrade-execution`). `ExecutionManager` indexed each response by the order key the client put
  in it, and discarded a response whose key it could not resolve. An `ExecutionClient` could also
  answer `None`, after which the manager reported nothing. Either way the engine kept the order
  `OpenInFlight` or `CancelInFlight` for good, and in Hedging mode held back fills on that
  instrument that matched no order. Now every request gets exactly one answer within
  `request_timeout`, unless the manager is stopped with `ExecutionRequest::Shutdown`:
  - `ExecutionManager` delivers each response under the key of the request it answers. A response
    whose own key differs, or cannot be resolved, is a client bug: it is logged at `error!` and
    still delivered.
  - **Breaking:** `ExecutionClient::open_order` and `cancel_order` return their answer instead of
    an `Option`, as do the `open_orders` and `cancel_orders` defaults and Alpaca's
    `open_order_with_intent`. No client in the workspace returned `None`. An implementation must
    report a failure to send a request, or to read the venue's answer, as `OpenFailed` or as an
    `Err` cancel, never by staying silent.

- **A name a venue spelled in another case failed to index** (`rustrade-execution`,
  `rustrade-instrument`, `rustrade`). `ExecutionInstrumentMap` matched asset and instrument names
  exactly, case included, but venues and clients do not always spell a name the way it was
  registered. An event naming one in another case was dropped or degraded. Alpaca reported a
  crypto balance as `btc`, the USD balance as `usd` unless the caller's filter spelled it
  otherwise, and every USD fee as `USD`, so no registered spelling resolved all three. A registered
  `spy` failed against Alpaca's `SPY`, and IBKR reports currencies as `USD`. Now:
  - `find_asset_index` and `find_instrument_index` match the registered spelling first, then
    ignore ASCII case, logging such a match at `debug!` with both spellings. The lookups from an
    index to a name still return the registered spelling.
  - `VenuePositionSeeds::from_account_snapshot` matches a venue's instrument name the same way.
  - Alpaca names the USD balance `USD`, and a crypto balance by its base as Alpaca spells it
    (`BTC`), however the caller's filter spelled them.
  - **Breaking:**
    - `IndexedInstruments` rejects two instruments on one exchange whose `name_exchange`s differ
      only in case (`IndexError::DuplicateInstrumentNameExchange`), and two distinct assets on one
      exchange whose `name_exchange`s match ignoring case (the new
      `IndexError::DuplicateAssetNameExchange`). The asset check also rejects two assets sharing a
      `name_exchange` exactly under different `name_internal`s, which built before and left one
      of them unreachable by name.
    - `ExecutionInstrumentMap::asset_names` and `instrument_names` are private, since the
      case-insensitive index is derived from them, and the map can no longer be built with a struct
      literal: use `ExecutionInstrumentMap::new`. `exchange_assets()` and `exchange_instruments()`
      still list the registered names.
    - Alpaca's balance asset names change spelling: `usd` becomes `USD`, `btc` becomes `BTC`.

- **IBKR delivered a corrected execution as a second fill** (`rustrade-execution`, feature
  `ibkr`). IB reports a correction as a further execution whose id differs only in the digits
  after the final period (`….01.02` corrects `….01.01`). The account stream and fill recovery
  sent it as another `Trade`, so a consumer building positions from fills counted the execution
  twice, and `fetch_trades` returned both. Now:
  - the account stream sends a correction as `AccountEventKind::TradeAmended`, `Corrected`, with
    the correction as the replacement `Trade`, once its commission report arrives. Its `original`
    is the revision the stream delivered before, or, for an execution from before the stream,
    the revision the correction's id says it corrects. A correction is logged at `warn!` when it
    arrives, so one that never gets a commission report is still seen;
  - a revision older than one already delivered is dropped, and fill recovery delivers an
    execution ahead of its corrections;
  - `fetch_trades` returns each execution once, at its latest revision.

  A revision above `01` is read as a correction: IB's documentation gives `.02` correcting `.01`
  as an example, and every execution IB first reports ends in `01`. IB documents no busts.
  Known limitation: a correction that arrives live after a reconnect, before recovery has
  delivered its original from the gap, is sent as an amendment, and recovery then drops the
  original, so that trade reaches the stream only as the amendment. Closes #487.
- **Hyperliquid's `fetch_trades` returned at most the 2,000 most recent fills**
  (`rustrade-execution`). Perp and spot read `userFills`, which holds only a wallet's 2,000 most
  recent fills, and filtered it by time. So a span with more fills than that came back short, with
  no error. Both now read the span with `userFillsByTime`, paging past its 2,000-fill responses.
  Hyperliquid keeps only a wallet's 10,000 most recent fills, so older fills still cannot be read.
  Closes #484.
- **Hyperliquid spot dropped every pair but PURR/USDC, and perpetuals reported spot pairs**
  (`rustrade-execution` and `rustrade-instrument`, `hyperliquid` features). **Breaking.**
  Hyperliquid names every spot pair but PURR/USDC by its index (`@107` is HYPE/USDC), but the spot
  client recognised a spot coin only by a `/` in its name. So for every other pair it silently
  dropped fills and order updates on the account stream, and rows from `fetch_open_orders`,
  `fetch_trades` and the account snapshot. The perpetuals client took every coin for a perpetual,
  so it reported those spot fills and orders, and PURR/USDC's, under instruments such as
  `@107-USD-PERP`.
  - The spot client reads Hyperliquid's `spotMeta` when it is created, and names each pair
    `BASE-QUOTE-SPOT` from its tokens: `@107` is `HYPE-USDC-SPOT`, and `@207`, HYPE quoted in
    USDT0, is `HYPE-USDT0-SPOT`. `connect` now fails, and `new` panics, if `spotMeta` cannot be
    read.
  - A spot coin missing from `spotMeta`, such as a pair listed since, makes the client read it
    again, at most once every 10 seconds, each read abandoned after 5. A coin still missing fails
    `account_snapshot`, `fetch_open_orders` and `fetch_trades`, whose lists would otherwise be
    short with nothing to say so. It is left out of the account stream, logged once per stream
    and coin, with `error!` for fills and `warn!` for order updates.
  - Orders are still placed through the SDK's `ExchangeClient`, which reads `spotMeta` only when
    it is created. So a pair listed after the client was created is reported but cannot be traded
    until the client is created again.
  - Each client keeps only its own coins, judged by their shape with the new
    `rustrade_instrument::hyperliquid::CoinKind`: perpetuals (`BTC`, `kPEPE`, and HIP-3
    perpetuals such as `xyz:TSLA`) or spot pairs (`@107`, `PURR/USDC`). A coin of neither shape,
    such as an outcome coin, is left out by both. The perpetuals client logs it with `warn!`, once
    per read or once per stream.
  - New in `rustrade-instrument`, behind a new `hyperliquid` feature: `hyperliquid::CoinKind`
    (non-exhaustive), `SpotPairs` and `SpotPair`. `SpotPairs` deserializes from the `spotMeta`
    response. docs.rs now documents the crate's `ibkr` and `hyperliquid` modules.
  - **Breaking:** `client::hyperliquid::common::is_spot_coin` is removed in favour of
    `CoinKind::of`, and `spot_coin_to_instrument(&str)` is replaced by
    `spot_pair_to_instrument(&SpotPair)`.

  Closes #496.
- **Hyperliquid perpetuals reported a zero balance for a unified or portfolio-margin account**
  (`rustrade-execution`). `account_snapshot` and `fetch_balances` read USDC from the default DEX's
  margin summary, which Hyperliquid documents as not meaningful in those modes, where every
  balance is held in the spot clearinghouse. They now read the account's mode with
  `userAbstraction` each time. Under unified account or portfolio margin they report one balance
  per collateral token of the DEXs traded, from `spotClearinghouseState`, free of what is on hold.
  Under standard mode they report one balance per DEX, from its margin summary: `USDC` for the
  default DEX and `{dex}:{collateral}` (`xyz:USDC`, `flx:USDH`) for each HIP-3 DEX, since each
  margins separately. A mode the client does not know fails the read.
- **Hyperliquid perpetual fills reported every fee as USDC** (`rustrade-execution`). The
  perpetuals client hard-coded the fee asset of fills on the account stream and from
  `fetch_trades`. A builder-deployed (HIP-3) perpetual settles in its deployer's collateral, so a
  fee charged in USDH, USDE or USDT0 was reported as USDC. The fee asset now comes from the fill's
  `feeToken`, falling back to USDC only if it is absent.
- **Hyperliquid data subscriptions upper-cased mixed-case perpetuals (`kPEPE` became `KPEPE`),
  and had no way to find a builder-deployed (HIP-3) perpetual** (`rustrade-data` and
  `rustrade-instrument`, `hyperliquid` features). **Breaking.** A subscription built from a
  `MarketDataInstrument` derives the coin from asset names, which are stored lower-cased, so it
  asked for `KPEPE`. Hyperliquid sends no data for a wrong coin and then closes the connection,
  ending the other subscriptions on it too.
  - New `exchange::hyperliquid::HyperliquidMeta` reads the coins from Hyperliquid's info endpoint:
    `HyperliquidMeta::fetch(network, deployers)` reads the default perpetuals, the spot pairs, and
    the perpetuals of each HIP-3 deployer named (such as `xyz`). An unlisted deployer fails with
    `HyperliquidMetaError::UnknownDeployer`.
  - `perp_coin(name)` finds a perpetual whatever its ASCII case and returns the venue's spelling
    (`KPEPE` finds `kPEPE`; `xyz:TSLA`). `spot_pair(base, quote)` finds a pair by its tokens
    (`HYPE`, `USDC` finds `@107`). An exact match wins; a name that matches several once case is
    ignored matches none.
  - New `MarketInstrumentData::hyperliquid_perp(key, &PerpCoin)` and
    `hyperliquid_spot(key, &SpotPair)` build the instruments to subscribe with, named as the
    venue spells them.
  - The `MarketDataInstrument` path is unchanged, and its limits are now documented: it gets a
    mixed-case or HIP-3 perpetual wrong, and names only PURR/USDC among spot pairs unless given an
    `@{index}` base.
  - New in `rustrade-instrument`: `hyperliquid::Perps` (deserializes from a `meta` response) and
    `PerpCoin`, `SpotPairs::find(base, quote)`, and `hyperliquid::Network` (serialized as
    `"mainnet"`/`"testnet"`). The `rustrade-data`
    `hyperliquid` feature now enables `rustrade-instrument`'s.
  - **Breaking:** `exchange::hyperliquid::SpotMetaResolver`, `resolve_spot_pair`,
    `spot_meta::mainnet_resolver` and `SpotMetaError` are removed in favour of `HyperliquidMeta`.
    The resolver named PURR/USDC `@0`, which is not its coin.
  - **Breaking:** `HyperliquidHistoricalData::new` takes a `Network` instead of `testnet: bool`.

  Closes #495.
- **Alpaca fill recovery and `fetch_trades` could miss fills in the millisecond they read from**
  (`rustrade-execution`). Alpaca's account-activities `after` filter compares at millisecond
  precision, so a read from a time inside a millisecond skipped every later fill in it. Recovery
  reads from the disconnect, so a fill up to 1 ms after a disconnect could be lost. Reads now start
  at the beginning of their first millisecond, and the dedup cache absorbs the fills read twice.
  A read that stops at its page cap resumes from the millisecond of its last fill, since Alpaca
  orders a millisecond's fills by id rather than by time. Closes #485.
- **Alpaca reported a crypto balance under its position symbol, `BTCUSD`** (`rustrade-execution`).
  Alpaca's positions list names a crypto holding by its asset followed by `USD`, not by the pair
  (`BTC/USD`) that orders and fills use. The asset was read as the part before a `/`, so a BTC
  holding was reported as asset `BTCUSD`: an unfiltered `fetch_balances` or `account_snapshot`
  failed to index it, and one filtered by `BTC` left it out. The asset is now read from either
  form, and a symbol in neither form is reported whole with a warning. Closes #497.
- **An ended order reported an unknown fill quantity as zero** (`rustrade-execution`).
  **Breaking:** `Cancelled::filled_quantity` and `Expired::filled_quantity` are now
  `Option<Decimal>`. `None` means the venue did not report how much filled, and it is not zero:
  the order may have partly filled. Until now these cases read as `0`, which a consumer could not
  tell from an order that filled nothing:
  - every Alpaca cancel, whose `DELETE` returns no body;
  - Hyperliquid cancels (perp and spot), whose response carries no fill;
  - an IBKR cancel request's response;
  - a Binance cancel, placement, order listing, or execution report missing or garbling its
    cumulative filled quantity (`executedQty`, `z`), and the same in Alpaca's `filled_qty` and
    IBKR's order status.

  These now report `None`, with a warning where the venue normally sends the figure. A Binance
  `ACK` placement response, which never carries it, still reads as `Open`. To learn an unknown
  fill, read the order's fills from the account stream, or ask the venue with
  `OrderStatusClient::fetch_ended_orders`; the client does not look it up itself. `Filled` is
  unchanged: a filled order filled its whole quantity, which is used when the venue's figure is
  missing. `Open` is unchanged too: a live order's fill only grows, so an unknown one still reads
  as `0`, now with a warning, until the venue reports more. Serialised, an unknown fill is
  `null`; a state serialised before this change still deserialises, its fill as `Some`.
  Closes #475.
- **A late order snapshot re-opened an order the engine had retired** (`rustrade`). **Breaking**
  for code that builds `Orders` as a tuple, `Orders(map)`, or matches it with that pattern: use
  `Orders::new`, which keeps its signature, and `.0`, which is unchanged. The serialised form is
  unchanged. The account stream and an open request's response travel on different connections,
  so the stream can report how an order ended before the response, which carries the order's
  state at placement, arrives. That response, or a stale listing of an order that had just
  ended, found the order untracked and tracked it again as a live order the venue no longer had,
  until a complete account snapshot dropped it. `Orders` now remembers the client order ids of
  the last `MAX_RECENTLY_RETIRED_ORDERS` (64) orders it retired or saw reported ended, per
  instrument, including those `clear()` drops at contract expiry. It ignores an active snapshot
  for one with a `debug!`. A repeated terminal report for one is also logged at `debug!` rather
  than `warn!`, since a venue that reports the end in both the response and the stream sends
  two. A new open request under a remembered id forgets it. The memory is not serialised, and
  `Orders` equality compares the tracked orders only. So a restored engine, or an audit replica
  seeded from a snapshot, starts with no memory. The replica also sees no open requests, so it
  ignores an order under an id reused within the window, where the engine tracks it.
  Closes #471.
- **Binance reported an order that ended in its placement response as open** (`rustrade-execution`).
  `BinanceSpot::open_order` and `BinanceMargin::open_order` read the returned state from
  `executedQty` alone, so an IOC or FOK order that found no liquidity, or partly filled and
  expired the rest (`EXPIRED`), or was expired by self-trade prevention (`EXPIRED_IN_MATCH`), came
  back `Active(Open)` and was held as live for a reconnect to ask about. Both now read the
  response's `status`: `EXPIRED`/`EXPIRED_IN_MATCH` return `Inactive(Expired)` and `CANCELED`
  `Inactive(Cancelled)`, each with what filled, and `REJECTED` returns `OpenFailed`. Neither is
  held as live. A live status, or none (an `ACK` response), reads as before. Binance Spot's
  `FullyFilled` now carries the average price from `cummulativeQuoteQty`, as Margin's did. The
  status mapping is shared with the lookup of how an order ended. Closes #467.
- **Alpaca reported an order that ended in its placement response as open** (`rustrade-execution`).
  `AlpacaClient::open_order` and `open_bracket_order` read the returned state from `filled_qty`
  alone, never from the response's `status`, so an IOC or FOK order that found no liquidity, or
  partly filled and had the rest cancelled (`canceled`, `expired`), or that Alpaca rejected after
  accepting it (`rejected`), came back `Active(Open)` and was held as live for a reconnect to ask
  about. Both now return `Inactive(Cancelled)` or `Inactive(Expired)`, each with what filled
  (`None` when unknown), and `OpenFailed` for `rejected`. Neither is held as live. A live status,
  including `done_for_day`, reads as before, and so does a missing or unknown one, with a warning.
  `FullyFilled` from a placement now carries the response's `filled_avg_price`. The status mapping
  is shared with the lookup of how an order ended. Closes #477.
- **Alpaca retired an order that was only done for the day** (`rustrade-execution`). A
  `done_for_day` event on the account stream was delivered as `OrderCancelled`, so the engine
  dropped an order that Alpaca keeps and works again the next trading day ("will not receive
  further updates until the next trading day"), and any later fill on it matched no order. It is
  now delivered as an `OrderSnapshot` of the order as open, with what it has filled.
- **An order rejected for insufficient balance on Binance stayed in flight forever**
  (`rustrade-execution`, `rustrade`). Binance's error mapping put the *instrument* name where
  `ApiError::BalanceInsufficient` expects an asset. The indexer could not resolve it, so
  `ExecutionManager` discarded the whole open or cancel response ("filtering … response due to
  unrecognised index"). The engine never learned that the request failed, and kept the order
  `OpenInFlight` or `CancelInFlight` for good. In Hedging mode, fills on that instrument that
  matched no order were also held back while it stayed. Binance Spot and Margin opens and cancels
  were affected, and Alpaca's error mapping named `"usd"` whatever the map called it.
  - The indexer no longer fails on what an error names. A response always reaches the engine, and
    each degrade below logs a `warn!` naming what was dropped:
    - `BalanceInsufficient` with an asset the map does not hold keeps its variant, with no asset.
    - `AssetInvalid` and `InstrumentInvalid` with a name it does not hold have no index to carry.
      They become `OrderRejected` (from an order request) or `RequestRejected` (from any other
      request), keeping their own message.
  - Binance reads `-2010` by its message. It is the generic NEW_ORDER_REJECTED code, shared by
    reasons such as "Order would trigger immediately.", and all of them were reported as
    `BalanceInsufficient`. Only a balance message is now; the rest are `OrderRejected`.
  - A response whose own order key the indexer cannot resolve is no longer discarded either: see
    the entry on `ExecutionManager` answering every request.
  - **Breaking:**
    - `ApiError::BalanceInsufficient` is `(Option<AssetKey>, String)`. Binance and Alpaca leave
      the asset `None`, since their rejections do not name it.
    - `AccountEventIndexer::api_error`, `order_error`, `order_state` and `client_error` return
      their value instead of a `Result`.
    - `BalanceInsufficient` displays as "balance insufficient for asset {asset}: {message}", or
      "balance insufficient: {message}" with no asset, instead of "asset {asset} balance
      insufficient: {message}".
- **A market event for an `ExecutionOnly` venue was dropped once every venue was healthy**
  (`rustrade`). `update_from_market_event` returned early while the cached `global` was `Healthy`,
  so a misrouted market event, or a venue with the wrong role, left
  `ConnectivityState::market_data` at `Reconnecting` after convergence and the mistake went
  unseen. It is now recorded as `Healthy` whatever `global()` reads.
- **A simulated CFD round trip needed twice its notional funded** (`rustrade-execution`).
  `SimulatedVenue` debited a CFD fill's full notional in both directions, with no credit path, so a
  strategy that opened a position with its balance could not close it: the close was refused for
  insufficient balance and the run ended holding the position, with no error. The venue now keeps
  a net position per CFD instrument and splits each fill against it. The part that closes the
  position is credited the margin back plus the realised PnL, the rest posts its notional as margin
  (leverage 1, as before), and the fee is charged on the whole quantity. A round trip therefore
  moves the balance by the realised PnL less fees, as the engine's own `Position` books it.
  - A resting CFD order holds only its fill's cost net of what the fill pays back, so an order
    that only reduces holds nothing. It is costed again when it fills, and is **cancelled** if the
    position has moved so far that the account can no longer afford it.
  - `account_snapshot` reports each CFD's position, `Flat` when it holds none, instead of
    `Unreported`, and a CFD position in `initial_state` is where the venue starts. It panics if
    that position has no entry price.
  - Not modelled: funding, financing and liquidation. A short that loses more than its margin pays
    the shortfall.
  - **Breaking:** `AccountState::commit` takes the fill's `credit: Decimal`, paid into the debit's
    asset and zero for spot. A fixture or assertion that relied on a CFD close debiting the
    notional again now sees a credit.
- **Merging more `stream_blocking_iter` streams than Tokio has blocking threads deadlocked**
  (`rustrade-data`). Each stream held a blocking-pool thread for its whole decode, parked while its
  consumer had not drained it. `merge_time_sorted` cannot emit until every input has buffered an
  event, so past `max_blocking_threads` (512 by default) the inputs left without a thread held the
  merge, and so the running decodes, forever, with no error or log. A thread is now held only while
  a chunk is decoded, so any number of these streams can be merged (#231).

- **An option expiring with two possible underlyings settled against whichever came first**
  (`rustrade`). When more than one `Spot` instrument matched an option's underlying base, quote
  and exchange, `process_contract_expiry` logged a warning and settled the open position against
  the first in the instrument map, that is, in declaration order. If the two listings carried
  different last prices, the option settled at the wrong intrinsic value. It now emits
  `ContractExpiryNotSettled` with the new reason
  `ContractExpiryNotSettledReason::AmbiguousUnderlying`, closes no position and leaves
  `expiration_processed` unset; the open orders are still cancelled, as for
  `SettlementPriceUnavailable`. An expiry with no position open needs no price and completes as
  before. A stock split on the same ambiguous identity was already rejected
  (`AmbiguousSplitTarget`). The reason enum is `#[non_exhaustive]`.

- **Mock exchanges kept running after an execution build failed** (`rustrade`).
  `ExecutionBuildFutures::init` spawns the mock exchanges before awaiting the execution managers'
  build futures. When one of those failed, the error was returned and the mock exchanges' tasks
  were left running detached, with nothing able to stop them. They are now aborted first.

- **Two instruments on one exchange could share an exchange-side name** (`rustrade-instrument`).
  Every order, fill and position a venue reports is resolved back to an instrument by its exchange
  and `name_exchange`, but only `name_internal` was checked for uniqueness. A spot and a CFD both
  named `AAPL` on one venue, with distinct internal names, therefore built, and each venue-sourced
  fill went to whichever of the two a lookup reached first, with that instrument's contract size
  and settlement asset. `IndexedInstrumentsBuilder::try_build` and `IndexedInstruments::try_new`
  now return the new `IndexError::DuplicateInstrumentNameExchange` (`build` and `new` panic with
  it). **Breaking:** a programmatic instrument set that shares a `name_exchange` on one exchange
  built before and is now rejected; register each instrument under the name its venue tells it
  apart by (IBKR's `AAPL` and `AAPL.CFD`, say). Instruments built from a `SystemConfig` were not
  affected, since their `name_internal` is derived from `name_exchange`. `IndexError` is
  `#[non_exhaustive]`. Names that differ only in case count as one, since the execution lookup
  ignores case.
  - A collision error now names every field on which the two instruments differ, so two that
    differ only in, say, their underlying no longer read as `BTCUSD (Spot) and BTCUSD (Spot)`.

- **An LSE candle source could not resolve an instrument priced on LSE through a `DataVenue`**
  (`rustrade-data`, feature `lse`). `LseCandleSource::resolve` and `instrument_index_for` matched
  the symbol against each instrument's execution venue and name, so an instrument executed on IBKR
  as `BP` and priced on LSE as `BP.L` failed with `LseError::UnknownInstrument`. They now match the
  data venue and its symbol, falling back to the execution venue's for an instrument with no
  `DataVenue`, which keeps every single-venue setup resolving as before. Two instruments priced
  under one LSE symbol, such as one listing executed on two brokers, now fail with the new
  `LseError::AmbiguousInstrument`, since a candle source feeds a single instrument. `LseError` is
  `#[non_exhaustive]`. The LSE data terms still apply to anything a source retrieves: see
  <https://londonstrategicedge.com/terms>; redistribution is prohibited.
- **An IBKR contract config could contradict the instrument it was keyed to** (`rustrade-execution`,
  feature `ibkr`). Nothing compared a `ContractConfig`'s `security_type` with the kind of the
  instrument named by its `name`, so a contract registered as `STK` for an instrument modelled as
  an option routed that instrument's orders as stock orders. Built through `ExecutionBuilder`,
  `IbkrClient` now fails the build when an entry's `security_type` contradicts its instrument's
  kind (`STK` or `CASH` for spot, `FUT` for a future, `OPT` for an option), and when an entry is
  invalid, such as a `FUT` with no `last_trade_date`, which `connect_sync` finds only once connected.
  Every problem is reported at once. An entry naming no configured instrument is still accepted.
- **A simulated venue could mint an `OrderId` its seeded account state already used**
  (`rustrade-execution`). `SimulatedVenue` counted its order ids from zero whatever its
  `initial_state` held, so an order seeded with id `3` shared it with the fourth order the venue
  minted, and anything keyed on the id alone, such as a position under `OmsMode::Hedging`, merged
  the two. Minted ids now start one past the highest decimal id among the seeded open and
  cancelled orders. A venue seeded with no decimal id counts from zero as before, and
  `order_sequence` still counts the orders booked. `OrderId`'s rustdoc now states that ids are
  unique per venue, not across the venues of a multi-exchange backtest, so the key is
  `(exchange, OrderId)`.

## [0.8.0] - 2026-10-01

### Added

- **Seed open positions into the engine's starting state** (`rustrade`). The engine builds
  positions only from fills, so a position held across a process restart was invisible to it:
  the strategy could not close it, and risk checks did not see it. `EngineStateBuilder::positions`
  and `SystemBuilder::positions` now take `PositionSeed`s (instrument, side, quantity, entry price,
  entry time, and a `PositionId` under `OmsMode::Hedging`). The caller supplies the entry price.
  A seeded position takes its contract size from the instrument and starts with zero unrealised
  PnL; no `Trade` is generated. `PositionSeed::with_fees_enter` records the fees paid to enter,
  in the quote asset, so realised PnL at close is net of them; they default to zero. Seeds are
  also how a backtest starts from an existing portfolio.
  - New `EngineStateBuilder::try_build` returns a `PositionSeedError` for an invalid seed: an
    unknown instrument, a quantity that is not positive, a slot seeded twice, or a slot that does
    not fit the `OmsMode`. `build` keeps its signature and panics on the same errors; a builder
    with no seeds never panics.
  - `SystemBuilder::build` returns the error as the new `BarterError::PositionSeed` variant.
    **Breaking:** `BarterError` is not `#[non_exhaustive]`, so a downstream `match` on it that
    lists every variant needs an arm for this one.
  - `VenuePositionSeeds::from_account_snapshot` builds seeds from the positions a venue reports
    in an account snapshot (Alpaca, IBKR and Hyperliquid perpetuals report them), resolving the
    venue's instrument names through the engine's `IndexedInstruments`. An open position it
    cannot seed is returned in `skipped` with a `VenuePositionSkipReason`: the instrument is not
    one the engine is built with, or the venue reported no entry price. The single-position form
    is `PositionSeed::from_venue_position`. A seed takes the venue's entry price as reported (IBKR
    includes commissions in it, Alpaca does not), no entry fees, and the time the position was
    read as its entry time, since venues report none.

- **`EngineOutput::PositionDrift`: the engine reports where a venue's positions differ from its
  own** (`rustrade`). The engine checks each account snapshot it processes, the one sent when an
  execution link connects and again after every reconnect, against its own positions. For every
  instrument the venue reports as `PositionReport::Flat` or `Open` (see Changed) whose signed
  quantity differs from the engine's net quantity, it logs a warning and emits one
  `PositionDrift`: the instrument, both quantities, and both entry prices for information.
  Nothing is corrected, and entry prices are not compared. An unreported position is never
  compared, so a venue that does not report positions, such as Binance, never drifts. Drift can be
  transient, when a fill reaches the venue's position before its trade reaches the engine.
  - `EngineState::position_drift` runs the same check on any indexed `AccountSnapshot`, for a
    caller that fetches snapshots itself.
  - `PositionManager::quantity_net` gives an instrument's signed net quantity; under
    `OmsMode::Hedging` longs and shorts offset.
  - `UpdateFromAccountOutput` gains a matching `PositionDrift` variant. Both enums are
    `#[non_exhaustive]`.

- **`EngineOutput::ContractExpiryNotSettled`** (`rustrade`), emitted when a `ContractExpiry` does
  not settle its instrument. Its `ContractExpiryNotSettledReason` is `InstrumentNeverExpires` for
  a `Spot`, `Perpetual` or `Cfd` instrument (see Fixed), `SettlementPriceUnavailable` when the
  price settlement needs has not arrived, or `UnknownInstrument` (see Fixed).
  `SettlementPriceUnavailable` was only logged before; the event stays retryable. Both enums are
  `#[non_exhaustive]`, so no downstream `match` breaks.

- **`ApiError::RequestRejected`** (`rustrade-execution`): the venue refused the request itself,
  such as a missing, malformed or out-of-range parameter, as opposed to an order failing a
  business rule (`OrderRejected`). It is not transient, and its message carries the venue's error
  code where there is one. `ApiError` is `#[non_exhaustive]`, so no downstream `match` breaks.

### Changed

- **`InstrumentAccountSnapshot::position` is a `PositionReport`, not an `Option<Position>`**
  (`rustrade-execution`). **Breaking.** `None` used to mean flat, not reported, or held as a
  balance, so a consumer could not tell an instrument the venue holds nothing in from one it says
  nothing about. `PositionReport` is `Unreported` (the default), `Flat`, or `Open(Position)`, and
  only `Flat` and `Open` are claims about the venue's position. A client that reports positions
  now lists every requested instrument whose position it reports, flat ones included:
  - Alpaca: every requested equity and option, `Flat` when Alpaca lists no position for it.
    Requested names now match Alpaca's symbols ignoring case. Crypto pairs, recognised by the `/`
    in `BTC/USD`, are `Unreported`, since their holdings are balances.
  - Hyperliquid perpetuals: every requested perpetual, `Flat` when the user state holds no
    position in it. A size that does not parse is `Unreported`; it used to read as zero.
  - IBKR: a zero quantity is `Flat`, and so is a requested instrument registered with its
    contract ID that IB did not list, but only when the read ended on IB's end-of-listing marker
    (a stale listing's marker does not count) and the ID resolves back to that instrument.
    Otherwise it is left out, with a warning when the listing was incomplete.
  - Binance, Hyperliquid spot and the mock exchange: `Unreported`.

  Replace `position.as_ref()` with `position.open()`; `PositionReport::quantity` gives the signed
  quantity, zero when flat and `None` when unreported. `PositionReport::from_position` reports a
  zero quantity as `Flat`. In JSON the field is `"Flat"` or `{"Open": {...}}`, and absent when
  unreported; a snapshot serialised by an earlier version, with a bare position object there, no
  longer deserialises.

- **`Engine::process_contract_expiry` returns `Vec<EngineOutput>`** (`rustrade`), like
  `process_corporate_action`, instead of `Vec<PositionExited>`. **Breaking** for code that calls
  it directly: closed positions now arrive as `EngineOutput::PositionExit`, and a rejection as
  `EngineOutput::ContractExpiryNotSettled`. Only the return type mentions the two output type
  parameters, so name them unless later code fixes them, usually as the strategy's
  `OnTradingDisabled` and `OnDisconnect` output types:
  `engine.process_contract_expiry::<MyOnTradingDisabled, MyOnDisconnect>(&key)`. Code that only
  sends `EngineEvent::ContractExpiry` is unaffected.

- **Alpaca's USD balance is now cash, not account equity** (`rustrade-execution`, feature
  `alpaca`). **Breaking** for code that reads it: `account_snapshot` and `fetch_balances` report
  `total` as the account's `cash`, and `free` as the lesser of cash and
  `non_marginable_buying_power`, instead of `equity` and buying power (`options_buying_power`,
  else `buying_power`). Equity counts the value of every position, which `account_snapshot` now
  reports one by one (see Fixed), so keeping it would count them twice. Every Alpaca buying power
  figure counts the loan value of held stock, so `free` could exceed `total`; capped at cash it
  cannot. Cash is negative while the account borrows on margin, and then `free` is negative too. A
  short sale's proceeds are credited to cash but not to buying power, so `free` stays below
  `total` while a short is open. This matches IBKR, whose USD `total` is already
  `TotalCashValue`. Code that wants equity can add the positions' value to cash. A missing or
  malformed amount in Alpaca's account or positions response now fails the call instead of
  reading as zero; so does an equity or option position whose side is neither long nor short.

- **Alpaca and Binance pause before a rate limit is hit, not only after a 429**
  (`rustrade-execution`, features `alpaca` and `binance`). Each used to back off only once the
  venue refused a request.
  - Alpaca: once a response reports `X-Ratelimit-Remaining: 0`, every request waits until
    `X-Ratelimit-Reset`, at most a minute, logged at `info`, where a 429 logs at `warn`.
  - Binance: once a response reports at least 90% of the per-minute request-weight limit used,
    REST queries wait for the next minute. Orders and cancels never wait for it, so they can use
    the rest. A reconnect's fill recovery never waits for it either, since a pause could outlast
    its 30 s budget and leave its fills to a later retry, and neither does margin's
    `userListenToken` request, which that recovery depends on. Spot reads the weight used from
    REST and WebSocket API responses, and the limit from WebSocket API responses, falling back to
    Binance's documented 6000.
    Margin reads `x-sapi-used-ip-weight-1m` against the documented `/sapi` IP limit of 12000; the
    per-UID limit is not tracked.

  A query near the limit can now take up to about a minute longer. The rustdoc of `AlpacaClient`,
  `BinanceSpot` and `BinanceMargin` describes each client's limits.

### Fixed

- **Binance fills a reconnect's recovery did not finish were lost** (`rustrade-execution`,
  feature `binance`). After a reconnect, `BinanceSpot` and `BinanceMargin` recover the fills
  missed during the disconnect, within 30 s. An instrument whose query failed or had not finished
  in time was only logged, and its fills were never delivered. Each instrument's gap, from the
  disconnect to just after its recovery began, is now kept until its fills are forwarded. A gap
  not read is retried after 1, 2, 4, 8 and 16 minutes, whether the stream stays connected or
  reconnects in between. A retry reads only the gap, not the fills the stream has delivered
  live since; the few seconds at its end that overlap live delivery are deduplicated. After five
  failed retries the gap is given up and logged at `error`; its fills can still be read with
  `fetch_trades`.

- **Binance spot reopened its WebSocket API session during a rate-limit cooldown**
  (`rustrade-execution`, feature `binance`). An order or cancel with no open session ran a new
  handshake even while REST calls were waiting out a 429, and a handshake Binance refused with
  429 or 418 did not start a cooldown, so the next order tried again at once. Repeated refusals
  risk an IP ban. A handshake is now not attempted during a cooldown, and a refused one starts a
  cooldown. Either way the order or cancel fails with `ApiError::RateLimit`, unsent, instead of
  as a connectivity error. Also, after the first cooldown, every later one logged its start at
  `debug` instead of `warn`.

- **Binance spot's `account_stream` delivered no user-data events at all** (`rustrade-execution`,
  feature `binance`). The stream subscribes through the WebSocket API
  (`userDataStream.subscribe.signature`), which wraps each event as
  `{ "subscriptionId", "event": { "e", .. } }`, and binance-sdk passes that frame on unchanged.
  The converter read the event type from the top level of the frame, found none, and dropped
  every order update, fill, balance update and `eventStreamTerminated` without a log. So a fill
  never reached the engine as a trade, and the stream did not reconnect when Binance ended it.
  Fills recovered over REST after a reconnect, and the order snapshot `open_order` returns, were
  unaffected. The converter now unwraps the envelope, sharing the parsing with Binance margin,
  which already did. A frame that is neither an RPC response nor an event envelope with an `e`
  tag is now logged on both, instead of being dropped silently: at `warn` for the first and every
  1000th after it, counted per venue across the process, and at `trace` otherwise.

- **Binance margin `fetch_trades` and reconnect fill recovery could miss fills more than 24 hours
  back** (`rustrade-execution`, feature `binance`). Binance's margin `myTrades` returns only 24
  hours of trades to a query without `fromId`, but the client sent `startTime` alone and then
  stopped at the first short page. So a lookback longer than a day could read one day's fills
  and silently miss every later one. The client now reads in 23-hour windows, each bounded by
  `startTime` and `endTime`, up to the local clock at the call. From the first window holding a
  trade it pages on by trade id. Each window before the first trade costs one request (weight 10),
  so the cost grows with the lookback: about 32 requests per instrument for 30 days with no
  trades. Spot is unaffected: its `myTrades` returns every trade since a bare `startTime`.

- **Binance spot and margin reported every failed query as a transient connectivity error**
  (`rustrade-execution`, feature `binance`). Apart from recognised auth failures, any failure of
  a non-order REST call became `ClientError::Connectivity`, so `is_transient()` told a caller to
  retry a request the venue would refuse forever, such as one it rejected with `-1127`. This
  affected `account_snapshot`, `fetch_balances`, `fetch_open_orders`, `fetch_trades`, reconnect
  fill recovery, and the margin user-data listen token. Failures are now classified from the
  SDK's typed error, as order calls already were:
  - a venue rejection is `ApiError::RequestRejected`, or `InstrumentInvalid` for `-1121` when the
    request named one instrument, and keeps `Unauthenticated` and `RateLimit` for their codes;
  - HTTP 429/418 is `RateLimit`, and 401 is `Unauthenticated`, now with the Binance code. A 403,
    which Binance documents as its web application firewall limit, is `RateLimit` unless it
    carries an auth code;
  - a request that never completed, a 5xx, Binance's own failure codes (`-1000`, `-1001`,
    `-1006`, `-1007`, `-1008`) and a stale timestamp (`-1021`) stay transient `Connectivity`;
  - a response body that does not fit the SDK's model, and a request that failed before it was
    sent (building it, its URL, signing), are `ClientError::Internal`, since retrying cannot
    change either.

- **A Binance order that failed on the venue's side was reported as definitively rejected**
  (`rustrade-execution`, feature `binance`). When Binance answered an order or cancel with
  `-1000`, `-1001`, `-1006`, `-1007` or `-1008`, the spot and margin clients reported
  `OrderError::Rejected(OrderRejected)`. Binance documents `-1006` and `-1007` as leaving the
  execution status unknown, and gives no assurance for the other three, so such an order may have
  filled while the caller believed it had not. These codes are now `OrderError::Connectivity`,
  like any other failure that leaves the order's status unknown, on both the REST and the
  WebSocket API paths. So is a WebSocket API response with a 5xx status and no error body, which
  was also reported as rejected. Other order-path labels change with it:
  - `-1022` (invalid signature) and `-2014` (malformed API key), and messages worded as an auth
    failure, are `ApiError::Unauthenticated`, as they already were for queries;
  - a 403 is `Unauthenticated` only when it carries an auth code or wording. Otherwise it is
    Binance's web application firewall limit, now `RateLimit`, and the order never reached the
    matching engine. A REST call now backs off and retries a firewall 403 as it does a 429, and
    a throttled WebSocket API order, from a 429, `-1003` or a firewall 403, now backs off the
    shared rate limiter, which it did not before.

- **A `ContractExpiry` for an instrument that never expires closed its positions** (`rustrade`).
  For a `Spot`, `Perpetual` or `Cfd` instrument the engine settled the event as it would a
  future: it closed every open position at the last price and set `expiration_processed`, so the
  instrument could not trade again for the rest of the run. Nothing was logged. The engine now
  rejects the event without touching any state, and emits `EngineOutput::ContractExpiryNotSettled`
  with `ContractExpiryNotSettledReason::InstrumentNeverExpires`.
  - The audit replica marked such an instrument processed when it held no position. It now
    follows the live engine, and it also leaves state alone on a repeated expiry, as the live
    engine does.

- **A `ContractExpiry` or `CorporateAction` naming an unknown instrument panicked the engine**
  (`rustrade`). Both events are built by the caller, and an `InstrumentIndex` the engine was not
  built with, such as one taken from another `IndexedInstruments`, reached a positional lookup
  that panicked, stopping a live engine. The engine now rejects the event without touching any
  state: a `ContractExpiry` with `EngineOutput::ContractExpiryNotSettled`, a `CorporateAction`
  with `EngineOutput::UnsupportedCorporateAction` and its `id` unrecorded, each with a new
  `UnknownInstrument` reason. Both reason enums are `#[non_exhaustive]`, so no downstream `match`
  breaks. The audit replica does the same. New `InstrumentStates::get_index` and `get_index_mut`
  look an index up without panicking. A valid index for the wrong instrument still cannot be
  detected.

- **An order request naming an unknown instrument panicked the engine** (`rustrade`). Requests
  from a `Command::SendOpenRequests` or `SendCancelRequests`, an `AlgoStrategy` or a
  `ClosePositionsStrategy` are built by caller code, and an `InstrumentIndex` the engine was not
  built with panicked it. An open panicked before it was sent. A cancel panicked after it had
  already gone to the venue, so the venue acted on a request the engine never recorded. The
  engine now checks every request before sending it. It rejects one for an unknown instrument
  unsent, reports it in its action output's `errors` as the new
  `RecoverableEngineError::UnknownInstrument`, logs a warning, and keeps running.
  - **Breaking:** new `TracksInstrument` trait, implemented for `EngineState`. The engine's
    `GenerateAlgoOrders` and `ClosePositions` implementations now require it of their `State`, so
    a custom `State` used with them must implement it.
  - **Breaking:** `RecoverableEngineError` is now `#[non_exhaustive]`, so a downstream `match` on
    it needs a wildcard arm.
  - `MarketSnapshotSource::market_snapshot` on `EngineState` returns `None` for an unknown
    instrument instead of panicking.

- **The audit replica left a settled contract expiry out of its tear sheet** (`rustrade`). When a
  `ContractExpiry` closed positions, the live engine added each closed position to the
  instrument's tear sheet, but the replica only removed the position, so its statistics drifted
  from the live engine's after every settled expiry. It now adds each closed position as well.
  The replica's rustdoc now also states that it does not mirror in-flight requests: an order the
  engine has just sent, or a cancel it is waiting on, shows in the replica only once the venue
  answers.

- **Alpaca reported a response it could not decode as a transient connectivity error**
  (`rustrade-execution`, feature `alpaca`). A 2xx response whose body did not fit the expected
  model became `ClientError::Connectivity`, so `is_transient()` told a caller to retry a request
  that returns the same body every time. It is now `ClientError::Internal`, as for Binance, on
  `account_snapshot`, `fetch_balances`, `fetch_open_orders` and `fetch_trades`; a caller that
  matched `Connectivity` for these failures must handle `Internal`. An order whose 2xx response
  does not decode stays `OrderError::Connectivity`: Alpaca accepted it, so it may be live, and its
  status is unknown rather than rejected. Reconcile it through `fetch_open_orders` before
  resubmitting.

- **`Position::is_short` reported a negative zero quantity as short** (`rustrade-execution`).
  `Decimal` keeps a sign on zero, so a `-0` quantity, as from parsing `"-0"`, was short while
  `is_flat` also held. It is now flat only.

- **A timed-out fill recovery did not say whose fills it missed** (`rustrade-execution`, features
  `binance` and `alpaca`). When reconnect fill recovery hit its 30-second limit, the warning
  said only that some fills may be missing. Binance spot and margin now name the instruments
  whose fills were not recovered, because their query failed or had not finished, both on a
  timeout and when recovery ends with failed queries. Alpaca, which recovers every instrument
  with one query, names the requested instruments.

- **Alpaca's `account_snapshot` did not report equity and option positions**
  (`rustrade-execution`, feature `alpaca`). Every `InstrumentAccountSnapshot::position` was
  `None`, so a caller could not see what the account held, or which way. Each equity and option
  holding is now its instrument's `position`: signed quantity (negative for a short, taken from
  Alpaca's `side`), average entry price, and unrealised PnL in USD. An option's entry price is the
  premium per share, as its orders are priced, not per contract. With no instruments requested,
  every instrument holding a position gets a snapshot, as one with an open order already did.
  Crypto holdings stay asset balances, since Alpaca crypto is spot-only. The snapshot now always
  fetches `/v2/positions`, even for a USD-only request.

- **IBKR's `account_snapshot` dropped each position's quantity and average cost**
  (`rustrade-execution`, feature `ibkr`). It listed the instruments holding a position but left
  every `position` as `None`. Each now carries the signed quantity (negative for a short) and the
  entry price: IB's average cost divided by the contract multiplier, so a future or an option is
  quoted as its orders are priced, commissions included. A zero quantity, reported for a position
  closed today, is `PositionReport::Flat` (see Changed). With several accounts, the first account to hold an
  instrument is kept and the others are dropped with a warning, never summed. For each account,
  IB's latest report now wins; the snapshot used to keep the first one, which after a connection
  drop could be a stale reply to an earlier failed call.

## [0.7.0] - 2026-09-30

### Added

- **`collection::pair_seq`, a serde adapter for maps with non-string keys**
  (`rustrade-integration`, feature `collection`). Put `#[serde(with =
  "rustrade_integration::collection::pair_seq")]` on an `IndexMap` field to write it as a sequence
  of `(key, value)` pairs, which JSON reads as `[[key, value], …]`. Insertion order is kept.
  Deserialising rejects a repeated key, naming the positions of both pairs, rather than keeping
  the last one.

- **Massive WebSocket market data through `Streams`, with `MassiveSubscriber` sharing one
  connection per cluster** (`rustrade-data`, feature `massive`). Four connectors, `MassiveStocks`,
  `MassiveCrypto`, `MassiveForex` and `MassiveOptions`, serve `PublicTrades`, `Quotes`,
  `OrderBooksL1` and `Candles` like any other exchange. Forex publishes no trades, so
  `MassiveForex` has no `PublicTrades`. Candles come at `CandleInterval::Sec1` and `Min1` only,
  the two intervals Massive aggregates at; any other is refused before a connection is opened. A
  forex quote carries no sizes, so its amounts are zero, and a forex candle reports no volume,
  because Massive builds it from quote updates. Only crypto trades carry an aggressor side.
  Markets are spelled from the instrument as each cluster's messages spell them: `AAPL`,
  `BTC-USD`, `EUR/USD`, and `O:` plus the OSI symbol. The options connector refuses an instrument
  that is not an option contract. It is untested, because it needs an options subscription. Every
  connector refuses a market holding a comma or whitespace, which would otherwise split into
  extra subscriptions. A `Quotes` side with nothing quoted on it is a zero price, and
  `OrderBooksL1` makes it `None`.

  Massive allows a key a fixed number of connections per cluster, one on an individual plan, and
  past it **closes the older connection** with a `max_connections` status. So every stream a
  subscriber and its clones open on a cluster shares one socket to it. Each channel and market is
  subscribed once, however many streams hold it, and unsubscribed when the last of them is dropped.
  A subscribe returns once Massive has confirmed every subscription by name. Massive refuses one
  with a bare `not authorized` that names nothing, so the error lists what it never confirmed. It
  answers nothing at all for a channel the cluster does not publish, so that case surfaces as the
  subscription timeout, again naming what went unconfirmed. The connection pings every 20 s
  (`connection::KEEPALIVE`) and treats a socket that stays silent since the previous ping as lost.
  A lost or evicted socket ends every stream on it, and they reconnect together on one new socket.
  **Pass clones of one subscriber to every stream on a key**: a subscriber built separately, or
  another process, evicts this one, and the warning logged for the lost connection quotes
  Massive's `max_connections` status. The new public `MassiveServer` trait lets a cluster type of
  your own point elsewhere, such as the legacy `socket.polygon.io` host. This replaces `MassiveLive`;
  see Removed.

  ⚠️ Massive data may not be redistributed. See
  <https://massive.com/legal/market-data-terms-of-service> (§5(c)).

- **`DynamicStreams` serves Massive market data, through `DynamicSubscribers::with_massive`**
  (`rustrade-data`, feature `massive`). The support matrix now accepts the four Massive clusters,
  and `DynamicStreams::init_with` and `init_indexed_multi_exchange_market_stream_with` route them.
  `MassiveStocks` and `MassiveCrypto` with `Spot`, and `MassiveOptions` with `Option`, serve
  `PublicTrades`, `OrderBooksL1` and `Candles`. `MassiveForex` with `Spot` serves `OrderBooksL1`
  and `Candles`, because forex publishes no trades. Candles are accepted at
  `CandleInterval::Sec1` and `Min1` only, and any other interval now fails validation before
  anything is routed. `SubKind::Quotes` is refused, as for Alpaca, because the engine's market data
  carries a top of book rather than a quote. Massive closes the older connection when a key goes
  past its per-cluster cap, so the caller builds one `MassiveSubscriber` and passes it in with
  `DynamicSubscribers::default().with_massive(subscriber)`. Every Massive group takes a clone of
  it, whatever its cluster, kind or batch, so each cluster's groups share one socket. A `Massive*`
  subscription with no subscriber supplied fails with `DataError::SubscriberRequired`, and one in a
  build without the `massive` feature fails with `DataError::FeatureDisabled`. `MassiveOptions` is
  routed on the code path it shares with stocks and has never been run against the real feed,
  which needs an options subscription.

  ⚠️ Massive data may not be redistributed. See
  <https://massive.com/legal/market-data-terms-of-service> (§5(c)).

- **`DynamicStreams` serves Alpaca market data, through `DynamicSubscribers::with_alpaca`**
  (`rustrade-data`, feature `alpaca`). The support matrix now accepts trades and top of book on
  `AlpacaCrypto`, `AlpacaIex` and `AlpacaSip`, and `DynamicStreams::init_with` routes them. Alpaca
  allows an account one market data connection per feed, so the caller builds the subscriber and
  passes it in with `DynamicSubscribers::default().with_alpaca(subscriber)`. Every Alpaca group
  takes a clone of it, whatever its feed, kind or batch, so each feed's groups share one socket. The
  top of book is Alpaca's quote, delivered as `OrderBookL1` through a new
  `StreamSelector<_, OrderBooksL1>` for the Alpaca connectors, which reads the same `quotes`
  channel as `Quotes`. The engine's market data carries a top of book rather than a quote, so
  `SubKind::Quotes` stays with the typed `Streams` builder and `DynamicStreams` refuses it. A side
  Alpaca quotes at a zero price has no quote, and the book leaves it `None`. IEX quotes are IEX's
  own top of book rather than the NBBO. `AlpacaSip` is routed on the code path it shares with IEX
  and has never been run against the real feed, which needs a paid subscription.
  `AlpacaQuoteTransformer` gains a `Kind` parameter, defaulting to `Quotes`, for the event it
  produces.

- **`DynamicStreams` serves London Strategic Edge and Hyperliquid perpetuals, through the new
  `DynamicStreams::init_with` and `DynamicSubscribers`** (`rustrade-data`). The support matrix
  accepted `Lse*` and `HyperliquidPerp` subscriptions, then `DynamicStreams::init` refused every one
  with `DataError::Unsupported`, because it had no route to either connector. Both are routed now.
  London Strategic Edge needs an API key, and it allows a key a single WebSocket, so its subscriber
  is built by the caller and passed in with `DynamicSubscribers::default().with_lse(subscriber)`.
  Every `Lse*` group takes a clone of that one subscriber, whatever its dataset, kind or batch, so
  they all share one connection. A resuming subscriber resumes every one of them. `init` keeps its
  signature and is `init_with` with no subscribers. `init_indexed_multi_exchange_market_stream_with`
  is the indexed counterpart. Two new `DataError` variants cover the cases that used to be reported
  as `Unsupported`: `SubscriberRequired`, for a venue with no subscriber supplied, and
  `FeatureDisabled`, for a venue whose cargo feature (`lse`, `hyperliquid`) the build lacks. A test
  routes every pair the matrix accepts, so the two cannot drift apart again.

  ⚠️ London Strategic Edge data may not be redistributed. See
  <https://londonstrategicedge.com/terms>.

- **London Strategic Edge option prints and option candles, with
  `LseVaultClient::fetch_option_flow` / `collect_option_flow` and `fetch_option_candles` /
  `collect_option_candles`** (`rustrade-data`, feature `lse`). US equity and ETF options: every
  executed print as an `LseOptionPrint` carrying its contract (`ticker`, `underlying`, `kind`,
  `strike`, `expiry`), price, size in contracts, notional premium and the greeks computed at that
  print, including `rho`; and one-minute premium bars as an `LseOptionCandle`, with the print count
  as `trade_count` and greeks **averaged over the minute** rather than sampled at its close. Both
  convert into the engine's `DataKind` events via `into_market_events` on the new
  `ExchangeId::LseOptions`: a print is stamped at the print, a candle at its close so the minute's
  outcome is never visible before it ends.

  **A contract's kind, strike and expiry are read from its OSI ticker, not from the row's separate
  fields.** The served `strike` is a JSON float and has carried noise — `504.99999999999994` on a
  505 strike — which, carried through, spells no OSI symbol, so a subscription built from the
  contract would be rejected. The ticker holds all three exactly, so a contract always spells its
  ticker back. A row whose ticker is not an OSI symbol is an `LseError::Deserialize`.

  **The flow fetch is oldest-first, which the endpoint is not.** `/options/flow` answers
  newest-first, truncates silently at a 5,000-row cap, ignores `offset`, and accepts only
  whole-second bounds, so a range can only be read in windows small enough to come back whole. The
  fetch walks forward in adaptive windows — a full page is treated as a truncated one, halved and
  re-read; a sparse one lets the next window grow — and emits each window in order, holding at most
  one page in memory. A single second too dense for one page is a typed
  `LseError::OptionFlowWindowSaturated` rather than a short tape. Because a full page is the only
  sign of truncation, each fetch first reads the provider's own `max_rows_per_request` from
  `usage()` and treats the smaller of that and `with_page_limit` as a full page — so a page limit
  raised past the provider's cap cannot hide a truncated window. The live canary checks that the
  walk, forced to halve repeatedly, reproduces a single-page read print for print, and that the cap
  `usage()` reports is the one `/options/flow` actually enforces.

  **Recent data is refused, not returned short.** The provider's ingestion lag is variable and
  episodic: a closed window was measured returning zero rows thirty seconds after closing, and
  another holding a fifth of its final count across two consecutive reads, both with a `200`. A
  partial window holds steady, so no amount of polling detects it. A range ending within
  `OPTION_FLOW_SETTLE_MARGIN` (60 s) of now is therefore `LseError::InvalidInput`.

  The endpoint silently ignores parameters it does not recognise — a `ticker` filter returns every
  contract — so there is no per-contract flow fetch (select from the result), and a row outside its
  requested window or underlying fails that window with `LseError::UnexpectedOptionFlowRow` before
  any of it is yielded. Option candles reuse the vault candle pager, whose range semantics the
  options endpoint was measured to share.

  ⚠️ **Greeks on this feed are print-triggered.** They arrive only with a trade, so a contract's
  greeks are as old as its last print and an unheld, untraded contract has none. The provider's
  chain snapshot endpoint, the only continuous alternative, serves stale stored fields and is
  deliberately not wrapped. There are no quotes on these paths, and timestamps are whole-second
  batch stamps: key on the print `id`. Strikes can be fractional on adjusted contracts, so they are
  `Decimal`. Exercise style is not reported and none is claimed.

  A live canary (`lse_options_canary`) is wired into `lse-weekly.yml`. It reads a window days old
  and fails on an empty tape, so a stopped feed cannot pass on nothing.

  ⚠️ Option data is provider data and may not be redistributed or committed as fixtures. See
  <https://londonstrategicedge.com/terms>.

- **Live London Strategic Edge option prints over the WebSocket, with the `LseOptions` connector**
  (`rustrade-data`, feature `lse`). Register option contracts as ordinary `PublicTrades`
  subscriptions, one per contract. The connector spells each as the unpadded OSI symbol the
  provider ticks under (`SPY260930C00700000`), reading the expiry as a UTC date. The provider
  streams options per underlying, so contracts that share an underlying collapse into one
  `subscribe_options`, and the connection's subscription cap (100 when measured) counts
  underlyings, not contracts. Every option tick is a genuine print; none carries a quote, so
  `PublicTrades` is the only kind.

  **The whole chain arrives, and only registered contracts are delivered.** One subscribe streams
  every contract on the underlying, around 45 prints a second on a busy one. Unregistered prints are
  dropped and reported as a per-underlying `info` count every minute, rather than raised one error
  at a time. The set of contracts that trade keeps growing through a session, so a contract that
  starts trading mid-session is missed unless registered up front; the REST print tape carries them
  all.

  Guards run before anything is sent. A contract with no OSI spelling (not an option, or a strike
  with more than three decimal places) fails the batch before a connection is opened. An underlying
  with no options is rejected by the provider by name. A registered contract that does not exist is
  confirmed and stays silent, because the provider does not list its contracts. Options do not
  resume: the provider accepts a `start` on an options subscribe but silently replays nothing, so
  none is requested.

  The WebSocket canary now covers option contracts. Every contract on a slice of the provider's own
  print tape must rebuild to its exact ticker, and the busiest must subscribe. In session, at least
  one must print. Outside the session the print check reports `CANARY_SKIP`, so `lse-weekly.yml`
  now runs inside it, on Tuesday at 15:00 UTC instead of Monday at 07:00, and queues a second run
  rather than letting two hold the key's one connection. New example: `lse_options_stream`.

  ⚠️ Live option prints are provider data and may not be redistributed. See
  <https://londonstrategicedge.com/terms>.

- **Every London Strategic Edge stream on one key now shares one WebSocket**
  (`rustrade-data`, feature `lse`), in the new `lse::connection` module. The provider allows a key
  one connection and refuses a second with `TOO_MANY_CONNECTIONS`, so until now a key could stream
  one `subscribe` batch at a time: one dataset, one kind. Streams opened by one `LseSubscriber` and
  its clones now share a socket owned by a connection task. That covers every dataset, both kinds
  and option chains, across any number of `subscribe` calls. Each stream receives the raw frames
  for its own symbols as an `LseAttachment`. The task reads only the routing key of each frame, so
  each stream's parse is still the only full one.
  - A symbol or underlying the socket already holds is not subscribed again, and one symbol held by
    several streams costs one slot. When the last stream holding a symbol detaches, the task
    unsubscribes it. When the last stream detaches, the socket closes.
  - The subscription cap belongs to the connection. A batch is checked against everything the
    connection would then hold, before anything is sent, and the error says the cap is shared. If
    the provider rejects a subscribe anyway, that batch fails and what it sent is unsubscribed
    again.
  - When the socket drops, every stream on it ends. The first stream to re-attach reconnects and
    re-subscribes everything the lost socket held. A stream keeps its place for `REATTACH_GRACE`
    (30 s) from the loss. Frames for streams that have not re-attached yet are held until then,
    and discarded with a warning if they still have not. They are also discarded, with a warning,
    if the new socket is lost before those streams re-attach; a stream that resumes asks for them
    again on the next reconnect. A stream dropped while no socket was open is forgotten at the
    same deadline, so no later reconnect re-subscribes its symbols. A reconnect that fails does
    not extend the deadline.
  - With resumption on, each resumed symbol gets one replay window, opened at the earliest
    watermark among the streams holding it: the provider ignores `start` on a symbol it already
    streams. Each stream silently drops replayed ticks it had already delivered. Replayed frames go
    only to streams that asked for a window on that symbol.
  - A separately built subscriber for the same key still opens its own connection, and the
    provider's refusal is left visible.
  - The WebSocket canary gains a shared-connection signal. Clones of one subscriber stream three
    crypto batches across both kinds, re-reading symbols the connection already holds, and every
    stream must deliver.

  ⚠️ Data streamed over the connection is provider data and may not be redistributed. See
  <https://londonstrategicedge.com/terms>.

- **`OptionInstrumentMarketData`** (`rustrade`): an `InstrumentDataState` for option contracts that
  wraps `DefaultInstrumentMarketData` and holds the contract's most recent `OptionGreeks` with the
  instant they were stamped. Greeks never contribute a price; marking is delegated unchanged. Nothing
  ages the held value out, and the rustdoc says so: check its stamp against the engine clock before
  treating it as a current risk figure. An update carrying no greek does not overwrite a real one.

- **`OptionGreeks::rho`** (`rustrade-data`). `OptionGreeks` is `#[non_exhaustive]`, so the field is
  additive, and greeks serialised before it existed still deserialise, as `None`. Alpaca published
  rho already and discarded it for want of a field; it is now mapped through. IBKR and Massive
  publish none and report `None`. `has_any_greek` now counts `rho`.

- **`ExchangeId::LseOptions`** (`rustrade-instrument`), appended at the end of the enum so no
  existing index is renumbered. It supports the `Option` instrument kind and one subscription
  kind, `PublicTrades`, served over the WebSocket by the `LseOptions` connector.
  *Note:* `ExchangeId` is not `#[non_exhaustive]`, so downstream exhaustive `match`es need a new arm.

- **`ExchangeId::MassiveStocks`, `MassiveCrypto`, `MassiveForex` and `MassiveOptions`**
  (`rustrade-instrument`), appended at the end of the enum so no existing index is renumbered.
  There is one per Massive WebSocket cluster, because Massive caps connections per cluster, and each
  is served by the connector of the same name. `ExchangeId::Massive` stays, for the REST client.
  *Note:* `ExchangeId` is not `#[non_exhaustive]`, so downstream exhaustive `match`es need new arms.

- **`LseCalendarEvent` and the economic-calendar fetch, with
  `LseDataApiClient::fetch_economic_calendar` and `fetch_economic_calendar_stats`**
  (`rustrade-data`, feature `lse`). The provider's archive of scheduled macroeconomic releases —
  124,896 events across 108 country codes, each carrying the consensus estimate, the previous
  figure and the actual outcome. Added to the existing `LseDataApiClient` rather than a new client,
  since it is the same host as `/bond-yields`.

  🔴 **The feed stopped on 2026-03-24, and that is documented as a limitation rather than a
  footnote.** It was measured frozen to the unit two months of wall-clock apart — `total_events`
  124,896 and `latest` 2026-03-24 on both readings — and confirmed from the other side: any window
  after that date returns `200` with zero events across all 108 countries. The forward-looking use
  case an economic calendar exists for is therefore **not served at all**. What remains is a genuine
  historical archive spanning 2014-12-31 to 2026-03-24, with an `estimate` on 74,843 events, which
  is useful for backtesting and event studies and is what this models. The module rustdoc says so
  first, and `LseCalendarStats::latest` is the live figure rather than a constant so a caller can
  detect a revival.

  Like `/bond-yields`, the endpoint validates nothing: an unknown country, an unknown impact rating,
  a reversed range and a window past the freeze all answer an identical `200 count=0`. So
  `fetch_economic_calendar` takes an `LseCalendarStats` as a **required** argument. But the
  validation it can offer is genuinely weaker, and the difference is documented rather than papered
  over: `/economic-calendar/stats` publishes **no per-country coverage**, only a flat global
  `earliest`/`latest`, while coverage is wildly uneven — 88 of 108 countries hold fewer than 100
  events and `UK` holds 56. An empty result inside the global range is therefore a legitimate answer
  and deliberately **not** an error, because inventing one would mean inventing knowledge the
  provider does not publish.

  Two silent wire traps are closed by construction. A repeated `country` key makes the provider keep
  only the **last** value — `country=US&country=UK` returns the 56 UK events and drops 36,421 US
  ones, with no error — so `LseCalendarQuery` joins with commas, which is a genuine OR, and nothing
  in the API can express the broken form. And `format` defaults to **CSV**, so every request sends
  `format=json` explicitly.

  Field choices are measurements. `event_date` is a `DateTime<Utc>` rather than the `NaiveDate`
  `/bond-yields` uses — the opposite call from its sibling, because every event carries a real time
  of day and 348 distinct ones occur, so a date would destroy intraday ordering. Numerics are
  `Option<Decimal>` via `rust_decimal::serde::str_option`: every numeric arrives as a JSON string,
  all ~462,000 non-null values parse, and negatives are abundant on `change` and
  `change_percentage`. Absence is always `null` and never `""` — the empty-string count is zero for
  every one of the eleven fields across the whole corpus. `impact` is a closed `LseCalendarImpact`
  enum in which **`None` is a literal provider rating carried by 592 events, not an absent value**,
  which is why the field is not an `Option`.

  The stats bounds `earliest`/`latest` are spelled like `event_date`
  (`2014-12-31 23:00:00+00:00`); the provider changed them from a bare `YYYY-MM-DD` without notice.
  `LseCalendarStats::earliest_time`/`latest_time` parse them as instants, and
  `earliest_date`/`latest_date` give their UTC day.

  `UK`-not-`GB` carries over from `/bond-yields`, so `normalise_country` applies the same single
  documented alias — but the vocabularies are **not** the same set: the calendar's 108 codes include
  `EA` and `EU`, which are not countries.

  A live canary (`lse_economic_calendar_canary`) is wired into `lse-weekly.yml` as a fourth REST
  canary. Its assertions are structural so they hold on a frozen feed, and it **records**
  `total_events`/`latest` in the log rather than asserting them — a revival is the outcome we want
  and must not fail the build.

  ⚠️ Calendar events are provider data and may not be redistributed or committed as fixtures. See
  <https://londonstrategicedge.com/terms>.

- **`LseDataApiClient` and the London Strategic Edge bond-yield endpoints** (`rustrade-data`,
  feature `lse`). Daily open/high/low/close sovereign yields for 34 countries — 716,820
  observations at the last measurement — via `fetch_bond_yield_stats` and `fetch_bond_yields`.
  These live on the provider's *second* host, `data-api.londonstrategicedge.com`, because a
  bond-yield symbol has no candle data on the vault at all (`GET /vault/candles?symbol=UK5Y`
  answers `404`). `LseDataApiClient` is a second thin wrapper over the transport introduced
  alongside it, so both hosts share auth, agent, timeouts, redirect policy, rationing and error
  mapping.

  **The stats handle is a required argument to `fetch_bond_yields`, not an option**, because the
  endpoint performs no validation of its own. Measured: an unknown country (`ZZ`), the ISO-3166
  spelling of a country the provider keys differently (`GB`), and a nonsense tenor (`99Y`) each
  answer `200` with `count: 0` — an envelope identical to a genuinely quiet window. Making
  validation unskippable in the type system is the only way a wrong query fails loudly rather than
  returning an empty `Vec`.

  Validation checks the requested window against the **tenor's own** coverage, not merely that the
  `(country, maturity)` pair exists. Membership alone is insufficient: `US 10Y TIPS` and `TR 2Y`
  both exist and both return nothing for 2023–2024, because neither was published before
  2025-07-07. Three typed errors distinguish the three causes a zero-row response otherwise
  conflates — `LseError::UnknownBondYieldCountry`, `UnknownBondYieldMaturity` (carrying the
  country's published tenor list) and `BondYieldRangeOutsideCoverage` (carrying the window that
  does exist).

  ⚠️ **The provider keys the United Kingdom `UK`, not `GB`**, despite naming the column
  `country_iso2`; `GB` is absent from all 34 keys, while the vault's catalog spells the same
  country `GB`. It is the only divergence in the set. `LseBondYieldStats::normalise_country` maps
  it, and every entry point applies the mapping before the request is sent.

  ⚠️ **A tenor is a provider label, not a duration.** Each US TIPS tenor reports the same
  `maturity_days` as its nominal twin (`5Y` and `5Y TIPS` both `1825`), so keying a series on
  `(country, maturity_days)` silently merges a real yield with an inflation-linked one. `maturity`
  identifies the series; `maturity_days` is a derived hint.

  Every field of a row arrives as a JSON **string**, numerics included, so prices decode with
  `rust_decimal::serde::str` — the `rust_decimal::serde::float` helper used by `AlpacaStockSplit`
  expects a JSON number and fails here. The response is **not paged**: a request for one tenor's
  full published history returned all 10,004 rows in a single response, matching what the stats
  endpoint reports, so the fetch returns a `Vec` rather than inventing pagination for a surface
  that has none. The envelope's own `count` is checked against the rows delivered, which is the
  signal a silently introduced page cap would produce.

  A live canary (`lse_bond_yield_canary`, `#[ignore]`d, wired into the weekly drift workflow)
  asserts each of those premises against the real API rather than against a fixture.

  ⚠️ Bond-yield rows are provider data and may not be redistributed or committed as fixtures. See
  <https://londonstrategicedge.com/terms>.

- **`LseCatalogEntry`, the London Strategic Edge catalog record, with
  `LseVaultClient::fetch_catalog`** (`rustrade-data`, feature `lse`). The provider's index of
  everything it publishes — 22,966 entries at the last measurement — as a provider-shaped type in
  the same spirit as `AlpacaStockSplit`, not a provider-agnostic abstraction. Nothing is wired into
  the engine: reference series never stream.

  `LseCatalogEntry::class` separates price datasets from reference series using the provider's own
  `frequency`/`category` pair. The rule is not a heuristic — across all 22,966 entries it classifies
  every row with none left over (15,537 reference / 7,429 price) — so a dataset the provider adds
  later classifies itself with no list here to update.

  Three field choices are measurements rather than taste. `ticks` is `u64` because the largest
  observed count is 96.5% of `u32::MAX` on a tape that is still growing. `frequency` stays the
  provider's own string because the vocabulary is dirty — ten spellings including both `biannually`
  and `bi-annually`, both `quarterly` and `quarter` — so a closed enum over the obvious six values
  would have silently mishandled seven rows; the label also fails to predict observed spacing, so it
  must not be read as a cadence contract. `first_tick`/`last_tick` are parsed on demand rather than
  at decode, so one malformed timestamp surfaces on its own entry instead of failing a whole fetch.

  `LseCatalogEntry::price_dataset` resolves to an `LseDataset` where one exists and returns `None`
  otherwise. `None` does not mean "reference data": `options` is a price dataset with no
  `LseDataset` variant, and it accounts for 3,186 of the 7,429 price entries, so callers pair this
  with `class` rather than reading `None` as a classification. `LseDataset::from_catalog_str`'s
  documented `UnknownDataset` contract is left exactly as it was.

  ⚠️ Catalog contents are provider data and may not be redistributed or committed as fixtures. See
  <https://londonstrategicedge.com/terms>.

### Changed

- **BREAKING (behaviour): building an `IndexedInstruments` rejects two distinct assets on one
  exchange that share an `AssetNameInternal`** (`rustrade-instrument`). The new
  `IndexError::DuplicateAssetNameInternal` covers two assets that differ only in `name_exchange`,
  such as a venue spelling its quote asset `USDT` for one instrument and `usdt.e` for another.
  Since `Asset::new_from_exchange`, and so `SystemConfig`, lowercases `name_exchange` into
  `name_internal`, spellings that differ only in letter case (`USDT` and `usdt`) collide too.
  `try_build` and `try_new` return it, and `build`, `new` and deserialisation fail on it. Such a
  pair survived the de-duplication as two `AssetIndex` slots. Asset lookups and engine asset
  state are keyed on `(exchange, name_internal)` but read by position, so the pair collapsed into
  one entry, and every later index resolved to the wrong asset: balances were attributed to their
  neighbour with no error. The same asset name on two exchanges is still fine.

- **BREAKING: `IndexedInstruments` serialises as the plain list of instruments it indexes, and
  deserialises by building from that list** (`rustrade-instrument`). It derived serde over its
  private index tables, so a payload was loaded as written: it could skip every check
  `try_new` makes (unique `name_internal`, positive `contract_size`), or declare indices that
  disagree with their positions, so that every lookup resolved to the wrong entity. It now
  writes a JSON array of `Instrument<ExchangeId, Asset>` and reads one through `try_new`, so a
  payload that breaks an invariant fails with the same `IndexError`, and no index is ever read
  from input. The old object format no longer loads, so previously serialised output must be
  regenerated. `IndexedInstruments` also implements `TryFrom<Vec<Instrument<ExchangeId, Asset>>>`.

- **BREAKING: `TradingSummary` and `TradingSummaryGenerator` serialise `assets` as a sequence of
  `(key, value)` pairs, and serialise to JSON** (`rustrade`). `assets` is keyed by
  `ExchangeAsset`, a struct, and JSON object keys must be strings, so `serde_json` refused any
  summary or generator with an asset in it. Both fields now use `collection::pair_seq`, the
  format `AssetStates` already used. In a format that accepted struct map keys, such as bincode,
  `assets` changes from a map to a sequence, so a summary or generator saved in such a format by
  an earlier version no longer loads.

- **BREAKING (behaviour): `AssetStates` rejects a repeated `ExchangeAsset` when deserialising**
  (`rustrade`). It previously kept the last pair silently. Its wire format is unchanged: the
  hand-written serde impls are replaced by `collection::pair_seq`.

- **BREAKING: test fixtures are no longer public API** (`rustrade-instrument`, `rustrade`,
  `rustrade-data`). `rustrade_instrument::test_utils` is now behind a new off-by-default
  `test-utils` feature; a crate whose tests use its fixtures enables it under
  `[dev-dependencies]`. `rustrade::test_utils` is compiled only for that crate's own tests, and
  `rustrade_data::test_utils` is removed, since nothing called its one function. The fixtures
  hard-code names and assets and were never meant for use outside tests, yet as public items any
  change to them was a breaking change.

- **BREAKING: `PositionManager::positions` is an `FnvIndexMap`** (`rustrade`), like the other maps
  in `EngineState`, instead of a SipHash-keyed `IndexMap`. Both keep insertion order, so iteration
  is unchanged. Code that names the field's type, or builds a map to assign to it, uses
  `rustrade_integration::collection::FnvIndexMap`.

- **BREAKING: `IndexedInstruments::find_instrument_index` reports a missing instrument as
  `IndexError::InstrumentIndex`** (`rustrade-instrument`). It returned `IndexError::AssetIndex`,
  with a message that said "Asset" and listed the assets, which the lookup never searches. Code
  that matched `IndexError::AssetIndex` from this method matches `IndexError::InstrumentIndex`
  instead. The message now names the exchange and instrument sought, and lists the instruments by
  exchange and internal name.

- **REST clients negotiate and transparently decode gzip** (workspace `reqwest` dependency). The
  workspace now enables reqwest's `gzip` feature, so every `reqwest::Client` the crates build sends
  `Accept-Encoding: gzip` and decompresses gzip-encoded bodies before the caller sees them. That
  covers `rustrade-integration`'s `RestClient::new`, `BinanceHistoricalClient::spot()`/`futures()`,
  the Massive, IBKR Flex and London Strategic Edge REST clients, and both Alpaca clients: market
  data in `rustrade-data` and trading in `rustrade-execution`. Nothing changes at a call site.
  Market data REST responses compress well: an hour of Massive one-second aggregates was measured
  at 380 KB before and 60–82 KB after, with the median fetch going from 1.56 s to 1.13 s; a
  1,000-candle page of Binance one-second klines went from 158 KB to 20–28 KB. Decoding costs about
  0.6 ms per response. The London Strategic Edge export download is the one exception: it asks
  for `Accept-Encoding: identity`, because it resumes with `Range` and verifies a SHA-256 over the
  artifact as stored, and a byte range addresses the encoded body, not the decoded one.
  Cargo feature unification also turns gzip on for any reqwest 0.13 client a downstream crate builds
  in the same build, including one passed in through a `with_client` method; build it with
  `ClientBuilder::gzip(false)` to opt out. No new crates enter the dependency graph: the compression
  crates were already compiled for other dependencies. `binance-sdk`, which decodes gzip itself, is
  on a separate reqwest major and is unaffected.

- **Massive WebSocket clients connect to `socket.massive.com`** (`rustrade-data`, feature
  `massive`). The WebSocket client used to default every market (stocks, crypto, forex, options)
  to the legacy `socket.polygon.io` host, while the REST client already used `api.massive.com`. A
  live probe of the new host found the greeting, authentication, subscribe acknowledgement and tick
  schema identical to the old one. The new connectors use it (`WEBSOCKET_URL_STOCKS` and so on).
  The legacy host is reachable through a `MassiveServer` type of your own.

- **BREAKING: an `AlpacaSubscriber` and its clones share one connection per feed, so one feed can
  stream trades and quotes at once** (`rustrade-data`, feature `alpaca`). Alpaca allows an account
  one market data connection per feed (crypto, IEX and SIP each count separately), and refuses a
  second with `connection limit exceeded`. The subscriber used to open a socket per `subscribe`
  call, and each call carries one kind, so trades and quotes on one feed could not both be
  streamed. Now every stream a subscriber and its clones open on a feed attaches to one socket.
  Each `(channel, symbol)` pair is subscribed once however many streams hold it, and unsubscribed
  when the last of them is dropped. The socket closes when no stream is left. Alpaca's frames mix
  symbols and kinds, so the connection splits each frame and hands every stream only its own
  messages. A stream therefore never decodes another stream's message as an error. When the
  socket is lost, every stream on it ends and they reconnect together on one new socket. Alpaca
  replays nothing, so what it sent while no socket was open is lost. A stream that has not
  re-attached within `REATTACH_GRACE` (30 s) of the loss, including one dropped while no socket was
  open, is forgotten and its pairs released, so it cannot push every later reconnect over the pair
  cap. A subscribe that would take
  the connection past Alpaca's pair cap fails and says the cap is shared. The cap is plan-dependent,
  30 on the free IEX plan as last measured. **Pass clones of one subscriber to every stream on an
  account**: a subscriber built separately opens its own connection, which Alpaca refuses while
  another is open on the feed. The error now says so. Breaking changes: `AlpacaSubscriber`'s
  `Subscriber::Transport` is the new `AlpacaAttachment`; `AlpacaWsStream` is replaced by
  `AlpacaStream`, the type every `StreamSelector` impl now names, an alias of the generic
  `SharedStream` described below; and cloning a subscriber is no
  longer equivalent to building another, because clones share its connections. **An attachment's queue
  is unbounded**: the connection reads one socket for every stream on it and never waits for a
  slow one, so a stream that stops being polled buffers in memory rather than applying back-pressure.
  Symbol spelling moves to a new public `AlpacaServer` trait, with a per-feed `AlpacaSymbolShape`,
  and the `Identifier<AlpacaMarket>` impls become blanket impls over it. The shipped feeds implement
  it and spell every symbol as before. A server type declared outside this crate can now serve
  `Alpaca<Server>` by implementing it. `AlpacaWebSocketSubValidator` and the `alpaca::validator`
  module are removed: the subscriber confirms each subscribe on its shared connection, by coverage
  as before, so the Alpaca connectors' `Connector::SubValidator` is the generic
  `WebSocketSubValidator`, which it never calls.

- **BREAKING: `DynamicStreams::init` bounds its instrument type on the new `DynamicInstrument`
  trait, and fails without connecting anything when a group cannot be routed** (`rustrade-data`).
  The per-connector `Identifier` bounds that `init` listed now sit behind that one trait. It is
  implemented for `MarketDataInstrument`, `Keyed<_, MarketDataInstrument>` and
  `MarketInstrumentData<_>`, so callers passing those types change nothing. A generic caller
  restates `Instrument: DynamicInstrument` instead of the list. `init` now routes every group of
  every batch before it connects any. Before, an unroutable group failed the call only after the
  groups beside it had connected. If a group fails to initialise, `init` now stops every stream that
  did start before it returns the error, where it used to leave them running with no receiver.
  On London Strategic Edge, one of those streams would have kept the key's only connection.

- **BREAKING: the London Strategic Edge and Hyperliquid perpetual market identifiers are blanket
  impls over the new `LseInstrument` and `HyperliquidInstrument` traits** (`rustrade-data`,
  features `lse` and `hyperliquid`). They replace three impls each, one per instrument type, and
  spell every symbol as before. An instrument type declared outside this crate identifies its market
  by implementing the trait.

- **BREAKING: the Alpaca market identifier is one blanket impl over the new `AlpacaInstrument`
  trait, and an exchange-named Alpaca instrument's symbol is uppercased** (`rustrade-data`, feature
  `alpaca`). The trait replaces the three impls, one per instrument type, that the `AlpacaServer`
  blanket impls still needed. A `MarketInstrumentData` instrument's `name_exchange` used to be sent
  as given. Alpaca spells its symbols in uppercase and confirms a subscribe only once its answer
  names each requested symbol exactly, so a lowercase name timed out unconfirmed. It is now
  uppercased, as the symbol reconstructed from a `MarketDataInstrument` always was. Every other
  symbol is spelled as before. An instrument type declared outside this crate identifies its market
  by implementing the trait.

- **BREAKING: `LseTick::bid` and `LseTick::ask` are now `Option<Decimal>`** (`rustrade-data`,
  feature `lse`). Option contracts tick on the same WebSocket frame and publish both sides as
  `null` on every tick, which failed the decode outright. The L1 decoder treats a null side as
  absent, as it already treated a zero one.

- **BREAKING: London Strategic Edge `OrderBooksL1` streams require the new `LseQuoteServer` marker
  trait, and `LseSymbolShape` gains an `OptionContract` variant** (`rustrade-data`, feature `lse`).
  The five quoting datasets implement the trait. The options dataset does not, because it
  publishes no quote, so an L1 subscription on it is a compile error rather than a stream of empty
  books. A server type declared outside this crate must implement `LseQuoteServer` to keep serving
  `OrderBooksL1`.

- **BREAKING: a London Strategic Edge tick is filed under its bare symbol, so no tick allocates
  its key** (`rustrade-data`, feature `lse`). The `SubscriptionId` was `tick|<symbol>`. An option
  contract's symbol is its root plus fifteen characters, so on a root of four or more characters
  (`AAPL`, `GOOGL`) the key passed `SmolStr`'s 23 inline bytes and was heap-allocated on every
  print, including the unregistered prints the stream drops. The channel prefix carried nothing,
  because the provider has one channel. Without it the longest key is 21 bytes. `LseSubscriber`
  now maps subscriptions with the new `LseSubMapper` instead of `WebSocketSubMapper`, and the
  instrument map in its `Subscribed` answer is keyed by the bare symbol. `ExchangeSub::id` still
  spells `tick|<symbol>` for this connector, and no tick arrives under that key.

- **BREAKING: connectivity state is read-only outside `rustrade`** (`ConnectivityStates`,
  `ConnectivityState`). `ConnectivityStates::update_from_account_reconnecting` is crate-private. So
  are the fields `ConnectivityStates::{global, exchanges}` and `ConnectivityState::{market_data,
  account, role}`, and the `connectivity_mut` and `connectivity_index_mut` accessors.
  `EngineState::connectivity` is public. A caller could therefore mark an exchange's account
  connection as reconnecting without arming its instruments for the account resync, which only
  `EngineState::update_from_account_reconnecting` does. The next complete snapshot then could not
  retire an order that ended while the stream was down. A direct field write also left the cached
  `global` health out of step with the venues it summarises. To migrate:
  - Read through the new getters of the same names: `global()`, `exchanges()`, `market_data()`,
    `account()` and `role()`.
  - Report an account disconnect through `EngineState::update_from_account_reconnecting`.
  - Build a `ConnectivityState` with `ConnectivityState::new`.

- **BREAKING: the Hyperliquid clients refuse an order whose client id is not a UUID in
  `ClientOrderId::uuid()` form** (`rustrade-execution`, `HyperliquidClient` and
  `HyperliquidSpotClient`). Hyperliquid names an order by the 16-byte `cloid` it was placed with,
  and only a lowercase, hyphenated UUID comes back from it as the same id; an order placed under any
  other id could never be matched to its own updates. Previously only trigger orders required a
  UUID, and other orders were sent without a `cloid`. `open_order` now answers such a request with
  `OrderError::Rejected` before anything is sent, whatever the order kind. `common::cid_to_cloid`
  returns `None` for every other spelling of a UUID, uppercase or unhyphenated included. To
  migrate, generate Hyperliquid client ids with `ClientOrderId::uuid()`.

- **BREAKING: `InstrumentAccountSnapshot` gains `orders_complete`, a client's statement that its
  `orders` list is every order open at the venue for that instrument** (`rustrade-execution`). A
  snapshot's list could previously miss an open order without saying so: Alpaca drops a notional
  order on conversion, IBKR's list is always empty, and Hyperliquid reports each order under its
  venue `oid` rather than the id it was placed with. So nothing could read an order's absence as
  meaning it was gone. `orders_complete: true` now states that it can, which the engine relies on
  to retire vanished orders (see Fixed). The field is `#[serde(default)]` false, the answer that
  claims nothing, and `ExecutionClient::account_snapshot` now documents what a client must
  guarantee before setting it. Binance Spot and Margin set it per symbol, only when every
  `openOrders` row converted under its own `clientOrderId`; the mock venue sets it always, and
  Hyperliquid and Alpaca per instrument (see the entries below). IBKR sets it `false` until its
  gap above is closed (#371). To migrate, pass the new
  argument to `InstrumentAccountSnapshot::new` after `orders`, or add the field to a struct literal;
  `false` keeps the previous behaviour.

  `InstrumentState` gains `orders_open_at_resync` (`#[serde(default)]`), and
  `EngineState::update_from_account_reconnecting` now handles an account stream's reconnect notice.
  The engine and the audit replica both call it in place of
  `ConnectivityStates::update_from_account_reconnecting`, which it wraps and which is now
  crate-private (see the entry above).

- **BREAKING: `Subscriber` gains an associated `Transport: Send` type, and `Subscribed` is generic
  over it** (`rustrade-data`). `Subscribed<InstrumentKey, Transport = WebSocket>` names what a successful
  subscribe hands the stream, and its `websocket` field is renamed `transport`. Every in-tree
  subscriber sets `type Transport = WebSocket`, so behaviour is unchanged; the standard
  `ExchangeWsStream` initialisation is bounded on `Subscriber<Transport = WebSocket>`. This is the
  seam that lets a subscriber whose streams share one connection hand each stream a view of it
  rather than a socket of its own, for providers that allow a key a single connection. To migrate a
  custom `Subscriber`, add `type Transport = WebSocket;` and construct `Subscribed` with
  `transport:` in place of `websocket:`.

- **BREAKING: `LseSubscriber` hands its streams an `LseAttachment` rather than a socket, and its
  clones share one connection** (`rustrade-data`, feature `lse`). `LseSubscriber::Transport` is
  `LseAttachment`. `LseStream` now reads from the attachment and no longer drives a socket of its
  own. Clones used to open a connection each, and a key allows one, so every clone past the first
  was refused. Clones now share one connection, and building one subscriber and cloning it is the
  intended way to stream several batches on a key. `LseSubscriber::subscribe` now rejects an empty
  batch, where it used to open a connection that never ticked. Its `Subscribed` never carries
  buffered events, because frames go straight to the attachment. A stream that stops being polled
  no longer back-pressures the socket, which must keep being read for the other streams; its frames
  queue in memory until it is polled again or dropped. See the shared-connection entry under Added.

- **BREAKING: `AlpacaStream` and `LseStream` are type aliases of one generic `SharedStream`**
  (`rustrade-data`, features `alpaca`, `lse` or `massive`). The new public module
  `subscriber::shared_stream` holds `SharedStream<Transport, Transformer>`: a single `MarketStream`
  implementation for every provider whose streams share one connection, `MassiveStream` included.
  The transport it reads is one of the providers' attachments, behind the sealed `SharedTransport`
  trait. Anything a stream needs from its attachment while initialising passes through the
  `AttachedTransformer` trait. The London Strategic Edge resume position travels that way, as the
  opaque `LseResume`. Code naming `AlpacaStream<T>` or `LseStream<E, K, Kind>` is unaffected.
  Code that named either as a distinct type, for instance to implement a trait for it, must now
  target `SharedStream`.

- **BREAKING: `Open::id` and `RequestCancel::id` now carry a `VenueOrderId`, which distinguishes an
  order the venue named from one it did not** (`rustrade-execution`). Both fields previously held a
  plain `OrderId`, and that field had come to mean two different things. A venue that accepts an
  order without assigning an identifier of its own — Hyperliquid, for one resting but not yet
  triggered — leaves it addressable only by the client id sent with it, and the Hyperliquid client
  stored that client id in the venue-id field. Nothing marked which kind an `OrderId` held, so the
  cancel path recovered the distinction by parsing: numeric meant a venue oid, UUID-shaped meant a
  client id. Two identifiers told apart by the shape of their text is not a distinction a caller can
  rely on.

  `VenueOrderId::Assigned(OrderId)` and `VenueOrderId::ClientAssigned` now state it outright.
  `VenueOrderId::assigned` yields the venue's identifier or `None`; `is_same_order_as` and
  `contradicts` answer identity without treating two absent identifiers as a match, which plain `==`
  on the old field could not avoid. `RequestCancel::id` is `Option<VenueOrderId>`, keeping three
  cases apart that would otherwise collapse into two: nothing acknowledged yet, cancel by venue
  identifier, and cancel by client id. Hyperliquid's cancel now reads the variant instead of parsing.

  Migration: construct `Open` with `VenueOrderId::Assigned(order_id)` where a venue assigned one,
  and `VenueOrderId::ClientAssigned` where it did not; `From<OrderId>` is available for the common
  case. Replace `open.id == some_order_id` with `open.id.assigned() == Some(&some_order_id)`, and any
  "is this the same order" test with `is_same_order_as` or `contradicts`. `Open` serialises
  differently as a result, so persisted order state from an earlier version will not load. The
  terminal states — `Cancelled`, `Filled` and `Expired` — keep a plain `OrderId`: they are records
  of an order that has ended rather than handles for addressing one, and nothing compares them for
  identity.

- **Successive `Open` states for one order are now ordered by cumulative fill as well as by
  `Open::time_exchange`** (`rustrade`, `rustrade-execution`). The new `Open::is_superseded_by`
  replaces the bare timestamp comparison that `OrderManager::update_from_order_snapshot` used at
  its three merge points. Cumulative fill is append-only for a single venue order, which makes it
  a stronger ordering signal than a timestamp the venue may not supply: an update reporting
  strictly less filled than the tracked state is refused however it is stamped, and one reporting
  strictly more is admitted however it is stamped.

  Two behaviours change as a result. A snapshot stamped earlier than the tracked state but
  reporting more filled is now applied rather than discarded — this is what lets a reconciliation
  fetch pinned to an order's creation time deliver the cumulative it alone holds. And a snapshot
  reporting an order fully filled now retires it even when stamped earlier, because an order the
  venue has once reported complete cannot become live again. Consumers that relied on the tracked
  `time_exchange` never moving backwards should note that adopting an earlier-stamped update
  carries its stamp with it; the state is taken as the venue reported it rather than recombined.

- **The London Strategic Edge candle path now documents two limitations it had been passing on in
  silence** (`rustrade-data`, `rustrade`; `lse` feature; documentation only, no behaviour change).

  **Volume can be wrong by three to four orders of magnitude, in opposite directions.** The module
  documentation already recorded that a majority of sampled one-minute equity bars report `0` in
  minutes that demonstrably had trades. Since 2026-04-27 ETF bars have additionally been reported
  over-stating volume enormously — one `QQQ` minute published at roughly 5,700× that session's
  entire consolidated volume, repeated across `SPY`, `IWM`, `SMH`, `XLE`, `XLF` and `TLT` on every
  trading day sampled over two months — while equity daily totals ran at 24–45% of the
  consolidated tape against 65–80% before the same date. Those bars are structurally valid, so
  neither `fetch_candles` nor any shape check on its output can distinguish them from correct
  ones. `fetch_candles`, the module documentation and both candle examples now say so, and say
  that a volume-derived quantity must be reconciled against a second source before it is trusted.

  **History depth varies per symbol and per dataset, and a range exceeding it is not an error.**
  Equities are stated to reach back to 2004, while an ETF has been reported carrying a first tick
  of 2026-04-27 — about three months of spot. The provider publishes a first tick and a coverage
  span for every catalog entry, but the catalog is on its discovery host and this integration does
  not wrap it, so nothing here can check a requested range against it. A fetch starting before a
  symbol's coverage returns the bars that exist and nothing to indicate the remainder was never
  published, which in a backtest presents as a successful run over a shorter period than the one
  asked for. Both the API documentation and the backtest example now state this and direct callers
  to establish depth per symbol first.

- **The London Strategic Edge HTTP plumbing now lives in one internal transport shared by the
  provider's hosts** (`rustrade-data`; `lse` feature; internal refactor, no public API or behaviour
  change). The auth header, the `User-Agent` their CDN requires, the timeouts, the no-redirect
  policy that keeps the key off a server-named host, the concurrency-and-pacing gate and the
  status-to-error mapping were all defined inside `LseVaultClient`. The provider serves reference
  data from a second host that needs every one of them, so they moved to an `LseHttpCore` that
  takes its base URL from whichever client wraps it; `LseVaultClient` keeps its own base URL and
  page limit and is otherwise a thin wrapper.

  `LseVaultClient`'s public surface, its `Debug` output and its rationing semantics are unchanged —
  a core is still one ration pool shared by clones, so two clients still ration independently. The
  `User-Agent` requirement is now documented as measured on both hosts rather than on the vault
  alone: each answers a request carrying the default agent of a common HTTP client with `403`
  `error code: 1010` at the edge, before it reaches the API. The one observable difference is a
  `debug`-level log line, which reads `lse response received` in place of `vault response
  received` now that it is emitted for either host.

  Reading `LSE_API_KEY` is now shared too. The REST clients and the WebSocket connector had
  separate copies of the variable name and of the redaction that keeps a mis-encoded key out of
  the error message — `VarError`'s non-UTF-8 arm embeds the raw value, so interpolating it would
  put essentially the whole key into a string callers log. They now read through one helper and
  wrap its failure in their own error type, so that redaction has a single definition and cannot
  drift between the two surfaces. The messages themselves are unchanged.

- **IBKR orders and account reads fail fast across a TWS disconnect, and reject malformed order
  frames** (`rustrade-execution`, feature `ibkr`; `ibapi` 4.1.0 → 4.2.0). While `ibapi`'s transport
  is reconnecting, `open_order` and `cancel_order` are refused at once instead of being written to
  the socket being replaced. A single order or cancel refused this way never reached TWS, so it is
  reported as `OrderError::Connectivity`, which is transient, rather than as a venue rejection.
  An `ibapi` `Shutdown` or `ConnectionFailed` error is non-transient; a send on a permanently
  shut-down client is still refused with `ConnectionReset` and reads as transient. A placement
  still waiting for its first status when the socket drops is no longer reported as rejected
  either. TWS may already hold it, so it comes back open with its order id still tracked, as when
  the status wait times out, and `fetch_open_orders` can resolve it. A bracket order whose
  rollback cancels cannot be sent now names those order ids in its error and logs them; before,
  the failed cancels were discarded. `fetch_open_orders` and `fetch_trades` now fail on an order frame
  missing its action, or an order or execution frame missing a required part, where `ibapi` used
  to hand back a default-built order that read as a buy; the account stream ends on such a frame.
  Wire encoding of every order this crate builds is unchanged.

- **BREAKING (behaviour): a failed IBKR bracket order returns legs of unknown fate as `Open`**
  (`rustrade-execution`, feature `ibkr`). `IbkrClient::open_bracket_order` still cancels every
  sent leg when placement fails. But a leg that reported no status, or was accepted and then its
  rollback cancel could not be sent, may still be live or held at TWS. Such a leg now comes back `Open` with zero fill,
  and its order id stays tracked so the account stream reports how it ends, as for a no-status
  single order. The other legs, including any IB rejected, come back `Inactive` with the error,
  as before. Previously all
  three legs were always `Inactive` and untracked, so later events for a leg that was in fact live
  were dropped. A failed bracket can therefore return a mix of `Open` and `Inactive` legs, and
  `BracketOrderClient::open_bracket_order`'s rustdoc now states this exception to its
  all-or-nothing contract.

- **The IBKR client now documents that `fetch_open_orders` is unreliable on `ibapi` 4.2.0**
  (`rustrade-execution`, feature `ibkr`; documentation only, no behaviour change). `ibapi` 4.2.0
  answers open-orders and positions requests from one queue per request type. Every call reads
  from it and nothing clears it between calls, so a call can read what was meant for another.
  Order updates received since the previous call are read as part of `fetch_open_orders`' result,
  which can therefore report an order that has since filled or been cancelled as open. Each
  connection drop makes three `fetch_open_orders` calls fail and adds three calls of lag that never
  clears: after the first drop, every call returns the reply to the call three before it.
  `account_snapshot` fails twice after a drop, then recovers. `ibapi` also keeps a copy of every
  order update in two queues this client never reads, for the life of the client; its own reconnect
  does not clear them. The module, `fetch_open_orders`, `account_snapshot` and `account_stream` rustdoc
  now say so. The comments claiming `ibapi` never routes `PositionEnd` are corrected: it arrives,
  but positions is a live subscription, and reading until quiet is what drains replies left over
  from failed calls. Fixed upstream after 4.2.0 by
  [rust-ibapi#836](https://github.com/wboayue/rust-ibapi/pull/836). The fix reaches this client
  with the first `ibapi` release that includes it.

### Removed

- **BREAKING: `MassiveLive`, `ChannelType` and `massive::Market`** (`rustrade-data`, feature
  `massive`). Massive's WebSocket is now served through `Streams` by the new connectors and
  `MassiveSubscriber` (see Added). They share one connection per cluster, confirm every
  subscription by name, ping, and reconnect. `MassiveLive` opened a socket per client and
  subscribed channels that do not exist (see Fixed). To migrate, build one
  `MassiveSubscriber::from_env()?` and subscribe to `(MassiveCrypto::default(), "btc", "usd",
  MarketDataInstrumentKind::Spot, PublicTrades)` and the like through `Streams::builder()`, passing
  a clone of the subscriber to every stream. `MassiveError::Disconnected` and
  `From<tungstenite::Error> for MassiveError`, which only `MassiveLive` produced, are removed too.
  The `massive` feature no longer enables `tokio-tungstenite` with `native-tls`. WebSockets go
  through `rustrade-integration`, over rustls, like every other connector.

### Fixed

- **The IBKR account stream recovers fills sent while `ibapi` was reconnecting** (#402,
  `rustrade-execution`, feature `ibkr`). `ibapi` reconnects its socket to TWS/Gateway by itself,
  and `account_stream` stayed open across that without noticing. It ended with no error and
  emitted no `StreamTerminated`, and everything TWS sent while the socket was down was lost
  silently. The stream now watches `ibapi`'s notices and connection state. When delivery is
  restored, after `ibapi`'s reconnect notice or TWS's 1101/1102 following a 1100, it asks TWS for
  the day's executions and emits those from the gap as `Trade` events, with their commissions.
  Trades pass through a 10k LRU dedup cache, so none is delivered twice. If recovery fails three
  times for a reason other than another drop, the stream ends with `StreamTerminated` rather than
  stay open with a gap. It also ends with `StreamTerminated` when the client shuts down for good,
  because `ibapi` gave up reconnecting or `IbkrClient::disconnect` was called. `ibapi` never ends
  the order update subscription, so the stream used to stay open and silent then, and
  `disconnect`'s rustdoc wrongly promised errors on it. Order lifecycle events from the gap are still not recovered (#370), so
  reconcile with `fetch_open_orders` after a reconnect. The module rustdoc said the client had
  "no auto-reconnect" and that a drop would show on the account stream as an error or EOF. Both
  were wrong, and the docs now describe `ibapi`'s reconnect and what remains the caller's job. A
  side fix: `ibapi` copies every execution it receives to the account stream, including those
  answering an executions request, so each `fetch_trades` call could replay the day's fills onto a
  live stream. The stream now skips executions that answer a request.

- **An ended IBKR account stream releases `ibapi`'s order-update slot on the next TWS event**
  (`rustrade-execution`, feature `ibkr`). The stream can end because the consumer dropped it or
  because fill recovery gave up. Afterwards, its reader thread noticed only when it next had
  something to forward: a status update for an order this client placed, or a completed fill.
  Until then it held `ibapi`'s single order-update subscription, so another `account_stream` call
  on the client failed, possibly for a long time when this client had nothing in flight. The
  reader now checks on every order-update event it receives, so the first event after the stream
  ends releases the slot. The `account_stream` rustdoc also no longer suggests disconnecting to release a stalled
  reader: `ibapi` does not end the subscription on shutdown (wboayue/rust-ibapi#871), so that does
  not work.

- **Massive WebSocket channels and symbols that `MassiveLive` got wrong in 0.6.0** (`rustrade-data`,
  feature `massive`). These are fixed by the connectors that replace it; if you consumed its
  output, check what you stored.
  - A per-second crypto or forex aggregate subscribed `XA` or `CA`, which are the **per-minute**
    channels, so one-minute bars arrived labelled as one-second bars. The per-second channels are
    `XAS` and `CAS`.
  - A per-minute crypto or forex aggregate subscribed `XAM` or `CAM`, which do not exist. Massive
    answers nothing for a channel it does not publish, so the stream stayed silent.
  - Forex was documented, and subscribed, as `EUR-USD`. Massive accepts that spelling, but its
    messages say `EUR/USD`. The connectors subscribe with the slash.
  - Subscription validation passed on the first `success` status in the answer, so a subscribe
    that Massive partly refused with `not authorized` counted as a success. Every subscription must
    now be confirmed by name.
  - Stock and option trades were given a side from trade conditions `1` and `2`. Those codes mean
    sell and buy only on crypto; on stocks and options they are unrelated conditions. Stock and
    option trades now have no side.

- **The `lse_market_data` example no longer opens three connections on a key that holds one**
  (`rustrade-data`, feature `lse`). It subscribed two datasets and a second subscription kind, each
  on a connection of its own. A free key allows one concurrent connection, so the second and third
  were refused with `TOO_MANY_CONNECTIONS`. The same three batches now share one connection. The
  `WEBSOCKET_URL` rustdoc claimed eight concurrent connections were served. It now states the
  one-connection limit, and how every stream opened by a subscriber and its clones shares that
  connection.

- **The Alpaca account snapshot no longer leaves out an open order silently, and declares its
  order lists complete** (#369, `rustrade-execution`). The snapshot and `fetch_open_orders` dropped
  an open order they could not represent without a trace. That is a notional order, placed by
  dollar value so its `qty` is null, which this client never places but the Alpaca dashboard can,
  or one whose side, quantity or kind does not parse. Such an order is now logged at `warn`. Its
  instrument's `orders_complete` is `false`, and so is the entry of an instrument whose only open
  order it is, which is now listed rather than missing. Every other instrument's list is declared
  complete, so the engine retires an Alpaca order that ended while the account stream was down.
  That holds because the open-order list is unpaged: a response at Alpaca's 500-order cap already
  fails the snapshot with `TruncatedSnapshot`. It also holds because every order is listed under
  the client order id the order stream reports it under: the one it was placed with, or the one
  Alpaca assigns to a bracket's take-profit and stop-loss legs.

- **Hyperliquid reports each order under the client id it was placed with** (#368,
  `rustrade-execution`). The account snapshot and `fetch_open_orders` reported every open order
  under its venue `oid`, because the SDK's type for the `openOrders` response drops the `cloid`
  the venue sends. Order updates on the account stream reported the `cloid` as the venue echoes it,
  `0x` and 32 hex digits, which is not the id the order was placed with either. So no order state
  reached the order the engine tracked: each snapshot inserted a duplicate of every open order,
  keyed by its `oid` and owned by `StrategyId::unknown()`, while the tracked order was never
  advanced by a partial fill or retired when cancelled. Both paths now turn the `cloid` back into
  the id the order was placed with; an order placed without one, such as from the web app, is
  still reported under its `oid`. Open orders now also carry their filled quantity, from the
  `origSz` the SDK type dropped.

  With every order identifiable, the account snapshot declares its order list complete
  (`orders_complete`), so the engine retires an order that ended while the account stream was
  down. The snapshot now has an entry for every requested instrument, open orders or not, so that
  covers the instrument whose last order ended. An order that does not convert is logged at `warn`
  and leaves its instrument's list incomplete, rather than being left out silently.

- **Hyperliquid order updates that end an order for a stated reason now end it**
  (`rustrade-execution`). Only `open`, `filled` and `canceled` were recognised. Every other status
  Hyperliquid sends, such as `marginCanceled`, `selfTradeCanceled`, `reduceOnlyCanceled`,
  `scheduledCancel` and the `…Rejected` family, was logged and dropped, leaving the order tracked
  as open. A status ending in `Canceled` now cancels the order, one ending in `Rejected` rejects
  it, and `triggered` keeps a trigger order open until its own ending arrives.

- **The London Strategic Edge canaries no longer print provider data when they fail**
  (`rustrade-data` tests). `lse-weekly.yml` runs them with `--nocapture` in a public repository,
  so their failure messages are published in the workflow log. Three put provider data there:
  - the bond-yield canary's OHLC checks printed a row's yields;
  - the economic-calendar canary's checks debug-printed a whole event, readings included;
  - the WebSocket canary's stream-error line printed a decode failure's raw frame.

  Each now names the row, event or field that failed and nothing else. The frame cut is pinned by
  an ordinary test, so a change to the error's wording fails CI rather than leaking a frame. LSE
  data may not be redistributed; see <https://londonstrategicedge.com/terms>.

- **The engine retires an order that a complete account snapshot no longer lists** (`rustrade`).
  A snapshot applied only the orders it listed, and `ExecutionManager` re-reads one on every
  account-stream reconnect. So an order that filled, was cancelled or expired while the stream was
  down stayed active in `Orders` indefinitely, and a strategy could go on treating it as working
  liquidity. The snapshot a reconnect produces now retires each tracked `Open` order that its
  instrument's list leaves out, when the client declares that list complete, and logs each
  retirement at `warn`. Absence cannot say how an order ended, so the order's fill is left to the
  fill path, and a late fill still routes to its position.

  Only an order that was already `Open` when the reconnect began is eligible. The venue is re-read
  while order requests are still being answered, so an order accepted just after the read can
  reach the engine as `Open` before the snapshot that cannot list it; the engine records which
  orders were `Open` at the reconnect notice and leaves every other order alone. An order in flight
  is never retired, since its request's answer settles it, and neither is anything in a snapshot
  that does not declare its list complete, including the one that starts a run. An order is retired
  only when its venue order id proves it is the order recorded, so a client id reused for a new
  order before the snapshot arrives keeps the new order, and so does an order the venue never
  assigned an id. Each order kept that way is logged at `warn` too, since it may be gone. (#364)

- **A Binance fill recovered after a disconnect now advances its order** (`rustrade-execution`,
  feature `binance`; Spot and Margin). Recovery reads missed fills from REST `myTrades`, which
  reports executions only, so a recovered `Trade` carried no `order_filled_quantity`. It moved the
  position and left the order's `filled_quantity` where it stood before the gap, while the same
  fill arriving live over the WebSocket advanced it. Recovery now reads each recovered order's
  executions from its first (`myTrades` by `orderId`, one extra request per order, up to four
  orders at a time per instrument) and sets the cumulative as of each fill, the same figure the
  WebSocket reports as `z`. An order that fills completely during an outage is therefore retired
  by its recovered fills.

  The lookups have their own budget, half of the 30-second recovery timeout, so they never cost a
  fill. A fill whose order was not looked up in time, or whose lookup failed or came back unusable,
  goes out with `order_filled_quantity: None` as before, logged at `warn`. Alpaca's recovery
  already carried the cumulative (activity `cum_qty`). Order cancellations during an outage are
  still not recovered; see #364 for the engine side of reconciling them.

- **A Binance REST order that is no longer live can no longer become an `Open` order**
  (`rustrade-execution`, feature `binance`; Spot and Margin). The shared open-order converter read
  every field but the order's status, so it treated any row it was given as resting. The two
  `openOrders` call sites only ever serve live orders, but the converter also accepts Spot
  `allOrders` rows, where a cancelled order that had partly filled would have converted to `Open`
  with quantity remaining and rested in engine state indefinitely. The converter now admits only
  `NEW`, `PARTIALLY_FILLED` and `PENDING_NEW` (an order-list leg waiting on its working order), and
  drops any other or missing status with a `warn`, matching the guard the `executionReport` path
  already applies. (#329)

- **An IBKR market-depth RESET no longer leaves a silently stale order book** (`rustrade-data`,
  feature `ibkr`). IB sends notice 317, *"Market depth data has been RESET"*, when TWS discards the
  book on its side; every level held locally is stale from that moment. `ibapi` 4.1.0 reclassified
  317 from an error to a data advisory, which is the correct reading — but the depth loop consumed
  the subscription through `iter_data()`, and that iterator drops notices. The reset therefore
  became invisible, and `DepthAggregator` went on applying updates to a book the venue had already
  thrown away. Before 4.1.0 the same notice ended the stream, so the book was rebuilt by accident
  rather than by design.

  The loop now reads the subscription through `iter()` and handles the notice. `DepthAggregator`
  gains `on_venue_reset`, which empties both sides and returns the emptied snapshot so it is
  forwarded immediately rather than after the next depth row — the window in between is exactly
  when a consumer would still be holding levels that no longer exist. It advances the sequence
  counter instead of resetting it, which `clear` does and which would have been wrong here: a
  consumer ordering by sequence reads a book renumbered to 0 as older than the stale one it
  replaces, and keeps the stale one. Notice 316 (*"HALTED"*) remains terminal and is unchanged.

  A book that looks live and is not is worse than no book, so this is a correctness fix rather than
  a robustness one. It is unit-tested; confirming it end to end needs a live level-2 subscription
  that receives a reset, which CI does not run.

  `IB_MARKET_DEPTH_RESET_CODE` is exported alongside it: `DepthAggregator` is public, so a caller
  driving one from their own subscription loop needs the code that triggers `on_venue_reset`.
  `ibapi` names no constant for it, exposing only membership in `DATA_ADVISORY_CODES`.


- **An out-of-sequence order snapshot can no longer rewind an order's state at a venue that
  reports no timestamp of its own** (`rustrade`). IBKR's `orderStatus` callback carries no
  timestamp field, so the client stamps `Utc::now()` as it processes each one. Those stamps record
  arrival rather than the venue's own sequence and rise monotonically, so ordering on the stamp
  alone admitted every snapshot and left the venue with last-writer-wins: a snapshot that overtook
  a newer one in flight silently overwrote newer state with older, including the order's cumulative
  filled quantity. Ordering now also rests on that cumulative, which is append-only for one venue
  order, so the overtaken snapshot is recognised as out of sequence and refused. This is a
  venue-independent change to engine state, not an IBKR one; IBKR is where the absence of a usable
  timestamp made it load-bearing.

- **An order snapshot is no longer applied to a tracked order it does not belong to** (`rustrade`).
  `OrderManager::update_from_order_snapshot` resolves a snapshot to a tracked order by
  `ClientOrderId` and nothing else, so two exchange orders sharing one client id occupy the same
  slot. `Orders::update_from_fill` had long refused a fill whose venue identifier disagreed with the
  order it would advance; the snapshot path, which writes the order's price, quantity, kind, time in
  force and cumulative fill and can retire it outright, had no equivalent check. The three arms that
  merge an incoming `Open` into a state the venue has already named now refuse an update that names
  a different venue order, and report it. The test is for contradiction rather than inequality: an
  order the venue has not yet named carries nothing to disagree with, and must still be able to
  adopt the identifier a later snapshot brings — refusing that would strand such an order on its
  placeholder for the rest of its life, never learning its venue identifier and never learning its
  fills.

- **A Binance Margin fill now advances its order** (`rustrade-execution`, `binance` feature). A
  Binance `executionReport` of type `TRADE` carries two facts: the execution print (`l`/`L`) and
  the order's new cumulative filled quantity (`z`). The margin client emitted only the first, and
  an execution on its own never moves an order — `Orders::update_from_fill` writes
  `Open::filled_quantity` and does nothing at all when the order is not already tracked, which is
  the case for an order placed out of band, after an engine restart mid-order, or for a fill
  arriving inside the documented subscribe/listener race. A margin `TRADE` now emits the paired
  `OrderSnapshot` alongside the `Trade`, as Binance Spot has since 0.6.0, unless the report's own
  order status (`X`) says the order is no longer working — emitting one then would resurrect an
  order the engine has already retired. The snapshot is stamped with the execution's transaction
  time (`T`), which is also what gives the engine's staleness gate an ordering key on the margin
  WebSocket path.

- **Binance Spot and Margin now share one `executionReport` converter** (`rustrade-execution`,
  `binance` feature). The margin client carried a hand-maintained copy of spot's WebSocket
  user-data converter, and the fix above is the third correction to reach spot and not margin. The
  new `BinanceExecutionReportFields` trait names the eighteen fields the conversion reads — they
  are identical in name and type across `spot::websocket_api::ExecutionReport` and
  `margin_trading::websocket_streams::ExecutionReport`, even though the structs around them are
  not (55 fields against 50, with eight sharing a name while differing in type) — and a single
  converter parameterised by `ExchangeId` now serves both clients. This mirrors
  `BinanceOrderFields` on the REST path. No public API changes; diagnostics from this path now
  carry the venue as a structured `exchange` field rather than a hard-coded message prefix.

- **A Binance Margin REST order snapshot is now stamped with when the order last changed, not when
  it was created** (`rustrade-execution`, `binance` feature). The engine orders an order's states by
  `Open::time_exchange` and discards any snapshot no newer than the state it already tracks. Margin
  stamped every snapshot with the venue's creation time, which is identical across every snapshot of
  one order, so margin had no usable ordering key: reconciliation snapshots compared equal and were
  applied in whatever order they arrived, and any snapshot would be discarded outright as soon as
  something advanced the order past creation — precisely the partially filled orders a reconciliation
  fetch exists to repair. The converter now prefers the venue's `updateTime`, falling back to
  creation time only where the venue omits it. Binance Spot has behaved this way since 0.6.0.

- **Binance Spot and Margin now share one REST order-response converter** (`rustrade-execution`,
  `binance` feature). The margin client carried a hand-maintained copy of the spot converter, and
  the fix above is the second correction that reached spot and not margin. The `BinanceOrderFields`
  trait, which names the eleven fields the conversion reads, now covers the margin open-orders
  response alongside both spot responses, and the single converter is parameterised by `ExchangeId`.
  Those eleven fields are identical in name and type across all three SDK types even though the
  structs around them are not, so naming the read subset is what makes one converter safe to share.
  No public API changes; diagnostics from this path now carry the venue as a structured `exchange`
  field rather than a hard-coded message prefix.

- **The London Strategic Edge vault canary no longer races the provider's concurrency cap**
  (`rustrade-data`, `lse` feature). The vault permits two concurrent requests and
  `LseVaultClient` never retries a `429` by design, so running the canary's four tests in
  parallel — the harness default — could put three requests in flight and fail whichever test
  lost the race with `LseError::RateLimited`. The failure was indistinguishable from the
  provider-side drift the canary exists to detect. The tests are now `#[serial]`, matching the
  Alpaca and Massive live tests, which holds the binary to one in-flight request. Test-only; no
  library behaviour changes.

- **The London Strategic Edge WebSocket canary could not be run as a file, and now runs weekly**
  (`rustrade-data`, `lse` feature). The provider permits **one** WebSocket connection per API key
  and answers a second with `TOO_MANY_CONNECTIONS`. Rust's harness runs a file's tests in
  parallel and four of these five open a socket, so running the file exactly as its own
  documentation prescribes failed four tests inside their `expect`, before any assertion — while
  the one that won the race passed. The tests are now `#[serial]`, matching the vault canary and
  the Massive WebSocket tests, which holds the binary to one socket at a time; the full file now
  passes in about seventy seconds.

  The canary was also wired into the weekly live-API workflow, which until now ran only the vault
  and export canaries — so this surface had never been scheduled at all, independently of that
  workflow's own reachability. The job's timeout rises to thirty minutes, since serialised tests
  sum their timeouts rather than overlapping them.

- **The London Strategic Edge WebSocket canary no longer reports green on a throttled stream**
  (`rustrade-data`, `lse` feature). It asserted that every subscribed symbol delivers a tick, that
  each tick's decoded instant is plausible, and that no frame failed to decode — none of which a
  throttled connection violates. A session serving a couple of percent of its normal tick rate,
  with the socket up and no error frame, satisfies all three: every symbol still delivers, and
  every timestamp on what arrives is genuinely fresh. A new test counts ticks over a fixed window
  on the continuously-traded crypto tape and fails below a floor set more than an order of
  magnitude beneath the slowest rate ever measured on that feed.

  The floor is held against crypto alone, and the canary's documentation now says so outright. On
  a venue that keeps market hours the same low count is produced by a shut market and by a
  throttled feed alike, so a floor there would fail for a closure and would end up muted, taking
  the signal with it. A passing run therefore reports that the crypto tape is flowing and says
  nothing about throughput on the equities, ETF, FX and CFD venues, which stay covered only
  against a subscription that never ticks and a frame that cannot be read. Test-only; no library
  behaviour changes.

### Security

- **The Binance execution clients now document that `binance-sdk` logs request credentials at
  `DEBUG`** (`rustrade-execution`, feature `binance`). The SDK's WebSocket API client logs every
  request it sends at `DEBUG`, after signing. For `BinanceSpot` that is every order placement and
  cancellation and the user-data subscription, each carrying the account's API key and the
  request's signature. For `BinanceMargin` it is the user-data subscription, carrying the listen
  token. The API secret and private key are never logged. This library installs no subscriber, so
  the fix belongs in the application's filter. The `binance` module rustdoc now explains the
  exposure and gives an `EnvFilter` recipe: seed a `binance_sdk=info` directive before the user's
  own, so a bare `RUST_LOG=debug` cannot lift it while an explicit `binance_sdk=debug` still can.

- **The dead `RUSTSEC-2024-0436` (`paste`) suppression has been dropped from `deny.toml` and the
  CI audit job's ignore list.** `paste` left the graph when `parquet` moved to 59.2.0; it appears
  zero times in `Cargo.lock`, so the entry has been suppressing an advisory for a crate the build
  no longer contains. Its justification had gone stale on both counts — it still read *"Transitive
  via parquet 59.1.0 (latest)"* while the manifest is on 60.0.0.

  Removing it is bookkeeping, not a behaviour change: an ignore for an absent crate can never fire,
  so no advisory becomes newly visible and no gate becomes newly strict. It is removed because a
  suppression list is only readable as a list of accepted risks if every line on it is a risk that
  still exists. The two lists stay synchronised at ten ids each, which is the property the CI job's
  *"Synced with deny.toml"* comment asserts.

  The neighbouring `rkyv` (`RUSTSEC-2026-0235`) entry is deliberately kept: unlike `paste` it is
  still in `Cargo.lock`, as an unenabled optional dependency of `rust_decimal` that the build never
  compiles but the feature-agnostic lockfile still records.

## [0.6.0] - 2026-09-18

### Added

- **An unroutable Hedging fill is now counted, not only logged** (`rustrade`). In
  `OmsMode::Hedging`, a fill whose `PositionId` cannot be resolved opens a position keyed by its raw
  exchange `OrderId`, splitting that order's PnL across two position slots. Until now the only trace
  was a `warn!`, so nothing downstream could tell a split session from a clean one.

  `TearSheet` and `TearSheetGenerator` gain three fields, all `#[serde(default)]` so sheets
  serialised before they existed still load:
  - `fills_routed_by_fallback` — an order was found, but nothing said where its fills belong. This
    is the split, and a non-zero value means every per-position statistic on the sheet is computed
    over a partition the strategy never chose.
  - `fills_unmatched` — no order matched at all, so the fill is external or was removed by snapshot
    reconciliation. Counted apart because one position per external order is a defensible reading
    rather than a split; an account traded from elsewhere should expect this to be non-zero.
  - `first_fallback_detail` — why the first fill of either kind could not be routed, so diagnosing a
    split position does not require re-running with logging enabled.
  - `fallback_positions` — the distinct positions those fills opened, so a consumer can look them up
    instead of parsing the detail string. Deduplicated and capped at `MAX_FALLBACK_POSITIONS` (16);
    the counters stay exact when the list saturates.

  `TradingSummary` carries the two counters summed over every instrument, alongside the existing
  `orders_opened` / `orders_rejected`, plus a `has_split_positions()` helper. `print_summary` prints
  a `split_position_notice()` banner above the tables, beside the existing rejection banner and for
  the same reason: those tables are computed per position, so an order whose PnL was divided between
  two slots is reported as two ordinary-looking partial results.

  The banner and the helper key off `fills_routed_by_fallback` alone. `fills_unmatched` is reported
  but never raises it, because an account also traded by hand or by another system produces unmatched
  fills during correct operation, and a banner that fires on a healthy session is one people learn to
  scroll past.

  Both counters stay `0` in `OmsMode::Netting`, where a single position key makes the failure
  unreachable. Routing behaviour is unchanged. Two things reach the fallback and only one is fixable:
  the late-fill window documented on `cleanup_routing_tables`, which is deferred rather than
  impossible; and the corporate-action split path, which deliberately drops a resting order's
  `PositionId` mapping because retaining it would let a late fill reopen a floored-out position. The
  contract is now stated on `InstrumentState::update_from_trade`.

- **`SimulatedVenue` caps a taker fill by the size on offer, so an order can fill in part**
  (`rustrade-execution`). An arriving order that aggresses now trades at most what the book says is
  available on the far side, and draws that size down as it takes it — so two orders arriving
  between two market observations share one displayed size instead of each taking the whole of it.

  The new `MarketDepth` carries that size alongside a `MarketSnapshot` rather than inside it: a
  snapshot says what the market is worth and is what a `FillModel` prices from, while a size is what
  the venue's own arithmetic bounds a quantity by. `SimulatedVenue::apply_market` takes it as a new
  parameter, and `VenueMarketUpdate` (in `rustrade`) grows a `depth` method that defaults to
  "no size information".

  **Absent size means unlimited, not unfillable.** A trades-only feed, a candle feed, a price-only
  export and a `VenueRegime::RequestPriced` venue all supply no size and are capped by nothing, so
  price-only backtests and `MockExecution` results are unchanged. A level that carries a price and a
  *zero* amount is read the same way, because that is what a feed publishing prices without sizes
  looks like on every row.

  Consequences, each covered by a test:
  - **`ImmediateOrCancel` and `FillOrKill` no longer coincide.** Immediate-or-cancel keeps what the
    book could give it and cancels the rest; fill-or-kill refuses a partial fill and trades nothing.
    Their agreement has been documented as conditional since they were accepted, and this is that
    condition expiring.
  - **A marketable limit order the book cannot fill whole now fills in part and rests the
    remainder**, carrying what already traded in `Open::filled_quantity`.
  - **A market order's unfillable remainder is cancelled**, carrying `Cancelled::filled_quantity` —
    which is the first time this venue makes that field non-zero for an order it booked itself.
  - **An order that cannot fund both legs is refused whole.** A capped order costs more than the
    same order filling outright, because its remainder is held at the order's own limit while the
    fill struck a better price, so an account can afford the whole order and not the split. It is
    rejected rather than filled for the part it could pay for.

  Only takers are capped. A resting order still fills its whole remaining quantity when the market
  reaches it: capping a maker honestly needs the volume that actually printed through its limit,
  which this venue's feed does not carry.


- **A simulated request is booked when it reaches its venue, not when the `Engine` sends it**
  (`rustrade`). `SimRunner` queues each `ExecutionRequest` at `time + to_venue` alongside the
  account events its venues produce, and runs it only once the queue reaches that instant — by which
  point every market event up to it has already been routed to the venue. `to_venue` therefore
  becomes price-relevant rather than a pure delivery delay.

  Three outcomes that were previously unrepresentable:

  - **A tick that prints while a request is in flight no longer fills it.** The order is not on the
    book yet, so liquidity that was gone before the order existed can no longer trade against it.
  - **An order that is marketable when it arrives crosses as the aggressor**, paying the book,
    instead of resting at a price the market had already left and being filled there later.
  - **A cancel can lose to a fill.** A fill struck between a cancel being sent and arriving retires
    the order first, and the cancel is answered `ApiError::OrderAlreadyFullyFilled`. Booking on
    observation made the cancel win every such race, at any latency.

  **Results are unchanged at `latency_ms: 0`**, where the two instants coincide on every request,
  and the committed tear sheet is byte-identical at the fixture's `latency_ms: 100` because a market
  order is still priced from the snapshot its own request carried. Of the entries merged at one
  instant, a venue-bound action now leads — which is what the previous booking-on-observation order
  did structurally, and what keeps this change from moving an existing result.

- **The simulated venue honours `post_only`, `ImmediateOrCancel`, `FillOrKill` and `GoodTillDate`**
  (`rustrade-execution`, `rustrade`). A post-only order that would take liquidity on arrival is
  cancelled rather than filled, and rests otherwise. An immediate-or-cancel or fill-or-kill order
  fills in full if it is marketable and otherwise retires with `filled_quantity` zero — the two
  coincide **because** this venue models no order size, and will diverge only once an order can fill
  in part. A `GoodTillDate` order rests until its stated instant and is then retired as
  `Inactive(Expired)`, releasing what was held against it.

  `GoodUntilEndOfDay`, `AtOpen` and `AtClose` remain rejected on a limit order: honouring them needs
  a session calendar this venue has not got, and treating them as good-until-cancelled would leave
  an order working that its sender asked to have cancelled.

  **A deadline is swept, not scheduled.** This venue has no timer, so a `GoodTillDate` order is
  retired when a driver next calls `advance_time` or `apply_market`, whichever comes first — and
  the sweep spans every instrument, because a deadline is a property of the clock rather than of a
  book. A deadline is an unconditional cutoff: an order is retired even by the very tick that would
  have crossed it, and one that arrives already past its deadline never rests and never trades.

- **`SimulatedVenue::advance_time` returns the orders its advance retired, and is `#[must_use]`**
  (`rustrade-execution`, `rustrade`). ⚠️ **Breaking**: it previously returned `()`. Per retired order
  the events are `[balance, order]` — the released reservation, then the terminal snapshot — or
  `[order]` alone for an order the venue never took a reservation for. A driver that advances the
  clock and drops the result has silently eaten the expiries, which is why the value must be used.

- **`ApiError::OrderAlreadyExpired`** (`rustrade-execution`): the state conflict a cancel hits when
  its order's own deadline retired it first. Distinct from `OrderAlreadyCancelled` because nobody
  asked for it, which is what a caller reconciling its local state needs to know. `ApiError` is
  `#[non_exhaustive]`, so this is additive for downstream matches.

- **The simulated venue rejects a `TimeInForce` a market order cannot keep** (`rustrade-execution`).
  ⚠️ **Behaviour change**: `AtOpen`, `AtClose` and `GoodUntilCancelled { post_only: true }` on an
  `OrderKind::Market` order were accepted and filled on arrival; they are now rejected. The first two
  say *when* an order executes rather than how long it works — this library's own IBKR client turns
  them into real market-on-close and limit-on-close orders — so filling one immediately is a wrong
  fill rather than an ignored flag. The third is a promise never to take liquidity, which is all a
  market order does. Every `TimeInForce` that merely bounds how long an order works is still
  accepted on a market order, which fills in full on arrival and so honours all of them.

- **`MockExchange` emits everything the venue produces through one ordered queue**
  (`rustrade-execution`). Expiries swept when the clock advances, and the balance a cancel releases,
  now go through the same drain that already ordered filled opens, rather than around it. A
  `SimulatedVenue` balance is an absolute restatement, so an event overtaking a batch still waiting
  out its latency leaves the client holding the wrong balance, not merely a late one. The cancel
  path was previously dropping its events entirely.

- **The simulated venue accepts `OrderKind::Limit`, rests what the market has not reached, and
  matches it against its own view** (`rustrade-execution`, `rustrade`). A limit order that is
  already marketable fills on arrival; one that is not rests on the book and fills when a later
  market update crosses it. `SimulatedVenue::apply_market` now returns the account events those
  fills produced — `[balance, trade, order]` per filled order, trade before the terminal snapshot —
  and is `#[must_use]`, so a driver that applies a market and drops the result is a compiler
  warning rather than a silently eaten fill.

  **Two pricing rules, and they are not the same rule.** A marketable-on-arrival limit is the
  aggressor: it is priced by the `FillModel` and then *clamped* to its own limit, and charged
  `Liquidity::Taker`. A resting order is the passive side: it fills at **its own limit price
  exactly**, never reaching the `FillModel`, and is charged `Liquidity::Maker`. Deriving a resting
  fill's price from the book would credit price improvement no maker can obtain — a maker is paid
  the price it quoted, and improvement accrues to whoever crossed it. The two agree exactly where
  the market meets the limit, and diverge only where the order genuinely is, or is not, marketable.

  **Market-order pricing does not move.** A market order is still priced from the snapshot its own
  request carried, so the committed tear sheet is byte-identical and this release's result-changing
  surface is confined to orders that could not be placed before.

  Marketability is judged on `best_ask`/`best_bid`, falling back to `last_price` when the feed
  supplies no book at all — with a trades-only feed there is no book, so a book-only rule would
  never match anything.

  **Known limitations**, stated on `SimulatedVenue`: no queue position, no size cap and therefore no
  partial fills, so a crossing order fills its whole quantity at one price.

- **`VenueRegime`, and a second `SimulatedVenue` constructor** (`rustrade-execution`).
  `SimulatedVenue::new` keeps today's behaviour and rejects limit orders;
  `SimulatedVenue::new_market_driven` marks a venue whose driver feeds `apply_market`, and only that
  regime accepts them. `SimExecutionBuilder` uses it; `MockExchange` does not.

  The gate is the point. Without it, a limit order placed through a driver with no market feed would
  be accepted and then rest forever with nothing that could ever match it —
  accepted-and-silently-never-filled, which is worse than a flat rejection naming the reason.

- **`SimulatedVenue::cancel_order` is real** (`rustrade-execution`). It takes a resting order off the
  book, releases what was held against it, restates the balance, and returns
  `Cancelled { filled_quantity }`. A cancel that finds no resting order says *which* nothing it
  found: `ApiError::OrderAlreadyFullyFilled` when the fill won the race — which a non-zero
  `to_venue` latency makes reachable, and which tells the caller to reconcile rather than retry —
  `ApiError::OrderAlreadyCancelled` for a second cancel, and a rejection naming the id only for one
  the venue never booked.

- **`AccountState::release`** (`rustrade-execution`): returns a reserved amount to `free` without
  moving `total`, which is what a cancelled order does to the balance held against it.

- **A simulated venue holds its own view of each instrument it trades** (`rustrade-execution`,
  `rustrade`). `SimulatedVenue::apply_market` records a `MarketSnapshot` and the instant it was
  observed, readable through `SimulatedVenue::market`; `SimRunner` routes every source market event
  to the venues trading that instrument **before** returning it to the `Engine`.

  Routing before is the whole ordering rule: an order the `Engine` sends in reaction to the tick at
  `T` must be matched against the market as of `T`, not `T-1`. Returning first and routing on the
  next poll would reverse that at zero latency.

  This is the substrate resting orders need; `apply_market` now also matches them, and returns the
  fills it caused. **No fill price moves for a market order**: it is still priced from the snapshot
  its own request carried, and the committed tear sheet is byte-identical. An order that rests is
  the thing that cannot be priced that way, because the market it must be matched against has not
  happened when the request is made.

  `MockExchange` has no market feed, so a venue driven by it reports `market` as `None` forever.
  That difference is documented as a property of the type rather than left as an accident of wiring.

- **`VenueMarketUpdate`** (`rustrade`), implemented for `DataKind`: how a stream of market events
  becomes the venue's view. Stateful by necessity — a trade carries no book, an L1 update no trade
  price — so it names an associated `State` rather than being a plain conversion.

  The shipped implementation **is** `DefaultInstrumentMarketData`, delegating to the same
  `Processor` and `market_snapshot` the engine calls, so the venue's market and the engine's agree
  by construction rather than by two derivations happening to match. `tests/test_sim_venue_market_agreement.rs`
  pins it over the full 50,000-event fixture, comparing after every event.

  This matters more than it reads: `last_price` is **not** the last trade price. With both sides of
  an L1 book present it is the volume-weighted mid — the microprice. A venue that re-derived it as
  "the most recent trade" would diverge by a median of 1.5–1.7x the *half-spread*, exceeding the
  half-spread around 60% of the time on the committed fixture.

- **Balance reservations for resting orders** (`rustrade-execution`). A resting order holds
  **exactly** what its fill will settle — computed once, at the order's own limit and its own
  liquidity side — rather than a conservative over-estimate. A conservative reservation would have
  to be released and re-debited on the fill, producing two or three balance restatements for one
  fill and reporting balances the account never held, while `Balance::used` misreported for the
  order's whole life.

  A resting order seeded by a configured `initial_state` is the one exception: the venue never took
  that balance, so it holds nothing against it and releases nothing when it is cancelled. Such an
  order still matches, and its fill debits the ledger then.

- **`SimRunner` — backtests are now driven by a deterministic discrete-event simulator**
  (`rustrade`). A `Stream<Item = EngineEvent>` that merges the time-ordered market/auxiliary source
  with the account events its own `SimulatedVenue`s produce, and is polled **inline** by the
  `Engine`'s own task. There is deliberately no channel and no forwarding task between the feed and
  the engine: the `Engine` sends its execution requests synchronously inside `process`, so by the
  time `process` returns they are already queued on this runner's receivers, and the next poll books
  them and schedules what they produce — all before the next market event is drawn.

  The ordering within one simulated instant is now a stated contract rather than a scheduling
  accident: auxiliary events (0) lead, then account events (1), then market data (2). Account before
  market is the rule the type exists for — a fill stamped at `T` must reach the `Engine` before the
  market event at `T` marks the resulting position to that price. Within one instant and class,
  delivery follows booking order, so "the `Engine` has the response" implies "the `Engine` has
  already seen every account event for that order". Simulated latency is applied to the queue key
  and never slept on, so a run's wall-clock duration does not scale with the latency being modelled.

- **`SimExecutionBuilder` / `SimExecutionBuild`** (`rustrade`), the deterministic counterpart to
  `ExecutionBuilder`. The difference is what each does with a venue's request receiver:
  `ExecutionBuilder` hands it to an `ExecutionManager` on its own task, which is what made response
  timing a function of the tokio scheduler, while this builder keeps it for `SimRunner` to drain
  inline. Nothing is spawned, connected or awaited — `build` is synchronous.

- **`BarterError::SimFeedbackLoop`, `SimRunner::with_feedback_limit` and `DEFAULT_FEEDBACK_LIMIT`**
  (`rustrade`). A strategy that opens an order in response to its own fill, against a venue whose
  simulated round trip is **zero**, is a zero-delay feedback cycle: the response is stamped at the
  very instant of the request that provoked it, so it outranks every later source event, simulated
  time never advances and the market source is never drawn again. No discrete-event simulator can
  resolve that by scheduling alone — there is no instant to place the response at that is both after
  its cause and before the next input. Such a run is now abandoned after
  `DEFAULT_FEEDBACK_LIMIT` (10,000) account events with no intervening source event, and reports the
  venue and the instant time stopped at. The asynchronous path does not report this; it masks the
  cycle by racing an unpaced market stream ahead of the engine, which is the non-determinism below.

- **`MarketSnapshot`, and `RequestOpen::market` to carry it — a simulated venue can now price a
  market order** (`rustrade-execution`). `MockExchange` keeps no book of its own and a market order
  carries no limit price, so it could not price a fill at all and rejected every one: no backtest
  against it could ever fill anything. `RequestOpen` gains `market: Option<MarketSnapshot>`
  (`best_bid`, `best_ask`, `last_price`, each optional), which the `Engine` stamps at the instant it
  emits the request. Sampling at the *engine* rather than at the venue is deliberate and not an
  implementation detail: a venue holding its own market-data tee would drain the unbounded, unpaced
  backtest market channel ahead of the `Engine` and fill at end-of-history prices, which is
  unbounded look-ahead. The emit instant is the one point with a well-defined position on the
  simulated timeline. The `Engine` always overwrites the field when it sends, so a strategy that
  clones an old request cannot smuggle a stale price into a fill. **Live venues must ignore it** —
  they have a real book, and the field describes what the *engine* saw when it decided. It is
  `#[serde(default)]`, so requests serialised before it existed still load. `None` (no snapshot
  supplied) and an empty snapshot are reported as different rejections on purpose: the first is a
  wiring bug in the caller, the second a cold start or a thin instrument, and the fixes differ.
  (#279)

- **`InstrumentDataState::market_snapshot`** (`rustrade`), which supplies the above. It is
  **defaulted** to `MarketSnapshot::from_last_price(self.price())`, so it is purely additive for
  existing custom implementors; `DefaultInstrumentMarketData` overrides it to carry its L1 best bid
  and ask as well as the last traded price.

- **`MarketSnapshotSource`** (`rustrade`), with a blanket implementation on `EngineState`, resolving
  an instrument's snapshot at each point the `Engine` emits an order request.

- **`ExecutionRequest::Drain`** (`rustrade`), the graceful counterpart to `ExecutionRequest::Shutdown`.
  `Shutdown` abandons whatever is in flight — what a live stop wants, and what `System::shutdown`
  still does — while `Drain` finishes the in-flight requests, forwards the account events they
  produced, and only then closes the manager's channel. These were previously the same message, so
  a drained backtest shutdown and an abrupt live one could not be told apart at the manager.
  *Note:* `ExecutionRequest` is not `#[non_exhaustive]`, so downstream exhaustive `match`es need a
  new arm.

- **`AFTER_DRAIN_DEADLINE`** (`rustrade`), bounding how long `System::shutdown_after_backtest` waits
  for the account feed to drain. A backtest finishes well inside it; it exists so that calling that
  method against a *live* system — whose AccountStream reconnects indefinitely and so never ends —
  fails loudly instead of hanging.

- **Order-rejection counters on the trading summary** (`rustrade`). `TearSheet` gains
  `orders_opened`, `orders_rejected` and `first_rejection_reason`; `TradingSummary` gains the
  session totals and a `rejected_every_order()` helper. Without these a session that *could not*
  trade reads exactly like one that *chose not to* — every ratio in the sheet is computed over zero
  fills either way — and the exchange's reason was recorded nowhere, so diagnosing an empty session
  meant re-running it with logging enabled. `print_summary` now prints a banner above the tables
  when every open was rejected. All fields are `#[serde(default)]`, so sheets serialised before
  they existed still load.

- **`InstrumentKind::Cfd` — contracts-for-difference are now modelled** (`rustrade-instrument`).
  CFDs previously had no correct representation: `Spot` would pollute every downstream `Spot`
  filter — including the corporate-action and option-settlement scans, which mean specifically
  *the deliverable equity* — with instruments that are never deliverable, while `Future` requires
  an expiry a CFD does not have, and a fabricated expiry is not inert (it becomes a
  subscription-binding key and drives contract-expiry settlement). The variant carries a
  `CfdContract { contract_size, settlement_asset }` rather than being a unit variant, because both
  fields are load-bearing: `contract_size` feeds fee computation, unrealised PnL and risk notional
  (real CFDs are commonly per-point multipliers, so a unit variant would hard-code `Decimal::ONE`
  into the money path), and `IndexedInstrumentsBuilder` registers a settlement asset only for kinds
  that report one, so a CFD reporting `None` could never have its account currency indexed. The
  market-data twin `MarketDataInstrumentKind::Cfd` is a unit variant — it has no expiry or strike
  to bind on — and is kept distinct from `Spot` because one connector can serve both a spot
  instrument and a CFD on the same `(exchange, base, quote)`, where folding them would make
  subscription binding resolve to whichever iterated first.
  *Note:* neither enum is `#[non_exhaustive]`, so downstream exhaustive `match`es need a new arm.

- **London Strategic Edge exchange identifiers** (`rustrade-instrument`): `LseFx`, `LseCrypto`,
  `LseEquities`, `LseFutures` and `LseCfd`, one per dataset family, so `MarketEvent.exchange`
  carries provenance and each dataset declares its own support. Appended at the end of `ExchangeId`
  deliberately: the enum derives `Ord` from declaration order and `IndexedInstrumentsBuilder`
  sorts by it, so inserting mid-enum renumbers `ExchangeIndex` and `InstrumentIndex` for existing
  configurations — indices that are serialized into engine state, the audit replica and backtest
  replay streams. **Instrument indices are stable across releases only while variants are
  appended.**

- **London Strategic Edge bulk export** (`rustrade-data`, `lse` feature): submit, poll and download
  the provider's asynchronous export jobs. This is the **only** path to the raw tick tape — neither
  REST nor WebSocket reaches it. Downloads resume via `Range`, verify the job's SHA-256, and rename
  atomically. On a verification failure the destination is left absent and what happens to the
  partial file follows from *which* check failed: one **shorter** than the artifact is a valid
  prefix, so it is kept and a repeated call resumes from it, which for a multi-gigabyte artifact is
  the difference between finishing and starting over. One that is **longer**, or that is already as
  long as the artifact will ever get and still fails the digest, cannot be repaired by fetching
  more, so it is discarded and a repeated call restarts — keeping it would fail identically forever.
  `LseError::IntegrityMismatch` reports which happened via its `discarded` field. A resumed
  transfer is checked at the seam: a `206` is accepted only when its `Content-Range` begins at the
  requested byte (the job's `bytes`/`sha256` are both optional, so they cannot be relied on to catch
  a mis-ranged response), and a `416` is read as "the partial file already holds the whole artifact"
  rather than as a failure, so a run interrupted between the final write and the rename converges
  instead of re-requesting an unsatisfiable range forever.
  **⚠️ The export allowance is five per hour and a *rejected* submit still consumes one**, so an
  export request validates everything checkable before anything is sent: unknown resolutions,
  candle resolutions against the provider's tick-only dataset classes, blank symbols, and inverted
  ranges are all rejected client-side. In particular `symbol: "all"` is **not** a request for every
  symbol — it is a literal that matches nothing, and an export naming it returns a valid but
  **empty** Parquet artifact with no error, so it is rejected outright. Measured on both the candle
  and the tick path, and omitting the symbol is a hard error, so **every artifact this provider
  produces is single-symbol**: combining instruments means merging several files. (The rejection is
  case-sensitive — `ALL` is Allstate's real ticker.) An exhausted allowance is
  reported as `LseError::QuotaExceeded` carrying the allowance position, distinct from the
  per-minute `RateLimited`. Range `end` is **exclusive**, and the range is date-granular by type.
  **⚠️ Exported data is not redistributable** — see <https://londonstrategicedge.com/terms>.

- **London Strategic Edge export decoder** (`rustrade-data`, new `lse-parquet` feature, off by
  default): decode a downloaded export artifact into an iterator of `MarketEvent`s. The Parquet
  dependency is behind its own feature, so consumers who only want files on disk pay nothing for
  it. **The event type is decided by the columns present, not by the caller**, because the
  provider's tick schema varies by dataset: `bid`+`ask` and `price`+`ask` both decode to
  `OrderBookL1` (`price` *is* the bid — the provider's own price endpoint returns `price == bid`
  exactly, on every symbol tested), while `price`+`volume` with no ask decodes to a trade. An
  unrecognised schema is a typed error rather than a mis-decode, and so is a recognised column of
  the wrong type: the resolved layout's columns are type-checked up front (`LseError::
  UnsupportedColumnType`), which is the only place a `ts` that is *not* UTC-adjusted is
  distinguishable — read as epoch microseconds, a local-time column shifts every event by the
  venue's offset with nothing downstream able to notice. A schema that is not flat is rejected
  rather than mis-mapped, since columns are located by leaf index and one nested group shifts every
  index after it. Decoding runs on Parquet's column-reader API in bounded batches rather than its
  record API: the record API allocated a `Vec` of fields, a `String` per column *name* and a
  `String` for the dictionary-encoded symbol on **every row** — a large fraction of decode time in
  local profiling, though no in-tree benchmark pins the figure — and read
  a whole row group at a time, which would have made the streaming source's bounded-memory
  contract depend on how the provider chose to write the file. A candle's `time_exchange` is its
  derived exclusive `close_time`, not the artifact's open-time `ts`, matching the candle replay
  path — stamping the open would let a strategy act on a completed bar at the instant its period
  began. Ascending timestamps are enforced by the decoder, since the streaming backtest source
  delegates that obligation rather than checking it; the comparison permits ties, which are the
  common case on an equity tape. `lse::market::instrument_index_for` derives the `InstrumentIndex`
  from the registry the engine was built with, so a fabricated or typo'd index is unrepresentable
  for callers who use it — `read_export` takes the index on trust and cannot check it itself — and
  every row's symbol is checked against the descriptor. The iterator **ends at its first error**: the
  symbol and ordering checks are verdicts on the whole file rather than per-row conditions, so
  continuing would hand a caller who discards errors a silently truncated view of an artifact
  already proven corrupt.
  **⚠️ Known properties of the data, not of this decoder, that will silently mislead:** FX candles
  are **bid** candles — reconciled against the tick tape, OHLC matched the bid series on 1421 of
  1421 minutes and the mid or ask on none, so a backtest filling at the candle close fills at the
  bid, favourable by a full spread on every buy. Candle `volume` is **not dependable**: a majority
  of sampled one-minute equity bars report `0` in minutes the tick tape shows real trades, and a
  daily series carried a contiguous band roughly 2,000× too large; a literal `0` is passed through
  faithfully as `Some(0)` rather than rewritten to `None`, which would be inventing a fact.
  Non-trading days are emitted as **flat** `o == h == l == c` bars rather than omitted, so daily
  series are not sparse and a backtest sees a tradeable price on a closed market. And a decoded
  trade may not be a print — that layout carries no ask, so a quote is not constructible, but the
  price is likely a bid-side observation.
  **⚠️ Decoded data is not redistributable** — see <https://londonstrategicedge.com/terms>.

- **London Strategic Edge symbology** (`rustrade-data`, new `lse` feature, off by default):
  dataset → `(ExchangeId, MarketDataInstrumentKind)` mapping, display-symbol → `(base, quote)`
  resolution, and a fallible dataset-slug helper. **⚠️ London (`.L`) listings are quoted in pence**,
  and the provider reports no unit for them, so they quote in **GBX** — an asset distinct from GBP,
  with prices passed through unscaled. Quoting them in GBP would inflate notional, fees, unrealised
  PnL and every balance by 100×, silently. `.A`/`.B` are US share classes rather than venue
  suffixes. Slug derivation is `symbol -> Result<_, _>` rather than a string transformation because
  the mapping is not injective — thirteen futures symbols resolve to a slug shared with a different
  series, and the provider answers `200` for it.
  **⚠️ Licensing:** this crate is MIT-licensed; **the data this integration retrieves is not
  redistributable**. London Strategic Edge permits use for your own research, trading and model
  training, including commercially, but prohibits redistributing, reselling or otherwise making the
  data available to third parties in any form. See <https://londonstrategicedge.com/terms>.

- **London Strategic Edge historical candles** (`rustrade-data`, `lse` feature): an authenticated
  vault REST client (`LseVaultClient`, `x-api-key`, or `from_env` on `LSE_API_KEY`, whose errors
  name the variable and never its value, so a mis-encoded key cannot reach a log line) with a paged
  `fetch_candles` stream and a `collect_candles` convenience. Candles are keyed on the **display
  symbol** (`EUR/USD`, `AAPL`, `ES.F`), not a dataset slug. The provider serves 14 of
  `CandleInterval`'s variants — it publishes no `2h`/`6h`/`8h`/`12h`/`3d`, and spells one month
  `1mo` rather than the shared enum's `1M` — and an unserved resolution is rejected before the
  request is sent rather than relayed as a `400`.
  `fetch_candles` follows the same range contract as the crate's other historical fetches: candles
  whose exclusive `close_time` falls in `[start, end]`, both inclusive, matched on `close_time`.
  This required mapping from the vault's own range, which is expressed on the bar's **open** time
  with an **exclusive** upper bound. Several provider behaviours are handled that would otherwise
  be silent: the resolution parameter is `timeframe` (the vault ignores unknown parameters and
  defaults to 1-minute bars, returning a byte-identical shape, so a misspelling yields the wrong
  resolution with a `200`); the reported timestamp is the bar's open, so `close_time` is derived
  through the shared boundary helper rather than passed through; and the 5,000-row cap is applied
  with no envelope, cursor or marker, so pagination continues to an empty page rather than treating
  a short page as terminal. Each page is scanned in full rather than stopping at the first bar past
  the upper bound — ascending rows are what the vault serves, not what it guarantees, and stopping
  early would drop any in-range bar sitting behind an out-of-range one, ending the stream `Ok` on a
  silently truncated series. Sparseness differs by resolution: **intraday**, zero-activity periods are
  absent rather than gap-filled (unlike Binance's REST klines), while **daily** is not sparse and
  emits non-trading days as *flat* bars (`open == high == low == close`), so "no bar" must not be read
  as "the market was closed". FX candles report `volume: None` — the vault omits the field, and a
  synthetic zero would aggregate into a legitimate-looking total at every derived resolution;
  `trade_count` is `None` for every dataset, as the vault reports none.

- **London Strategic Edge allowance reporting** (`rustrade-data`, `lse` feature): `QuotaStatus` and
  `LseVaultClient::usage()`. Unlike every other provider here, London Strategic Edge meters
  streaming **and** bulk export against a single shared allowance, so a consumer doing both must
  budget against one pool. The type mirrors the provider's response, which is multi-dimensional
  (bytes per month, bytes per week, exports per hour, plus static request-shaping limits) and
  carries **no reset timestamp** — none is synthesised, because a plausible invented instant would
  be worse than an absent one. Consistent with this crate's separation of concerns, the allowance
  is *reported, never acted on*: nothing retries, sleeps or throttles on the caller's behalf, and a
  `429` surfaces as a terminal `LseError::RateLimited` carrying `Retry-After` when present. Pacing
  between pages is proactive courtesy only, defaulting to the provider's documented rate and
  overridable via `with_pace` (including `Duration::ZERO` to disable).
  **⚠️ Licensing:** as above — the retrieved data is **not redistributable**, whatever this crate's
  own licence says. See <https://londonstrategicedge.com/terms>.

- **`MarketDataStreamed` — a lazily streamed `BacktestMarketData` source** (`rustrade`,
  `backtest::market_data`). The counterpart to `MarketDataInMemory` for datasets that cannot be
  resident: a multi-gigabyte export, a compressed tick archive, a paginated provider fetch. It is
  parameterised over a caller-supplied stream **factory**, which is where every source-specific
  concern lives — opening files, decoding, resolving instrument keys, merging sources — so the
  engine crate stays ignorant of file formats, compression and providers, and no provider feature
  leaks into it. The first event's timestamp is resolved once at construction and cached, satisfying
  the trait's coherence obligation without letting `time_first_event` consume the cursor `stream`
  needs. **Cost model, documented on the type:** the factory runs once per `stream()` call, so
  `run_backtests` with N configurations performs 1 + N full source reads — the deliberate price of
  O(1) memory, and the wrong trade against a metered network source.

- **`merge_time_sorted` and `tag_events` — replay N historical sources as one feed**
  (`rustrade-data`, `streams::merge`). Historical data arrives one instrument or one file at a time,
  while a backtest harness exposes exactly one stream. These lazily k-way merge N time-sorted market
  streams into one, holding at most one buffered event per input, so memory is O(N) in the number of
  inputs and O(1) in the size of the dataset. Nothing is emitted until every input has either
  buffered an event or ended — an input that has not yet produced might be about to yield something
  earlier, and an out-of-order stream is undetectable downstream. Ties resolve to the earliest-listed
  input, so a given input ordering replays identically every time. Provider-agnostic: usable for
  Databento, Binance and any other historical source.

- **London Strategic Edge multi-instrument candle replay** (`rustrade-data`, `lse` feature):
  `replay_candles` and `LseCandleSource`. Turns N per-symbol vault fetches into one time-ordered
  `MarketStreamEvent` stream, each event tagged with the caller's own `InstrumentIndex` and
  `ExchangeId` — the bridge between the per-symbol historical API and an engine that consumes a
  single feed. `time_exchange` is the candle's `close_time`, never its open, since a completed bar
  entering the timeline at the instant its period began is lookahead. A failed fetch on any source
  surfaces immediately rather than silently shortening the replay. Paired with `MarketDataStreamed`,
  this is a runnable multi-instrument backtest over a range far larger than memory
  (`engine_backtest_with_lse_candles`, `--features lse`).
  **⚠️ Licensing:** as above — the retrieved data is **not redistributable**, whatever this crate's
  own licence says. See <https://londonstrategicedge.com/terms>.

- **London Strategic Edge live market data** (`rustrade-data`, `lse` feature): a WebSocket connector
  per dataset family — `LseFx`, `LseCrypto`, `LseEquities`, `LseFutures`, `LseCfd` — each serving
  both `PublicTrades` and `OrderBooksL1`. The provider publishes exactly **one** data frame, a
  price with a bid, an ask and a size, so the two kinds are two decodings of the same tick rather
  than two channels; the subscription kind decides what an event becomes, not what is asked for on
  the wire. There is **no candle channel at all** — this provider's candles are a REST-only product,
  so no `Candles` support is declared. Authentication is a *message* rather than a header and
  subscriptions are accepted only after the server answers it, so the integration ships its own
  `LseSubscriber` (`LseCredentials`, or `from_env` on `LSE_API_KEY`, whose errors name the variable
  and never its value). Timestamps arrive in three encodings — RFC-3339 with `T`, the same with a
  space separator, and a bare float epoch on replayed ticks — and a decoder accepting only the first
  would silently drop five of the thirteen dataset families. Every spelling is quantised to
  **microseconds**, the provider's own resolution and the one its replay filter honours: an
  RFC-3339 string carrying seven fractional digits otherwise decodes to 100 ns while the float
  spelling of the same instant cannot, and the resume arithmetic compares instants for equality.
  Symbols are decoded as owned strings rather than borrowed slices: every symbol on this feed
  contains a `/`, RFC 8259 permits spelling that `\/`, and a borrowed decode cannot unescape one.
  **Pre-subscribe guards, because this surface fails quietly.** An unknown symbol is *confirmed*
  rather than rejected and then never ticks, and the connection-wide 16-subscription cap is reported
  without naming the symbol that breached it. So the whole batch is validated against the symbol
  list the authentication response already carries, before anything is sent: an unoffered symbol or
  an over-cap batch fails loudly and consumes **no** subscription slot. The response's per-symbol
  category is cross-checked only when it is both present *and* a label some dataset is known by,
  since it is absent for roughly half the catalog: neither a missing field nor a label this
  integration does not recognise is a contradiction — only one belonging to a *different* dataset
  is evidence of anything. A rejection raised *after* the handshake completes — a later
  `LIMIT_REACHED`, an `INVALID_START` on a resumed symbol, a credential that expired mid-connection
  — is decoded on the stream and logged rather than discarded: the subscription validator has
  stopped reading by then, and because the provider names no symbol in a rejection, the only other
  sign it ever gave would be a subscription that quietly stopped ticking.
  **Opt-in resumption across a reconnect** via `LseSubscriber::with_resume(Arc<LseResumeState>)`.
  A reconnect re-runs the subscribe, so a fixed replay window would re-deliver it in full on every
  attempt; instead the watermark records, per symbol, the newest delivered instant **and how many
  events already delivered carry it**, and the resumed subscribe skips exactly that prefix. Both
  halves are load-bearing: `start` is inclusive and filters at microsecond resolution, so resuming
  one tick later would silently drop every event at that instant not yet consumed, while flooring it
  to a coarser resolution would re-serve a whole millisecond of already-delivered events on the
  families that carry microseconds. It is **off by default** — a resumed subscription is served its
  entire historical window before a single live tick, and one hour of a busy crypto symbol replayed
  107,395 ticks. Watermarks are keyed by **dataset, symbol and subscription kind**, because two
  axes collapse onto the provider's wire identifier: both kinds are decodings of one data frame, and
  the five dataset connectors share one endpoint and one identifier construction — so `AAPL` as
  trades and as top-of-book, or `AAPL` on `LseEquities` and on `LseFutures`, all resolve to
  `tick|AAPL`. Sharing a watermark across either axis lets whichever stream ran ahead set the resume
  point for the one behind, which then resumes past events it never delivered. Both are therefore
  closed structurally, and one state serves any set of streams differing in any of the three. What
  no key can separate is two streams duplicating all three, so **each duplicated
  `(dataset, symbol, kind)` triple needs its own state** — the one obligation the caller carries,
  and it is documented on `LseResumeState`.
  The provider retains 24 hours and clamps a longer request **silently**; the honoured window is
  announced in a `replay_started` frame that was measured to arrive *after* the subscription
  confirmation, so the comparison against what was asked for is made on the stream rather than
  during the handshake, and a clamp is warned about rather than swallowed. This covers reconnects,
  not process restarts: recovering across a restart needs consumer-side acknowledgement of what was
  durably stored.
  **⚠️ Known properties of the feed, not of this decoder, that will silently mislead:** the tick is
  a **QUOTE, not a print** — its `price` equalled its `bid` on 3,966 of 3,966 sampled ticks across
  every dataset family — so a `PublicTrade` decoded from it is a bid-side quote wearing a trade's
  shape and is not evidence a transaction occurred; it carries no trade identifier and no aggressor
  side, and neither is inferable. `volume` is **genuine on `LseCrypto` and `LseEquities`** (summing
  it reproduces the provider's own one-minute candle volume to ratio `1.000`) and a **hard-coded
  `1.0` on `LseFx` and `LseCfd`**, with no in-band signal separating them — a plausible-looking
  placeholder that aggregates into a legitimate-looking total, making volume-weighted prices and
  size filters on those two families meaningless rather than imprecise. Identical consecutive ticks
  are **genuine and are never de-duplicated**: barely a third of a sampled run was unique on
  `(ts, price, bid, ask, volume)`, yet removing the repeats destroyed volume that otherwise
  reconciles exactly, so a test pins that both are emitted. Both `OrderBookL1` levels carry a
  **zero size** — the feed publishes prices only — which prices correctly, since the volume-weighted
  mid falls back to the plain mid, but must not be read as available quantity. A zero **price** is
  the opposite case and decodes to `None` rather than to a level: the provider publishes `0.0` for a
  side it holds no quote for, and it is exactly the fallback that makes the zero *sizes* harmless
  which makes a zero price dangerous — `mid_price` requires only that both sides be `Some` and then
  averages whatever prices they carry, so a real ask of `42001` against a published zero bid would
  price the instrument at `21000.5`, indistinguishably from a genuine quote.
  Runnable end to end: `lse_market_data` (`rustrade-data`) streams the raw feed, and
  `engine_sync_with_lse_market_data_and_mock_execution` (`rustrade`) prices engine instruments from
  it while routing orders to a different, mocked venue — this provider offers no execution, so a
  `DataVenue` is how a live system uses it.
  **⚠️ Licensing:** as above — the retrieved data is **not redistributable**, whatever this crate's
  own licence says. See <https://londonstrategicedge.com/terms>.

- **`CandleInterval` gains the sub-minute resolutions `Sec5`, `Sec15` and `Sec30`**
  (`rustrade-data`, `subscription::candle`). `CandleInterval` is the venue-agnostic *union* of
  every resolution any connector serves, and providers exist that publish `5s`/`15s`/`30s` bars
  natively; the enum previously jumped straight from `Sec1` to `Min1`, so those resolutions were
  inexpressible. `ALL`, `as_str`/`FromStr` (`"5s"`/`"15s"`/`"30s"`, and therefore `Display` and
  the serde impls), and `to_step` all cover the new variants. Because the union is a superset of
  any one venue's menu, each connector's interval guard was re-reviewed: Databento (whose OHLCV
  schemas are `1s`/`1m`/`1h`/`1d` only) and Hyperliquid (whose `candleSnapshot` menu starts at
  `1m`) reject all three with the existing `DataError::UnsupportedInterval`. Binance publishes no
  `5s`/`15s`/`30s` kline either, and its channel-name mapping is infallible by the `Identifier`
  contract, so the new `binance::supports_candle_interval` is the pre-flight gate;
  `exchange_supports_instrument_kind_sub_kind` now consults it, checking `SubKind::Candles`
  support **per interval** rather than treating every resolution alike.
  *Note:* `CandleInterval` is not `#[non_exhaustive]`, so a downstream exhaustive `match` on it
  must gain arms for the three new variants.

- **`aggregate_candles` candle→candle OHLCV aggregation helper** (`rustrade-data`,
  `subscription::candle`). A pure, venue-agnostic batch primitive that rolls fixed-interval
  `Candle`s up into a coarser fixed interval (e.g. Binance-native `1s` bars → `3s` bars no venue
  serves), with epoch-anchored bucketing, `Decimal`-exact OHLCV/trade-count aggregation, and the
  bucket `close_time` derived through the shared `close_time_from_open` boundary helper. Empty
  buckets are omitted (gap-fill stays a consumer policy, composing correctly on either side of the
  call) and invalid arguments or non-monotonic input surface as the new `#[non_exhaustive]`
  `AggregateCandlesError` — never a silently wrong bar.

- **Bounded, cycle-safe pagination for Alpaca REST fetches** (`rustrade-data`, `alpaca` feature).
  Every `page_token`-paginated Alpaca fetch (`fetch_splits_raw`, `fetch_contracts`,
  `fetch_snapshots` / `fetch_chain_snapshots`) previously stopped at its page cap with only a
  `warn!`, returning a silently truncated result — indistinguishable from a genuinely small one
  for a market-data client. Each fetch now fails loudly instead, mirroring the Massive pagination
  hardening: exceeding the page cap or receiving a `next_page_token` that repeats an already-used
  cursor surfaces as a terminal error on the fetch. Two new `AlpacaRestError` variants carry the
  diagnosis: `PaginationLimitExceeded { pages, limit }` and `CyclicPagination { page_token }`
  (the retained token bounded to a diagnostic prefix, as it is server-supplied).
  `AlpacaRestError` is `#[non_exhaustive]`, so the new variants are additive. Also new:
  `AlpacaRestClient::with_base_urls` / `AlpacaOptionsClient::with_base_urls` to point a client at
  API-compatible non-production endpoints (mock servers in tests, proxies).

- **Richer IBKR Flex transport diagnostics + configurable poll budget** (`rustrade-data`, `ibkr`
  feature). `IbkrFlexClient` now reads the HTTP response body **before** branching on status, so a
  non-2xx response's diagnostic body (IBKR/proxy/CDN error pages) is preserved instead of being
  discarded by `error_for_status`. A non-success status whose body is not a recognizable Flex
  envelope surfaces as the new `IbkrFlexError::HttpStatus { status, body }` — the body bounded and
  **token-scrubbed** (a proxy that echoes the request URL cannot leak the `t=` Flex token); an IBKR
  application error that arrives under a non-2xx status still surfaces as the richer
  `IbkrFlexError::Flex`. As a side effect this also fixes a retry-path bypass: a `1019` ("statement
  still generating") returned under a non-2xx status is now honored as retryable rather than aborting
  the poll. Poll timing is now configurable via the new `FlexPollPolicy { initial_delay, interval,
  max_attempts }` (set with `IbkrFlexClient::with_poll_policy`); a short `initial_delay` before the
  first poll (5 s by default) keeps the near-certain first `1019` from consuming one of the bounded
  attempts. `IbkrFlexError` is `#[non_exhaustive]`, so the new variant is additive.

- **Bounded, cycle-safe pagination for Massive REST fetches** (`rustrade-data`). Every Massive
  `next_url`-paginated fetch (`fetch_aggregates`, `fetch_trades`, `fetch_quotes`, `fetch_tickers`,
  `fetch_dividends`, `fetch_splits_raw`, `fetch_option_contracts`, `fetch_option_chain_snapshot`)
  now caps the number of pages it will follow and detects a `next_url` that revisits an
  already-fetched page, yielding a terminal error instead of paginating without bound. Because a
  silently truncated result is indistinguishable from a genuinely small one for a market-data
  client, incomplete pagination fails loudly rather than returning a partial result. Three new
  `MassiveError` variants carry the diagnosis: `PaginationLimitExceeded { pages, limit }`,
  `CyclicPagination { url }` and `PaginationUrlTooLong { len, limit, prefix }`. `CyclicPagination`
  and `UntrustedNextUrl` store their URL in full but bound it when rendered via `Display`, so an
  oversized server-supplied URL cannot flood a log line; a bounded render ends in `...` so a cut is
  never mistaken for the whole URL.

- **Corporate-action stock-split processing** (`rustrade`). The engine now handles
  `EngineEvent::CorporateAction` for stock/reverse splits, adjusting every open position on the
  target Spot instrument (the same per-position rescale as `Position::apply_split`) and emitting
  observables — `SplitRemainder`
  (cash-in-lieu of the fractional sliver disposed under `SplitRoundingPolicy::Floor`),
  `OpenOrdersAtSplit` (resting orders are reported, never engine-cancelled),
  `UnsupportedCorporateAction`, and `CorporateActionAlreadyProcessed`. Application is idempotent
  per-instrument via a caller-assigned action `id` — a re-submitted `id` is a non-mutating no-op that
  emits the observable `CorporateActionAlreadyProcessed` (distinct from the retryable
  `UnsupportedCorporateAction` rejections, so an audit-stream consumer can tell an idempotent skip
  from a successful split with nothing to adjust); a reverse split that floors a position to zero
  quantity closes it with a `PositionExit`. `Position::apply_split` takes a validated `SplitRatio`
  and is fallible (`Result<SplitResult, SplitError>`, with a companion `Position::validate_split`);
  the engine **pre-computes** every affected position rescale and option-strike division before
  committing any (a two-phase prepare/commit, single-sourced across the live handler and the audit
  replica), so an arithmetically-unrepresentable ratio, an option strike that would overflow on
  division, or a corrupted (non-integer) option contract count rejects the whole action atomically —
  emitting `UnsupportedCorporateAction` with the new
  `UnsupportedCorporateActionReason::ArithmeticOverflow` / `PositionStateInvalid` reasons, leaving the
  `id` unrecorded and nothing partially mutated. The eager post-split `pnl_unrealised` recompute
  degrades gracefully: an extreme last price that would overflow `Decimal` zeroes the (derived,
  self-correcting) value and flags `SplitResult::pnl_unrealised_overflowed` rather than panicking
  part-way through the adjustment, preserving that atomicity.
- **Corporate-action handling for option positions on a splitting underlying** (`rustrade`,
  `rustrade-instrument`). When a split targets an underlying equity, the engine now also handles open
  option positions on that underlying. A **standard** split (a whole-number forward split, per the OCC
  option-adjustment rules) adjusts each option position **in place** — strike ÷ ratio, contract count
  × ratio, deliverable/multiplier unchanged — emitting one new `EngineOutput::OptionPositionAdjustedForSplit`
  per adjusted position, **plus an `OpenOrdersAtSplit` for the option's own resting orders**
  (now stale-priced; reported, never engine-cancelled, exactly as on the equity path — surfaced for
  **held and unheld** options alike, since an unheld option can carry a working order to open a
  position that the split silently re-strikes). A **non-standard**
  split (every reverse split, every fractional forward split) requires a new contract identity the
  engine does not register at runtime, so it emits the new `EngineOutput::OptionPositionsRequireIdentityChange`
  and leaves the options at their pre-split terms; the underlying equity split is still applied and its
  `id` recorded (so, unlike `UnsupportedCorporateAction`, it is **not** retryable — the wrapper closes
  the listed options and/or trades a pre-declared new identity). New `CorporateActionKind::split_kind`
  method (`rustrade-instrument`) returns `Option<SplitAdjustmentKind>` (`Standard`/`NonStandard`),
  classifying the action per the OCC rule.
- **Backtest auxiliary-event injection seam** (`rustrade`). New `AuxEventSource` trait, `NoAuxEvents`
  (negligible-overhead default), and `AuxEventsInMemory` interleave non-market `EngineEvent`s (e.g. corporate
  actions, contract expiries) with the market stream in simulated-time order during a backtest — the
  backtest equivalent of live trading's direct `EngineEvent` injection. The harness pre-merges the
  two sources into one time-ordered stream before the engine feed, so an injected event lands at the
  correct point in the timeline (aux events win ties).
- **Corporate-action PULL sourcing abstraction** (`rustrade-instrument`, `rustrade-integration`,
  `rustrade-data`). New `StockSplitSource` trait + `CorporateActionFilter` (`rustrade-integration`,
  behind the new `corporate-action` feature, on by default) model fetching splits by symbol +
  effective-date range; they yield the new generic `CorporateAction<K>` descriptor
  (`rustrade-instrument`), keyed by an unresolved provider symbol (`SmolStr`) at the source boundary.
  Both `CorporateActionFilter` and `CorporateAction<K>` are `#[non_exhaustive]`, so adding a field is
  non-breaking for downstream code that only reads or matches them (matches must use `..`). They are
  constructed via the derived `::new`, whose arity grows with each field — so a new field is still a
  breaking change for direct `::new` callers (`CorporateActionFilter` also derives `Default`, making
  `Default::default()` + per-field assignment its forward-compatible construction path). `#[non_exhaustive]`
  shields only Rust-code matching/construction: `CorporateAction<K>` also derives serde `Deserialize`,
  so adding a field without `#[serde(default)]` is still a breaking change at the data layer (it fails
  to deserialize payloads written before the field existed).
  A shared `CorporateActionKind::stock_split(split_to, split_from)` helper computes the ratio
  identically across providers as a validated `SplitRatio` newtype (strictly `> 0`, making a
  degenerate ratio unconstructible; build it via `SplitRatio::new` → `Option` or
  `TryFrom<Decimal>` → `InvalidSplitRatio`, with transparent, validated serde). A reference implementation for the Massive REST client is feature-
  gated behind `massive` in `rustrade-data`. The action *kind* is encoded in the trait name (a
  `DividendSource` sibling is the future path) rather than a unified trait with a kind filter; push /
  account-scoped sources (e.g. IBKR) are intentionally out of this PULL trait. A runnable example
  (`rustrade`, `corporate_action_sourcing`, `--features massive`/`--features alpaca`) shows
  source → resolve → inject.
- **`rustrade` crate-root re-exports for the corporate-action API.** `CorporateActionKind`,
  `SplitRatio`, `InvalidSplitRatio`, `SplitAdjustmentKind`, and `split_effective_instant` are now
  re-exported from `rustrade` (alongside the existing `SplitRoundingPolicy`), and `SplitRatio` gains
  an infallible `From<SplitRatio> for Decimal` conversion — so callers can build and handle
  `EngineEvent::CorporateAction` without a direct `rustrade_instrument` dependency.
- **Alpaca `StockSplitSource` implementation** (`rustrade-data`, feature-gated `alpaca`). A second
  reference source: `impl StockSplitSource for AlpacaRestClient` wraps Alpaca's
  `GET /v1beta1/corporate-actions` endpoint (available on the free/Basic plan), with a new
  `CorporateActionsQuery` builder, the nested `forward_splits`/`reverse_splits` response shape, a
  normalised `AlpacaStockSplit`, and automatic `page_token` pagination. `effective_date` maps onto
  Alpaca's `ex_date` (the market-execution / price re-basing date), deliberately **not**
  `payable_date` — which can precede `ex_date` for forward splits and would apply the split early
  (pinned by a provenance test). New shared `AlpacaRestClient` / `AlpacaRestError` transport (auth +
  rate-limit retry) factored out of the options client so every Alpaca REST surface shares one
  client; the existing `AlpacaOptionsError` is now a type alias of the (`#[non_exhaustive]`)
  `AlpacaRestError`, which gains an `InvalidCredential` variant (see the Changed entry below for the
  error-variant change this implies for the options client).
- **IBKR Flex Web Service corporate-action reconciliation** (`rustrade-data`, feature-gated `ibkr`).
  A new `rustrade_data::exchange::ibkr::flex` surface fetches an account's *Activity* Flex statement
  over HTTPS (`IbkrFlexClient` / `IbkrFlexConfig`, env vars `IBKR_FLEX_TOKEN` / `IBKR_FLEX_QUERY_ID`)
  via the 2-call SendRequest → poll → GetStatement flow, and parses the Corporate Actions section
  into faithful raw `IbkrFlexCorporateAction` records (`IbkrReorgType` enum + a standalone
  `parse_corporate_actions` XML parser). This is a broker-confirmed **reconciliation / audit** source
  — account-scoped and post-hoc — **not** a `StockSplitSource`: it derives no split ratio (the raw
  `principal_adjust_factor` is surfaced but is a TIPS field, not a ratio), leaving ratio
  derivation/verification and reconcile policy to the caller. XML is parsed with the new `quick-xml`
  dependency (pulled in only by the `ibkr` feature). The Flex `token` is passed as a `t=` URL query
  parameter, so transport errors strip the request URL before it reaches `IbkrFlexError::Http`
  (`reqwest`'s `Error: Display` would otherwise embed the full URL, leaking the token into logs); the
  variant is documented to never carry the URL. The HTTP client also enforces HTTPS-only transport
  and rejects redirects (`https_only(true)` + `redirect::Policy::none()`), so the token cannot leak
  via an HTTPS→HTTP downgrade redirect. `IbkrFlexConfig::new` / `from_env` trim both credentials and
  reject an empty (or whitespace-only) value up front (`IbkrFlexError::InvalidCredential`), so a
  malformed token fails observably at construction rather than as an opaque IBKR `1003` "invalid
  token" at fetch time. A runnable example
  (`ibkr_flex_corporate_actions`, `--features ibkr`) sketches the wrapper-side reconcile.

- **BREAKING**: **A distinct market-data venue on `Instrument`** (`rustrade-instrument`,
  `rustrade-data`, `rustrade`). `Instrument` gains `data_venue: Option<DataVenue<ExchangeKey>>`, so
  one instrument can be priced on one venue and executed on another — the single `exchange` field
  could not express that at all, which made live trading on a third-party price feed structurally
  impossible. Modelling it as two separate instruments is not equivalent: position and
  `pnl_unrealised` are strictly `InstrumentIndex`-scoped, so the traded instrument would never
  receive the price updates landing on the other index, and its PnL would sit permanently stale.
  `DataVenue` carries the exchange **and** an optional `name_exchange`, because two venues routinely
  spell one instrument differently — a venue-only field would subscribe under the execution venue's
  symbol and silently receive nothing, or another instrument's prices. Read it through the new
  `Instrument::data_exchange()` / `data_name_exchange()` accessors, which apply the
  fall-back-to-the-execution-venue rule in one place, and set it with `with_data_venue()`.
  `IndexedInstrumentsBuilder` now registers both venues into `exchanges` — but deliberately **not**
  into `assets`, since a data-only venue holds no balances and registering it would seed balance
  state for a venue that can never report one — and market-data subscription batching groups by
  `data_exchange()`. Migration: `Instrument::new` / `Instrument::spot` are unchanged and set the
  field to `None`, so only struct literals and destructuring patterns need touching. The same field
  is added to `system::config::InstrumentConfig`, which has no constructor to shield literals from
  it — it is `#[serde(default)]`, so configs written before it existed still deserialise. The field
  is declared **last** deliberately: `Instrument` derives `Ord` and `IndexedInstrumentsBuilder` sorts
  before assigning `InstrumentIndex`, so appending renumbers no existing configuration.
  *Known limitation:* `index_market_data_subscription_batches` resolves both the assets and the
  instrument against the **execution** venue, so it cannot honour a `DataVenue`. Naming the data
  venue fails loudly (`IndexError`), since that venue holds no registered assets. Naming the
  execution venue **succeeds** — the returned `InstrumentIndex` is correct, but the subscription it
  is attached to names the wrong feed, and the function has no way to tell that the instrument is
  priced elsewhere. Its rustdoc states both cases, and a test pins each.

- **`VenueRole { DataOnly, ExecutionOnly, Both }`** (`rustrade`), naming which connection dimensions
  a venue provides, alongside a `ConnectivityState::new(role)` constructor. See the **BREAKING**
  Changed entry on `ConnectivityState` gaining the field for why it exists and how to migrate.

- **`EngineStateBuilder::execution_venues`** (`rustrade`) declares which venues have a registered
  execution client, so only those are given an account connection to wait on. `SystemBuilder` calls
  it automatically, and `backtest` reconciles the roles itself (see the entry below); provide it by
  hand when building an `EngineState` for an engine you drive directly.
  See the Fixed entry on the account connection dimension for what it corrects.

- **`connectivity::reconcile_venue_roles`** (`rustrade`) re-derives every tracked venue's
  `VenueRole` from the venues that have a registered execution client, leaving connection `Health`
  and the positional `ExchangeIndex` order untouched. For callers that must build an `EngineState`
  before their execution clients exist — `backtest` builds one set of clients per run from a state
  supplied once — this corrects the roles after the fact instead of obliging the caller to declare
  venues it cannot yet know. Its one caller obligation — that `instruments` is the collection
  `states` was built from — is `assert!`ed by comparing the venue keys in `ExchangeIndex`
  order. **This panics in release builds too**, deliberately: the failure it guards is silent, in
  the same way `assert_aux_events_sorted`'s is. Every venue would otherwise be handed a plausible
  but wrong role, `global` is re-derived from those roles, and a strategy gated on global health
  then trades against a link that never came up. A pair holding the *same* venues with different
  instruments is not
  detectable this way, but also misaligns every `InstrumentIndex` in the engine, so venue roles are
  not the symptom that surfaces first.

- **`ExecutionClient::SUPPORTED_KINDS`** (`rustrade-execution`, `rustrade`), a required associated
  const listing the `InstrumentKindDiscriminant`s a client can trade, alongside the existing
  `const EXCHANGE`. `rustrade-execution` had no kind guard whatsoever, so an instrument of a kind a
  venue cannot encode reached that venue as a silent wrong-symbol order. `ExecutionBuilder::add_execution`
  now rejects the build naming the offending client and kind. The new
  `InstrumentKindDiscriminant { Spot, Perpetual, Future, Option, Cfd }` in `rustrade-instrument`
  (plus `InstrumentKind::discriminant()`) exists because `InstrumentKind` carries data on four of its
  five variants and so cannot itself be declared against; `MarketDataInstrumentKind` is deliberately
  not reused, as it answers a different question. Declared support: Binance spot and margin `Spot`;
  Hyperliquid perpetual `Perpetual` and spot `Spot`; Alpaca `Spot, Option`; IBKR `Spot, Future,
  Option`; mock `Spot, Cfd`. IBKR omits `Cfd` deliberately — the client builds no security type for
  them, so a CFD could only ever reach that venue as some other contract. Scope: the guard is
  checked against `Instrument::kind`, so it catches a kind a client can never represent; it does
  **not** validate a client's own symbol registry against the instrument model — IBKR's
  `ContractConfig.security_type`, for one, stays caller-supplied and unchecked.
  **BREAKING** for external `ExecutionClient` implementors: the const has no default.

- **`ConnectivityDimension` and `UntrackedExchange`** (`rustrade`), the reported detail when a market
  or account event names an exchange the engine does not track — see the Fixed entry below.

- **`UnsupportedCorporateActionReason::AmbiguousSplitTarget`** (`rustrade`), rejecting a stock split
  whose target is not the unique deliverable instrument on its `(base, quote, exchange)` — see the
  Fixed entry below. Appended last to the (`#[non_exhaustive]`) enum, which derives `Ord`.

- **`SimulatedVenue` and `VenueOutcome`** (`rustrade-execution`), the simulated venue's state
  machine split out from the async exchange that drives it — see the Changed entry below.

- **`OrderKey::into_owned_instrument` and `OrderEvent::into_owned_instrument`**
  (`rustrade-execution`), cloning a borrowed instrument key into an owned one. An index that maps an
  `InstrumentIndex` back to an exchange-native name hands out a borrow of the name it owns, so
  anything that stores that key, sends it to another task, or hands it to a venue has to rebuild it
  field by field. `rustrade-execution` already carried one private copy of that rebuild; a second
  driver for the simulated venue would have needed another.

### Changed

- **BREAKING: `Trade` carries the order's cumulative filled quantity** (`rustrade-execution`). A
  fill states two things — that an execution happened, and what it left the order at — and a
  consumer that tracks order state needs both. Until now only the first crossed the API boundary,
  so an order could be advanced only by a separate order snapshot. Where a venue sends no such
  message, or sends one the consumer never receives, the order stood still while its position moved.

  `Trade` gains `order_filled_quantity: Option<Decimal>`, placed after `quantity` — which remains
  the size of *this* execution. `Trade::new` therefore takes one more argument. The field is
  `#[serde(default)]`, so trades serialised before it existed still deserialise, as `None`.

  `InstrumentState::update_from_trade` now advances the order the fill was against to that figure,
  retiring it once nothing remains. Three properties make this safe to drive from a fill stream:

  - **Idempotent.** The order advances to `max(current, reported)` and is never incremented, so a
    re-delivered fill, or two arriving out of order, cannot double-count. Accumulating each
    execution's size would.
  - **Cannot resurrect.** It only ever updates an order already tracked as `Open` with that exact
    exchange id. A fill arriving after its order retired is inert — unlike an order snapshot, which
    reaches an arm that inserts, and which is why that path needs a liveness gate at the client.
  - **Nothing is fabricated.** A venue that does not report a cumulative sends `None`, and the order
    is left for a snapshot or a reconciliation fetch. `None` is not a claim that nothing is filled.

  `Option` is the point rather than an accommodation: whether a venue tells you this is now a visible
  fact in the data instead of an invisible difference between code paths. Reported by Binance Spot
  and Margin over WebSocket (`z`), by Alpaca over WebSocket (`order.filled_qty`) and by Interactive
  Brokers (`cumulative_quantity`, previously discarded); not by Hyperliquid's `userFills`, nor by
  either venue's REST trade history. The simulated venue reports it, so a backtest and a live
  session now agree about what is still working.

  Migration: pass `None` at any call site building a `Trade` that is not a venue-reported execution
  — the engine's own position-flip and expiry-settlement trades do exactly that.

- **Account-event deduplication moved to `client::dedup`** (`rustrade-execution`), shared by the
  Binance and Hyperliquid clients instead of living inside `client::binance::shared`. Crate-internal
  only — nothing public moved, and Binance call sites are unchanged via a re-export. The cache's
  documentation is now venue-neutral, and says why the key carries the instrument: venue ids are
  routinely per-symbol rather than global.

- **`SimulatedVenue` mints trade ids from a sequence of their own** (`rustrade-execution`). They
  were derived from the order's id, which was unique only while one order produced at most one
  fill — no longer true now that an order can fill in part on arrival and again when its remainder
  is crossed, where the two trades would have collided. `Trade::order_id` is still how a trade says
  which order it belongs to.

  `TradeId` also gains the documentation it never had, and a `Display` impl for parity with the
  other id types. Note what it now states: **uniqueness is the venue's to define and is often
  narrower than global** (Binance's are per symbol), and the derived `Ord` is lexicographic byte
  order carrying no chronological meaning — order trades by `Trade::time_exchange`.

- **`AccountState::debit_filled` is replaced by `AccountState::commit`** (`rustrade-execution`),
  taking a `Debit` that names the asset once and splits an arrival into what it settled and what it
  holds. **Breaking.** One arrival is now one fallible ledger operation and one balance
  restatement, including the arrival that both settles a fill and holds against a resting
  remainder. Settling and then reserving as two calls could commit the first and be refused the
  second, leaving the venue's ledger permanently short with no event to say so; asking for the whole
  requirement up front makes that state unreachable rather than merely avoided.


- **A market-driven simulated venue prices a market order from its own book**
  (`rustrade-execution`, `rustrade`). ⚠️ **Behaviour change, and it moves backtest results at a
  non-zero `latency_ms`.** A `SimulatedVenue` in `VenueRegime::MarketDriven` — the regime `SimRunner`
  drives — now prices every fill from the market its driver feeds it, as a live venue prices from
  its own book. It previously used `RequestOpen::market`, the snapshot the sender stamped at
  decision time.

  Combined with booking each request at the instant it arrives, this is what makes `to_venue`
  price-relevant: an order pays the market it reaches, not the market it was decided against. While
  a market order was priced from its request, `latency_ms` changed only *when* a result was
  delivered and never *what* it was, so a backtest could raise it to any value and report identical
  fills. `RequestOpen::market` is now decision-time provenance alone on this path, which is what it
  is documented to be, and the gap between it and the fill is implementation shortfall — a quantity
  that was identically zero while the two were the same snapshot.

  `VenueRegime::RequestPriced` is unchanged and still prices from the request, so `MockExchange` and
  `MockExecution` results do not move. **Nor does anything at `latency_ms: 0`**, where the two
  snapshots are the same instant's.

  A `MarketDriven` venue that has never been fed an instrument now **rejects** a market order in it
  as unpriceable rather than falling back to the requester's snapshot. Falling back would make the
  fill depend on which of the two happened to hold a price.

  **The committed tear sheet moved by one number**: closing USDT on the 40-order fixture, by
  0.0029 on 1312.42 spent — 0.022bp, the price drift over one 50ms outbound leg. Nothing else in the
  artifact changed, because the fixture opens positions and never closes them, so no realised PnL
  or return statistic depends on the fill price.


- **BREAKING**: **`FillModel::fill_price` takes a single `FillContext`, and a fill model no longer
  sees the order's limit price** (`rustrade-execution`).

  ```rust
  // before
  fn fill_price(&self, side, order_price, best_bid, best_ask, last_price) -> Option<Decimal>;
  // after
  fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal>;
  ```

  Two problems went with the old signature. Three prices of one type in a fixed order make a
  transposition a silent mispricing rather than a compile error, and every increase in the
  simulated venue's fidelity — sizes at the touch, depth, a queue position — would have had to
  arrive as yet another argument, breaking every implementation again. **`FillContext` is
  `#[non_exhaustive]`**, so this is the last such break: an implementation only reads it, and all
  of those can arrive as added fields.

  The limit price is gone rather than moved. A limit constrains the *result*, not the pricing: a
  model reads the book and answers where a taker prints, and bounding that by the order's own terms
  is the venue's job. Letting the model see the limit is how two of the three shipped models came
  to return the limit *itself* for a marketable order — a buy limit of 51,000 arriving against an
  ask of 50,000 filled at 51,000, a worse price than a market order got under the same
  configuration — while `MidpointFillModel` returned the midpoint even where that sat above a buy's
  limit. The trait's own docs acknowledged the latter and pushed the obligation onto the caller.
  Removing the parameter makes that class of error unwritable instead of merely documented.

  The venue also used to fold the order's limit into the `last_price` argument, handing the model a
  market that reported the order's own price as a trade that happened. It now passes its snapshot
  as it holds it.

  **No behaviour changes on any path reachable today.** A simulated venue accepts only
  `OrderKind::Market`, which carries no price by construction, so every model was already being
  called with `order_price: None` — the branches deleted here were unreachable. The committed tear
  sheet is byte-identical.

  Migration is mechanical: `fill_price(side, _, market)` becomes `fill_price(fill)`, reading
  `fill.side` and `fill.market`.

- **BREAKING: a simulated venue's open orders are held in price-time priority**
  (`rustrade-execution`). `AccountState`'s open orders move from a
  `FnvHashMap<ClientOrderId, _>` to `OpenOrders`, which keeps the map for lookup by id and adds a
  per-instrument, per-side queue ordered by `(price, arrival, insertion)`.
  `AccountState::orders_open` keeps its iterator signature; `AccountState::new` now takes
  `OpenOrders`, and `AccountState::orders`/`orders_mut` expose it.

  `OpenOrders::insert` takes the `Reservation` held against the order — `None` only for one the
  venue did not book itself — and `OpenOrders::remove` hands both back as a `RestingOrder`. The
  reservation is a field of the order rather than a parallel map because the two have exactly one
  lifetime: an order leaving the book takes its reservation with it, and a reservation outliving its
  order is held against nothing.

  A tick that crosses two resting orders with only enough balance to fill one fills whichever comes
  first. Read off a hash map that is an arbitrary choice, which a rebuild or a different
  `ClientOrderId` can silently reverse — so two runs of one backtest need not agree. Price-time
  priority is both the reproducible rule and the one real venues use. It has to be the structure
  rather than a sort at the call site, or matching sorts every open order on every tick.

  Insertion sequence is part of the key, not decoration: two orders at one price and one instant
  otherwise compare equal, and a `BTreeMap` would keep only one — an order vanishing from the book
  rather than merely being mis-ranked.

  An open order with no limit price is kept for reporting but never queued. An order with no price
  to wait at has nothing to wait for; it can only arrive through a configured `initial_state`.

  Nothing rests yet, so no result moves and the committed tear sheet is byte-identical.

- **BREAKING: `SimRunner` and `backtest` require `MarketKind: VenueMarketUpdate`**
  (`rustrade`). Satisfied by `DataKind`, so no in-tree caller changes. A custom market event kind
  needs one small implementation — see `VenueMarketUpdate`, and prefer delegating to the engine's
  own `InstrumentDataState` over re-deriving prices.

- **BREAKING: `FeeModel::compute_fee` takes a `Liquidity`** (`rustrade-execution`), naming whether
  the fill made or took liquidity. `PercentageFeeModel` gains an optional `maker_rate`, and
  `PercentageFeeModel::new` / `::maker_taker` replace literal construction.

  Venues price the two sides differently, often by a wide margin, and a maker rebate is the whole
  economics of quoting. Without the flag every fill is charged the taker rate — which
  systematically overstates the cost of exactly the strategies that rest orders to earn the maker
  side, and does it silently. `Liquidity::Taker` is the default and the conservative direction: it
  overstates cost rather than inventing profit.

  **Existing behaviour and configuration are unchanged.** `maker_rate` defaults to absent, in which
  case `rate` is charged on both sides, and a config written before the field existed deserialises
  and prices identically. Both current call sites pass `Liquidity::Taker`: every order the
  simulated venue accepts is marketable on arrival, and `InstrumentState` has no maker/taker
  information to read, since a `Trade` does not carry one. A maker rebate is a negative
  `maker_rate`.

- **A simulated venue's open orders keep their arrival stamps** (`rustrade-execution`).
  `AccountState::update_time_exchange` rewrote `Open::time_exchange` on every open order each time
  the venue's clock advanced. Only balances are restated now.

  An order does not become a different order because time passed, and the stamp is the instant the
  venue accepted it. Rewriting it was invisible only because nothing rests: every order fills on
  arrival, so the orders it could reach were those an `initial_state` seeded — which it moved to
  whenever the clock last ticked, and the further the run got, the wronger they were. It was also
  O(open orders) on every event.

- **The simulated venue's ledger models a reserved balance** (`rustrade-execution`). `free` is what
  an order may draw on, `total` is what the account holds, and the difference is held against
  something — the split `Balance` has always described and this ledger could not previously
  represent.

  An `initial_state` copied from a live account with margin reserved is now usable as configured.
  It was formerly refused outright with `SimulatedVenue cannot model a reserved balance`, because a
  ledger in which every order fills on arrival had no way to express an amount held back, and the
  fill path wrote `free` and `total` from one number — so carrying the configuration would have
  erased the reserved portion silently. `AccountState` gains `reserve`, `settle` and `debit_filled`,
  and the two hand-rolled balance arms in `open_order` collapse onto them.

  **Reported results are unchanged**, which is checked rather than asserted: a market order fills on
  arrival, so it reserves and settles in one step and emits exactly **one** balance restatement, as
  before. A balance is an absolute restatement rather than a delta, so emitting the intermediate
  state would have reported a balance the account never held. The committed tear-sheet artifact in
  `rustrade/tests/data/` is byte-identical across the change.

- **`quick-xml` 0.41 → 0.42** (`rustrade-data`, `ibkr` feature). The bump's headline break is that
  `QName<'a>` now wraps `&'a str` rather than `&'a [u8]`, with `AsRef<str>` replacing
  `AsRef<[u8]>`. Our exposure is a single line: `root_element_name` in the IBKR Flex parser no
  longer wraps the element name in `String::from_utf8_lossy`. **No behaviour change** — that reader
  is built with `Reader::from_str`, so its input was already guaranteed UTF-8 and the lossy
  conversion could never have substituted a replacement character. The two `quick_xml::de::from_str`
  call sites, which do the bulk of Flex parsing, are untouched.

  The bump adds and removes no dependency: the lockfile delta is the version line alone, and
  `quick-xml`'s own `[dependencies]` section is byte-identical across the two releases. We continue
  to take `features = ["serialize"]` only, so `encoding`/`encoding_rs` — the non-UTF-8 decoding path
  this release reworks — is still not compiled. `#![forbid(unsafe_code)]` remains crate-wide. The
  tier-2 re-review this crate's entry mandates is recorded in `.github/tier2-dependencies.txt`.

- **`binance-sdk` 69.1.0 → 69.2.3** (`rustrade-execution`, `binance` feature). No code change: this
  bump needs none, unlike 60.0.0 → 69.1.0. The three `binance_sdk::common` internals the margin
  user-data stream couples to were re-verified before merge, and the first two hold by construction
  — `common/websocket.rs` is byte-identical to 69.1.0, so `WebsocketApi::send_message`, the
  `WebsocketMessageSendOptions` signing fields and `WebsocketEventEmitter::subscribe`'s sequential
  event drain are unchanged. `common::utils::send_request` keeps its 7-argument shape and still
  injects `timestamp`, signs with the URL-encoded `get_signature`, appends `signature` and sets
  `X-MBX-APIKEY`, so the hand-rolled `userListenToken` POST is still signed as intended.

  One behaviour change is worth knowing even though it does not reach us: `build_websocket_api_message`
  now signs a **signed** WebSocket frame over the plain payload (`get_signature_unencoded`) rather
  than the URL-encoded one. Binance's WS API signs the plain payload, so this is a fix — but every
  `send_message` call here passes `WebsocketMessageSendOptions::new()`, i.e. unsigned with no API
  key, because the listen token is the sole auth on those frames. The signed branch is unreachable
  from this crate today; 69.2.3 is simply the first version in which it would be correct.

  The new `stocks` feature, and the `wss://nbstream.binance.com/equity` host that comes with it, are
  not enabled — we take `spot` and `margin_trading` only.

- **`ibapi` 3.3.0 → 4.0.1** (`rustrade-data`, `rustrade-execution`, `ibkr` feature). A major upgrade
  with four consumer-visible changes. **The outbound order wire format is unchanged and provably so**
  — ibapi's entire order encoder (`src/orders/common/encoders.rs`) is byte-identical across the two
  versions. All of the 4.0 order-side churn is on the decode and routing side.

- **BREAKING: `IbkrHistoricalData::fetch_option_chain` takes `exchange: Option<&str>`**
  (`rustrade-data`), replacing `&str` where `""` meant "all exchanges". The parameter is TWS's
  `fut_fop_exchange`, a *futures*-options filter: for any underlying that is not a future, pass
  `None` and TWS returns one entry per listing exchange. Naming a routing exchange — `Some("SMART")`
  included — filters the result to zero rows, which the old signature made easy to do by accident.
  `None` is now omitted from the wire entirely rather than sent as an empty string; TWS treats the
  two identically. Migration: pass `None` where you passed `""`.

- **Historical IBKR tick sizes are decimal, and a tick with no size is dropped** (`rustrade-data`).
  ibapi 4.0 types `TickLast::size` and `TickBidAsk::size_bid`/`size_ask` as `Option<f64>` instead of
  `i32`, because IBKR models sizes as decimals on the wire and the old integer parse silently
  truncated them — a crypto tick of `0.5` decoded as `0`. Fractional sizes now survive into
  `PublicTrade::amount` and `OrderBookL1` levels. `None` means TWS sent no value at all, which is
  distinct from a real `Some(0.0)`; since neither type can encode "size unknown", such a tick is
  dropped with a `warn!` rather than fabricated as zero. **Also note**: the synthetic id in
  `PublicTrade::id` is derived from the tick's size, so the same logical tick now hashes to a
  different id than it did under ibapi 3.x.

- **An unrecognised IBKR order status is reported live rather than rejected** (`rustrade-execution`).
  ibapi 4.0 preserves a status string it does not model as `OrderStatusKind::Unknown(raw)` instead of
  failing the whole subscription with `Error::Parse` — which previously could take down the
  long-lived order-update stream the moment IBKR shipped a new status. rustrade treats that variant
  as active/`Open` and logs it at `warn!` with the raw string. That keeps the order-id mapping alive
  so the account stream can resolve the order's real state; treating it as a rejection would drop the
  mapping for an order that may well be live in the market and discard its executions and
  commissions. An order that is in fact dead is reaped by the existing stale-mapping sweep. During
  placement the same status yields "held/pending" rather than falling through to the placement
  timeout, which on the bracket-order path would have cancelled all three legs.

- **Behaviour change to know about, with no compile-time signal**: ibapi 4.0 classifies a code-399
  order message carrying a `Warning:` line as a warning, and routes a warning owned by a
  request-bound subscription as a non-terminal notice — which `iter_data()`/`timeout_iter_data()`
  drop. A held-until-RTH 399 therefore no longer closes a `place_order` subscription; it is dropped,
  the subscription stays open, and the following `OrderStatus(PreSubmitted)` now arrives there
  instead of only on the account stream. The 399 form *without* a `Warning:` line still surfaces as
  an error and is still treated as "held/pending". Both paths are handled. IBKR integration tests
  require a live TWS gateway and are `#[ignore]`d, so this bump has **not** been exercised against a
  real gateway.

- **The balance assertions in `SimulatedVenue` now panic on the engine's thread** (`rustrade`).
  Nothing about when they fire has changed — an unfunded quote asset was always a panic — but with
  no task between the venue and the engine, the panic surfaces on the caller's thread rather than
  inside a spawned task whose `JoinError` the caller had to interpret. `cfd_panics_when_the_quote_asset_is_unfunded`
  pins the message, which is unchanged.

- **The simulated venue's state machine is split from the async exchange that drives it**
  (`rustrade-execution`). `MockExchange` was one type doing two jobs: it owned the ledger, the
  pricing and the fill accounting, *and* the channels, the spawned tasks and the latency sleeps.
  Everything in the first group moves to a new `SimulatedVenue` — synchronous, transport-free and
  latency-free — which `MockExchange` now holds as `pub venue: SimulatedVenue` alongside
  `latency_ms`, `request_rx` and `event_tx`. What a backtest observes is unchanged; what changes is
  that the venue can be driven by something other than a `tokio` task without reimplementing it, and
  that a request's **ordering obligation is carried by the venue's return type** rather than by the
  comments on one driver's queue.

  `SimulatedVenue::open_order` and `cancel_order` return
  `VenueOutcome<Response> { events: Vec<UnindexedAccountEvent>, response: Response }`, whose rustdoc
  states that obligation: every event must reach the client **before** the response, and in the
  order given. A balance here is an absolute restatement rather than a delta — successive fills
  report `9_999_500`, `9_999_000`, `9_998_500` — so a driver that delivers two out of order does not
  merely reorder history, it leaves the client holding the wrong number. The guarantee is the
  venue's to state; enforcing it stays each driver's to keep.

  **This is not a pure refactor, and it breaks the public API:**
  - `MockExchange`'s `exchange`, `fee_model`, `fill_model`, `instruments` and `account` fields moved
    onto the venue — `exchange.account` becomes `exchange.venue.account`. `order_sequence` and
    `time_exchange_latest` are **no longer public**: resetting the sequence mints duplicate
    `OrderId`s and `TradeId` is derived from it, so the duplicate would reach the trade ledger.
    Read them through `SimulatedVenue::order_sequence` and `SimulatedVenue::time_exchange`; the
    clock advances only through `SimulatedVenue::advance_time`, which takes the instant the caller's
    own latency model produced. `instruments` stays public — a consumer mutating it is a supported
    bypass, and the rustdoc says so.
  - `MockExchange::open_order`, `cancel_order`, `account_snapshot`, `time_exchange`,
    `validate_order_kind_supported` and `find_instrument_data` are gone; call them on `venue`. They
    are deliberately **not** forwarded, and `MockExchange` deliberately does **not** `Deref` to its
    venue: with either, `mock_exchange.open_order(..)` would still compile and book a fill whose
    events never enter the emission queue — silently reintroducing the out-of-order delivery fixed
    under #294 below, by way of a typo.
  - `open_order` takes **only** the request. It previously also took the market snapshot as a
    separate argument while `RequestOpen::market` already carried one, so a single path held two
    copies that could disagree with nothing to arbitrate. Set the snapshot on the request.
  - `OpenOrderNotifications` is no longer public: it was `open_order`'s second return value, and
    what it described is now `VenueOutcome::events`.
  - `cancel_order` is replaced rather than moved. Its body was `unimplemented!()` — the only one in
    either crate — and it returned a type its own request channel cannot accept: a seven-field
    `Order<.., Result<Cancelled, _>>` where `MockExchangeRequestKind::CancelOrder` wants the
    two-field `UnindexedOrderResponseCancel`. It could not answer the channel it existed for. The
    venue now returns a correctly typed rejection: only Market orders are accepted and they fill on
    arrival, so no order ever rests to be cancelled, and that is a property of the venue rather than
    of any transport carrying it. A driver forwards the rejection instead of dropping the caller's
    `oneshot`.
  - The venue acknowledges its own fill. `ack_trade` previously ran in the driver, so the ledger and
    the events describing it were written on opposite sides of the seam and a driver could update
    one without the other. A later request on the venue now sees the trade regardless of when its
    events are delivered.
  - The venue's rejection reasons and its unfunded-balance panic now name `SimulatedVenue` rather
    than `MockExchange`, because that is the type that produces them and a second driver will have
    no `MockExchange` anywhere in the picture. Code matching on those strings needs updating; the
    `ExecutionBuilder` panic that screens instrument kinds is unrelated and unchanged.

  Groundwork for [#289](https://github.com/Niqnil/rustrade/issues/289) and Stage 3 of
  [#279](https://github.com/Niqnil/rustrade/issues/279): a deterministic backtest driver needs to
  decide *when* a fill's events land relative to market events, which it can only do if something
  other than a spawned task can ask the venue what those events are.

- **`HistoricalClock` no longer mixes wall-clock time into simulated time** (`rustrade`).
  `time()` returned the most recent event's `time_exchange` *plus the real time elapsed since that
  event was processed*; it now returns that timestamp verbatim. The interpolation existed so the
  clock would not appear frozen on a sparse feed — a presentation property bought at the cost of
  reproducibility, because this clock is not merely read for display. It is closed into the
  simulated exchange client, which calls it on every request, and the resulting instant stamps
  `Filled::time_exchange`, `Trade::time_exchange` and `AssetBalance::time_exchange`; it also seeds
  `TradingSummary::time_engine_start`/`time_engine_end`, the denominator of every annualised
  statistic. A fill's timestamp was therefore `last_event.time_exchange + wall_clock_elapsed +
  latency_ms / 2`, and it fed back — `process` advances the clock off `trade.time_exchange`, so the
  drift ratcheted simulated time forward and produced the out-of-order-event warnings the clock
  logs about itself. Measured on a three-event backtest, 50 runs previously produced **50 distinct**
  sets of terminal timestamps; they now produce **one**. Backtests run concurrently
  (`run_backtests` joins them), so sibling runs were perturbing each other's results.

  **Behaviour change to know about:** between events the clock does not advance. A strategy that
  reads `time()` twice without an intervening event sees one instant, and a sparse feed leaves it
  standing still for as long as the data does. That is the correct reading of simulated time — no
  simulated time passes where no data does — but code that measures elapsed real time by
  differencing `time()` will now measure the dataset instead. `LiveClock` is unchanged and remains
  the right clock for live trading. No serialised format changes: the affected field was private
  and `HistoricalClock` derives only `Debug`/`Clone`.

  This removes wall-clock dependence from the *timestamps* in a backtest. It does not make a
  backtest reproducible on its own — where a fill lands among market events is still decided by
  task scheduling ([#289](https://github.com/Niqnil/rustrade/issues/289)), which is why the same
  fixture still varies between three and four orders opened. (#289)

- **A drained shutdown now ends from the execution side rather than on request quiescence**
  (`rustrade`). `Shutdown::AfterDrain` previously terminated the `Engine` as soon as nothing was
  `OpenInFlight` or `CancelInFlight`. That signal is wrong: an order's *response* is what clears it
  from flight, but the `Trade` and the balance that the fill actually consists of are delivered
  separately and may not have been read yet. `Shutdown::AfterDrain` now only marks the `Engine`
  draining and signals every `ExecutionManager`; each manager finishes what it owes, forwards the
  account events those produced, and only then closes its channel, which ends the `Engine`'s feed
  and with it the run. `System::shutdown_after_backtest` correspondingly **awaits**
  `account_to_engine` instead of aborting it. `Shutdown::Immediate`, which is what live trading
  uses, is unchanged. (#281)

- **`ExecutionManager` owns its AccountStream; `init` no longer returns it separately**
  (`rustrade`). `init` returned the AccountStream merged with the response channel, which ended the
  combined stream as soon as *either* side finished and left the manager unable to sequence the
  two — it did not hold the thing it had to drain. It now returns a single `Stream` carrying
  everything the manager emits, responses and account events alike, which ends exactly when the
  manager has finished. `ExecutionManager` gains an `account_stream` field, and its `RequestStream`
  and `Client` parameters gain a `'static` bound (both already had to satisfy it in practice, since
  the manager is spawned as a task). Its `Debug` implementation is now hand-written rather than
  derived, because a boxed `Stream` is not `Debug`.

- **`MockExchange::open_order` takes the market snapshot as an explicit second argument**
  (`rustrade-execution`), so a downstream mock wrapper can override the price the venue fills at.
  `MockExchange::run` reads it off the request before forwarding.

- **`MockExchange` emits a filled order's events from one ordered task** (`rustrade-execution`).
  It previously spawned two independent tasks per fill — one for the response, one for the balance
  and trade notifications — which slept for the same latency and then raced. It now sleeps once and
  sends balance, then trade, then the response. That mirrors a real venue (a trade is booked before
  the order can be reported `FullyFilled`) and makes "the client has its response" imply "every
  account event for this order has already been sent".

- **`backtest` now fails a run in which every open request was rejected** (`rustrade`), returning
  the new `BarterError::BacktestAllOrdersRejected { rejected, reason }` — carrying the exchange's
  own first reason — instead of a summary of zeros that looks like a flat strategy. Partial
  rejections are deliberately left alone, since an insufficient balance is a legitimate simulated
  outcome a strategy should experience, and a strategy that sends no requests at all never trips it.

- **`Shutdown` is now an enum** (`rustrade`): `Shutdown::Immediate` keeps today's behaviour — stop
  at once, abandoning anything in flight — and the new `Shutdown::AfterDrain` stops generating
  orders and terminates only once no order is left `OpenInFlight` or `CancelInFlight`.
  `System::shutdown_after_backtest` sends `AfterDrain`; `System::shutdown` and `System::abort`
  still send `Immediate`, so live shutdown does not start waiting on a venue that may be slow or
  unreachable. The drain is bounded by each `ExecutionManager`'s `request_timeout`, and orders
  merely *resting* at the venue do not hold it up.
  *Breaking:* `Shutdown` was a unit struct, so every construction site needs a variant — which is a
  compile error rather than a silent change of behaviour. `EngineEvent::shutdown()` is unchanged
  and still means `Immediate`; `EngineEvent::shutdown_after_drain()` is new.

- **`ProcessAudit` carries a `shutdown` flag** (`rustrade`) recording that the `Engine` stopped for
  a reason the audited event does not itself express — currently a completed `AfterDrain` drain,
  where the terminating event is the ordinary account update that resolved the last in-flight
  order. Kept on the audit so an `AuditManager` replica reaches the same stop decision from the
  stream alone. `#[serde(default)]`, but `ProcessAudit`'s derived `new` gains an argument.

- **`EngineMeta` carries a `draining` flag** (`rustrade`) for the same barrier, cleared by
  `Engine::reset_metadata`. `#[serde(default)]`.

- **The `databento` module now documents that the data it retrieves is not redistributable**
  (`rustrade-data`). Our MIT licence covers *our code* and confers no rights in a provider's data —
  the same split already recorded for London Strategic Edge. The module rustdoc now states the
  restriction, spells out what it means in practice (retrieved records are for internal use; do not
  commit them as fixtures, example datasets, CI artifacts or golden files) and links the terms. The
  `download_databento_fixtures` example previously instructed the reader to commit its output; it
  now writes to a gitignored `local-data/databento/` and says plainly that committing it is a
  breach.

- **`binance-sdk` 60.0.0 → 69.1.0** (`rustrade-execution`, `binance` feature). Nine majors, but the
  version number tracks Binance's REST surface rather than dependency churn: the SDK's dependency
  set is byte-for-byte identical across the whole range, and the only manifest change is the removal
  of an `nft` feature we never enabled. The bump is **behaviour-preserving on the wire** — no request
  this crate sends changes shape or value — and the entire migration is a consequence of the SDK
  replacing stringly-typed parameters with generated enums:
  - **`isIsolated`, order `type` and `sideEffectType` are now typed enums**, one generated per
    endpoint, where they were `String`. Every variant serialises to the string it replaces
    (`"TRUE"`/`"FALSE"`, `"LIMIT"`, `"AUTO_BORROW_REPAY"`, …), so the margin cross/isolated mode,
    order kinds and borrow policy all map exactly as before — the compiler now checks what was
    previously a hand-built string.
  - **`GET /api/v3/openOrders` returns its own response struct** (`GetOpenOrdersResponseInner`)
    rather than sharing `allOrders`' `AllOrdersResponseInner`. The two are structurally identical;
    the open-order converter is now generic over the ten fields it actually reads, so a future SDK
    change to any *other* field cannot silently affect open-order parsing.

  No public API of this crate changes: the SDK enums are confined to the client internals, and
  `MarginSideEffect` / `BinanceOrderType` keep their existing shape. The three
  `binance_sdk::common` internals the margin user-data stream depends on were re-verified against
  the 69.1.0 source and all still hold — `common/websocket.rs` is in fact byte-identical between the
  two versions, so the sequential-callback guarantee the margin `account_stream` relies on for
  soundness is unchanged. **Known, pre-existing and not introduced by this bump:** binance-sdk logs
  the full signed WebSocket request — including `apiKey` and `signature` — at `DEBUG` level
  (`api_secret` is never logged). Enabling `DEBUG` tracing for that crate will put short-lived
  credentials in your logs.

- **`ibapi` 3.2.0 → 3.3.0** (`rustrade-data`, `rustrade-execution`, `rustrade-instrument`, `ibkr`
  feature). Two consequences reach this crate's public API, because `ibapi` types are exposed
  directly on it — `HistoricalRequest::bar_size` is an `ibapi` `BarSize` and `ToDuration` is
  re-exported from `rustrade-data::exchange::ibkr::historical`:
  - **`BarSize` gains a `Min4` variant**, mapped here to a fixed 4-minute `IntervalStep` so
    `Candle::close_time` stays the exclusive `open + interval` boundary at that resolution. The enum
    is **not** `#[non_exhaustive]`, so downstream exhaustive `match`es over `BarSize` need a new arm.
    The variant is inserted between `Min3` and `Min5` — at index 8, not appended — but every
    existing variant keeps its exact TWS wire string (`Display` drives the wire, matched on variant
    identity, never on ordinal) and its serde *name*. So nothing shifts for the TWS protocol or for
    a name-based format (JSON, TOML, YAML). **A positional serde format is the exception**: under
    `bincode`/`postcard` every variant from index 8 onward moves by one, and any `BarSize` persisted
    that way needs migrating. rustrade itself uses no such format and does not persist `BarSize`.
  - **`ibapi`'s `fundamental` module is gone** — `Client::fundamental_data`, `FundamentalData`,
    `FundamentalReportType`, and `TickType::FundamentalRatios` (tick id 47, which now decodes as
    `Unknown`). IBKR removed `reqFundamentalData` from the TWS API in 10.47. A breaking removal in
    an upstream *minor* release; rustrade never used any of it, so nothing here changed, but a
    downstream crate reaching through to those items via its own `ibapi` dependency will not compile
    against 3.3.0.

  Also inherited, and worth knowing if you run the `ibkr` feature against a live gateway: **the
  handshake now advertises TWS server version 225 instead of 221**, so a modern TWS may negotiate
  newer field layouts. No decoder in `ibapi` branches on the four new version constants, and the
  order wire is unchanged — 3.x places orders over protobuf, and the encoder delta is two optional
  fields that are omitted at their default values, so the bytes rustrade sends for an order are
  byte-identical to 3.2.0. But this repo's IBKR integration tests all require a live TWS and are
  `#[ignore]`d, so **the bump has not been exercised against a real gateway.**

  `ibapi` is tier-2 and pinned; re-reviewed at 3.3.0 with the dependency surface confirmed
  unchanged — see `.github/tier2-dependencies.txt`.

- **Silent assumptions in the new LSE and streaming code are now observable.** None of these change
  a decoded value; each replaces a quiet assumption with something a caller can see.
  - `merge_time_sorted` trips a `debug_assert!` naming the offending input when one is not sorted
    ascending (`rustrade-data`). Enforcing the obligation would need buffering, defeating the O(1)
    memory the merge exists for; *detecting* it needs only the previous timestamp per input. The
    check and its state are compiled out of release builds entirely.
  - The Parquet decoder `warn!`s once per artifact when a `price`/`ask` tick export populates the
    `volume` column, which that layout discards — an L1 quote has no undifferentiated size field.
    The column was previously never opened, so a provider that started populating it would have been
    dropped with zero observability (`rustrade-data`, `lse-parquet` feature).
  - A `429` response now drains its body before being converted to `LseError::RateLimited`, so the
    connection returns to the pool instead of being closed and re-handshaked on the caller's retry
    (`rustrade-data`, `lse` feature).

- **A candle page carrying a bar past the requested `end` is now a typed error, not a silent trim**
  (`rustrade-data`, `lse` feature). `fetch_candles` trimmed such a bar away and ended the stream
  `Ok`. The upper bound sent to the vault is `end - interval + 1s` against a parameter that is
  *exclusive* on open time, so the newest bar a compliant page can carry is the one closing exactly
  on `end` — a later one can only come from a vault that ignored the range it was given, which is
  the same silently-ignored-parameter failure as a page repeating its cursor, already terminal.
  Trimming and continuing returned a series that looked complete while the response that produced
  it was untrustworthy. Now surfaced as `LseError::UnexpectedCandleRange`, carrying the symbol,
  cursor, page and `end`. Every in-range bar on the offending page is yielded first, so nothing the
  response did contain is lost. The lower bound is deliberately **not** symmetric: it is widened by
  one interval on purpose, so bars closing before `start` are still trimmed without comment.
  **⚠️ Behaviour change**: a fetch that previously returned a short-but-successful series against
  such a provider now ends with an `Err` after the in-range bars.

- **`ExchangeId`'s `Display` now renders the canonical `snake_case` name** (`rustrade-instrument`).
  It derived `derive_more::Display` with no format attribute, so `format!("{}", BinanceSpot)` was
  `"BinanceSpot"` while `as_str()`, serde and every configuration file said `"binance_spot"`. Two
  spellings for one identity is a defect rather than a formatting preference: it is the root cause
  of the `InstrumentNameInternal` divergence fixed below, and it leaked into user-facing
  diagnostics — `SocketError::Unsupported` and `IndexError::ExchangeIndex` named an exchange
  matching nothing the user had written. `Display` now delegates to `as_str`, so the two cannot
  drift again.
  **⚠️ Behaviour change**: anything that formats an `ExchangeId` — log lines, error strings, and
  any key or filename built by interpolating one — changes spelling. Code that needs the variant
  name instead should use `{:?}`.

- **`InstrumentConfig` now derives `name_internal` from `name_exchange`, not from the underlying
  pair** (`rustrade`, `system::config`). `From<InstrumentConfig>` built the identity key from
  `(exchange, base, quote)` and ignored both `kind` and `name_exchange`, so two configurations
  differing only in `kind` produced the same `InstrumentNameInternal`. That is not hypothetical:
  `ExchangeId::Okx` serves spot, futures, perpetuals and options under one variant, and an exchange
  offering both a stock and a CFD on one symbol is the reason `InstrumentKind::Cfd` is distinct from
  `Spot` at all. Since `IndexedInstrumentsBuilder` now rejects a duplicate `name_internal`, such a
  pair was inexpressible through `SystemConfig` — it failed at startup with no way around it.
  The exchange-side name is what the venue itself uses to tell the two apart (Okx `BTC-USDT` vs
  `BTC-USDT-SWAP`; IBKR `AAPL` vs `AAPL.CFD`), so identity now derives from it and discriminates
  wherever the venue does.
  **⚠️ This renames every config-derived instrument**, e.g. `binance_spot-btc_usdt` →
  `binance_spot-btcusdt` for a config whose `name_exchange` is `BTCUSDT`. The same persisted-state
  migration applies as for the `InstrumentNameInternal` fix below — see that entry.
  **⚠️ It also renumbers `InstrumentIndex`.** `IndexedInstrumentsBuilder` sorts instruments by
  `name_internal`, so changing that key changes the sort order and therefore which instrument each
  index denotes. Indices are read **positionally** into engine state, the audit replica and
  backtest replay streams, so any state persisted under the old naming — snapshots, recorded
  audit streams, serialized `InstrumentIndex` values — refers to different instruments after this
  change and cannot be loaded against a new build. Rebuild it from the config rather than
  migrating it in place. Ordering is unaffected only where a config's `name_exchange` happens to
  sort identically to its old `base`/`quote` derivation, which is not something to rely on.

- **`load_trades_from_dbn` / `load_quotes_from_dbn` now document a caller obligation**
  (`rustrade-data`, `databento` feature; documentation only, no behaviour change). Both tag every
  record with the caller-supplied instrument key and never read the per-record `instrument_id` from
  the DBN header — which the live path *does* resolve, via `PitSymbolMap`. A multi-instrument file
  therefore decodes silently with every event attributed to one instrument. The rustdoc now states
  that these are correct only for single-instrument files.

- **`DefaultInstrumentMarketData` now consumes `DataKind::Candle`** (`rustrade`). It previously
  tracked only trades and L1 and ignored every other variant behind a catch-all `_ => {}`, so an
  engine fed a candle-only feed was silently inert — `price()` returned `None`, no position could be
  valued, and nothing reported a problem. Candle-first data sources therefore required a custom
  `InstrumentDataState` that every user had to copy from an example.
  **This changes behaviour for existing feeds.** An instrument receiving candles (or candles and
  trades) with no L1 book now has a price where it previously had none, moving `pnl_unrealised` and
  anything derived from it. An instrument with only an L1 book and trades — no candles — is
  unaffected: the book still wins outright.
  The rule ranks the two *regimes* differently, because the three stamps are not drawn from one
  clock. **Within the tick regime, fixed precedence:** the L1 book wins over the last trade
  whenever it has a mid to contribute (a one-sided or never-received book contributes nothing and
  falls through to the trade, so the precedence never costs a price). `OrderBookL1::last_update_time`
  is a *payload* field and several venues publish no book instant at all, so their connectors stamp
  it from the host clock, while a trade's `time_exchange` is the venue's own — ranking those against
  each other would let a host running a few hundred milliseconds behind the venue flip every mark
  from the book mid to the last trade, and an NTP step flip it back, with no log and no error.
  **Across regimes, recency:** a candle wins when its `close_time` is strictly later than the held
  tick's stamp. A fixed order there would let a stale input shadow a fresh one indefinitely — on a
  mixed feed one provider alone can produce, such as a session of quote ticks followed by a year of
  daily bars, a year-old book would mark every position after it and the tear sheet would look
  entirely normal. That gap is usually a regime change measured in days to years, which survives
  clock skew of any realistic size — though subscribing to L1 and candles concurrently is supported,
  and on a venue whose book instant is host-stamped that narrows it to the bar interval, leaving a
  skew-sized window after each bar close. An exact tie goes to the tick, since `close_time` is the
  exclusive period end and an observation stamped at that instant belongs to the next period.
  *Known limitation, stated on the method:* the flip side of the fixed precedence is that an L1 book
  which **freezes while trades keep arriving** shadows those trades until it resumes. A strategy
  needing trade-led marks on such a feed should implement its own `InstrumentDataState`.
  The struct gains a `candle: Option<Candle>` field, so its positional `new()` and its serialized
  shape both change. `#[serde(default)]` is applied to **that field only, not to the container**, so
  state written by a build predating the field still deserializes with `candle: None` instead of
  failing on a missing key — serde requires an absent field to be declared defaultable even when its
  type is `Option`, and deriving `Default` does not change that. Per field rather than
  container-wide because `l1`'s `Default` is not a neutral value: a container-level default would
  make a snapshot truncated before `l1` load as an epoch-stamped empty book, which `price()` reports
  as "no price yet" — indistinguishable from an instrument that never ticked. Such a snapshot is
  now rejected.
  `OrderBook` (L2), `Liquidation` and `OptionGreeks` remain excluded, now with a
  stated reason each in place of the catch-all; `Liquidation` in particular is a forced fill at a
  potentially dislocated price and must never reach `price()`.

- **`OrderBookL1::last_update_time` now documents a producer obligation, and names the in-tree
  producers that cannot meet it** (`rustrade-data`). It should carry the venue's own instant and
  match the wrapping `MarketEvent::time_exchange`. Downstream state orders L1 updates on this field
  rather than on the event's, so a connector stamping it from a local clock gets a staleness guard
  keyed on it that can reject legitimately newer updates and freeze the held book.
  **Not every in-tree producer satisfies it, and the docs now say so.** Binance Spot's `bookTicker`
  payload carries no venue timestamp (the deserializer defaults the field to `Utc::now()`), and the
  IBKR quote path stamps it from a host-clock parameter. Both are venue limitations rather than
  connector defects — there is no instant to carry — so the field is documented as best-effort with
  the two exceptions named at the site. `DefaultInstrumentMarketData::price` was changed to stop
  ranking this stamp against a venue trade stamp for exactly this reason; see that entry.

- **`BacktestMarketData::stream()` items are now `Result<_, BarterError>`, and a source failure
  aborts the backtest** (`rustrade`). The item type was infallible, which was adequate only while
  the sole implementation was fully in-memory. A source that reads incrementally — a file, a
  decoder, a paginated fetch — can fail after the stream has opened, and with no error channel the
  only options were to truncate the stream or panic. Truncating is the dangerous one: the run would
  complete and return a perfectly normal-looking `BacktestSummary` computed over however much of the
  dataset happened to be read, with nothing to distinguish it from a complete run.
  `backtest` now returns that error instead of a result, and never produces a summary over a
  partially-read dataset. `MarketDataInMemory` is unaffected behaviourally (it yields `Ok`) and its
  constructor is unchanged, so callers that only *use* it need no edit; custom implementations of
  the trait must wrap their items.

- **`MockExchange` now supports `InstrumentKind::Cfd`** (`rustrade`). `generate_mock_exchange_instruments`
  panicked on any non-`Spot` kind via a catch-all, so backtesting or paper-trading a CFD instrument
  failed at execution-build time — making CFD-quoted datasets unusable despite being correctly
  modelled. A CFD fill is the same price × quantity arithmetic as spot (the `contract_size`
  multiplier is applied engine-side), so the mock now maps it through, re-resolving the CFD's
  settlement asset to its exchange name. Other kinds still panic; that is a capability limit of the
  mock, not a statement about which kinds are executable.

- **`IndexedInstrumentsBuilder` now rejects duplicate `InstrumentNameInternal`s**
  (`rustrade-instrument`). `InstrumentStates` is keyed on `InstrumentNameInternal` but read
  *positionally* by `InstrumentIndex`, and nothing enforced that the two agreed. The existing
  `Instrument` dedup does not cover it — it removes only instruments equal in *every* field, so two
  genuinely different instruments sharing a name survived it, then collapsed into one map entry.
  Every `InstrumentIndex` past the collision then resolved to the wrong instrument's state, with
  positions, unrealised PnL, orders and tear sheets attaching to the wrong instrument and only the
  final index panicking. The invariant is now checked at build time: `build`/`new` panic naming the
  duplicate, and the new fallible `IndexedInstrumentsBuilder::try_build` /
  `IndexedInstruments::try_new` return `IndexError::DuplicateInstrumentNameInternal` instead.
  `IndexError` is now `#[non_exhaustive]`; downstream exhaustive `match`es need a wildcard arm.

- **`InstrumentKind::eq_market_data_instrument_kind` is exhaustive on `self`**
  (`rustrade-instrument`). Its `_ => false` fallthrough meant a new `InstrumentKind` variant
  compiled clean and then silently failed to bind its market-data subscription — an instrument
  configured, indexed, and permanently dataless, invisible to both `cargo build` and clippy. A
  missing arm is now a compile error. Behaviour for existing variants is unchanged.

- **Corporate-action split eligibility is single-sourced as `InstrumentKind::is_split_eligible`**
  (`rustrade`). The live handler and its audit replica previously carried hand-mirrored
  `matches!(kind, InstrumentKind::Spot)` guards whose drift was caught only after the fact by a
  parity test. The rule being pinned is *the deliverable equity*; `Spot` is only its current
  spelling. No behaviour change.

- **BREAKING: `Candle.volume` and `Candle.trade_count` are now `Option` (`Option<Decimal>` /
  `Option<u64>`)** (`rustrade-data`, `subscription::candle`). A candle producer that carries no
  consolidated volume or no trade count must now say so with `None` — an un-ignorable "unknown" —
  rather than fabricating a `0` a consumer cannot distinguish from a genuine zero-volume /
  zero-trade bar (the direct precedent is `PublicTrade.side: Option<Side>`). Per-producer: Binance
  klines/REST and Hyperliquid carry real values (`Some`, including a venue-reported `Some(0)` on a
  gap-filled bar); Databento OHLCV has no trade-count field, now `trade_count: None` (was `0`); IBKR
  maps its `-1` "not available" sentinel on volume/count to `None` (was a clamped `0`); Massive now
  passes its already-optional trade count through unchanged (was `unwrap_or(0)`); the two London
  Strategic Edge producers report `volume` only where the dataset carries it (the FX quote tape
  reports neither field) and never synthesise a count. `aggregate_candles`
  propagates absence: any `None` constituent makes the aggregated bucket's `volume`/`trade_count`
  `None` (an unknown component makes the sum unknown, never a silent under-count). `Candle` also now
  derives `Eq` and `Hash` (all fields qualify), so it can be embedded in `Eq`/`Hash` engine state.
  Migration: **match on the `Option` and decide per call site.**
  ```rust
  match candle.volume {
      Some(volume) => /* a real, venue-reported figure */,
      None => /* the venue reports none; propagate the unknown, do not substitute */,
  }
  ```
  The hazard to check first is **aggregation**. `unwrap_or_default()` compiles everywhere and is
  the wrong answer precisely where this change matters: summing, averaging or ratio-ing volume
  across bars, where a substituted `0` silently under-counts the total and reads as a real result.
  If a total must stay meaningful, propagate the absence the way `aggregate_candles` does — any
  `None` constituent makes the aggregate `None`. Reach for `unwrap_or_default()` only for display
  or for a call site where a fabricated zero is genuinely indistinguishable from the truth.
  The **serde contract** moves with the type: an absent `volume` / `trade_count` key now
  deserializes to `None` where it used to be a hard error, so a payload this crate previously
  rejected is now accepted as "unknown"; a pre-migration `{"volume": 0}` still reads back as
  `Some(0)`, and `None` serializes as an explicit `null` rather than being skipped.

- **BREAKING: Massive aggregates now declare what they were built from, and forex bars report
  `volume: None` *and* `trade_count: None`** (`rustrade-data`, `massive` feature). Two provider
  facts were being read as if they said something else, and both produced numbers that look
  ordinary:
  - A forex aggregate's `v` and `n` are **not traded volume and not a transaction count**. The
    provider generates forex bars "from quoted bid/ask prices rather than executed trades", so `v`
    counts quote updates — a quantity with no units in common with a share count, which a VWAP, a
    volume filter or a liquidity screen would consume as though it had. `n` is documented just as
    generically ("the number of transactions in the aggregate window"), and the same fact overrides
    it: a bar generated from quotes contains no transactions, so `n` is a quote-update count too —
    the same quantity as `v`, differing only in units. Gating one and passing the other through
    would leave `candle.trade_count` reporting quote ticks in the hundreds per minute regardless of
    liquidity, so a `trade_count >= 50` liquidity filter would pass on every forex bar and look like
    it was working — bit-for-bit the defect gating `v` removes. Forex bars now report **both** as
    `None`, the crate's existing "the venue reports none" signal, on the REST and the WebSocket
    path alike.
  - The WebSocket aggregate's `z` is documented verbatim as *"The average trade size for this
    aggregate window"* and was being decoded as a trade **count**. `WsAggregateMsg.trade_count:
    Option<u64>` is therefore renamed `average_trade_size: Option<Decimal>`. The `u64` was also a
    latent parse failure: `z` is normally fractional, so the field failed to deserialize and
    `parse_ws_message` discarded **the entire aggregate** as an unknown event type. WebSocket
    aggregates now report `trade_count: None`; REST keeps its `n`.

  `AggregateBar::into_candle`, `AggregateBar::into_candle_with_step` and
  `WsAggregateMsg::into_candle` gain a leading `AggregateProvenance` parameter (`TradeTape` /
  `QuoteTape`) so the classification is made once, at the call site that knows the ticker, rather
  than re-derived per bar. The type names the bar's **source**, not one of its fields, because that
  is what the provider fact is about and what decides the meaning of every activity count on the
  bar. `AggregateProvenance::for_ticker` applies the provider's own `C:` prefix convention, matched
  ASCII case-insensitively since nothing upstream normalises a caller-supplied ticker. Migration:
  pass `AggregateProvenance::for_ticker(ticker)`, or `AggregateProvenance::TradeTape` if the ticker
  is known to be an equity.

- **BREAKING: `IbkrHistoricalData::fetch_option_chain` now returns `OptionChainResult`, and no
  longer discards already-decoded entries on a mid-stream IB error** (`rustrade-data`, `ibkr`
  feature). The method previously failed fast on the first error yielded mid-enumeration,
  returning `Err` and dropping every `OptionChainEntry` already received — even though each entry
  is decoded from one complete IB message and is valid in isolation. It now mirrors the historical
  tick methods: entries received before the error are returned in the new `#[non_exhaustive]`
  `OptionChainResult { entries, truncation_error }`, with `truncation_error: Some(reason)` flagging
  a confirmed early end of enumeration (`None` on a clean end — which also disambiguates a
  legitimately empty catalog, e.g. a routing-`exchange` filter, from a truncated one).
  Migration: read the entries via `result.entries` (or iterate the result directly —
  `IntoIterator` yields the entries, preserving the old `for chain in chains` ergonomics) and
  check `result.truncation_error` where completeness matters. (#184)
- **`MassiveError` is now `#[non_exhaustive]`** (`rustrade-data`). Lets new variants (such as the
  pagination-robustness errors above) be added without further breaking changes. **Breaking** for
  downstream code matching `MassiveError` exhaustively — add a wildcard (`_`) arm.
- **BREAKING: `MassiveRestClient::with_base_url` now returns `Result<Self, MassiveError>`**
  (`rustrade-data`). The base URL is parsed into its trusted origin once, at construction, and cached
  on the client — so a base URL that is not a valid URL, or one whose scheme is not `http`/`https`,
  now fails fast with `MassiveError::InvalidInput` here instead of surfacing as a deferred error on
  the first request, and every `next_url` origin check compares against the cached origin rather than
  re-parsing the base URL per page. (Rejecting non-`http(s)` schemes at construction avoids a
  confusing failure mode: a scheme such as `file:` parses but yields an opaque origin that never
  compares equal, which would otherwise brick every request with a misleading `UntrustedNextUrl`.)
  Migration: append `?` or `.expect(..)` to existing `with_base_url(..)` calls. (#198)
- **`EngineEvent` is now `#[non_exhaustive]` and gains a `CorporateAction` variant** (`rustrade`).
  Marking it non-exhaustive lets future engine-driven event variants be added without further
  breaking changes. **Breaking** for downstream code matching `EngineEvent` exhaustively — add a
  wildcard (`_`) arm. **serde/replay note:** the new variant changes the serialized form of
  `EngineEvent`. Audit logs written by this version may contain `CorporateAction` ticks that older
  library versions cannot deserialize (unknown variant), so wrappers that persist and replay the
  audit stream across this version boundary must account for it.
- **`EngineOutput` is now `#[non_exhaustive]`** (`rustrade`). New engine-driven outputs (e.g. the
  corporate-action observables above) can be added without further breaking changes. **Breaking**
  for downstream code matching `EngineOutput` exhaustively — add a wildcard (`_`) arm.
- **Corporate-action `ratio` fields are typed `SplitRatio`, not `Decimal`** (`rustrade`). The new
  `EngineOutput::OptionPositionAdjustedForSplit` and `OptionPositionsRequireIdentityChange` outputs
  carry `ratio: SplitRatio`, preserving the strictly-`> 0` type invariant across the observation
  boundary (it was previously discarded back to a raw `Decimal`). `InvalidSplitRatio`'s rejected
  value is now read via `.rejected()` rather than a public tuple field. Relevant only to code
  tracking this unreleased corporate-action line.
- **`BacktestArgsConstant` gains a required `aux_events` field, and `run_backtests` / `backtest` gain
  an `AuxEvents` generic** (`rustrade`). **Breaking** for downstream code constructing
  `BacktestArgsConstant` via a struct literal — add `aux_events: NoAuxEvents` (the struct's new
  `AuxEvents` parameter defaults to `NoAuxEvents`) or supply a custom `AuxEventSource`. The
  `run_backtests` / `backtest` **functions** also gain a trailing `Aux` type parameter; function type
  parameters cannot carry a default, so callers that spell the generics explicitly (turbofish, or a
  fully type-annotated function pointer) must account for the extra argument. Callers that rely on
  inference are unaffected.
- **`backtest` now returns `BacktestResult { summary, engine_state }`, not a bare `BacktestSummary`**
  (`rustrade`). The terminal `EngineState` is returned alongside the summary so callers can inspect
  post-run state directly — open positions, balances, instrument state — which the aggregate
  `TradingSummary` (closed-position statistics only) cannot express. This makes the net effect of a
  notional-preserving corporate action assertable through the public async `backtest` path (e.g. a
  stock split's rescaling of a position left open at shutdown). **Breaking**: replace `summary` with
  `result.summary` at the call site (e.g. `backtest(..).await?.summary`); the new terminal state is
  `result.engine_state`. `run_backtests` is **unchanged** — it still returns `MultiBacktestSummary`
  and does not retain per-run `EngineState` (drive `backtest` directly when the terminal state is
  needed).
- **`ContractExpiry` now advances the backtest clock to the contract's expiry instant** (`rustrade`).
  When the engine processes an `EngineEvent::ContractExpiry`, the `HistoricalClock` now advances to
  the expiring instrument's `expiry` (read from its `InstrumentKind`) before synthesising the
  settlement fill, so the fill — and the resulting `PositionExit` — is stamped at the expiry instant
  rather than the prior market tick. Previously the event carried no timestamp on its payload and
  left the clock unmoved (unlike `CorporateAction`, which advances to its `effective_time`).
  Non-breaking: adds an `EngineClock::advance_to` **default** method (a no-op, so `LiveClock` and any
  downstream `EngineClock` impl are unaffected) and a new `InstrumentKind::expiry()` accessor
  (`rustrade-instrument`, `Some` for `Future`/`Option`, `None` otherwise). A backtest that injects a
  `ContractExpiry` via an `AuxEventSource` must now position it in the merged stream by the target
  instrument's own `expiry` (the harness enforces `Timed::time == expiry` with a hard pre-merge
  panic, mirroring the existing `CorporateAction` `effective_time` check), so a mismatch fails loudly
  instead of silently ordering the expiry at one instant while settling it at another.
- **Alpaca client error variants** (`rustrade-data`, feature-gated `alpaca`). `AlpacaOptionsError` is
  now a type alias of the shared `AlpacaRestError`, which adds an `InvalidCredential` variant. The
  `AlpacaOptionsClient` constructor now reports a credential that cannot be encoded as an HTTP header
  value as `InvalidCredential`, where the credential-error path previously surfaced as `EnvVar`.
  `AlpacaRestError` is `#[non_exhaustive]`, so exhaustive matchers already require a wildcard arm;
  only callers that branched on the specific credential-error variant need to update. `AlpacaRestError`
  also gains a `NotCloneable` variant: the shared retry helper now **returns** it (instead of
  panicking) when a request body cannot be cloned for a retry — unreachable for the GET/query-string
  requests the client issues today, but recoverable for a future streaming-body caller.
- **`MarketDataInMemory::new` now hard-asserts sorted input** (`rustrade`). Construction `assert!`s —
  in all builds, not behind `debug_assert!` — that events are sorted ascending by
  `MarketEvent::time_exchange`; previously unsorted input was accepted silently and would yield a
  non-monotonic backtest clock and out-of-order engine feed. Mirrors `AuxEventsInMemory::new`.
  **Breaking** only for callers that were (incorrectly) supplying unsorted data — observable failure
  over silent corruption.
- **`alpaca` and `massive` features no longer enable global float `Decimal` serialization**
  (`rustrade-data`). Both features previously enabled `rust_decimal/serde-float`, a **global**
  feature whose side effect — through Cargo feature unification across the workspace — was to flip
  every `Decimal`'s default `Serialize`/`Deserialize` to a lossy `f64`. They now enable the
  field-level `rust_decimal/serde-with-float` instead, so `Decimal` keeps its deterministic,
  lossless string wire format everywhere by default. **Breaking** for any downstream that built with
  `--features alpaca` / `--features massive` and relied (intentionally or as a side effect) on the
  global float form: fields that must serialize as floats now need an explicit
  `#[serde(with = "rust_decimal::serde::float")]` (or `float_option`). The integration clients that
  require it already carry this attribute.
- **IBKR historical tick fetches now surface mid-stream errors** (`rustrade-data`, feature-gated
  `ibkr`). Bumping `ibapi` to 3.2.0 adopts its new `SubscriptionItem` tick envelope, which exposes
  IB errors mid-stream that the previous pin (3.0.1) dropped silently. On such an error,
  `fetch_historical_ticks` and `fetch_historical_bid_ask` now log a `warn!` and stop, returning the
  ticks collected so far rather than an unexplained short batch. **Breaking**: both methods now
  return `HistoricalTicks<T>` instead of `Vec<T>` — a `#[non_exhaustive]` struct exposing the
  collected `ticks` plus a `truncation_error: Option<String>` carrying the formatted IB error when a
  fetch was cut short, so callers can distinguish a confirmed mid-stream error from a normal short
  end-of-data batch (and see *why*) programmatically instead of by parsing logs. `HistoricalTicks<T>`
  also implements `IntoIterator` (yielding the ticks) for callers that only need the data. Migration:
  read `.ticks` for the previous `Vec<T>`, or iterate the value directly.
- **`EngineOutput` shrunk ~936 → ~232 B** (`rustrade`). Its `AlgoOrders` and `Commanded` variants
  embedded large order aggregates (`GenerateAlgoOrdersOutput` directly, `ActionOutput` via
  `Commanded`) that pinned the enum's size, so the `ProcessAudit`/`AuditTick` value copied on
  **every** processed event was ~936 B — even on the common no-order market tick. Root-boxing those
  aggregates' order payloads (see the `SendRequestsOutput`/`GenerateAlgoOrdersOutput` entry below)
  shrinks them to ~144 B / ~96 B, both well under the ~232 B `PositionExit` variant that now floors
  the enum, so both variants are carried **inline** — no per-variant heap allocation and no pointer
  indirection on the audit path — and `EngineOutput`'s stack size (and the per-tick copy) drops
  proportionally. The variant shapes are unchanged (`AlgoOrders(GenerateAlgoOrdersOutput)`,
  `Commanded(ActionOutput)`), so matching/constructing them needs no box wrapper or deref. **No wire
  change**: the audit format is byte-identical.
- **`ActionOutput::GenerateAlgoOrders` variant removed** (`rustrade`). The variant was never
  constructed by the engine — `Command` has no algo-order variant, `Engine::action()` only emits
  `CancelOrders`/`OpenOrders`/`ClosePositions`, and the per-tick algo path builds
  `EngineOutput::AlgoOrders` directly — so it was reachable only through the derived `From` impl. Its
  ~928 B `GenerateAlgoOrdersOutput` payload set `ActionOutput`'s size floor; removing it drops the
  enum ~928 → ~608 B (largest remaining variant `ClosePositions`). **Breaking** only for downstream
  code that matched or constructed `ActionOutput::GenerateAlgoOrders` (no in-tree or known downstream
  use). Migration: delete any such match arm; algo-order work is surfaced via `EngineOutput::AlgoOrders`.
- **`SendRequestsOutput` and `GenerateAlgoOrdersOutput` order payloads are now boxed** (`rustrade`).
  Each `OrderEvent`/error/refusal is stored boxed inside its `NoneOneOrMany` field
  (`SendRequestsOutput::sent`/`errors`, `GenerateAlgoOrdersOutput::cancels_refused`/`opens_refused`),
  shrinking `GenerateAlgoOrdersOutput` ~928 → ~144 B and `ActionOutput` ~608 → ~96 B (small enough
  that its `#[allow(clippy::large_enum_variant)]` is removed). Shrinking the payloads at the root is
  what lets `EngineOutput` carry those aggregates inline (above) instead of behind an outer `Box`.
  **Breaking** for downstream code that destructures these public fields: the collection item type is
  now `Box<…>`, so bind and
  deref — e.g. `output.sent.iter().map(|order| &**order)` (or the provided `output.sent_iter()`
  helper, which yields `&OrderEvent`), or `NoneOneOrMany::One(Box::new(order))` when constructing.
  Field/read access is unchanged (auto-derefs through the box: `order.key`, `order.state`).
  **No wire change**: `Box<T>` serializes identically to `T`.

- **BREAKING: `DataError::Lse` carries a machine-readable `kind`** (`rustrade-data`, `lse`
  feature). The variant was `Lse(String)`, so a consumer could not tell a resumable
  `LseError::RateLimited` from a terminal `LseError::Deserialize` without substring-matching a
  `Display` — a classification that changes on any wording edit. It is now
  `Lse { kind: LseErrorKind, message: String }`, matching the shape the sibling `DataError::Databento`
  already uses. `LseError` itself cannot be nested structurally (it wraps a `reqwest::Error`, which
  is neither `Clone` nor serialisable), so the flattening stays — but the classification now
  survives it. The new public `LseErrorKind` is `#[non_exhaustive]` with eight variants
  (`Authentication`, `RateLimit`, `Network`, `Timeout`, `Api`, `Decode`, `InvalidInput`, `Io`) and
  an `is_resumable()` predicate; `LseError::kind()` derives it through an **exhaustive** match, so a
  new `LseError` variant is a compile error here rather than a silent fall-through to a default.
  Migration: `DataError::Lse(message)` → `DataError::Lse { message, .. }`, or match `kind` where the
  distinction matters.

- **BREAKING: `DataError` is now `#[non_exhaustive]`** (`rustrade-data`). Variants are added as
  integrations land, and two of them (`Databento`, `Lse`) exist only under their own feature — so
  the variant set a downstream `match` sees already depended on the feature selection it built with,
  and a wildcard arm was already required in practice. The attribute makes that a compile-time
  contract instead of something a consumer discovers when a feature flag or a release moves, and
  matches the sibling `LseError`, `IndexError` and the new `LseErrorKind`. Matches inside
  `rustrade-data` stay exhaustively checked, so a new variant is still a compile error at every
  in-crate site. Bundled with the `DataError::Lse` reshape above so downstream matchers absorb one
  breaking window rather than two. Migration: add a `_ => ...` arm to any exhaustive `match` on
  `DataError`.

- **BREAKING: `IndexedInstruments` now rejects a non-positive `contract_size`** (`rustrade-instrument`).
  `contract_size` multiplies every money quantity derived from an instrument — quote notional,
  realised and unrealised PnL, and any notional-scaled fee model — and neither degenerate value
  failed anywhere downstream. Zero makes all three zero, so a backtest trades freely, is charged
  nothing, never moves, and reads as a strategy that found no edge; a negative value inverts the
  sign of PnL, so a losing strategy reports a profit. `try_build`/`try_new` now return the new
  `IndexError::InvalidContractSize` (and `build`/`new` panic with it, as they already do for a
  duplicate name). Checked through `InstrumentKind::contract_size`, so it covers `Perpetual`,
  `Future`, `Option` and `Cfd` uniformly — `Spot` reports a hard `Decimal::ONE` and can never trip
  it. **Breaking** for any configuration that was silently carrying a zero or negative multiplier;
  such a collection now fails at build time rather than producing a meaningless run.
  `IndexError` is `#[non_exhaustive]`, so the variant itself is additive.

- **`LseVaultClient::submit_export` rejects a wholly-future range** (`rustrade-data`, `lse`
  feature). The export allowance is five per hour and a rejected submit still consumes one, so a
  fat-fingered year burned an export and returned a valid, complete-schema, **zero-row** artifact
  with no error at any layer — the provider's silent-empty trap. The new pure predicate
  `LseExportRange::is_wholly_after(today)` is checked at submit against `Utc::now().date_naive()`,
  leaving the constructor pure and testable. It allows **one full day of slack**: the maximum real
  UTC offset is +14, so a caller's local "today" can be at most UTC's tomorrow. It therefore cannot
  false-positive on a legitimately-today range while still catching a wrong year.

- **The `"ALL"` export rejection is now scoped to the equity datasets** (`rustrade-data`, `lse`
  feature). `"ALL"` is a literal that matches nothing rather than a request for every symbol, so an
  export naming it spends one of five hourly exports on an empty artifact — but `ALL` is also
  Allstate's real ticker, which is why the rejection is case-sensitive. It now applies only to
  `LseDataset::Stocks | Etf`, the classes that share the venue and symbology where that listing
  exists; on any other dataset `"ALL"` is rejected without the Allstate caveat in the message. The
  error text is dataset-aware for the same reason.

- **`QuotaStatus::is_exhausted` split into two predicates** (`rustrade-data`, `lse` feature).
  London Strategic Edge meters streaming and bulk export against one shared allowance, but they are
  separate dimensions: a consumer gating a candle backfill on the combined answer stopped fetching
  for up to an hour after five exports, with terabytes of byte allowance left. `is_byte_allowance_exhausted()`
  and `is_export_allowance_exhausted()` are the ones to branch on; `is_exhausted()` remains as their
  union, now documented as usually the wrong question.

- **`take_market` rejects a backwards `time_exchange` in release, not only under `debug_assert`**
  (`rustrade`, `backtest`). `MarketDataInMemory::new` hard-asserts ascending order in release,
  commented that an unsorted stream "would silently produce a non-monotonic clock and wrong
  simulation results in release". `MarketDataStreamed` pushed that obligation to the caller's
  factory, where the only check was a `debug_assert` inside `merge_time_sorted` — compiled out of
  release, and present at all only if the factory happened to use that helper. An out-of-order event
  is now recorded as `BarterError::BacktestMarketData` and ends the stream through the existing
  source-failure path, so a wrong run fails rather than returning `Ok` with a normal-looking
  summary. The message names both instants. Repeated timestamps are still accepted (ties are the
  common case on a tape) and `MarketStreamEvent::Reconnecting` is not treated as out-of-order.
  `TimedMergeStream` is now **fused** and implements `FusedStream`, without which the abort was not
  an abort: the next poll fell through to draining the aux stream, emitting events at instants the
  market data never reached.

- **BREAKING**: **`ConnectivityState` gains a `role: VenueRole` field** (`rustrade`), and
  `all_healthy()` now consults only the dimensions that role says the venue actually has. Without
  this, any venue supplying market data without an account — which the new `data_venue` makes
  ordinary — would hold its `account` at `Reconnecting` forever, so `ConnectivityStates::global`
  could never reach `Healthy`, and everything gated on global health would be permanently degraded.
  The role is derived per dimension rather than per provider, which matters: marking only the data
  venue `DataOnly` fixes half the trap, leaving the *execution* venue waiting on a market-data
  subscription that is never made. Migration: struct literals and exhaustive destructuring patterns
  must supply the field — use the new `ConnectivityState::new(role)`, or `..Default::default()`,
  which yields the pre-existing `VenueRole::Both` semantics. The field is `#[serde(default)]` to
  `Both`, so state persisted before it existed deserialises unchanged.

- **BREAKING**: **`ConnectivityStates::exchanges` is an `FnvIndexMap`** (`rustrade`), not a
  SipHash-keyed `indexmap::IndexMap`. It is looked up by `ExchangeId` on **every** market event now
  that resolution precedes the global-health short-circuit (see the Fixed entry on the
  untracked-exchange panic), and a fieldless enum key is exactly the shape SipHash's fixed
  per-call setup cost is worst for. This also matches every sibling per-event keyed structure —
  `InstrumentStates`, `AssetStates`, `MultiExchangeTxMap`. Iteration order is unchanged: `IndexMap`
  is insertion-ordered regardless of hasher. Migration: the field is public, so code naming its type
  or building one directly needs `rustrade_integration::collection::FnvIndexMap`; `IndexMap`'s API is
  otherwise identical.

- **BREAKING**: **The `ExchangeId`-keyed connectivity updates are now fallible** (`rustrade`).
  `ConnectivityStates::update_from_market_event`, `update_from_market_reconnecting` and
  `update_from_account_reconnecting` return `Result<(), UntrackedExchange>`, and
  `EngineState::update_from_market` propagates it — see the Fixed entry on the untracked-exchange
  panic. The `ExchangeIndex`-keyed accessors stay panicking, deliberately: those keys are derived
  from the same `IndexedInstruments` the collection was built from, so an out-of-range one is a
  library bug rather than a misconfigured input, and is not something a caller could handle.
  `UpdateFromMarketOutput` and `UpdateFromAccountOutput` each gain an `UntrackedExchange` variant and
  are now `#[non_exhaustive]` (adding the variant was already breaking, so the future-proofing is
  absorbed here rather than costing a second break later).

- **BREAKING**: **`generate_empty_indexed_connectivity_states` takes the execution venues**
  (`rustrade`), as `Option<&FnvHashSet<ExchangeId>>`. Pass `None` to keep the previous
  instrument-derived behaviour. See the Fixed entry on the account connection dimension.

- **BREAKING**: **`Instrument::map_exchange_key` takes a lookup closure**, not a pre-resolved key
  (`rustrade-instrument`): `(self, exchange: NewExchangeKey)` becomes
  `(self, find_exchange: impl Fn(&ExchangeKey) -> NewExchangeKey)`. One key cannot serve two venues:
  the old shape could only stamp the execution venue's key onto the data venue, which is wrong by
  construction once the two differ. Migration: pass a closure returning the key you used to pass —
  `instrument.map_exchange_key(|_| key.clone())` reproduces the old behaviour exactly for an
  instrument with no `data_venue`. `DataVenue::map_exchange_key` takes the same closure shape, but is
  new API rather than a change.

- **`UnindexedAccountSnapshot`s omit data-only venues instead of reporting them empty** (`rustrade`).
  `From<&EngineState> for FnvHashMap<ExchangeId, UnindexedAccountSnapshot>` iterated every tracked
  exchange, so a venue that only supplies market data produced an **empty** snapshot. The two claims
  are not the same: an empty snapshot asserts a known, drained account, which a caller cannot
  distinguish from a real one that has gone to zero — and seeding a `MockExecutionConfig::initial_state`
  from it would stand up a mock account at a venue nothing trades on. A missing `ExchangeId` now means
  "no account here", so callers must not assume every tracked exchange appears as a key.

- **`EngineOutput::CorporateActionAlreadyProcessed` has two emitters** (`rustrade`), distinguished by
  its `instrument` field: the pre-existing target-level replay suppression, and the new per-option
  one described in the Fixed entry below. Its rustdoc previously claimed no other observable
  accompanies it, which is no longer true — a suppressed chain adjustment emits one per skipped
  option alongside an aggregate warning.

### Removed

- **`MarketPrices`** (`rustrade-execution`), structurally identical to the new `MarketSnapshot` that
  replaces it, and **`market_prices` from `MockExchangeRequestKind::OpenOrder`**. Once `RequestOpen`
  carried the snapshot, the channel message held it twice — two copies that could disagree with
  nothing to arbitrate between them — and the variant grew to three times the size of the next
  largest. The venue now reads the snapshot off the request it was sent.

- **Committed Databento DBN test fixtures** (`rustrade-data`). `es_trades_sample.dbn.zst` and
  `es_quotes_sample.dbn.zst` held real CME `GLBX.MDP3` records. Databento licenses market data per
  subscriber, and its [User Agreement](https://databento.com/legal/databento-user-agreement) defines
  "Redistribution" to cover the publication or distribution of covered data and "all other means of
  furnishing such data or other information derived from the same to entities other than Customer",
  requiring use to stay internal absent prior written approval from **both** Databento and the
  relevant exchange. Shipping those captures in a public MIT repository was exactly that, so they
  are gone and the paths are gitignored to stop them returning. The offline transformer tests now
  generate synthetic DBN at run time instead, which also makes them stricter: every record is known,
  so they assert that *all* records transform rather than merely that some do. The trade-off is
  honest and recorded in the test module — encoding and decoding with the same `dbn` version is a
  round trip, so wire-format drift affecting both halves equally would not be caught. Consumers are
  unaffected: fixtures were never part of the published crate.

- **`EngineOutput::OptionPositionsUnadjustedForSplit`** (`rustrade`). The placeholder option-split
  signal is removed in favour of the precise pair `OptionPositionAdjustedForSplit` (standard, applied)
  and `OptionPositionsRequireIdentityChange` (non-standard, wrapper-handled). Relevant only to code
  tracking this unreleased development line, where both the old and new variants are pre-release.

- **BREAKING**: **`Ord`/`PartialOrd` on `Timed<T>` — and transitively on
  `DefaultInstrumentMarketData` (`Ord`/`PartialOrd`) and `AssetState` (`PartialOrd`)** (`rustrade`).
  The derived `Timed` ordering compared `value` before `time`, so `Vec<Timed<_>>::sort()` silently
  produced a value-sorted, non-chronological order — and a time-first ordering is no safer (it would
  collapse same-instant entries in `BTreeSet`/`BinaryHeap` via the `Ord`/`Eq` contract). Ordering is
  now intentionally not provided; sorting on a chosen field fails to compile instead of silently
  misbehaving. Migration: `events.sort_by_key(|timed| timed.time)` for chronological order (the
  in-tree practice already everywhere). The two containing types lose their (equally meaningless,
  lexicographic field-order) derived orderings with it.

### Fixed

- **BREAKING: an Alpaca subscription is now confirmed symbol by symbol, not by counting replies**
  (`rustrade-data`). Alpaca answers a multi-symbol subscribe with a single frame listing the
  symbols it actually registered. The client used the standard validator, which succeeds once it
  has seen the expected *number* of non-error replies — and `expected_responses` was 1. A
  confirmation naming one of two requested symbols was therefore indistinguishable from one naming
  both, and the caller was handed a stream silently subscribed to less than it asked for. The same
  gap let `[{"T":"success", ...}]`, which names no symbols at all, satisfy the subscribe.

  `AlpacaWebSocketSubValidator` replaces the counting validator: every requested subscription must
  be named in a confirmation before `init()` returns, and anything still outstanding when the
  timeout expires fails the subscribe and is reported by name.

  **This can surface as a subscribe error where one previously succeeded** — that is the point, but
  it is a behaviour change for anyone who was unknowingly running a partial subscription. The
  `Connector::SubValidator` associated type for the Alpaca connectors changes accordingly, and the
  `expected_responses` override is gone, since coverage rather than a count now decides.

  Note this does **not** mean a confirmed symbol will produce data promptly. Alpaca's crypto feed
  publishes a quote on top-of-book change, and the delay before a symbol first ticks is large and
  variable — 1s, 15s, 96s and 132s for four symbols confirmed on one connection in a single 300s
  window. Absence of data is not evidence of a failed subscription.

- **An Alpaca fill recovered after a disconnect now reports where it left the order**
  (`rustrade-execution`). Recovery reads the account-activities endpoint, whose FILL activities
  carry the order's cumulative filled quantity as `cum_qty`. The client discarded that field, so a
  recovered fill advanced the position and left the order untouched — precisely the orders a
  reconnect exists to repair. It is now parsed into `Trade::order_filled_quantity`, so the order
  advances from the fill itself, with no extra API call and no reconciliation fetch.

  **This also corrects a dedup mis-keying between the two paths.** Both key a fill as
  `"{order_id}:{cumulative}"`, but only the WebSocket path used the venue's own cumulative;
  recovery reconstructed one by counting executions from zero *within the recovery batch*. For an
  order that had already partly filled before the window, the two paths therefore produced
  different keys for the same execution, and it could be delivered twice. The key is now taken from
  `cum_qty`, so it agrees with the WebSocket path by construction rather than by reconstruction.
  Where Alpaca omits the field the previous counting behaviour is kept unchanged, including its
  limitations.

  Binance Spot and Margin recovery is unaffected and unchanged: REST `myTrades` reports executions
  only, with no cumulative, so a recovered fill there still reports `None` rather than a figure
  invented from a second endpoint. Both clients now say so at the call site, and
  `Trade::order_filled_quantity` documents which producers report it.

- **A Binance Spot fill's order snapshot now reaches the consumer** (`rustrade-execution`). The
  account stream deduplicates events before forwarding them, and an order snapshot's dedup key was
  the order's exchange id alone. An order's acknowledgement and every fill against it carry that one
  id, so the acknowledgement — which reports nothing filled — suppressed each fill snapshot behind
  it and `Open::filled_quantity` never moved. The defect fixed below was therefore corrected in the
  converter and undone one stage later, on Binance Spot only; Alpaca derives dedup keys from
  executions alone and was unaffected.

  The key now carries the order's cumulative filled quantity, so successive states of one order stay
  distinct while a genuinely re-delivered frame still collapses. That suppression is load-bearing
  rather than an optimisation: a replayed acknowledgement for an order that has since retired is a
  partially-filled snapshot for an untracked order, which the engine inserts as a live resting order.

  Every test covering the change below drives the converter directly, which is upstream of the gate
  that discarded its output. The new tests drive a frame through convert-then-deduplicate — the seam
  where this failed.

- **A REST order snapshot is stamped with when the order last changed, not when it was created**
  (`rustrade-execution`, Alpaca and Binance Spot). The engine orders an order's states by
  `Open::time_exchange` and discards a snapshot older than the state it already tracks. Both clients
  stamped a fetched order with its creation time, which is identical across every snapshot of that
  order — so once a WebSocket fill had advanced the tracked order, a reconciliation fetch was thrown
  away as stale, silently, for exactly the partially-filled orders it exists to repair. Reconciling
  order state after a reconnect is a documented caller obligation on both clients, and it had stopped
  discharging anything.

  Both clients now prefer the venue's last-update field (Binance `updateTime`, Alpaca `updated_at`),
  falling back to creation time only where the venue omits it. `Open::time_exchange` and
  `Open::filled_quantity` now document what a producer must put in them.

- **A WebSocket partial fill now advances `Open::filled_quantity`** (`rustrade-execution`,
  Alpaca and Binance Spot). Both clients mapped one venue frame to at most one `AccountEvent`, and
  `filled_quantity` is only ever carried into engine state by an order snapshot. The fill arms
  emitted the execution and nothing else, so `filled_quantity` was written only when the order was
  first acknowledged — where it is `0`. Between acknowledgement and the next REST reconciliation, a
  half-executed order read as having its full original quantity still working, and anything sizing,
  netting or risk-checking off `quantity_remaining()` over-counted by the amount already filled.

  A fill frame genuinely carries two facts — the execution print and the order's new cumulative
  filled quantity — so it now maps to both a `Trade` and an `OrderSnapshot`. The execution is always
  emitted first: a fully-filled snapshot retires its order, and routing a fill against an order that
  has already been retired is a strictly harder problem than routing it against a live one.

  This also settles a completed order. A `fill` (not just a `partial_fill`) reports nothing left to
  fill, which is how the engine learns the order is done; previously neither client's WS path ever
  moved an order out of `Open`, leaving a resting order that no longer existed at the venue until
  REST reconciliation removed it.

  A fill is written back as an `Open` snapshot only when the frame's own order status says the order
  was still working — `partially_filled`/`filled` on Alpaca, `PARTIALLY_FILLED`/`FILLED` in Binance's
  `X` field. A fill arriving after its order's terminal frame therefore still reports its execution,
  but cannot resurrect a retired order as a resting one. IBKR and Hyperliquid were never affected:
  both venues send order state and executions as separate messages, so each already mapped to its own
  event.

  The two internal converters return `[Option<UnindexedAccountEvent>; 2]` rather than
  `Option<UnindexedAccountEvent>`. Both are private; no public API changed.

- **A Hedging fill arriving after its order retired now reaches the position the strategy chose**
  (`rustrade`). In `OmsMode::Hedging`, routing-table lifetime was coupled to membership of
  `InstrumentState::orders`: retiring an order pruned the `exchange_id → ClientOrderId → PositionId`
  chain that a fill arriving *after* its terminal snapshot needs, so the fill opened a position under
  its raw exchange `OrderId` and that order's PnL was split across two slots with nothing to rejoin
  them. `update_from_order_snapshot` compensated — but by restoring those entries into the same live
  maps, so the next retirement pruned them again. The window held **one** order per instrument, and
  only for an order retired as `Open`-with-nothing-left or `FullyFilled`. A **cancelled** order got no
  compensation at all, so an IOC's fill reported after the cancel that closed it never routed — which
  is the case `Cancelled::filled_quantity` exists for.

  `cleanup_routing_tables` now **demotes** that chain into a new `InstrumentState::retired_routing`
  instead of dropping it, and `update_from_trade` consults it once both live lookups have missed. The
  window spans `MAX_RETIRED_ROUTING` (64) retirements per instrument, evicting oldest first; a fill
  beyond that bound falls back exactly as before.

  Only a chain that resolves end to end is demoted, and that is what keeps the corporate-action split
  path out of it. That path prunes `position_ids` **by value** while leaving the order resting, so the
  join finds no `PositionId`, nothing is kept, and a late fill there still reaches the fallback —
  deliberately, because routing it would reopen a position a reverse split floored to zero. The
  one-order compensation is retained rather than replaced: an order that fills fully on ack has no
  `exchange_id_to_cid` entry at the moment `cleanup_routing_tables` runs, so there is nothing to
  demote, and the entries it restores are what the *next* retirement demotes.

  Two consequences beyond the split itself are also closed. Because both live lookups missed, the fill
  reached the no-order-matched arm and was counted under `TearSheet::fills_unmatched` — conflating it
  with a genuinely external fill, for which one position per order is a defensible reading, and
  leaving the split-position banner silent on a real split. And before falling back, that arm buffers
  a fill into `pending_fills` whenever any *other* order is `OpenInFlight`; a buffered fill is only
  released by an ack for an order still tracked in `orders`, so a fill for an already-retired order
  was never replayed and never dropped, growing that `Vec` for the rest of the run. The retired map is
  consulted before the buffer, so neither happens.

  `retired_routing` is `#[serde(default)]` so existing snapshots load, stays empty under
  `OmsMode::Netting` where one position key makes the failure unreachable, and is cleared alongside
  the other routing tables on contract expiry in both the live handler and the audit replica.

- **Hyperliquid trade ids identify the fill rather than the transaction** (`rustrade-execution`).
  A `Trade`'s id came from `fill.hash`, which is the L1 transaction hash. One aggressive order
  sweeping several resting orders produces several fills under a single hash, so those fills all
  arrived carrying the same `TradeId`. Anything reconciling on it — which is what a caller does with
  `fetch_trades` after a reconnect — treated a multi-level sweep as one fill and dropped the rest,
  understating both filled quantity and fees. The id is now the venue's `tid`, which is per-fill.

  On the REST path this required parsing `userFills` into this client's own `UserFill` rather than
  `hyperliquid_rust_sdk`'s `UserFillsResponse`, which models neither `tid` nor `feeToken` and — with
  no `deny_unknown_fields` — discards both silently. The request goes through the SDK's own HTTP
  client, so base URL, TLS and error mapping are unchanged. A response without `tid` now fails
  loudly instead of falling back to the hash, because a silent fallback restores the defect
  invisibly.

  Hyperliquid documents `tid` as unique per fill but qualified by coin rather than globally, so
  callers reconciling across instruments should qualify it the same way.

- **Hyperliquid spot fills report the fee asset the venue charged** (`rustrade-execution`). The REST
  path inferred it from the side — base for a buy, quote for a sell — because the SDK's response
  type does not expose `feeToken`. It is available now that this client parses the response itself,
  and the inference survives only as a fallback. The stream path already used `feeToken` and is
  unchanged. The quote-equivalence test alongside it became case-insensitive, matching the stream:
  the fee asset is no longer a substring of `coin` and so is no longer byte-equal to the quote asset
  by construction.

- **Hyperliquid deduplicates fills on the account stream** (`rustrade-execution`). The `userFills`
  subscription opens with a snapshot of recent fills and the SDK resubscribes on reconnect, so every
  reconnect redelivered fills already sent. A trade is a delta the consumer accumulates, so each
  redelivery double-counted filled quantity and fees. The module documentation claimed
  deduplication was "SDK-managed; no custom dedup cache needed", which was never true.

  Order updates are deliberately not deduplicated: they assert absolute state, so a replayed one is
  idempotent while a dropped one could strand a consumer on stale state. `fetch_trades` does not
  deduplicate either — it answers the window it was asked for.

  This had to land with the id fix rather than after it. Keyed on the old hash-derived id, the cache
  would have discarded the second and subsequent fills of every sweep.

- **A replaced resting order no longer leaks the balance held against it** (`rustrade-execution`).
  Re-opening a `ClientOrderId` that was already resting replaced the order under it, and
  `OpenOrders::insert` returns the displaced order's reservation precisely because it is still held
  against the account — but `SimulatedVenue` discarded it. Nothing else would ever release it, so
  `free` stayed down and `Balance::used` overstated by that amount for the rest of the run,
  silently. It is now released, and `OpenOrders::insert` is `#[must_use]` so it cannot be dropped
  again without a warning.

- **A resting order that arrived part-filled no longer settles and prints its whole quantity**
  (`rustrade-execution`). `SimulatedVenue`'s matching built its settlement, its `Trade` and its
  terminal snapshot from an order's full `quantity`, ignoring the `Open::filled_quantity` the order
  carried. An order that reached the book with part of its quantity already done — which a
  configured `initial_state` copied out of a live account may seed — therefore paid for that part a
  second time in the balance ledger, and printed a trade larger than the quantity that was left to
  trade. It now settles and prints the remainder alone.

  A fill that completes such an order also reports no `avg_price`. This venue struck one of the
  fills behind the order's total and never saw the other, so its own limit is that fill's price
  rather than the mean of both — `Filled::avg_price` is optional for exactly that, and a consumer
  needing the mean has both trades to compute it from. An order that reached the book with nothing
  done still reports the price it filled at, unchanged.

  Resting holds the same invariant from the other side: an order is booked reserving against its
  unfilled remainder and carrying what it has already done, so what is held and what is later
  settled are the same quantity at the same price. Both are the whole quantity for every order this
  venue books itself, which fills nothing before it rests — so no existing result moves.


- **An order reported as fully filled by an `Open` snapshot is no longer tracked as active**
  (`rustrade`). `OrderManager`'s `Open` → `Open` transition overwrote the tracked state without
  checking whether anything remained to fill, so an order the engine held as `Open` that received a
  snapshot with `filled_quantity == quantity` stayed active indefinitely.

  The check was already applied on the two other transitions that accept an `Open` update — an
  untracked order declines to be inserted, and an `OpenInFlight` order is removed — so the arm for
  an order already `Open` was the one place a completed order could survive. The consequence is a
  phantom resting order: a strategy asking whether it already has an order working answers yes
  forever, a later cancel is rejected as unknown or terminal, and the entry never leaves the map.

  Not reachable from a simulated venue, which reports a completed market order as `FullyFilled`
  directly and so never holds it as `Open` first. A live venue may legitimately report completion
  as an order snapshot rather than as a distinct state, which is how the gap arises in practice.

  The staleness gate still outranks the new check: an out-of-sequence snapshot claiming a full fill
  does not retire an order that is still live.

- **A fill that arrives after its own order's terminal snapshot now routes to the strategy's
  chosen `PositionId`** in `OmsMode::Hedging` (`rustrade`). Routing-table lifetime is coupled to
  membership of the active-order map, so retiring an order dropped the
  `exchange OrderId → ClientOrderId` entry that a later fill for that order needs.
  `InstrumentState::update_from_order_snapshot` already compensated when the order was retired
  straight out of `OpenInFlight`; it now does the same when a terminal update retires an order the
  engine was tracking as `Open`.

  Both orderings occur. A venue may report the fill before the terminal state or after it: IBKR
  reports a working order status carrying `filled == quantity` while deliberately withholding the
  trade until the matching commission report lands, and REST reconciliation can serialise an order
  that completed mid-request on any venue. Before this change such a fill fell through to a raw
  `OrderId` position key — opening a position the strategy never asked for — or, if another order
  was in flight at the time, was parked awaiting an ack that would never name it and was lost
  without trace.

  The fix that precedes it is what exposed this one. Retiring a fully-filled `Open` order is
  correct, but it removed that encoding's accidental immunity: while the completed order stayed
  tracked, its routing entry stayed with it. The explicit `FullyFilled` encoding — what every
  in-tree integration emits — never had that immunity and mis-routed already.

  **This narrows the window rather than closing it.** Exactly one retired order per instrument
  keeps its routing entry, and the next order update on that instrument prunes it, which is what
  keeps both maps bounded. A fill for an order retired before the most recent one still opens a
  position under the raw `OrderId` with a warning — see the known-limitation note on
  `InstrumentState::update_from_order_snapshot`. Closing the class requires decoupling routing-table
  lifetime from the active-order map, which is not attempted here.

  `OmsMode::Netting` is unaffected throughout: it resolves every fill to `PositionId::NETTING`
  without consulting either routing table. It does share the tracking fix above.

- **The `backtests_concurrent` example runs again** (`rustrade`). It panicked at startup, before the
  first backtest, with `MarketDataInMemory events must be sorted ascending by
  MarketEvent::time_exchange`. `MarketDataInMemory::new` requires and asserts global time ordering
  because the backtest merges market and auxiliary events onto one timeline; the recorded
  three-instrument capture the example reads is interleaved and holds over ten thousand inversions,
  so it never satisfied that. The example's `market_data_from_file` helper now sorts (stably) before
  constructing, which is what the benches reading the same file already did, and its rustdoc explains
  why any substituted capture needs the same. Also asserts the corpus is `Item`-only, since the sort
  key collapses `Reconnecting` to `None` and would otherwise hoist a reconnect to the front of the
  run. Introduced when the assertion arrived with the auxiliary-event seam; examples are linked by
  CI but not executed, so nothing caught it.

- **A simulated venue's opening balances are stamped at the session start** (`rustrade`), rather than
  carrying whatever `time_exchange` the configured initial state recorded. `SimRunner` queues each
  venue's seeding snapshot ahead of every source event, but the `HistoricalClock` is seeded from the
  market and auxiliary sources — so a balance captured before the replayed data, which is the
  ordinary case, arrived behind a clock already wound forward to the first market event. That was
  reported as `HistoricalClock received out-of-order events` at **ERROR**, once per venue per run,
  for a configuration that was never wrong: `time_engine_start` is derived from the dataset at run
  time, so no static configuration can be written to agree with it.

  A seeding snapshot is not an observation on the simulated timeline — it is the account's opening
  condition, and the session opens at the clock's instant by definition. Orders carried in a
  configured initial state keep their own stamps.

  **This corrects a reported statistic.** `DrawdownGenerator::init` takes its first peak's instant
  from the first equity point, which is the seeding balance — so every drawdown was measured from
  whenever the configured balances happened to be captured, not from the session start. On the
  three-minute example fixture, whose configured stamp sits 25.6 hours before the data,
  `TearSheetAsset::drawdown_mean` reported a mean drawdown duration of **92,304,199 ms (25.6 hours)
  over a 185-second backtest**; it is now **83,484 ms**. `Drawdown::time_start` and the
  `MaxDrawdown` window move with it. Drawdown *magnitudes* are unaffected, as are fill prices, PnL,
  fees and closing balances. The affected backtest examples still print
  byte-identical tear sheets — `TradingSummary::print_summary` renders drawdown magnitudes only,
  never a duration or a window start — so the wrong figure was reachable through the struct rather
  than through the printed table.

- **Backtests are reproducible: the same dataset and strategy now produce the same result, run to
  run** (`rustrade`). `backtest()` previously assembled its engine through `SystemBuild`, which
  inserts two forwarding tasks feeding one unbounded channel, and an always-ready market source
  raced arbitrarily far ahead of the engine on another task. Account events therefore landed at a
  scheduler-determined index within the market stream. Balance and position *quantities* survived
  that, because they do not depend on where in the sequence a fill lands — every time-derived
  statistic did not. A fill could be delivered after the market events that should have marked it,
  leaving a position that was never priced: a terminal `pnl_unrealised` of zero for a position the
  run genuinely held, a `Position::time_exchange_update` of the entry instant, tear-sheet series
  drawn against the wrong bars, and an order count that varied between runs of the same input.

  `backtest()` no longer uses `SystemBuild`. It polls a `SimRunner` inline instead, so fill
  placement is a function of the dataset alone. Fifty runs of the same fixture now produce one
  outcome where they previously varied. Paper trading is unaffected: the asynchronous
  `MockExchange`/`MockExecution` path is untouched, and only `backtest()` switches. (#289)

- **No wall-clock timing remains on the backtest path** (`rustrade`). The simulated venue's latency
  was a real `tokio::time::sleep`, and `ExecutionBuilder` applied a 1-second wall-clock timeout to
  each dummy execution request. Both made a run's *outcome* depend on how fast the machine executing
  it happened to be, which is the same class of defect as the non-determinism above rather than a
  performance note. `SimRunner` applies latency as an offset on its queue key and has no timeouts
  at all. `shutdown_after_backtest` and `AFTER_DRAIN_DEADLINE` remain public and still serve the
  asynchronous path. (#280)

- **A backtest can no longer end while a fill it provoked is still owed** (`rustrade`). Exhausting
  the market source now yields `Shutdown::AfterDrain` before the queue is drained, so the `Engine`
  stops generating new orders while everything already booked is delivered in full, and the stream
  ends only once nothing is outstanding. Suppression happens at the `Engine` rather than by
  discarding requests at the venue, so a request that was accepted is always answered.

- **A simulated account snapshot ordered one instrument's orders arbitrarily** (`rustrade-execution`).
  `account_snapshot` sorts the account's open and cancelled orders with an *unstable* sort keyed on
  `instrument` alone, then chunks by instrument. Every order on one instrument therefore shares a
  key, and an unstable sort leaves tied elements in whatever order they arrived in — here, a hash
  map's iteration order. Two snapshots of the same account could list the same orders differently,
  which makes them incomparable between runs and makes any golden hash over one a flake. The key is
  now `(instrument, cid)`; `cid` is unique per order, so it is total.

- **`MockExchange` emitted each fill from its own task, so absolute balance snapshots could reach
  the client out of the order the venue booked them** (`rustrade-execution`). A mock balance is a
  full restatement rather than a delta — successive fills report `9_999_500`, `9_999_000`,
  `9_998_500` — so applying them out of order does not merely reorder history, it yields the wrong
  balance. Every filled open was handed to its own `tokio::spawn`; at `latency_ms: 0` those tasks
  all became runnable at once and raced, and the snapshot that arrived last won rather than the one
  booked last. Fills are now queued and drained by a **single** emitter task, so emission order
  equals booking order across fills, not merely within one — each fill's latency is still measured
  from the instant it was booked, so queueing adds no delay of its own. `MockExchange::run` closes
  the queue and awaits the emitter before returning, so shutting the venue down cannot strand a
  booked fill.

  This was invisible in practice because the timestamp each snapshot carries derives from
  `HistoricalClock`, which mixes in wall-clock time and so happened to hand every snapshot a unique,
  strictly increasing value — letting the engine's staleness guard discard the out-of-order ones and
  leave the correct balance standing. **Correctness rested on that accident**, which is a bug of its
  own ([#280](https://github.com/Niqnil/rustrade/issues/280)) that any fix to simulated-time
  reproducibility removes; with a pure clock, fills booked between two market events share a
  timestamp, the guard can no longer discriminate, and a backtest reports a wrong final balance. The
  ordering is the venue's contract to keep, because by the time the engine sees two snapshots out of
  order the information needed to sequence them is already gone. Regression test asserts the
  broadcast order directly: it fails on every run without the fix. (#294)

- **A backtest's fills were truncated non-deterministically at shutdown** (`rustrade`). Every run of
  the same deterministic backtest could end in a different state. A filled order produces three
  separate things — the balance it debits, the `Trade` it consists of, and the response reporting it
  filled — and only the last of those clears the request from flight. Ending the run there cut off
  whatever had not yet been read, and because the response channel and the account stream were
  merged round-robin, the two ledgers were truncated by *different* amounts: observed runs debited
  three fills' worth of quote while holding two fills' worth of position, and one debited without
  opening a position at all. Balances, position quantity, trade counts and trade arrival order all
  varied run to run. Fixed by the ordering and shutdown-sequencing changes described above; the
  regression test asserts that quote debited equals the notional the position ledger holds, which
  failed on roughly a third of runs before. Fill *timing* within the market feed is a separate,
  still-open defect ([#289](https://github.com/Niqnil/rustrade/issues/289)), so anything derived
  from when a fill was priced against the feed — `pnl_unrealised`, `time_exchange_update`,
  tear-sheet series — is not yet deterministic. (#281)

- **Fills were silently lost when a venue acknowledged an order as already filled**
  (`rustrade`). In `OmsMode::Hedging`, a `Trade` that arrives before the order acknowledgement is
  parked in `pending_fills` and replayed once the acknowledgement resolves the exchange `OrderId`.
  That replay was armed only on the `OpenInFlight -> Active(Open)` transition, so an
  acknowledgement whose terminal state was `Inactive(FullyFilled)` never triggered it and the fill
  was never applied. This is not an edge case: a venue that answers the REST open with an
  already-filled order reports the fill and the acknowledgement in one response and never publishes
  an intermediate `Open` — Binance (`newOrderRespType=FULL`), Alpaca and IBKR all do this for
  marketable orders — and the corresponding websocket `Trade` normally wins the race against the
  REST round trip. The position therefore never opened while the balance was still debited, leaving
  the two ledgers disagreeing for the rest of the session, reported only as an unreplayed entry in
  `pending_fills`. `Netting` mode was unaffected, since it resolves `PositionId::NETTING` without
  consulting orders at all.

- **Backtests discarded every order response** (`rustrade`). No backtest could observe a fill, a
  rejection, a balance update or a trade: each run reported a tear sheet of zeros indistinguishable
  from a strategy that chose to stay flat. The `Engine` reads market and account events from a
  single FIFO feed, and `System::shutdown_after_backtest` enqueued its stop as soon as the market
  stream had been *forwarded* into that feed rather than *processed* out of it — so the stop sat
  ahead of every account event the run was about to produce, and `sync_run` terminated on it
  without ever reading them. Reproduced identically at `latency_ms: 0`, so the mock exchange's
  wall-clock latency model was not the cause. Ordering alone cannot fix this, because the responses
  are provoked *by* processing the final market events and are therefore always behind any marker
  placed after them; the fix is a quiescence barrier — see `Shutdown::AfterDrain` under *Changed*.
  This is also why the mock exchange's missing fill price went unnoticed: the rejection it produces
  was being generated all along and then discarded here.

- **Twenty-one rustdoc link defects across the workspace** (`rustrade`, `rustrade-execution`,
  `rustrade-integration`), each of which rendered as dead or misdirected text on docs.rs. **Six**
  resolved to nothing: `EngineOutput::Commanded` and `EngineOutput::AlgoOrders` pointed at
  `super::command::Command` / `super::audit::ProcessAudit`, but those docs live in `crate::engine`,
  where `super::` is the crate root — both items are already imported in that module, so the bare
  labels resolve; and `rustrade-integration`'s `corporate_action` module doc referenced `SmolStr`,
  `StockSplitSource` and `CorporateAction` by bare name, which does not resolve there because that
  module's documentation is split between the `pub mod` statement in `lib.rs` and the file's own
  `//!` block. **Five** pointed public documentation at private items a reader cannot navigate to
  (`DEFAULT_HTTP_REQUEST_TIMEOUT`, `ContractConfig::to_contract`, and the two `assert_aux_*` harness
  checks named in `AuxEventSource`'s caller obligations), and are now plain code spans that still
  name the mechanism. **Ten** carried an explicit target the label already implied. Documentation
  only — no behaviour change.

- **CI now gates rustdoc links.** No job ran `cargo doc` with denied lints, which is why the above
  accumulated unnoticed — and why only `rustrade` had ever been checked at all, leaving the defects
  in `rustrade-execution` and `rustrade-integration` invisible. A `cargo doc` job now denies
  `broken_intra_doc_links`, `private_intra_doc_links` and `redundant_explicit_links` across the whole
  workspace. It runs `--all-features` deliberately: `rustrade-execution` has `default = []` with
  every client feature-gated, so a bare `cargo doc` documents none of that code and would pass
  vacuously.

- **`reconcile_venue_roles` now re-derives `ConnectivityStates::global` from the roles it
  corrected** (`rustrade`). `global` is a cached aggregate over `ConnectivityState::all_healthy`,
  which is a *function of* `ConnectivityState::role` — so correcting a role silently changes what
  the cached value should already have been, and the event paths that normally maintain it cannot
  repair the difference, because each short-circuits once its own dimension is `Health::Healthy`. On
  a state whose connections had already reported in, a role change therefore stranded `global` wrong
  in whichever direction it moved, permanently and with no warning: **stale-`Healthy`** when a role
  widened, where a consumer gating on `global` trades on for the rest of the run against a link that
  never came up, or **stuck-`Reconnecting`** when one narrowed, where every health-gated strategy
  stays gated for the whole run — the same footgun the function was added to remove. Reachable
  through public API: `BacktestArgsConstant::engine_state` is caller-supplied, and `backtest` returns
  its terminal `engine_state` precisely so it can be inspected and reused, so chaining one window's
  terminal state into the next window's args (a walk-forward sweep) hits it whenever the execution
  client set differs between windows. The freshly-built path is unaffected — every connection starts
  `Reconnecting`, so the re-derive is a no-op there. An **empty** `ConnectivityStates` re-derives to
  `Reconnecting` whatever it arrived with — a convention on a degenerate input rather than a safety
  property, since neither `Health` variant is honest over zero venues and a venue-less state holds no
  instrument to protect. `Reconnecting` is chosen to agree with
  `generate_empty_indexed_connectivity_states`, which already returns it for a zero-exchange
  collection, and to leave the postcondition total: on return `global` is `Healthy` iff the state is
  non-empty and every venue in it is healthy under its corrected role.

- **`generate_empty_indexed_connectivity_states` now warns on an empty venue set** (`rustrade`). A
  venue-less engine leaves `global` at `Reconnecting` forever, which a consumer gating on it cannot
  distinguish from a routine reconnect — so an empty configuration presents as an indefinite wait
  with nothing naming the cause. It now reports the misconfiguration directly, matching the existing
  warning for a venue that provides neither market data nor execution.

- **`ConnectivityState::market_data`'s rustdoc no longer overstates it as a role-mismatch detector**
  (`rustrade`). It claimed that a market event arriving for a venue declared `ExecutionOnly` would
  set the field `Healthy` and so surface the wrong role. That holds only before
  `ConnectivityStates::global` reaches `Healthy`: after convergence `update_from_market_event`
  short-circuits on the cached aggregate and returns before writing, so a role error whose first
  market event arrives later is not observable through this field. Documentation only — no behaviour
  change.

- **A disconnect on a dimension a venue does not provide no longer wedges global connectivity**
  (`rustrade`). `ConnectivityStates::update_from_account_reconnecting` and
  `update_from_market_reconnecting` checked only that the `ExchangeId` was *tracked*, then wrote
  `ConnectivityStates::global = Health::Reconnecting` unconditionally, without consulting the
  venue's `VenueRole`. In a split configuration both venues are single-dimension, so a
  `MarketStreamEvent::Reconnecting` naming the **execution** venue — or an
  `AccountStreamEvent::Reconnecting` naming the **data** venue — degraded global health over a
  connection that venue never had, and nothing could then restore it: no event can arrive for a
  dimension a venue does not provide, and `update_from_account_event` / `update_from_market_event`
  each return early once their own dimension is already `Healthy`, so the convergence check never
  re-ran. Every strategy gated on global health stayed gated for the remainder of the session, after
  a single `warn!` line. Both paths now re-derive `global` through `ConnectivityState::all_healthy`,
  which does not consult a dimension the role does not own, and `warn!` the role mismatch itself as
  a misconfiguration in its own right. The market-side case is reachable without any wrong role at
  all: a `SystemBuild`'s market stream is caller-supplied and forwarded verbatim, so one built per
  `IndexedInstruments::exchanges()` rather than per *data* venue emits exactly this on its first
  reconnect.
  The aggregate is now derived in **one** place, shared by both disconnect paths, both event paths
  and `reconcile_venue_roles`, so the cached value cannot disagree with the states it summarises.
  One log change follows from that: a `global` transition is reported as
  `"EngineState updating global connectivity"` with its previous and new value, in both directions,
  replacing a message emitted only on the transition to `Healthy`.

- **The three `UntrackedExchange` rejection paths now log** (`rustrade`). Each returned
  `Err(UntrackedExchange)` silently, while the *routine* disconnect on the adjacent line logged a
  `warn!` — so the anomaly was quieter than the ordinary event it replaced. The structured
  observable (`EngineOutput::UntrackedExchange`) rides the audit stream, but only the
  `*_with_audit` runners retain per-event ticks: a consumer on `sync_run`/`async_run` got **no**
  signal at all, which is a differently-shaped version of the intermittent blind spot this release
  set out to close. The level is chosen by how often each path can fire: `warn!` on
  `update_from_account_reconnecting` and `update_from_market_reconnecting`, which are bounded by the
  disconnect rate and now match the level of their tracked-venue counterparts, and `debug!` on
  `update_from_market_event`, which fires once per market event and at `warn!` would emit at tick
  rate for a stream wired to an unconfigured exchange. A consumer that must not miss this on a
  non-audit runner should enable `debug!` for `rustrade::engine::state::connectivity` or run an
  `*_with_audit` variant and count the output.

- **`backtest` now derives venue roles from the execution clients it builds** (`rustrade`), instead
  of requiring the caller to declare them on the state it is handed. A backtest that priced an
  instrument on one venue and executed on another had that pricing venue approximated as
  `VenueRole::Both` unless the caller passed `EngineStateBuilder::execution_venues`, so it waited
  forever on an account connection nothing would establish, held `ConnectivityStates::global` at
  `Health::Reconnecting`, and gated every strategy that consults global health for the entire run —
  without erroring. `backtest` builds its own execution clients per run, so it now reconciles the
  roles on its own clone of the state (see `reconcile_venue_roles`); the caller's `engine_state` is
  still never modified, and declaring the venues upfront remains supported and reconciles to
  itself. A venue that neither prices an instrument nor has an execution client still cannot
  converge — it is now reported with a warning naming it, rather than left to be inferred from a
  `global` that never leaves `Reconnecting`.

- **LSE candle pages are now checked for ordering and resolution instead of assumed correct**
  (`rustrade-data`, `lse` feature). Two provider behaviours the module compensates for were pinned
  by documentation only. Each page is now scanned in a **pre-pass** before any bar is yielded, and
  two new `LseError` variants reject the whole page:
  - `NonMonotonicCandlePage` — ascending order is how the vault answers today, not something it
    guarantees, and the pagination cursor depends on it: the cursor advances past the newest open a
    page carried, so a page served newest-first would advance it to the end of the range, make the
    next page empty (the documented end-of-data signal), and return `Ok` with 5,000 of 3,000,000
    bars. `previous_open` is carried **across** pages, so the check spans the seam.
  - `UnexpectedCandleResolution` — the vault answers `200` to a misspelled `timeframe` and silently
    defaults to 1-minute bars in a byte-identical response shape. A `Day1` request would then
    receive 1,440 one-minute rows per day, each stamped `close_time = open + 24h` by this module's
    own boundary arithmetic: overlapping, wrong, and invisible to every other check, since the range
    bounds are still satisfied and the series still ascends. Spacing is the one property that
    distinguishes it — consecutive bars of a compliant fixed-interval series are exactly one
    interval apart, and a gap only ever makes spacing *wider*. Checked for
    `IntervalStep::Fixed` resolutions only: a calendar step (`month`, `quarter`, `year`) has no
    single width to compare against, and February would false-positive against a 31-day one.
  Structural properties of a page reject the whole page; the per-row *range* trim stays in the yield
  loop, so a well-formed page still yields its in-range bars before failing. `LseError` is
  `#[non_exhaustive]`, so both variants are additive.

- **The Parquet decoder's monotonicity rule is now layout-dependent** (`rustrade-data`,
  `lse-parquet` feature). The rule was `<=` for every layout — correct for a tick or quote tape,
  where several prints routinely share a microsecond, and wrong for a **candle** artifact, where two
  bars of one series cannot share an open and therefore cannot share the close derived from it. A
  tie there means the file holds more than one series, or repeats a row. Candle artifacts at a fixed
  resolution are now required to be strictly ascending; tapes still permit ties, and so do calendar
  intervals — month arithmetic clamps day-of-month, so `2024-01-30` and `2024-01-31` both close on
  `2024-02-29` and strictness would reject a valid file.
  Ordering alone cannot catch a mis-declared `interval` — a fixed interval is a constant shift from
  open to close, so it cancels out of that comparison and a file of 1-minute bars declared `Day1`
  still ascends strictly. That is now a separate check; see below.

- **⚠️ The Parquet decoder now rejects a candle artifact finer than the resolution it was decoded
  at** (`rustrade-data`, `lse-parquet` feature). Nothing in a Parquet artifact records the
  resolution it was written at, so `read_export` derives every `close_time` from a
  caller-supplied `interval` — cross-checked only by `verify_job_covers_request`, which is skipped
  when the job echoes no timeframe and absent altogether for `LseExport::new`, the documented entry
  point for a file obtained out of band. Declaring `Day1` over a file of 1-minute bars therefore
  produced 390 "daily" bars per trading day, each claiming a 24-hour period overlapping the next
  1,439, ascending and without error.
  `read_export` now measures **bar spacing** against the declared interval — the same detector the
  vault path runs, raising the same `LseError::UnexpectedCandleResolution`. Consecutive bars of a
  compliant fixed-interval series are exactly one interval apart, and a gap only ever makes spacing
  *wider*, so spacing narrower than the declared interval means the file is finer than it was said
  to be. Compared on the opens the `ts` column carries rather than the closes the decoder derives,
  so the error names instants a caller can find in their own file.
  **This is a new rejection path on a public decode API**: an artifact that previously decoded may
  now yield an error mid-iteration.
  Its reach, which the rustdoc now states rather than leaving implied: it catches **finer than
  declared**, and cannot catch **coarser** than declared — daily bars decoded as `Min1` are spaced
  wider than 60 seconds, indistinguishable from a genuine gap, and each bar then enters the timeline
  a minute after its day opened rather than at the end of it, a full day of lookahead. It also
  cannot fire on a single-row artifact, and calendar intervals (`Month1`) are exempt for the same
  reason they are exempt from strict ascent.

- **The LSE GBX protection now runs on the candle-replay path, and is stated as the export path's
  caller obligation**
  (`rustrade-data`, `lse` feature). `lse::market::quote_asset` computed the right answer but had no
  caller outside its own tests, so a user registering `BP.L` with quote asset `gbp` got pence booked
  as pounds — `BP.L` prints ~548 where BP trades around £5.48, so every notional, fee, unrealised
  PnL and balance was 100× wrong with nothing downstream able to notice. The check now runs inside
  `instrument_index_for`, where the provider's view of a symbol and the caller's registry meet, and
  a disagreement is the new `LseError::QuoteAssetMismatch`. It compares the instrument's **pricing**
  asset (honouring `InstrumentQuoteAsset::UnderlyingBase`) on `AssetNameInternal`, the identity the
  engine keys assets by — so `GBX` and `gbx` are one asset and `GBP` is caught.
  The check reaches exactly as far as its callers: the new `LseCandleSource::resolve` routes through
  it on the candle-replay path, while `read_export` takes its `instrument` argument on trust — its
  rustdoc now directs callers to obtain that argument here. Both shipped examples resolve rather
  than writing an `InstrumentIndex` literal. `LseCandleSource::new` remains for callers with no registry to check against, and its
  rustdoc says plainly that it carries no protection.

- **⚠️ BREAKING: `instrument_index_for` moved from `lse::parquet` to `lse::market`**
  (`rustrade-data`, `lse` feature). It is registry symbology rather than artifact decoding, and its
  old home is gated behind `lse-parquet` — so a consumer building with `--features lse` got the
  entire candle-replay API and **could not compile a call to the guard at all**, which is why the
  candle path had no protection to route through. Update imports from
  `exchange::lse::parquet::instrument_index_for` to `exchange::lse::market::instrument_index_for`;
  the signature and behaviour are unchanged.

- **`LseVaultClient::await_export` could panic on a large `poll_interval`** (`rustrade-data`, `lse`
  feature). The deadline was computed with `checked_add`, commented that `Instant + Duration` panics
  on overflow and that `Duration::MAX` is a plausible "no timeout" sentinel — and the next line then
  used a bare `+` on the caller's `poll_interval`. `.min(deadline)` could not protect it, because
  the addition is evaluated first. A public library method therefore aborted the caller's task on an
  argument its own docs called plausible. Now `checked_add(...).map_or(deadline, |i| deadline.min(i))`,
  with both sentinels covered by the rustdoc and by tests.

- **Two per-row costs removed from the LSE Parquet decode loop** (`rustrade-data`, `lse-parquet`
  feature). The `price`+`ask` layout opened and decoded an entire extra `DOUBLE` column — around
  400 MB uncompressed on a 50M-row artifact — solely to check that `volume` stayed `0.0` for a
  one-shot `warn!`, and the check latched off after the first hit while the column kept being read.
  That check now reads the row group's column-chunk **statistics** instead of decoding per row. And
  the symbol column was cloned per row: `ByteArray` wraps `Option<bytes::Bytes>`, so a
  dictionary-backed clone plus its drop is two atomic read-modify-writes — roughly 100M of them on a
  50M-row export — for a value that was only compared against the expected symbol's bytes and
  dropped. `BatchedColumn::take` is now a `peek`/`advance` split, which removes the clone
  (`symbols_in_export` uses it too). The same rows decode to the same events. One behaviour change,
  recorded on the method: the statistics-based check cannot see a row group whose writer emitted no
  column statistics, nor a NaN — writers exclude NaN from `min`/`max` by spec, where the old per-row
  `value != 0.0` caught it. Both are accepted losses on an observability aid for a column the layout
  discards either way.

- **`transfer_export` no longer writes an unbounded body when the job reports its size**
  (`rustrade-data`, `lse` feature). A misbehaving proxy streaming 500 GB against a job declaring
  1 MB filled the disk before the integrity check could fire, and on `ENOSPC` the oversized `.part`
  was *retained*. The write loop now stops once the download exceeds `job.bytes`. The offending
  chunk is written **before** the break deliberately, so the caller observes `downloaded > expected`
  and takes the existing "longer than the artifact → corrupt → discard" branch rather than reporting
  a misleading digest mismatch.

- **`lse::market::quote_asset` returned USD for a lowercase venue suffix, the 100× error it exists
  to prevent** (`rustrade-data`, `lse` feature). The venue arms were exact string literals, so
  `quote_asset("bp.l")` fell through to the USD default while `"BP.L"` correctly returned `GBX`.
  London listings are quoted in **pence**: `BP.L` prints ~548 where BP trades around £5.48, so a
  mis-cased symbol inflated notional, fees, unrealised PnL and every balance by 100×, silently and
  with no log. All seven venues were affected (`.L`, `.T`, `.HK`, `.NS`, `.AX`, `.KS`, `.TW`). The
  suffix is now case-normalised before matching, as the sibling pair-shaped and `underlying` paths
  already were.

- **`lse::market::slug` accepted an ambiguous symbol spelled with a lowercase `.f`**
  (`rustrade-data`, `lse` feature). The `.F` strip ran *before* the lowercasing, so it never matched
  `.f`: the stem stayed `fbtp.f`, matched no entry in the ambiguous-stem list, and was returned as a
  slug instead of the documented `LseError::AmbiguousSlug`. The transformation now runs in the order
  its rustdoc states — lowercase, then strip. The existing regression test only covered the
  uppercase `.F` spelling, which is why it passed; it now covers every casing of both spellings.

- **A panic on the blocking decode thread ended `stream_blocking_iter` as if the source had
  finished** (`rustrade-data`). The `JoinHandle` was detached, so an `init` or iterator panic
  dropped the sender and the stream yielded `None` — indistinguishable from clean end-of-stream.
  Since this is the documented driver for the Parquet decoder, a corrupt artifact could truncate a
  backtest and still produce a normal-looking summary, which is the exact failure mode the
  `BacktestMarketData::stream()` change below was written to eliminate. The panic is now re-raised
  on the task polling the stream, with its original payload, matching `futures::stream::iter` over
  the same iterator. Items decoded before the panic are still yielded first.
  **⚠️ Behaviour change**: a caller that previously saw a silent end now observes a panic. That is
  the point; a source cannot report a panic as `Err` because the error type is unconstrained.

- **`MockExchange` filled `Perpetual`, `Future` and `Option` instruments as physically-settled
  spot** (`rustrade-execution`). `MockExchange` and its `instruments` map are both public, so a
  consumer constructing one directly bypassed the `rustrade` builder that screens kinds — the
  instrument then took the spot path, with its `contract_size` multiplier applied to a delivery that
  cannot happen and no funding, margin or expiry settlement anywhere. `open_order` now rejects
  unsupported kinds with `ApiError::InstrumentInvalid` rather than filling them.
  **⚠️ Behaviour change**: a consumer constructing `MockExchange` directly and submitting a
  `Perpetual`, `Future` or `Option` now receives a rejected order where one previously filled as
  spot. Anything reaching `MockExchange` through the `rustrade` builder is unaffected — that path
  already screened kinds.

- **`PercentageFeeModel` ignored `contract_size`, understating fees by the multiplier**
  (`rustrade-execution`). The model computed `rate * price * quantity`, discarding the
  `contract_size` argument both call sites pass it. Percentage-of-notional is *the* natural fee
  model for a CFD, and a CFD's notional is the per-point multiplier times the price: a €25/point
  index CFD at 5000, quantity 1, at 0.1% was charged **€5 instead of €125** — silently, on every
  fill, in the direction that flatters a backtest. The formula is now
  `rate * price * quantity.abs() * contract_size`.
  **⚠️ Behaviour change**: fees increase by `contract_size` for any instrument whose multiplier is
  not one — every `Cfd`, and any `Future`/`Perpetual` configured with a real contract size. `Spot`
  is unaffected (its multiplier is `Decimal::ONE`), and `PerContractFeeModel` still deliberately
  ignores the multiplier, because that fee genuinely is per contract rather than per underlying
  unit. Backtest results for affected instruments will change; that difference is the error being
  removed.

- **A failed download could leave a corrupt artifact at the file's true length**
  (`rustrade-data`, `lse` feature). `download_export` derived "there is nothing left to fetch" only
  from a `416` on a resume request, so a *fresh* transfer that produced the whole artifact was still
  treated as resumable. When the server answered with the right number of bytes and the wrong
  content — a provider regenerating the artifact between the status poll and the download — the
  length check passed, the digest check failed, and the `.part` was **kept**: a corrupt file sitting
  at exactly the artifact's length, indistinguishable at rest from a legitimate one, for any caller
  that treats the hard `IntegrityMismatch` as terminal. It now also counts the transfer complete
  when the job's reported `bytes` have been received, so that file is discarded and a re-call starts
  clean. No corrupt bytes ever reached the destination — the rename does not run — so this was a
  disk-hygiene and contract defect rather than data corruption.

- **A candle whose `close_time` was after its own `time_exchange` injected lookahead into the
  engine** (`rustrade`). `DefaultInstrumentMarketData` keys everything candle-shaped on
  `close_time`, while the merge and the `HistoricalClock` key on `MarketEvent::time_exchange`. The
  two are the same instant for every producer in this crate, which stamps a bar with its derived
  close — but nothing enforced it, and a producer stamping the bar *open* would have delivered a
  completed bar's high, low and close at the moment its period began, priced positions from them,
  and left no trace: simulated time never moves backwards, so no monotonicity check fires. Such a
  candle is now **dropped** with a `tracing::warn!` and the previously stored candle is left intact,
  rather than being admitted and quietly biasing every downstream statistic. A candle closing
  *before* its `time_exchange` (a late-delivered bar) is unaffected — that direction is ordinary.
  The drop is unconditional; the warning is rate-limited to the 1st, 2nd, 4th, 8th … occurrence,
  because a producer that mis-stamps one bar mis-stamps all of them, and one line per candle is
  millions of lines on a large backtest. Each line carries the running total.

- **The LSE vault's pacing was a per-fetch claim, so a multi-instrument replay multiplied it**
  (`rustrade-data`, `lse` feature). `LseVaultClient`'s 300 ms pace was applied between the pages of
  one fetch, derived from the provider's documented 200 calls/minute. `replay_candles` drives N of
  those fetches at once — guaranteed, not incidental, since the k-way merge polls every source on
  every `poll_next` — so the aggregate rate was N × the budget against a measured
  `vault_concurrency` of **2**, and `LseError::RateLimited` is terminal by design: a ten-instrument
  replay would likely abort partway through. Both bounds now live on the client, behind a gate
  **shared by its clones**, and every request passes through it — candle page, export submit, status
  poll and artifact download alike. New `with_concurrency` sets the in-flight ceiling (default 2,
  matching the provider's reported `vault_concurrency`); `with_pace` now spaces the starts of *all*
  requests rather than only successive pages, so the "200 calls per minute" derivation holds however
  many sources a caller passes. A large N therefore makes a replay slower rather than louder.
  New `with_page_limit` completes the set, overriding the rows requested per page (default 5,000,
  matching the provider's reported `max_rows_per_request`) for a key on a plan allowing more, or to
  bound per-page memory. It takes a `NonZeroU32` where `with_concurrency` clamps: a concurrency of
  `0` parks every request and is visibly broken, whereas a page limit of `0` returns an empty page
  that pagination reads as end-of-data — a fetch that *succeeds* having returned nothing.

- **A pagination cursor overflow named an addend the code never used** (`rustrade-data`, `lse`
  feature). Advancing the cursor past a page's newest bar steps forward one second; when that
  overflowed, `fetch_candles` reported `LseError::TimestampOverflow { open, interval }`, which
  displays as `candle boundary overflow: open time {open} + {interval} is not representable`. Two
  things in that sentence were wrong: the overflow is not a candle boundary, and the interval is
  not the addend — it is the *candle's* period length, which that variant legitimately names at its
  other call sites, where `close_time == open + interval` really is the arithmetic performed. A
  reader diagnosing this was pointed at a calculation the code never ran. New
  `LseError::CursorOverflow { last_open }` names the one-second cursor step that actually overflowed.
  Only reachable within one second of `DateTime::MAX_UTC`; `LseError` is `#[non_exhaustive]`, so
  the added variant is not a breaking change, but code matching on `TimestampOverflow` to catch
  this specific case will no longer see it.

- **The aux-seam benchmark's baseline arm did work the production arm does not** (`rustrade`,
  benches only). `Backtest AuxSeam` compares `backtest()` (arm A) against `backtest_market_only`
  (arm B) to price the `TimedMergeStream` seam at a few ns/event. Once the market stream became
  fallible, arm B unwrapped each item with a `filter_map` combinator plus a `Ready` future per
  event, while arm A unwraps inline inside `poll_next` — so the *baseline* was slowed by the
  comparison, understating the seam cost the group exists to guard, possibly to zero. Arm B now
  replays the fixture's own `Arc<Vec<_>>` through an infallible stream, leaving the merge as the
  single difference between the arms. Benchmark-only; no library behaviour changes. Absolute figures
  still are not comparable across the fallible-stream change — re-baseline.

- **The duplicate-`name_internal` error printed nothing that distinguished the colliding
  instruments** (`rustrade-instrument`). Both names it interpolated were `name_exchange`, which the
  two instruments frequently share — a spot and a CFD on one symbol reported as *"ibkr-aapl is
  shared by the distinct instruments AAPL and AAPL on ibkr"*, asserting they are distinct while
  showing nothing that says how. The message now carries each instrument's `kind` alongside its
  name, which for the expiring kinds also surfaces the differing expiry.

- **A two-sided order book carrying no sizes panicked the engine** (`rustrade-data`, `rustrade`).
  `volume_weighted_mid_price` divides by the two amounts summed, and `Decimal`'s `Div` **panics** on
  a zero divisor — so any book quoting prices without sizes took down whatever polled it.
  `DefaultInstrumentMarketData::price` calls it first and unconditionally, and
  `InstrumentState::update_from_market` calls `price()` on every market event, so the panic landed in
  the engine task; the graceful shutdown then panicked a second time on its own
  `expect("Engine cannot drop Feed receiver")`, reporting an unrelated message and hiding the cause.
  Reachable from three producers that publish prices without sizes — an LSE tick export, and the
  Massive and IBKR quote paths, which substitute a zero amount when the venue omits one — the first
  of which makes it deterministic rather than venue-dependent. **`volume_weighted_mid_price` now
  returns `Option<Decimal>`** (`None` when the amounts sum to zero: the weighting is genuinely
  undefined there, and a size-less book is a real feed shape rather than a degenerate input), and
  `price()` falls back to the plain mid, which *is* well defined — so such a feed marks positions
  instead of either panicking or silently never producing a price. A one-sided book still contributes
  nothing: half a book has no mid, and picking whichever side is quoted is not a judgement the
  library makes for the caller. **Breaking:** the return type changed from `Decimal` to
  `Option<Decimal>`; callers must handle `None`.

- **The documented O(1) backtest memory guarantee did not hold for a blocking source**
  (`rustrade-data`, `rustrade`). `BacktestMarketData` and `MarketDataStreamed` both stated memory
  overhead was O(1) in the dataset size on the grounds that the harness never collects the stream.
  Laziness is not sufficient: the harness forwards the stream into the engine's **unbounded** feed
  channel with a synchronous send, so peak memory tracks how far the source runs ahead of the engine
  — and a blocking iterator wrapped in `futures::stream::iter` never returns `Poll::Pending`, so it
  runs ahead by the *entire dataset* before the engine handles one event. That is precisely the shape
  the Parquet decoder's own rustdoc example recommended: a 10M-row artifact parks its whole decoded
  self in the channel. Both doc blocks now state that bounding read-ahead is the implementation's
  obligation, that the obligation can only be discharged as far as the merge — the feed channel is
  harness-side and still unbounded — and the decoder example is repointed at the bridge below.

- **Added: `streams::blocking::stream_blocking_iter`** (`rustrade-data`) — bridges a blocking,
  fallible iterator into a bounded `Stream`. The source is opened and driven on a
  `spawn_blocking` thread, and a bounded channel parks it whenever it gets ahead of the consumer.
  This fixes two things for a local decoder: the blocking decode leaves the async runtime's workers
  (a hazard the Parquet module warned about while the adjacent example walked into it), and decoding
  overlaps engine processing instead of preceding it in one uninterruptible burst. It does **not** on
  its own bound a backtest's peak memory — the harness still forwards the merged stream into the
  engine's unbounded feed channel with a synchronous, non-waiting send, so events accumulate there
  whenever the engine is the slower side. The guarantee is that the decoder stays within `capacity`
  items of *its own* consumer; making it end-to-end needs the feed channel to apply back-pressure,
  tracked in [#220](https://github.com/Niqnil/rustrade/issues/220). A failure to open the source
  arrives as the stream's first `Err`, so open and mid-stream failures are handled on one path.

- **`MockExchange` accounted a CFD fill as if `contract_size` were 1** (`rustrade-execution`,
  `rustrade`). Admitting `InstrumentKind::Cfd` to the mock's instrument projection broke an invariant
  its arithmetic silently relied on: every kind it accepted before was `Spot`, where
  `contract_size == 1`. Four consequences, all silent. The notional was `fill_price × quantity` with
  no multiplier, so a 1-contract fill of a `contract_size = 25` CFD debited 1/25 of the true notional
  while the engine's position accounting applied the full 25 — every balance-derived return, drawdown
  and Sharpe wrong by that factor, with no failure point. A CFD **short** debited the base asset by
  the quantity, as though shorting an index required borrowing it, so opening one returned
  `BalanceInsufficient` unless the caller funded a phantom balance in an instrument that cannot be
  held. The fee call hard-coded `Decimal::ONE` for the multiplier. And the `debug_assert` excluding
  `PerContract` fees rested on the mock being spot-only, which it no longer was.
  The mock now models a CFD as what it is: a cash-settled position on a price, carrying
  `contract_size` into both the notional and the fee, debiting the **quote** asset in both
  directions, and requiring no base inventory to short. Five tests drive fills through it — the gap
  that let this land was that nothing did.
  **`CfdContract::settlement_asset` is deliberately not settled in**: a CFD routinely settles in an
  account currency that is not the quote asset, which needs a conversion rate this mock has no source
  for and will not invent. Callers must fund the **quote** asset of every instrument traded; the
  limitation, and the panic that an unfunded quote balance still produces, are now stated on
  `MockExchange` itself.

- **A stale L1 book shadowed every later candle and trade** (`rustrade`).
  `DefaultInstrumentMarketData::price` gave L1 an unconditional win, and `process` never clears it,
  so once any L1 arrived it decided the price forever. On a mixed feed — a session of quote ticks
  followed by a long run of bars, which one provider alone can produce — open positions marked to a
  book that had stopped updating, `pnl_unrealised` stopped moving, and the tear sheet looked normal.
  This is the same failure the candle-vs-trade rule was already recency-based to prevent, applied to
  the third input. A candle now wins whenever it closed strictly later than the input the tick regime
  holds, so a book that has stopped updating no longer decides the price forever; within that regime
  L1 keeps a fixed precedence over the last trade, so an L1-only feed behaves exactly as before. See
  the `Changed` entry on `DefaultInstrumentMarketData` above for why the two regimes are ranked
  differently. The L1 staleness guard keys on the payload's `last_update_time` — the same instant
  `price()` orders on — so the two cannot disagree.

- **A failing run in `run_backtests` leaked every cancelled sibling's task tree** (`rustrade`).
  `run_backtests` short-circuits on the first `Err`, dropping the other runs' futures — and dropping
  a `JoinHandle` *detaches* its task rather than cancelling it. The cancelled run's engine,
  execution-manager, mock-exchange and account-forwarding tasks therefore survived the drop, and
  could not finish on their own: the engine ends only on the explicit `Shutdown` that the graceful
  shutdown sends, and the account-forwarding task only on the explicit abort it performs, both of
  which the drop skips. What was left was a permanently parked task group per cancelled run, still
  holding its `EngineState`, plus a market source that kept fetching — and, on a metered provider,
  kept spending — for a result no caller could ever read. Each failing sweep in a long-lived process
  added another set. `backtest` now holds an abort guard over its `System`'s task tree for the
  duration of the run, so a cancelled run is torn down where it stands. Reachable only since the
  market stream became fallible: with an in-memory source a run could not fail mid-stream, so the
  short-circuit was unreachable.

- **`cargo doc` failed for `rustrade-data`, so the crate would have published no documentation**
  (`rustrade-data`). The crate denies `rustdoc::private_intra_doc_links`, and two public items
  linked to private ones (`fetch_candles` → `PAGE_LIMIT`, `slug` → `AMBIGUOUS_SLUG_STEMS`), which
  is a hard error rather than a warning. Both now state the fact inline, or link the public item
  the private one mirrors. Fixed alongside every remaining broken intra-doc link in the crate: a
  module that carried **both** an outer `///` on its `pub mod` declaration and its own `//!`
  documentation had the file's links resolved in the *parent's* scope, so each one rendered as dead
  text instead of a hyperlink. The redundant outer doc is removed wherever the module documents
  itself, and the convention is stated at the declaration site. `cargo doc` is now clean — no
  errors and no warnings — under `--features lse`, `--features lse-parquet` and `--all-features`.

- **`InstrumentNameInternal`'s two constructors produced different names for the same instrument**
  (`rustrade-instrument`). `new_from_exchange_underlying` interpolated the `ExchangeId` directly,
  which renders the bare *variant* name (`BinanceSpot` → `binancespot-btc_usdt`), while
  `new_from_exchange` used the canonical `ExchangeId::as_str` (`binance_spot-btc_usdt`).
  `InstrumentNameInternal` is an identity key — it keys the engine's instrument state map and is
  the lookup argument of `InstrumentStates::instrument`, which panics when absent — so an
  instrument declared through a JSON configuration and the same instrument built in-library never
  resolved to each other. Both constructors now use `as_str`. The divergence was invisible because
  every existing test constructed names through the second constructor.
  **⚠️ Migration — persisted state built before this release will not load cleanly.** The name is
  part of the on-disk identity of an instrument, so any `EngineState` snapshot, audit replica or
  replay stream taken against a multi-word exchange (`BinanceSpot`, `GateioSpot`, `BybitSpot`,
  `AlpacaBroker`, …) carries the old `binancespot-btc_usdt` spelling. Restoring one against an
  index rebuilt on this release resolves nothing for those instruments: `InstrumentStates::instrument`
  **panics** on the missing key, and any path that instead defaults the state silently attaches
  live positions to freshly-zeroed state. There is no in-library upgrade step — rewrite the
  exchange segment of every persisted `name_internal` from the concatenated variant name to the
  `snake_case` spelling, or rebuild the state from scratch.

- **Three undocumented caller obligations are now stated at the API boundary** (`rustrade-data`;
  documentation only, no behaviour change).
  - `download_export` names the `<destination>.<job id>.part` glob and states that abandoned partial
    files are never reclaimed. `.part` is scoped to the job id — a sound invariant, and the reason a
    resumed transfer cannot pick up a stale file — but the only deletion path is a discarding
    integrity failure, so a killed process or a re-export (new job id, new `.part`) orphans the old
    one permanently. A 7 GB export killed at 6 GB leaves 6 GB. No cleanup API is offered, because
    enumerating and deleting files a caller chose the location of is the caller's decision.
  - `stream_blocking_iter` states that it holds **one blocking thread per call for the whole
    decode**, and `merge_time_sorted` states that its inputs must be able to progress independently.
    Composed, N artifacts start N blocking tasks at call time (not first poll), and `blocking_send`
    parks the OS thread without returning it to the pool. Past tokio's default `max_blocking_threads`
    of 512, tasks 513+ never get a thread, their streams stay `Pending`, the merge — which requires
    every input to buffer or end — returns `Pending` forever, nothing drains, and no thread is
    released: a permanent stall with no error and no log. A 512-instrument universe is not exotic.
    Both ways out are documented (raise `max_blocking_threads`, or batch the inputs).
  - `stream_blocking_iter`'s claim that "every consumer reaches this stream through
    `merge_time_sorted`" is removed: it has no in-tree production caller, so the `FusedStream`
    choice is a design judgement rather than an observation, and is now described as one.

- **Published rustdoc no longer points at items readers cannot open** (`rustrade-data`). Twelve
  public items across the IBKR Flex, Massive and Alpaca surfaces linked to private items, which
  render on docs.rs as dead, non-hyperlinked code — a reader following "see `X`" found nothing. Each
  now states the fact inline (e.g. a cap's literal value) or links a public item instead. Two
  genuinely broken links in `ibkr::historical` are fixed too: they referenced
  `HistoricalTicks::truncated_by_error`, a field renamed to `truncation_error`. Most substantively,
  `IbkrFlexCorporateAction`'s limitations — that it is a reconciliation record and not a
  split-ratio source, that it is post-hoc and cannot drive a live split, and that its
  `quantity_delta` is account-scoped — were previously only in a private module's docs and so were
  never published; they now appear on the type itself. `rustdoc::private_intra_doc_links` is denied
  crate-wide so this cannot silently recur. Documentation only; no API or behaviour change.
- **`Position::pnl_unrealised` fee units** (`rustrade`). The per-tick unrealised-PnL exit-fee
  estimate now uses the quote-equivalent entry fee (`fees_enter.fees_quote`, falling back to raw
  `fees` only when no quote-equivalent is derivable), matching the realised-PnL convention. Fixes a
  dimensionally-inconsistent `pnl_unrealised` when the entry fee was paid in a base asset (e.g. BTC)
  rather than the quote asset. (#165)
- **`Position::pnl_unrealised` recompute no longer panics on an extreme price** (`rustrade`). The
  per-tick recompute now routes through checked `Decimal` arithmetic instead of the panicking
  unchecked path, so a corrupted feed price near `Decimal::MAX` can no longer bring down the engine.
  On overflow the market path **holds** the last-good value (a tick does not change the cost basis,
  so the prior estimate beats a fabricated `0`) and logs a `warn!`, while the post-trade and split
  paths degrade to `0` (the basis has just changed). **Breaking:** `Position::update_pnl_unrealised`
  now returns `#[must_use] PnlUnrealisedUpdate { Updated, Overflowed }` (was `()`); direct callers
  must bind the result. (#177)
- **`Position::pnl_unrealised` now updates on market ticks** (`rustrade`). `EngineState::update_from_market`
  previously refreshed only the instrument's market-data state, never the open positions, so
  `pnl_unrealised` stayed frozen at its last post-fill value (e.g. `0` for a freshly opened position)
  no matter how far the market moved — contradicting the field's documented per-tick contract. It now
  routes through `InstrumentState::update_from_market`, so every open position is revalued and its
  `time_exchange_update` advanced on each priced market event. The audit-replica path shares this
  method and revalues identically. (#186)
- **Public `calculate_pnl_unrealised` no longer panics on `Decimal` overflow** (`rustrade`). The free
  function `engine::state::position::calculate_pnl_unrealised` now performs checked arithmetic and
  returns `Option<Decimal>` (`None` on overflow); the previously-private checked twin is folded into
  it, leaving a single public arithmetic core that every `pnl_unrealised` recompute routes through.
  Removes a latent panic vector for external callers that computed unrealised PnL directly.
  **Breaking:** the return type changed from `Decimal` to `Option<Decimal>`; callers must handle
  `None`.
- **`Position::pnl_realised` accumulation no longer panics on `Decimal` overflow** (`rustrade`).
  `calculate_pnl_realised` and `calculate_pnl_return` now use checked arithmetic and return
  `Option<Decimal>` (`None` on overflow). `Position::update_pnl_realised` checks both the closed
  delta and its accumulation into the running total, and on overflow **holds** the last-good
  cumulative `pnl_realised` (the failing close's contribution is not applied — there is no safe
  fallback for a monotonic ledger) and logs a `warn!`; the entry-fee deduction on the position-
  increase path and the statistics `PnLReturns::update` accumulation are hardened the same way, with
  the returns path skipping the affected data point. **Breaking:** `calculate_pnl_realised` and
  `calculate_pnl_return` now return `Option<Decimal>` (was `Decimal`); `Position::update_pnl_realised`
  now returns `#[must_use] PnlRealisedUpdate { Updated, Overflowed }` (was `()`); direct callers must
  handle the new return values.
- **Backtest benches no longer panic at setup** (`rustrade`, benches only). The shared
  `market_data_from_file` helper now sorts the recorded fixture ascending by `time_exchange` before
  constructing `MarketDataInMemory`, which hard-asserts sorted input. The committed fixture is
  interleaved across three instruments (not globally sorted), so the `bench_backtest` and
  `bench_backtests_concurrent` groups previously panicked during setup and could not run — meaning any
  prior `--save-baseline` numbers for those two groups are not comparable across this change (they
  never completed). Benchmark-only; no library behaviour changes.

- **An event from an untracked exchange is reported instead of panicking the engine** (`rustrade`).
  A market or account event naming an exchange with no `ConnectivityState` hit
  `panic!("ConnectivityStates does not contain: {key}")`. Worse than a panic, it was an
  *intermittent* one: the lookup sat behind a `global == Healthy` early-return, so a misconfigured
  exchange was silently ignored for as long as everything else stayed healthy and only brought the
  engine down once a reconnect dragged global health back down — hours into a run. The exchange is
  now resolved on **every** market event, including the healthy fast path, so the report fires on the
  first event from that exchange in every run; the early-return still skips the state mutation. An
  untracked exchange mutates nothing — including `global`, which previously went to `Reconnecting`
  immediately before the panic — and surfaces as a non-mutating `EngineOutput::UntrackedExchange`.
  `EngineState::update_from_market` returns before the positional `instrument_index_mut` lookup,
  which would otherwise panic or, worse, misattribute the print to whichever instrument occupied that
  slot. Untracked reconnects also skip `Strategy::on_disconnect`, since the strategy has no link to
  that venue to react to. The audit replica reaches the same verdict by replaying the event rather
  than mirroring the output. Cost of the unconditional lookup, measured rather than assumed: below
  the noise floor of a ~50,000-market-event backtest bench (127.28 ms → 126.66 ms, within the
  criterion noise threshold).

- **The account connection dimension is derived from execution clients, not the instrument model**
  (`rustrade`). A venue that supplies prices without executing anything was assigned
  `VenueRole::Both`, so it waited forever on an account connection nothing would ever establish and
  held `ConnectivityStates::global` at `Reconnecting` for the life of the run. The two dimensions
  have different sources of truth: market data is instrument-derived and exactly so, since
  subscriptions are generated from the same `data_exchange` field, but account events reach the
  engine only from a registered `ExecutionManager`, and `Instrument::exchange` names the venue an
  instrument *would* trade on — not whether anything is wired up to trade there. `SystemBuilder`
  now reads the registered venues from the `MultiExchangeTxMap` it has already built, so the live
  path is correct without the caller doing anything. This matters for any configuration pricing one
  instrument on a venue it never trades on, including a strategy that decides on one instrument and
  trades another. A venue providing neither dimension — instruments priced elsewhere, no execution
  client registered — is reachable for the first time as a result; it stays `Both`, withholding
  health rather than granting it to a venue with no known connection, and is reported with a warning.

- **A stock split no longer double-adjusts an option chain** (`rustrade`).
  `prepare_corporate_action_split` derived `(base, quote, exchange)` from the split target and
  adjusted every option matching it, with nothing verifying the target was the unique deliverable
  instrument on that underlying. Two instruments sharing that identity each acted as a valid trigger
  for adjusting the whole chain, and the second pass was silent *and* unrecorded: unheld options took
  the strike correction with no position event, and `corporate_actions_processed` was consulted only
  on the target, so the mutated options carried no record at all. A re-delivered action therefore
  halved an already-halved strike, surfacing months later as mis-settlement at contract expiry. Both
  doors are now closed, because they are different doors — the existing idempotency guard is keyed on
  action `id` alone and read only from the target's set, so recording alone is defeated by a distinct
  `id` per instrument, while uniqueness alone leaves a same-`id` replay unrecorded on the options it
  mutated:
  - the split is rejected with `UnsupportedCorporateActionReason::AmbiguousSplitTarget` if any other
    registered instrument is split-eligible on the target's `(base, quote, exchange)`, checked before
    any mutation and before the ratio arithmetic, so an ambiguous target is reported as such even
    when the arithmetic would also fail;
  - each adjusted option records the action `id` in its **own** `corporate_actions_processed`,
    written before the unheld early-out so a silent registry fix leaves the same evidence a held
    position does, and the prepare pass filters options already carrying the `id` out of the plan.
  Suppressed options are reported, not silently skipped — one
  `EngineOutput::CorporateActionAlreadyProcessed` each plus a single aggregate warning, since a full
  chain can be large. Dropping them would have reproduced the defect's own signature. Both guards
  live in the shared prepare pass rather than being hand-mirrored, so the live handler and the audit
  replica agree by construction.

### Security

- **`cmov` and `rand` bumped to their patched releases, retiring one advisory suppression.**
  `Cargo.lock` moves `cmov` 0.5.3 → 0.5.4 and `rand` 0.9.2 → 0.9.3. Nothing else in the graph
  changes: 660 packages before and after, with no crate added or removed.

  `cmov` (CVE-2026-50185 / GHSA-3rjw-m598-pq24) could return **wrong results** on `aarch64` when the
  high bits of a register were set, in the constant-time conditional-move primitives reached through
  `hmac`, `sha1` and `sha2` — which on this workspace is request signing. `x86_64`, where CI runs,
  was never affected; this is a library, and consumers run `aarch64`.

  `rand` (GHSA-cq8v-f236-94qc) is an unsoundness whose precondition — the `log` feature plus a custom
  logger that itself draws from `rand::rng()` — is not met anywhere here. The bump matters for a
  different reason: it removes the last vulnerable `rand` from the lockfile, which is the exit
  criterion `deny.toml` recorded for `RUSTSEC-2026-0097`. That suppression is now dropped from both
  `deny.toml` and the CI audit job's ignore list rather than left to rot.

  `deny.toml` also gains a note on a limitation neither gate can work around: `cargo audit` and
  `cargo deny` read the RustSec database, which is a subset of GHSA, so an advisory carrying a CVE
  but no RUSTSEC id cannot fail either of them. `cmov` was exactly that case. Dependabot reads GHSA
  and is the only detector for that class.

- **The London Strategic Edge vault client no longer follows redirects, so `x-api-key` cannot be
  forwarded to another host** (`rustrade-data`, `lse` feature). The client was built with no
  `.redirect(...)`, so `reqwest` applied its default `Policy::limited(10)`. On a cross-host
  redirect reqwest strips only `Authorization`, `Cookie`, `Cookie2`, `Proxy-Authorization` and
  `WWW-Authenticate` — a custom `x-api-key` installed via `default_headers` is not in that set and
  survives the hop. (`set_sensitive` affects `Debug` redaction only, not redirect behaviour.) The
  exposure is concrete: `GET /vault/export/{id}/download` is the multi-gigabyte endpoint, exactly
  the kind that hands off to object storage with a `302`, and reqwest would have re-issued the GET
  carrying the live key. It also broke an invariant the module states twice in its own docs — that
  this client only ever requests URLs it builds itself, which is why the provider's own
  `download_url` is deliberately ignored — since a followed redirect *is* a server-supplied URL.
  `LseVaultClient::new` now sets `redirect::Policy::none()`, matching the two sibling API-key-bearing
  clients in this crate (`massive::rest` and `ibkr::flex`), and both `new` and `with_client` document
  it. **Behaviour change:** a `3xx` from the vault now surfaces as an `LseError::Api` carrying that
  status instead of being followed silently.

- **Fixed a bearer-token leak in Massive REST pagination** (`rustrade-data`). The client attaches its
  API key as an `Authorization: Bearer` default header sent with every request, and validated each
  server-supplied `next_url` with a `starts_with(base_url)` prefix check before following it. A
  look-alike host that merely shares the prefix — `https://api.massive.com.attacker.example` or even
  the separator-less `https://api.massive.comevil.example` — passed that check and would have received
  the token. Pagination now parses both URLs and compares their [origins][url-origin]
  (scheme + host + port), rejecting any `next_url` whose origin differs or that fails to parse
  (fail-closed) so the token is never sent to an untrusted host. The check moved into the single
  request chokepoint (`fetch_page_body`) so it cannot be bypassed by a future paginated fetch, and the
  client now disables HTTP redirect following (`redirect::Policy::none()`) so a server-issued 3xx
  cannot bounce an origin-validated request to another host behind the guard — the guarantee no longer
  depends on reqwest's internal cross-origin header stripping. A new
  `MassiveError::UntrustedNextUrl { next_url, expected_origin }` variant carries the diagnosis
  (`MassiveError` is `#[non_exhaustive]`, so the addition is not a breaking change).

  [url-origin]: https://docs.rs/url/latest/url/struct.Url.html#method.origin

- **Hardened Massive REST authentication against future token leaks** (`rustrade-data`;
  defense-in-depth follow-up to the origin-validation fix above). The API key is no longer installed
  as a client-wide `Authorization: Bearer` default header on the underlying `reqwest::Client`, where
  it rode every request regardless of destination host. It is now attached per-request inside the
  single origin-validated request chokepoint (`fetch_page_body`), only *after* the destination origin
  passes `validate_next_url`. The credential is thus coupled to the origin check by construction — no
  request path can carry it to a host that has not been validated, even if a future paginated fetch
  omitted the guard. `reqwest`'s `bearer_auth` additionally marks the header sensitive (redacted in
  its logs). No public API change and no behaviour change for well-behaved responses. (#198)
- **Bounded error-path response reads for the REST clients** (`rustrade-data`; defense-in-depth). On
  a non-success HTTP status, the Massive (`fetch_page_body`), IBKR Flex (`get_with_query`) and
  Binance historical (`fetch_page`) clients now read the diagnostic body only up to a fixed cap
  instead of buffering it in full. Previously a pathological proxy/CDN returning an unbounded error
  body was downloaded entirely before being truncated for the error message; the cap bounds that
  memory use while staying far above any legitimate error/status envelope (so a Flex `1019`/error
  response is never truncated). All three REST clients are covered — Binance is the one that is not
  feature-gated, so it is compiled into every dependent build. Success bodies (real payload) are
  still read in full. No public API or error-message change.
- **Bounded the memory a misbehaving Massive origin can force during pagination** (`rustrade-data`).
  A page's `next_url` is server-supplied and success bodies are read in full, so the pagination
  guard previously retained up to `MAX_PAGES` (10,000) unbounded URL strings per stream for cycle
  detection, and `MassiveError::CyclicPagination` / `UntrustedNextUrl` rendered one in full into
  every log line. The guard now records a fixed-size fingerprint per page instead of the URL itself,
  and rejects any URL past a new byte cap up front with the additive
  `MassiveError::PaginationUrlTooLong { len, limit, prefix }`. Fingerprints are keyed by a
  per-stream random hash key rather than the fixed-key `DefaultHasher`, so a server cannot
  precompute two colliding `next_url`s to force a spurious `CyclicPagination`. Cycle detection is
  unchanged for well-behaved servers: the fingerprint covers the whole URL, so two long URLs sharing
  a prefix remain distinct pages.
- **Token-scrubbed and bounded `IbkrFlexError::Parse`** (`rustrade-data`, `ibkr` feature). An XML
  deserialiser embeds fragments of the offending input in its error message, so a `Parse` message's
  length tracked the *document* rather than the failure, and a body that reflected the request line
  could carry the `t=` Flex token into the stored error — the protection
  `IbkrFlexError::HttpStatus` already had. Parse messages raised while interpreting a SendRequest or
  GetStatement response now go through the same redaction and bounding. The statement re-parse
  behind `parse_corporate_actions` is covered too: called directly, with no token in scope to
  redact, it still bounds its message; called from `IbkrFlexClient::fetch_corporate_actions` the
  token is threaded into the parse, so redaction runs while the message is still unbounded. That
  ordering is load-bearing rather than incidental — redaction matches the full token, so scrubbing
  an already-bounded message would leave a credential straddling the cap present as an unmatched
  prefix fragment, and both cuts use the same width, leaving no protective gap.
  `Parse` is now bounded on every path and scrubbed on every path where a token is in scope.
- **Token-scrubbed and bounded `IbkrFlexError::Flex`** (`rustrade-data`, `ibkr` feature). A terminal
  Flex error's `message` is the `<ErrorMessage>` element lifted verbatim from the same server-supplied
  body that `HttpStatus`/`Parse` already scrub, so a proxy reflecting the request line into it could
  carry the `t=` token into the stored error, and an oversized element could bloat it. Both fields
  (`code` and `message`) now pass through the same redact-before-bound path (capped at 1 KiB) when the
  interpreter finalises a Flex error; the scrub is a no-op for a real numeric Flex code/message. No
  public API change and no change for well-behaved responses.
- Upgraded `anyhow` to 1.0.103 and `quick-xml` to 0.41.0 to clear three RUSTSEC advisories:
  RUSTSEC-2026-0190 (unsoundness in `anyhow::Error::downcast_mut`), RUSTSEC-2026-0194 (quadratic
  run time when checking a start tag for duplicate attribute names) and RUSTSEC-2026-0195
  (unbounded namespace-declaration allocation in `NsReader`, a memory-exhaustion DoS). `quick-xml`
  backs the IBKR Flex XML parser behind the `ibkr` feature; the bump is API-compatible for the
  `Reader`/`de::from_str` surface in use.
- Updated `crossbeam-epoch` to 0.9.20 to clear RUSTSEC-2026-0204 (invalid pointer dereference in the
  `fmt::Pointer` impl for `Atomic`/`Shared` when the underlying pointer is null). A transitive
  dependency (via `ibapi` and, in dev builds, `rayon`/`criterion`); the bump is a `Cargo.lock`-only
  patch within the existing `0.9` constraint.
- Updated `lru` to 0.18.2 to clear RUSTSEC-2026-0253 (`LruCache::pop()` was not panic-safe: a
  panicking key `Drop` skipped `detach()`, leaving a dangling pointer in the internal linked list
  for a later eviction to write through — use-after-free and potential double-free). `lru` backs
  the WebSocket event-deduplication cache behind the `alpaca` and `binance` features; reaching the
  bug additionally requires `catch_unwind` around a panicking key `Drop`, and the cache is keyed on
  plain owned data, so the workspace could not trigger it. The bump is a `Cargo.lock`-only patch
  within the existing `0.18` constraint.
- Updated `h2` to 0.4.19 to clear RUSTSEC-2026-0258 (empty `DATA` frames were accepted and queued
  without limit: unbounded memory growth if streams are not actively drained, or a panic if the
  queued length overflows). A transitive dependency via `hyper` 1.x and `reqwest` 0.12; the bump is
  a `Cargo.lock`-only patch within the existing `0.4` constraint (upstream patched it in 0.4.16).
  A second, older `h2` 0.3.27 remains in the tree and has **no** patched release — upstream shipped
  the fix only on the `0.4` line, so no bump is available. Every path to it runs through the
  `hyperliquid` feature (`hyperliquid_rust_sdk` 0.6 and the optional `ethers` 2.0, both gated on it)
  into `reqwest` 0.11 and `hyper` 0.14, so it is not compiled under the default feature set. It is
  recorded as an accepted exception in `deny.toml` next to the other `hyperliquid_rust_sdk`
  advisories, to be dropped once that SDK moves off `reqwest` 0.11.

- Updated `rustls` to 0.23.45 to clear RUSTSEC-2026-0285 (TLS 1.3 handshake messages were accepted
  at the wrong encryption level when they followed a key-changing message in the same record — for
  example a plaintext `EncryptedExtensions` packed into the `ServerHello` record. RFC 8446 s5.1
  requires terminating such a connection with `unexpected_message`. The handshake transcript stays
  authenticated, so a network-position attacker cannot alter or complete a handshake; the practical
  effect is that a peer can send in plaintext handshake messages that should have been encrypted,
  without rustls rejecting the connection. Functionally the same bug as Go's CVE-2025-61730).
  Unlike the transitive advisories above this one is squarely on a hot path: `rustls` 0.23 is the
  TLS implementation behind every HTTPS and WSS connection the workspace makes, via `reqwest`,
  `tokio-tungstenite`, `hyper-rustls` and `rustls-platform-verifier`.

  Two details worth recording. First, `cargo update -p rustls` alone resolves to 0.23.43, which is
  **still vulnerable** — the patched range is `>=0.23.45`, so the bump needs `--precise`. Second,
  reaching 0.23.45 also moves `aws-lc-rs` 1.16.3 -> 1.18.1, `aws-lc-sys` 0.40.0 -> 0.45.0 and
  `rustls-webpki` 0.103.13 -> 0.103.15, so this is not the single-package lockfile patch the
  entries above were; `aws-lc-sys` in particular is a cryptographic C library built through a
  `build.rs`. All four crates declare `rust-version = "1.71"`, well under the workspace MSRV of
  1.95, and the change is still confined to `Cargo.lock` with no manifest constraint edited.

  The tree also carries an older `rustls` 0.21.12, which the advisory lists as unaffected
  (`<0.23.13`).

## [0.5.0] - 2026-06-19

### Changed

- **`RestRequest::timeout` is now an instance method (`&self`)** (`rustrade-integration`). Previously a
  receiverless associated function, it could only return a compile-time constant; taking `&self` lets an
  implementation derive the per-request timeout from instance/config state (e.g. an operator-tunable
  timeout captured at construction). The default still returns the compile-time
  `DEFAULT_HTTP_REQUEST_TIMEOUT`, so implementations relying on the default are unaffected. **Breaking
  only** for impls that explicitly override `timeout()` — add `&self` to the signature.

## [0.4.0] - 2026-06-13

### Added

- **`impl Borrow<str> for SubscriptionId`** (`rustrade-integration`). An instrument map keyed on
  `SubscriptionId` can now be queried with a borrowed `&str` key without allocating an owned
  `SubscriptionId` per lookup.
- **Named config constructors and env loading for Alpaca and Binance Spot**
  (`rustrade-execution`, `alpaca` / `binance` features). Added `AlpacaConfig::from_env()` and
  `BinanceSpotConfig::from_env()` plus typed config errors (`AlpacaConfigError`,
  `BinanceSpotConfigError`) for missing credentials and invalid boolean env values.
- **`from_env()` now distinguishes non-UTF-8 credential vars from absent ones**
  (`rustrade-execution`, `alpaca` / `binance` / `hyperliquid` features). New error variants —
  `AlpacaConfigError::{InvalidApiKey, InvalidSecretKey}`,
  `BinanceSpotConfigError::{InvalidApiKey, InvalidSecretKey}`, and
  `HyperliquidConfigError::{InvalidPrivateKeyVar, InvalidTestnet}` — flag a non-UTF-8 environment
  variable explicitly instead of collapsing it into "not set". The non-UTF-8 **credential** variants
  carry no payload, so corrupt secret/key bytes are never echoed into an error message or log; the
  non-secret network-toggle variants (`InvalidPaper` / `InvalidTestnet`) instead echo the offending
  value (lossily for non-UTF-8) so "must be true or false, got …" stays actionable. Rustdoc added to
  every
  `new`/`paper`/`testnet`/`production`/`from_env` constructor spelling out caller obligations
  (`production`/mainnet = real funds; `from_env` returns `Err`, never panics).
- **Caller-selectable `BalanceBasis` for asset statistics** (`rustrade`). Asset drawdown and the
  end-of-session balance row can now be computed from either gross holdings (`Balance::total`, the
  default) or net asset value (`Balance::net_asset()`, i.e. `total - borrowed`). Select it once via
  the new `EngineStateBuilder::balance_basis(BalanceBasis)` builder method (mirrors `oms_mode`); the
  basis flows to every asset's tear-sheet generator and is reported on the `TradingSummary` (its
  asset-table "Balance" row labels itself "Balance (gross)" / "Balance (net asset)"). **Default is
  `Gross`, so existing and cash-only users see no change.** `NetAsset` is only well-defined while net
  asset stays strictly positive — a zero or negative net peak makes the drawdown ratio undefined and
  the sample is silently dropped; see the `BalanceBasis::NetAsset` docs for this precondition and the
  snapshot-freshness caveat.
- **In-band stream-termination signal** (`rustrade-execution`). New
  `AccountEventKind::StreamTerminated(StreamTerminationReason)` variant delivers *why* an account
  event stream ended — `ReconnectBudgetExhausted { attempts, last_error }` (venues with
  library-managed reconnection) or `Error(String)` (unrecoverable, no retry) — on the existing
  account feed, so stream death is a programmatic signal rather than something inferred from channel
  EOF or read from logs. The engine surfaces it via `warn!` instead of dropping it. The
  `#[non_exhaustive]` `StreamTerminationReason` carries only terminations the library can deliver
  in-band (a consumer-initiated drop is excluded — the channel is already closed by the time it is
  observed, so the signal would be undeliverable). This change adds the type plumbing; emitting the
  variant at each venue's terminal stream site is a follow-up.
- **`StreamTerminated` is now emitted at every venue's terminal stream death** (`rustrade-execution`).
  Each integration client emits the variant in-band on the account feed when its event stream truly
  dies: `ReconnectBudgetExhausted { attempts, last_error }` after a venue's library-managed
  reconnection gives up (Binance spot/margin, Alpaca), and `Error(String)` for unrecoverable closes
  with no retry (IBKR, Hyperliquid perp/spot, Mock). A consumer-initiated drop emits nothing — the
  channel is already closed by the time it is observed. All venues funnel through one feature-agnostic
  `emit_stream_terminated` helper, so silent-EOF is now a programmatic signal at every venue. Closes #123.
- **Databento OHLCV candles** (`rustrade-data`). The Databento integration now produces normalised
  `Candle`s from Databento's native OHLCV schemas, both historical and live, alongside its existing
  trades + L1. Historical: `DatabentoHistorical::fetch_candles` / `fetch_candles_stream` take a typed
  `DatabentoOhlcvParams { dataset, symbols, time_range, interval }` (chrono types only — no
  `databento`/`time` types or caller-supplied `Schema`); the DBN schema is derived internally from
  the interval so the interval/schema pair cannot diverge. Live: `DatabentoLive::subscribe_candles`
  streams `DataKind::Candle` events, deriving each bar's interval from its own record `rtype` so one
  connection may carry multiple OHLCV intervals. Bars are stamped at the **open** instant and
  normalised to the shared `close_time = open + interval` contract via `close_time_from_open`.
  Databento's native intervals are `1s`/`1m`/`1h`/`1d`; the other 12 `CandleInterval` variants are
  rejected with `DataError::UnsupportedInterval`. Live is scoped to `1s`/`1m` (the larger bars are
  historical-only, as Databento's live gateway does not reliably stream them); `ohlcv-eod` and the
  deprecated OHLCV rtype are out of scope and skipped observably. `OhlcvMsg` carries no trade count,
  so `Candle::trade_count` is reported as `0` rather than fabricated. Enables Databento's `chrono`
  feature.
- **CI: non-blocking early-warning build against latest dependencies.** A new weekly
  scheduled workflow resolves the newest semver-compatible versions of every dependency
  (ignoring the committed `Cargo.lock`) and runs `cargo check --workspace --all-targets
  --all-features`, giving early warning when an upstream release breaks the build. It never
  gates PRs; on failure it opens — and on recovery closes — a single deduped tracking issue.
  Complements the committed-lockfile/`--locked` CI by exercising the versions downstream
  consumers actually resolve, which `--locked` no longer does.

### Changed

- **`Cargo.lock` is now committed and CI builds run `--locked`.** Previously the lockfile was
  gitignored, so CI resolved fresh transitive dependencies on every run and a bad upstream release
  could turn CI red with no change on our side (e.g. `time 0.3.48`'s coherence-breaking `From` impl,
  [time-rs/time#783](https://github.com/time-rs/time/issues/783)). Committing the lockfile makes CI
  reproducible; consumers are unaffected since `Cargo.lock` does not propagate to downstream crates.
- **Breaking (`rustrade-data`):** Binance kline routing keys are now baked at deserialize.
  `BinanceKline` and `BinanceContinuousKline` replace their public `symbol` / `pair` string fields
  with a single `subscription_id: SubscriptionId` (the instrument-map key `{channel}|{MARKET}`),
  built once via the same `ExchangeSub::id` used at subscribe time. This makes the subscribe-time
  and frame-time keys a single source of truth that cannot drift and silently misroute. `Serialize`
  is no longer derived on the Binance decode-only wire types `BinanceKline`, `BinanceContinuousKline`,
  `BinanceKlineData`, `BinanceTrade`, `BinanceOrderBookL1`, `BinanceSpotOrderBookL2Update`, and
  `BinanceFuturesOrderBookL2Update`: their custom field deserialization (`deserialize_with`) meant the
  derived `Serialize` output never round-tripped, and nothing serializes these types.
- **Breaking (`rustrade-execution`, `alpaca` / `binance` features):** `AlpacaConfig::new` and
  `BinanceSpotConfig::new` now take credentials only. Optional live-vs-safety knobs moved to named
  constructors: `AlpacaConfig::paper` / `AlpacaConfig::production` and
  `BinanceSpotConfig::testnet` / `BinanceSpotConfig::production`. The credentials-only constructors
  default to paper trading for Alpaca and testnet for Binance Spot.
- **Breaking (`rustrade-execution`, `hyperliquid` feature):** `HyperliquidConfig::from_env()` now
  defaults to the **safe testnet** environment when `HYPERLIQUID_TESTNET` is absent (previously
  defaulted to **mainnet**, the dangerous foot-gun), matching Alpaca/Binance Spot. The `"1"`
  truthy special-case is dropped — `HYPERLIQUID_TESTNET` is now `true`/`false`-only across every
  venue. An invalid or non-UTF-8 toggle is a hard `HyperliquidConfigError::InvalidTestnet(String)`
  rather than a silent `false` (mainnet). `HyperliquidConfigFile`'s `testnet` field likewise now
  defaults to `true` (safe testnet) when absent from a config file. Set `HYPERLIQUID_TESTNET=false`
  to opt into mainnet (real funds).
- **Breaking (`rustrade-execution`, `hyperliquid` feature):** the config error type is renamed
  `ConfigError` → `HyperliquidConfigError` and re-exported as `client::hyperliquid::HyperliquidConfigError`,
  matching the venue-scoped naming of `AlpacaConfigError` / `BinanceSpotConfigError`.
- **Breaking (`rustrade`):** the `BalanceBasis` work changes two signatures. `generate_empty_indexed_asset_states`
  gains a `basis: BalanceBasis` parameter (the `EngineStateBuilder` is the intended construction path
  and threads it for you). The `TradingSummary` output struct gains a `basis` field
  (`#[serde(default)]`, so summaries serialised before this change still deserialize as `Gross`);
  the `TearSheetAssetGenerator` likewise gains a `#[serde(default)] basis` field. No behavior change
  under the default `Gross` basis.
- **Dynamic-streams `SubKind` rejection is now exhaustive** (`rustrade-data`, internal). The
  `Channels::try_from` match that allocates per-`SubKind` channels no longer uses a catch-all
  wildcard for unsupported kinds; it lists the rejected kinds explicitly, so a future `SubKind`
  variant is a compile error here rather than a silent runtime fall-through. Unsupported dynamic
  subscriptions now return `DataError::Unsupported { exchange, sub_kind }` (matching the sibling
  stream-init path), so the error names the exchange as well as the kind. No behavior change for
  supported kinds.
- **IBKR historical tick fetches now warn on suspiciously short reads** (`rustrade-data`, `ibkr`
  feature). `fetch_historical_ticks` / `fetch_historical_bid_ask` emit a `warn!` when fewer ticks
  are returned than requested — a best-effort flag for possible silent truncation. A short read can
  also be a legitimate end-of-data, so treat it as a prompt to investigate, not a precise error
  signal.
- **Breaking (`rustrade-execution`):** removed the `AccountEventKind::StreamError(String)` variant.
  It was non-terminal (the stream continued after it), already `error!`-logged at each emit site,
  and dropped unprocessed by the engine — no consumer reacted to it. It is superseded by the
  terminal, structured `StreamTerminated`. Transient venue errors now remain in logs only.
- **IBKR contract config now rejects incomplete/unsupported configs instead of silently
  fabricating a wrong contract** (`rustrade-execution`, `ibkr` feature). `ContractConfig::to_contract`
  previously filled missing fields with silent defaults that produced a *different* contract than
  intended; each is now a hard error (the startup registration loop already warns-and-skips on a bad
  config, so a rejected contract is logged and omitted rather than mis-registered):
  - a missing option `right` on an `OPT` contract no longer defaults to **Call** (`"C"`);
  - a missing `strike` on an `OPT` no longer defaults to `0.0`;
  - a missing `last_trade_date` on a `FUT`/`OPT` no longer defaults to `""`;
  - an unrecognized `security_type` no longer silently falls back to a **stock** (`STK`).
- **Breaking (`rustrade-execution`, `ibkr` feature):** the `contract::InvalidOptionRight` error type
  is replaced by a `#[non_exhaustive]` `contract::ContractConfigError` enum
  (`MissingOptionRight` / `UnrecognizedOptionRight { right }` / `MissingStrike` /
  `MissingLastTradeDate` / `UnrecognizedSecurityType { security_type }`). `option_contract` now
  returns `Result<Contract, ContractConfigError>`.
- **BinanceSpot user-data WS deserialization is now single-pass** (`rustrade-execution`, `binance`
  feature, internal). The per-frame account-stream path no longer builds a full `serde_json::Value`
  DOM and re-parses the matched variant out of it; it reads the `e` discriminator from a borrowed
  view of the frame, then deserializes only the matched event type from the same slice (mirroring
  the BinanceMargin path). No behavior or API change — variant coverage and the harmless
  fall-through for unhandled/unknown event types are preserved.

## [0.3.0] - 2026-06-09

### Added

- **Live Binance klines (candles) over WebSocket** (`rustrade-data`, `SubKind::Candles { interval }`)
  - Spot via `@kline_<interval>` on `BinanceSpot`; USD-M perpetual futures via
    `@continuousKline_<interval>` on a new `BinanceFuturesUsdMarket` exchange-server type routed to
    the `/market` WebSocket tier (the only tier that delivers `@continuousKline_` frames).
  - Closed-candles-only delivery (no repaint/lookahead): in-progress klines (`x == false`) yield no
    event; the exclusive `close_time` boundary is recomputed library-side as `open + interval`
    rather than taken from Binance's `period-end − 1ms` wire `T`.
  - OHLCV parsed JSON-string → `Decimal` (never through an `f64` intermediate), preserving exchange
    precision. New public wire models `BinanceKline`, `BinanceContinuousKline`, `BinanceKlineData`.
  - `Candles` is wired through `DynamicStreams`, so `ExchangeId`-keyed dynamic subscriptions can mix
    candle intervals alongside trades / order books.

- **Binance historical klines (candles) over public REST** (`rustrade-data`,
  `BinanceHistoricalClient`) — free historical OHLCV for research/backtest, no API key.
  - Spot via `/api/v3/klines` (`BinanceHistoricalClient::spot()`) and USD-M perpetual futures via
    `/fapi/v1/continuousKlines` (`BinanceHistoricalClient::futures()`); the continuous-contract
    surface unlocks **`1s`** candles on futures (the symbol surface `/fapi/v1/klines` returns
    `400 Invalid interval` for sub-minute). Both surfaces share one row→`Candle` mapping.
  - Returns a paginated `Stream<Item = Result<Candle, BinanceDataError>>` (+ a `collect`-to-`Vec`
    convenience); `close_time` is recomputed library-side as `open + interval`, and OHLCV is parsed
    JSON-string → `Decimal` (never via `f64`). Server-side gap-filled zero-trade candles (`V = 0`)
    are **delivered, not filtered** (filtering would be consumer policy).
  - New dedicated `BinanceDataError` (`RateLimited { retry_after }` / `Api { status, message }`):
    on `429`/`418` the stream **yields `RateLimited` and ends** — it does not sleep, retry, run a
    global limiter, or emit metrics. The consumer owns retry/backoff and **resumes** by re-calling
    `fetch_candles` with `start` advanced to `last_close_time + 1ms` — the next candle's open. The
    `[start, end]` range is `close_time`-inclusive, so resuming exactly at the last `close_time`
    would re-yield that candle; the `+1ms` step is lossless and duplicate-free (pagination keys off
    `open_time`).
  - A bounded, `tracing`-observable, caller-overridable **proactive inter-page pace** is on by
    default (`BinanceHistoricalClient::with_pace(Duration)`), sized per surface to keep a single
    backfill within Binance's weight budget (spot flat weight 2/req; futures `continuousKlines`
    weight 10/req at the 1500/page max against a lower IP budget). It never inspects a 429 — purely
    good-client courtesy, orthogonal to the surface-and-end rate-limit contract above.

- **Binance Margin execution client** (`BinanceMargin`, `binance` feature) — **cross and isolated**
  - Implements the full `ExecutionClient` trait, so callers do not branch on spot-vs-margin
    transport: order submission/cancel and account snapshot / balance / open-order / trade queries
    over the margin REST API, plus a live account event stream.
  - `BinanceMarginConfig` with `MarginSideEffect` borrow/repay policy (`AutoBorrowRepay` default /
    `NoBorrow`), set once per client (`sideEffectType`). Mode is selected by `is_isolated`, with
    `BinanceMarginConfig::cross_margin(api_key, secret_key)` and
    `BinanceMarginConfig::isolated(api_key, secret_key, symbols)` convenience constructors.
  - Live user-data stream is hand-rolled over the `userListenToken` model (the legacy margin
    listen-key API was retired by Binance on 2026-02-20): token acquisition, renew-before-expiry,
    auto-reconnect, exponential backoff, heartbeat monitoring, fill recovery, and dedup —
    spot-equivalent resilience.
  - Limitations: `TrailingStop`/`TrailingStopLimit` return `UnsupportedOrderType` (the SDK margin
    binding omits `trailingDelta`); Binance margin/SAPI has no testnet (a `testnet: true` config is
    inert and resolves to production, logged at construction).
- **Binance Isolated Margin support** (per-pair sub-accounts; `is_isolated = true` + `isolated_symbols`)
  - `BinanceMarginConfig::isolated_symbols: Vec<InstrumentNameExchange>` declares the per-pair
    universe (the authoritative symbol set for the isolated tokens/stream, fixed for the stream's
    lifetime — pairs added later require a restart). `BinanceMargin::new` **panics** if
    `is_isolated = true` with an empty `isolated_symbols`.
  - Per-pair balances and risk are surfaced **per-instrument** on
    `InstrumentAccountSnapshot.isolated` — a single `Option<IsolatedInstrumentState>` field carrying
    base/quote `AssetBalance` plus `risk` — rather than folded into the asset-keyed `AccountSnapshot.balances`
    (which would collide on shared assets). New public types `IsolatedInstrumentState` and
    `IsolatedMarginRisk` (`margin_level` / `margin_ratio` / `liquidation_price`, snapshot-fresh, no
    live stream twin). Under isolated, `fetch_balances` returns an empty `Vec` (per-pair balances are
    per-instrument, not asset-keyed); snapshot/open-order/trade queries cover one identical effective
    set (`isolated_symbols`, or `instruments ∩ isolated_symbols` with out-of-set instruments skipped
    with a warning).
  - Live per-pair `free`/`locked` arrives over the isolated stream as the new
    `AccountEventKind::InstrumentBalanceUpdate` (base + quote per pair). The engine deliberately does
    **not** store it (mirroring the snapshot's `isolated` field): consumers read it off the raw
    account-event stream, not via `EngineState` / a `StateReplicaManager` replica. The public
    `Balance::apply_stream_update` utility single-sources the no-clobber merge (apply WS `free`/`locked`,
    preserve REST-snapshot debt).
  - Transport: per-symbol `userListenToken`s are **multiplexed onto a single WS-API socket**; all
    tokens are acquired, connected, and subscribed before `account_stream` returns (any failure →
    `Err`, nothing spawned), with planned-reconnect token renewal. The cross stream is a separate,
    untouched manager.
  - Known limitation: all events are stamped `ExchangeId::BinanceMargin`, so a single engine should
    run at most one `BinanceMargin` client (cross + isolated concurrently need separate engines).
- **Margin-aware universal `Balance`**
  - `MarginDetails { borrowed, interest }` and `Balance.margin: Option<MarginDetails>`; the per-asset
    debt model generalises across CEX per-asset-margin venues (cash/no-debt venues leave `margin: None`).
  - `Balance::net_asset()` returns `total` when there is no margin and `total - borrowed` when present
    (a short is negative net asset in the base). Reflects debt only as fresh as the last
    `BalanceSnapshot` for that asset.
  - `Balance::new_margin(total, free, borrowed, interest)` constructor alongside `Balance::new`.
- **REST/WS balance event split** to prevent silently clobbering debt
  - `BalanceUpdate { free, locked }` / `AssetBalanceUpdate` model the WS partial (free/locked only),
    and a new `AccountEventKind::BalanceStreamUpdate(Snapshot<AssetBalanceUpdate>)` carries it.
  - REST snapshots remain the full `BalanceSnapshot(Snapshot<AssetBalance>)` (replace); WS updates
    apply free/locked while **preserving** existing `margin`, so a partial update structurally cannot
    overwrite known debt.
- **Shared `Candle` time-boundary helpers** (`rustrade-data`, `subscription::candle`) — the single
  source of truth every range-computing candle producer routes through (the Massive WS path is the
  exception: it trusts the venue-supplied boundary directly), so the `close_time` contract is computed
  in exactly one place:
  - `IntervalStep { Fixed(chrono::Duration), Months(u32) }` — a primitive step type (`Months` covers
    calendar `month`/`quarter`/`year`).
  - `close_time_from_open(open, step) -> Option<DateTime<Utc>>` — computes a candle's exclusive
    end-of-period boundary (`open + interval`); calendar months use leap-year-correct
    `checked_add_months`. Returns `None` on overflow (callers surface it as their error type, never a
    silent fallback).
  - `open_time_from_close(close, step) -> Option<DateTime<Utc>>` — the inverse (`close − interval`),
    used by range-bounded fetches to widen the venue request window. It round-trips exactly for the
    closes this library produces (monthly boundaries always land on a calendar 1st); it is not a
    universal identity, since `Months` day-clamping is asymmetric for non-1st anchors.
- **`OrderBook` liveness timestamps** (`rustrade-data`): new accessors give a maintained L2
  `OrderBook` a usable liveness signal on every venue (previously `time_engine()` was the only
  timestamp and was `None` for a Binance-spot book's entire life).
  - `OrderBook::time_exchange() -> Option<DateTime<Utc>>` — the venue's latest event/broadcast time
    (`"E"` on Binance, `ts` on Bybit). Feed-lag-aware staleness where present (`now - time_exchange`
    catches data that is old despite being just received). `None` when the venue supplies no
    broadcast timestamp (IBKR; Binance spot REST seed before the first diff) — a capability signal,
    not a defect. Note the asymmetry with `MarketEvent::time_exchange` (non-`Option`, with a local
    fallback): on `OrderBook`, `None` means "the venue gave nothing".
  - `OrderBook::time_received() -> DateTime<Utc>` — the local ingestion wall-clock, **always
    present** once a revision is applied, on **every** venue (including IBKR, where it is the only
    liveness signal). The universal liveness floor; skew-immune (`now - time_received` is a
    same-clock comparison). Prefer it as the fallback when `time_exchange()` is `None`. A
    default/pre-population book reports the epoch (1970), so it reads as stale until the first
    revision — the intended fail-closed behaviour.
  - `OrderBook::times() -> OrderBookTimes` — convenience accessor returning all three revision
    timestamps as a single `Copy` value, for forwarding the whole set in one move.

### Changed

- **Binance USD-M futures WebSocket tier routing** (`rustrade-data`). Binance split the futures
  WebSocket into mutually-exclusive routed tiers; subscribing on the wrong tier silently connects
  (`101`) then delivers zero frames. To make the tier a compile-time property:
  - Existing futures streams (trades, L1/L2 order books) migrated from `/ws` to `/public/ws`.
  - `Liquidations` (`@forceOrder`) and the new `Candles` (`@continuousKline_`) `StreamSelector`
    implementations now live on the new `/market`-tier `BinanceFuturesUsdMarket` server type, **not**
    on `BinanceFuturesUsd`. This is a breaking change for the typed `Streams` path: callers
    subscribing to futures liquidations via `BinanceFuturesUsd` must switch to
    `BinanceFuturesUsdMarket`. The `DynamicStreams` / `ExchangeId` path is unaffected. Spot is
    unaffected.
  - The blanket `StreamSelector<_, PublicTrades>` / `StreamSelector<_, OrderBooksL1>` impls on
    `Binance<Server>` are now **explicit per-server** impls (`BinanceSpot` + `BinanceFuturesUsd`
    only — never `BinanceFuturesUsdMarket`), so a `/market`-tier trade / L1 subscription is a
    compile error instead of a silent dead stream, mirroring the already-per-server `OrderBooksL2`.
    Breaking for any downstream user with their own `Binance<CustomServer>`: code that previously
    compiled by resolving `PublicTrades` / `OrderBooksL1` through the blanket impl now fails to
    compile. Migration is mechanical — add an explicit `impl StreamSelector<_, PublicTrades> for
    Binance<CustomServer>` (and likewise `OrderBooksL1`) for each kind that server actually
    supports.
- **Bumped `ibapi` from `2.12.0` to `3.0.1`** (`ibkr` feature). ibapi 3.0 is a major release with
  breaking API changes; the IBKR market-data (`rustrade-data`) and execution (`rustrade-execution`)
  connectors were migrated to the new surface. Notable upstream changes absorbed: `Subscription<T>`
  iteration now yields `Result<SubscriptionItem<T>, Error>` (most data loops use `iter_data()`,
  surfacing subscription errors instead of silently ending — the exception is `TickSubscription`,
  which yields `T` directly and has no error accessor; see the `fetch_historical_ticks` /
  `fetch_historical_bid_ask` doc comments for that silent-truncation caveat); builder-style
  market-data requests
  (`historical_data`/`historical_ticks`/`market_depth`/`tick_by_tick`); `Contract.right` is now
  `Option<OptionRight>`; `OrderStatus.status` is now the `OrderStatusKind` enum; and `Execution.side`
  is now the `ExecutionSide` enum. Two small `ibkr`-feature public API changes accompany this
  migration (see the BREAKING sub-entries below). (Downstream code that constructs the re-exported
  `ibapi::contracts::Contract` via struct literals directly must also update `right` from `String`
  to `Option<OptionRight>`; callers using the `rustrade-execution` contract builders are unaffected.)
  - **Operational requirement:** ibapi 3.x speaks only the protobuf transport and refuses to
    connect to a TWS/IB Gateway older than **server version 213** (it errors with
    *"server version 213 required … please upgrade"*). Operators of the `ibkr` connector must
    run a recent ("latest"-channel) TWS/Gateway build; older Gateways that worked with ibapi 2.x
    will no longer connect.
  - **Order placement no longer misreports IB informational order messages as rejections.**
    Under ibapi 3.x, any TWS message outside the warning range (`2100..=2169`) — including IB's
    informational "Order Message" code 399 (e.g. *"your order will not be placed at the exchange
    until 09:30 US/Eastern"* for an order accepted and **held** until regular trading hours) — is
    delivered as a stream-terminating `Err` on the placement subscription. The order-placement
    paths now classify these: known informational codes are reported as live-but-pending (the
    order's authoritative status is resolved via the order-update/account stream) rather than as a
    hard rejection, while genuine rejections and transport errors still fail observably. Placement
    loops also gained a bounded wait so a silent Gateway cannot hang them indefinitely.
  - **Immediately-filled orders are no longer misreported as rejections.** A marketable order can
    fill before any working status is delivered, in which case ibapi 3.x sends `OrderStatus(Filled)`
    directly on the placement subscription. Placement now classifies `Filled` as accepted (the order
    is live; its authoritative fill is resolved via the order-update/account stream) and retains the
    order-id mapping, rather than returning a hard rejection and dropping the order's later
    execution/commission events.
  - **BREAKING (`ibkr`): `client::ibkr::contract::option_contract` now returns
    `Result<Contract, InvalidOptionRight>`** instead of `Contract`. An unrecognized or empty option
    `right` is now an observable error at construction (new public error type
    `client::ibkr::contract::InvalidOptionRight`) rather than a silently right-less `Contract` that
    IBKR only rejects later at submission. Migration: handle the `Result` (e.g. `?` or `match`) at
    call sites; the other builders (`stock_contract`/`futures_contract`/`forex_contract`) are
    unchanged.
  - **BREAKING (`ibkr`): removed `client::ibkr::execution::parse_ib_side`.** `Execution.side` is now
    the typed `ExecutionSide` enum upstream, so the string parser is obsolete — map the enum directly
    (`ExecutionSide::Bought` → `Side::Buy`, `ExecutionSide::Sold` → `Side::Sell`).
- **BREAKING: `Balance` gained a public `margin: Option<MarginDetails>` field.** Direct struct-literal
  construction (`Balance { total, free }`) no longer compiles. Migration: use `Balance::new(total, free)`
  for cash balances or `Balance::new_margin(..)` for margin balances. `const` sites that cannot use
  `..Default::default()` need an explicit `margin: None`.
- **Binance spot WS balance events now emit `BalanceStreamUpdate` instead of `BalanceSnapshot`.**
  Spot's `outboundAccountPosition` was always a free/locked partial; it now uses the same
  REST→snapshot / WS→update model as margin. Engine balance state is updated via
  `AssetState::apply_balance_update` (sets `free`, recomputes `total = free + locked`, preserves
  `margin`). No behavioural change for spot (which carries no debt) beyond the event variant.
- **Binance `GoodUntilEndOfDay` (GTD) time-in-force is now rejected as `UnsupportedOrderType`** instead of being silently coerced to `GoodTillCancelled` (GTC). Binance has no native end-of-day order, and coercing to GTC dropped the EOD auto-cancel semantics — risking an unintended resting order. This affects both the spot and margin clients.
- **Binance margin user-data frames are parsed without a full JSON DOM.** The WS receive path now deserializes a borrowed envelope (`serde_json::value::RawValue` for the inner `event`) and reads the event discriminator from a raw slice, so only the matched event type pays for a single typed pass — no intermediate `serde_json::Value` tree is built per frame on this hot path. Internal only; no public API change (the `binance` feature now enables `serde_json/raw_value`).
- **`InstrumentAccountSnapshot` gained a public `isolated: Option<IsolatedInstrumentState>` field**, and **`AccountEventKind` gained an `InstrumentBalanceUpdate` variant** (both for isolated margin). Both are additive on the wire (`Option` + `#[serde(default)]` / `#[non_exhaustive]` enum), but `InstrumentAccountSnapshot::new()`'s arity went 3→4 (struct-literal / `::new()` call sites must pass the new field) and the library's `indexer.rs` gained one match arm — a minor breaking change for code that directly constructs `InstrumentAccountSnapshot`. The new field sorts/hashes last (`None` before `Some`), so it acts only as a tie-breaker; the cross stream/snapshot paths are unchanged.
- **Documented the `Candle.close_time` contract** (`rustrade-data`): `close_time` is the **exclusive
  end-of-period boundary** (`close_time == open_time + interval`); a candle aggregates the half-open
  window `[close_time − interval, close_time)`, so `close_time` equals the next candle's open instant.
  The boundary is the UTC period grid, **not** the exchange session close (the library has no session
  calendar); `month`/`quarter`/`year` use nominal calendar arithmetic. `Candle` carries neither
  `open_time` nor `interval` — recover them from the originating fetch/subscription.
- **Documented the `MarketEvent.time_exchange` contract** (`rustrade-data`): `time_exchange` is the
  event's position on the consuming engine's timeline (the historical/backtest clock derives "current
  time" and replays events in `time_exchange` order). For point-in-time payloads it is the venue event
  time; for **aggregated/windowed payloads (candles/OHLCV) it must be the period END (`close_time`)**,
  never the period start — stamping the open makes a completed bar enter the timeline before it could
  exist (silent lookahead). Applies to any windowed payload, including a custom event type fed to the
  engine without this crate's producers. Cross-referenced from the engine `EngineClock`/`TimeExchange`
  traits and the `Candle.close_time` docs. Documentation only — no behaviour change. A new
  `engine_backtest_with_candle_market_data` example demonstrates wrapping candles into `MarketEvent`s
  (stamping `time_exchange = close_time`) and the custom `InstrumentDataState` needed to consume them
  (the default instrument state tracks only trades + L1).
- **BREAKING (`ibkr`): IBKR candle `close_time` is now the end-of-period boundary, not the bar start.**
  `bar_to_candle` previously stuffed the bar's own start timestamp into `close_time` (off by one full
  interval); it now computes `close_time = bar_open + interval` via the shared helper. **Call out:** an
  IBKR **daily** bar's `close_time` is now the **next** day's `00:00 UTC` (e.g. a Jan 15 daily bar →
  `Jan 16 00:00 UTC`), so `close_time.date()` shifts forward by one day — any `group_by(close_time.date())`
  must subtract one interval (the bar's own date `= close_time − interval`). Monthly bars use calendar
  arithmetic (`Jan → Feb 1 00:00 UTC`).
- **BREAKING: standardized the historical-fetch range contract on `close_time`.** `fetch_candles`
  (Hyperliquid) and `fetch_aggregates` (Massive) now return exactly the candles whose `close_time`
  falls within the requested `[start, end]` (inclusive) — matched on `close_time`, the field consumers
  receive — by widening the venue request one interval and trimming the result. Previously both matched
  the venue-native **open-time** (Hyperliquid by open-time bucket, Massive/Polygon by the bar's
  open-time), so the candle set near the range boundaries changes. IBKR is unaffected: its venue API is
  duration-based (`end_date` + `duration`), documented as the exception (its candles still carry the
  corrected `close_time`).
- **BREAKING (`massive`): `AggregateBar` candle conversion is now fallible and keyed on `IntervalStep`.**
  `into_candle_with_duration(Duration) -> Candle` was renamed to `into_candle_with_step(IntervalStep) ->
  Result<Candle, MassiveError>`, and `into_candle(multiplier, timespan)` likewise now returns
  `Result<Candle, MassiveError>` (a computed `close_time` overflow is surfaced rather than silently
  wrapped). Migration: pass an `IntervalStep` (via `timespan_to_step`) instead of a `Duration`, and
  handle the `Result`. The free function `timespan_to_duration` was correspondingly replaced by
  `timespan_to_step`.
- **BREAKING (`rustrade-data`): the `Candles` subscription kind gained a mandatory
  `interval: CandleInterval` field and no longer implements `Default`.** The unit struct `Candles`
  is now `Candles { pub interval: CandleInterval }`; the interval is intrinsic to a candle
  subscription, so a phantom `Default` (silently `1m`) was removed as a footgun. A new shared
  `CandleInterval` enum (`subscription::candle`) is the venue-agnostic union of candle resolutions
  (`as_str`/`Display`/`FromStr`/`Serialize`/`Deserialize` all single-sourced; strings match
  Binance's kline `interval`). Migration: replace `Candles` / `Candles::default()` with
  `Candles { interval: CandleInterval::Min1 }` (or the desired resolution). Note: the serialized
  representation also changes (e.g. JSON `null`/`"candles"` → `{"interval":"1h"}`), so persisted or
  transmitted `Candles` values from older versions are not deserialization-compatible and must be
  re-serialized.
- **BREAKING (`rustrade-data`): the `SubKind::Candles` enum variant gained a mandatory
  `interval: CandleInterval` field.** Mirroring the marker `Candles` kind above, the dynamic-subscription
  `SubKind` enum's unit variant `Candles` is now `Candles { interval: CandleInterval }`, so exhaustive
  matches on `SubKind` must bind the field. The serde form also changes: `SubKind` is an
  externally-tagged enum, so the representation goes from `"Candles"` to `{"Candles":{"interval":"1m"}}`
  (the `derive_more::Display` tag stays the fixed `"candles"`, interval-independent).
  Migration: replace `SubKind::Candles` with
  `SubKind::Candles { interval: CandleInterval::Min1 }` (or the desired resolution). The
  `DynamicStreams` stream builder now collects per-exchange candle streams symmetrically with the other
  data kinds (new public field `candles` and accessors `select_candles` / `select_all_candles`, and a new
  `MarketStreamResult<_, Candle>: Into<Output>` bound on `select_all`). Binance spot and USD-M perpetual
  futures candles are wired through the dynamic path (`exchange_supports_instrument_kind_sub_kind` accepts
  them), so `select_candles` / `select_all_candles` yield live candle streams; venues without a candle
  producer remain rejected.
- **BREAKING (`rustrade-data`): `OrderBook` now stores a nested `OrderBookTimes` instead of a bare
  `time_engine`.** The new public `OrderBookTimes` struct groups the three revision timestamps
  (`time_engine` + `time_exchange` + `time_received`) and serves double duty as both the constructor
  argument and the stored field (its named fields prevent transposing the two same-typed `Option`
  times).
  - `OrderBook::new` and `OrderBook::from_sides` now take an `OrderBookTimes` in place of the former
    `time_engine: Option<DateTime<Utc>>` argument. Callers constructing `OrderBook`s directly must
    migrate (e.g. `OrderBookTimes { time_engine, time_exchange, time_received }`, or
    `OrderBookTimes::default()`).
  - The serialized shape changes: the timestamps are now nested under a `times` object rather than a
    flat `time_engine` field. (Cross-version reads of serialized `OrderBook`s are out of scope, so
    there is no wire back-compat path.)
  - `time_engine()`'s signature and "matching-engine time" contract are unchanged, **but its value
    on Bybit and Hyperliquid changes from `Some(broadcast_time)` to `None`.** Those venues only
    broadcast an event time, which previously leaked into `time_engine()` (conflating broadcast with
    matching-engine time); it now lives solely in the new `time_exchange()`. Read `time_exchange()`
    for that value instead.
  - `OrderBook` equality (`PartialEq`/`Eq`) is still derived over all fields, so it now also reflects
    `time_exchange`/`time_received`. Two content-identical books observed at different instants
    compare **unequal** — compare via the accessors (`sequence()`/`bids()`/`asks()`) for content
    equality.
  - `DepthAggregator::update` (IBKR, `ibkr` feature) now takes a second argument
    `time_received: DateTime<Utc>`, the local ingestion wall-clock stamped into the produced
    `OrderBook`'s `time_received`. Callers must pass the same timestamp used for the wrapping
    `MarketEvent`.

### Fixed

- **Binance USD-M futures liquidation stream (`@forceOrder`) delivers again** (`rustrade-data`).
  Binance routed `@forceOrder` to its `/market` WebSocket tier and decommissioned `/market`
  delivery on the unrouted legacy `/ws` on 2026-04-23, leaving the existing futures `Liquidations`
  stream (which connected to `/ws`) **silently dead in production** — a `101` handshake followed by
  zero frames, no error. It now connects via the new `BinanceFuturesUsdMarket` server type on
  `fstream.binance.com/market/ws`. No auth/listenKey is required (per-symbol `<sym>@forceOrder` was
  confirmed live on a public `/market` socket).

- **`BybitPerpetualsUsd` L1/L2 order books in `DynamicStreams` now use the perpetuals connector.**
  The `(BybitPerpetualsUsd, OrderBooksL1)` and `(BybitPerpetualsUsd, OrderBooksL2)` arms of the
  dynamic stream builder constructed their `Subscription` with `BybitSpot::default()`, so a caller
  subscribing to perpetuals order books was wired to the Bybit **spot** WebSocket endpoint and
  payload format. Both arms now use `BybitPerpetualsUsd::default()`, matching the perpetuals
  `PublicTrades` arm.
- **Binance `fetch_open_orders` now honours the `ExecutionClient` "return all" contract** for an empty `instruments` slice. Both the spot and margin clients previously iterated the (empty) slice and returned an empty `Vec`, silently violating the trait contract that an empty slice must return open orders across all instruments. They now issue a single no-symbol query (`GET /api/v3/openOrders`, `GET /sapi/v1/margin/openOrders`), recovering each order's instrument from its own `symbol` field. The `fetch_trades` per-symbol limitation (Binance `myTrades` requires a symbol, so an empty slice returns empty) is now an explicitly documented deviation on both clients.
- Corrected the order-type support matrix in `rustrade-execution/README.md` to reflect Binance and Hyperliquid conditional order support (Stop, StopLimit, TakeProfit, TakeProfitLimit), Binance trailing-stop offset limitations, and Hyperliquid's lack of native market orders.
- **`rustrade-execution` docs.rs builds now use `all-features`.** Every connector module is feature-gated behind `default = []`, so docs.rs previously published a crate documenting no connectors and the connector-comparison intra-doc links broke. The full client surface is now documented and those links resolve.
- **Resolved broken intra-doc links in `rustrade-data`** surfaced under `--all-features` (`OptionGreeks`, `Stream`, `AlpacaCredentials`/`AlpacaIex`/`AlpacaSip`/`AlpacaCrypto`, `DatabentoHistorical`/`DatabentoLive`, `MassiveRestClient`/`MassiveLive`): module/header docs referenced these types by short name where they were not in scope. They now use explicit paths, so the published docs link correctly.
- **Binance REST auth-failure errors now carry the numeric Binance code.** `401`/`403` (`UnauthorizedError`/`ForbiddenError`) rejections splice the code into the `ApiError::Unauthenticated` message, so callers can distinguish auth subtypes (e.g. `-2014` invalid key vs `-2015` IP/permission), matching the existing behaviour for client-error rejections.
- **BREAKING: Massive monthly/quarterly/yearly candle `close_time` now uses calendar arithmetic**
  (`rustrade-data`). `month`/`quarter`/`year` aggregates previously approximated the boundary as a
  fixed `+30/91/365 days`, so a January monthly bar's `close_time` was `Jan 31`, not `Feb 1` — it did
  not equal the next candle's open and did not align with Binance `1M` / IBKR monthly boundaries. They
  now use leap-year-correct `Months` arithmetic (a January monthly bar → `Feb 1 00:00 UTC`). Fixed
  intervals (`second`…`week`) are unchanged. Breaking for consumers comparing Massive coarse-interval
  timestamps.
- **BREAKING: Hyperliquid candle `close_time` is now computed library-side as `time_open + interval`**
  (`rustrade-data`), instead of the venue's raw `time_close`. Hyperliquid reports `time_close` as
  `period-end − 1ms` (the inclusive-last-ms convention, verified against the live API), which does not
  satisfy the `close_time == open + interval` contract; the boundary is now computed via the shared
  helper so Hyperliquid aligns with the other producers. Breaking by `+1ms` for consumers comparing
  Hyperliquid candle timestamps against the raw venue value.

## [0.2.1] - 2026-05-28

### Added

- **Binance conditional order support** ([#93](https://github.com/Niqnil/rustrade/issues/93))
  - `Stop` → Binance `STOP_LOSS` (market order triggered at stop price)
  - `StopLimit` → Binance `STOP_LOSS_LIMIT` (limit order triggered at stop price)
  - `TakeProfit` → Binance `TAKE_PROFIT` (market order triggered at take-profit price)
  - `TakeProfitLimit` → Binance `TAKE_PROFIT_LIMIT` (limit order triggered at take-profit price)
  - `TrailingStop` with `BasisPoints` or `Percentage` offset → Binance `STOP_LOSS` with `trailingDelta`
    - `BasisPoints`: value passed directly as `trailingDelta` (1 bp = 0.01%)
    - `Percentage`: value multiplied by 100 before sending (e.g., 2% → 200 trailingDelta)
  - Note: `TrailingStop` with `Absolute` offset returns `UnsupportedOrderType` (manual conversion required: `(absolute / price) * 10000`)
  - Note: `TrailingStopLimit` returns `UnsupportedOrderType` (Binance doesn't support)

- **Hyperliquid conditional order support** ([#94](https://github.com/Niqnil/rustrade/issues/94))
  - `Stop` → Hyperliquid trigger order (`tpsl: "sl"`, `is_market: true`)
  - `StopLimit` → Hyperliquid trigger order (`tpsl: "sl"`, `is_market: false`)
  - `TakeProfit` → Hyperliquid trigger order (`tpsl: "tp"`, `is_market: true`)
  - `TakeProfitLimit` → Hyperliquid trigger order (`tpsl: "tp"`, `is_market: false`)
  - Trigger orders require UUID-format client order ID (`ClientOrderId::uuid()`) for cancellation support
  - Cancellation via `cancel_by_cloid()` for trigger orders (uses UUID), `cancel()` for regular orders (uses OID)
  - Note: `TrailingStop`, `TrailingStopLimit`, and `Market` return `UnsupportedOrderType`
  - Note: SDK limitation — `fetch_open_orders` and `account_stream` cannot distinguish trigger orders from limit orders (SDK structs lack trigger fields). Track `OrderKind` from placement response.

## [0.2.0]

### Added

- **Databento streaming variants** ([#46](https://github.com/Niqnil/rustrade/issues/46))
  - `DatabentoHistorical::fetch_trades_stream()`: Stream trades without collecting into memory
  - `DatabentoHistorical::fetch_quotes_stream()`: Stream quotes without collecting into memory
  - Avoids memory spikes for large historical queries (millions of records)

- **BracketOrderClient supertrait**: Unified trait for bracket orders
  - `BracketOrderClient` trait extending `ExecutionClient` for exchanges supporting native bracket orders
  - `RequestOpenBracket` struct: Common request parameters (side, quantity, prices, TIF)
  - `BracketOrderRequest<ExchangeKey, InstrumentKey>` type alias using `OrderEvent`
  - `BracketOrderResult` with `Option<Order>` for child legs (documents API divergence)
  - `BracketOrderRequestBuilder` for fluent request construction
  - Implemented for `IbkrClient` (returns all 3 legs) and `AlpacaClient` (returns parent only)
  - Enables generic code: `T: ExecutionClient + BracketOrderClient`
- **Option Greeks support**: Real-time and computed Greeks for IBKR options
  - `DataKind::OptionGreeks(OptionGreeks)` variant for the unified market data stream
  - `IbkrSubscriptionKind::OptionGreeks` for live streaming via `market_data()` subscription
  - `OptionGreeks` struct (`subscription::greeks`): `delta`, `gamma`, `theta`, `vega`, `implied_volatility`,
    `theoretical_price`, `underlying_price` (all `Option<f64>`); marked `#[non_exhaustive]`
  - `OptionGreeks::has_any_greek()` returns true when at least one first-order Greek is present
    (excludes `theoretical_price` / `underlying_price`)
  - `IbkrHistoricalData::calculate_theoretical_greeks(contract, volatility, underlying_price)`:
    IB-side Greeks calculator from user-supplied IV and underlying
  - `IbkrHistoricalData::calculate_implied_volatility(contract, option_price, underlying_price)`:
    IB-side IV calculator from user-supplied option/underlying prices
  - `IbkrHistoricalData::fetch_option_chain(symbol, exchange, security_type, contract_id)` returning
    `Vec<OptionChainEntry>` with available expirations, strikes, trading classes, and exchanges
  - `OptionChainEntry` struct (`exchange::ibkr::options`): marked `#[non_exhaustive]`; `strikes` is
    `Vec<rust_decimal::Decimal>` (financial values must use `Decimal` per project standard)
  - `IbkrMarketStream` rejects non-`SecurityType::Option` contracts on `OptionGreeks` subscription
    with `DataError::Socket` (fail-fast over silent zero events)
- **Historical tick data APIs** for IBKR: `fetch_historical_ticks`, `fetch_historical_bid_ask`
- Cargo `required-features` declarations for feature-gated examples
  (`download_databento_fixtures`, `hyperliquid_*`, `ibkr_*`); `cargo check --all-targets`
  no longer fails on default features
- **Stop and Trailing Stop order types**:
  - `OrderKind::Stop { trigger_price }`: Stop market orders
  - `OrderKind::StopLimit { trigger_price }`: Stop-limit orders
  - `OrderKind::TrailingStop { offset, offset_type }`: Trailing stop orders
  - `OrderKind::TrailingStopLimit { offset, offset_type, limit_offset }`: Trailing stop-limit orders
  - `TrailingOffsetType` enum: `Absolute`, `Percentage`, `BasisPoints`
  - IBKR connector: Full support for all stop/trailing order types
  - Binance/Alpaca connectors: Return `UnsupportedOrderType` error (support planned)
- `OrderError::UnsupportedOrderType`: New error variant for connectors that don't support certain order types
- **Massive market data connector**: Historical, live, and reference data via `massive` feature
  - `MassiveRestClient`: Historical aggregates, trades, quotes with streaming pagination
  - `MassiveLive`: Real-time WebSocket streaming for trades, quotes, and aggregates
  - Reference data: `fetch_tickers()`, `fetch_ticker_details()`, `fetch_exchanges()`, `fetch_market_status()`, `fetch_market_holidays()`
  - Corporate actions: `fetch_dividends()`, `fetch_splits()` for stocks/ETFs
  - `TickerQuery` builder for filtering ticker searches
  - `ExchangeId::Massive` variant
  - Supports all asset classes: stocks, crypto, forex, options, indices, futures
- **Databento market data connector**: Historical and live data via `databento` feature
  - `DatabentoHistorical`: One-shot queries for trades and quotes in DBN format
  - `DatabentoLive<K>`: Real-time WebSocket streaming with `PitSymbolMap` symbol resolution
  - `ExchangeId` variants: `DatabentoGlbx`, `DatabentoXnas`, `DatabentoXnys`, `DatabentoDbeq`, `DatabentoOpra`
  - Nanosecond-precision timestamps and lossless Decimal price conversion
  - **Testing**: NOT TESTED in CI; offline fixture tests verified locally; live integration untested (requires paid subscription)
- **Alpaca market data connector**: Real-time trades and quotes via WebSocket
  - `AlpacaIex`: Free IEX feed for US equities
  - `AlpacaSip`: Paid consolidated SIP feed for US equities
  - `AlpacaCrypto`: Crypto market data
  - **Testing**: IEX and crypto feeds are tested with paper credentials; SIP requires Algo Trader Plus (paid subscription) and is NOT TESTED
- **Alpaca options market data**: REST-based option discovery and Greeks snapshots
  - `AlpacaOptionsClient`: Options market data client with rate limiting and pagination
  - `AlpacaOptionContractQuery`: Builder for filtering contracts by underlying, expiration, strike, type, style
  - `fetch_contracts(query)`: Discover option contracts via `GET /v2/options/contracts`
  - `AlpacaOptionSnapshot`: Option snapshot with quote and Greeks data
  - `fetch_snapshots(symbols, feed)`: Fetch snapshots with Greeks via `GET /v1beta1/options/snapshots`
  - `fetch_chain_snapshots(underlying, feed)`: Convenience method for entire option chains
  - `AlpacaOptionFeed`: `Opra` (real-time, paid) or `Indicative` (15-min delayed, free)
  - **Testing**: Indicative feed is tested; OPRA requires Algo Trader Plus (paid subscription) and is NOT TESTED
  - **Note**: Greeks streaming is NOT available — Alpaca only provides REST snapshots for Greeks data
- **Quotes subscription kind**: Generic top-of-book quotes (`SubKind::Quotes`)
- `ExchangeId::AlpacaBroker`: Dedicated variant for Alpaca execution client
  (distinct from market data feed identifiers)

### Changed

- **BREAKING: Migrate from `async_trait` to native AFIT** ([#85](https://github.com/Niqnil/rustrade/issues/85))
  - `Subscriber`, `SubscriptionValidator`, `ExchangeTransformer`, and `MarketStream` traits now use native async fn in trait (Rust 1.75+)
  - Removed `async-trait` crate dependency
  - Additional `Sync` bounds added to some generic parameters where required
  - Return type changed from `Pin<Box<dyn Future + Send>>` to opaque `impl Future + Send`
  - No code changes required for most downstream users unless explicitly naming future types

- **Databento structured error types** ([#47](https://github.com/Niqnil/rustrade/issues/47))
  - New `DatabentoErrorKind` enum: `Authentication`, `RateLimit`, `Network`, `Decode`, `Api`
  - New `DataError::Databento { kind, context, message }` variant for programmatic error handling
  - Enables proper retry logic: don't retry auth errors, backoff on rate limits, retry network errors
  - All Databento errors now use structured types instead of `DataError::Socket(String)`

- **Databento `Arc<K>` performance documentation** ([#45](https://github.com/Niqnil/rustrade/issues/45))
  - Documented that instrument keys are cloned per record
  - Recommended `Arc<K>` for high-frequency scenarios to avoid per-record heap allocations
  - Added examples in rustdoc for `fetch_trades`, `fetch_quotes`, and `DatabentoLive`

- **BREAKING: Stateful `Subscriber` trait for credential injection** ([#43](https://github.com/Niqnil/rustrade/issues/43))
  - `Subscriber::subscribe` now takes `&self` instead of being a static method
  - `Subscriber` trait requires `Clone + Send + Sync` bounds
  - `StreamBuilder::subscribe()` now requires a subscriber instance as first argument:
    - Unauthenticated: `.subscribe(WebSocketSubscriber, [...])`
    - Authenticated (Alpaca): `.subscribe(AlpacaSubscriber::from_env()?, [...])`
  - `init_market_stream()` now takes subscriber as second argument
  - `AlpacaSubscriber` is now stateful with `AlpacaCredentials`:
    - `AlpacaSubscriber::new(credentials)`: Create with explicit credentials
    - `AlpacaSubscriber::from_env()`: Load from `ALPACA_API_KEY`/`ALPACA_SECRET_KEY`
    - `AlpacaCredentials::new(key, secret)`: Create credentials explicitly
    - `AlpacaCredentials::from_env()`: Load from environment
  - Auth errors now fail at construction time (fast fail) instead of first reconnect
  - Credentials are cloned into reconnect closure, available on every reconnect

- **deps(ibkr)**: Bump `ibapi` from 2.11.4 to 2.12.0 — fixes TWS error surfacing on
  subscription channels ([rust-ibapi#567](https://github.com/wboayue/rust-ibapi/pull/567),
  closes [#78](https://github.com/Niqnil/rustrade/issues/78))
- **perf(alpaca)**: Pre-allocate `/v2/orders` endpoint URL at `AlpacaClient` construction,
  eliminating 2 heap allocations per order placement (`open_order_inner`, `open_bracket_order`).
- **BREAKING**: `PublicTrade::side` changed from `Side` to `Option<Side>`.
  - Crypto connectors (Binance, Hyperliquid, Alpaca Crypto, etc.): `Some(side)`
  - Equities connectors (Alpaca IEX/SIP, IBKR): `None` — taker side not available
  - Databento: `Some(side)` for 'A'/'B', `None` for 'N' (no side specified)
  - Migration: Match on `Some(side)` to handle the `None` case explicitly, or use
    `.is_some_and(|s| s == Side::Buy)` for boolean checks. (`Side` does not implement
    `Default`, so `unwrap_or_default()` will not compile.)
- **BREAKING**: `OptionChainEntry::expirations` changed from `Vec<String>` to `Vec<NaiveDate>`.
  - Removes IBKR wire format leakage (YYYYMMDD strings) from caller code
  - Invalid expiration strings are now filtered during `from_ib()` conversion
  - Migration: Replace string parsing with direct `NaiveDate` usage
- **BREAKING**: `PublicTrade`, `Quote`, `Candle`, and `Liquidation` price/amount fields
  changed from `f64` to `rust_decimal::Decimal` for financial precision.
  - `PublicTrade`: `price`, `amount` now `Decimal`
  - `Quote`: `bid_price`, `ask_price`, `bid_amount`, `ask_amount` now `Decimal`
  - `Candle`: `open`, `high`, `low`, `close`, `volume` now `Decimal`
  - `Liquidation`: `price`, `quantity` now `Decimal`
  - Migration: Use `dec!()` macro for literals, `> Decimal::ZERO` for positivity checks.
    For string-typed JSON fields, use `de_str` deserializer or `.parse::<Decimal>()`.
    Use `Decimal::try_from(f64)` only when the source is already `f64` (e.g., IBKR API).
- **BREAKING**: `RequestOpen.price` and `Order.price` changed from `Decimal` to `Option<Decimal>`.
  - Market, Stop, and TrailingStop orders: `price: None` (no limit price)
  - Limit, StopLimit, and TrailingStopLimit orders: `price: Some(limit_price)`
  - Removes the `dec!(0)` sentinel convention: Market/Stop orders now carry an explicit `None`
    rather than a placeholder zero, so callers can no longer plumb a meaningless price through
    them. (Note: `Some(price)` for a Market order still compiles — this is a clarity win, not a
    compiler-enforced invariant.)
  - Migration: For `Limit`, `StopLimit`, and `TrailingStopLimit` orders, wrap the
    limit price in `Some()`. For `Market`, `Stop`, and `TrailingStop` orders, use `None`.
- **BREAKING**: Removed `ExchangeId::Alpaca`.
  - Use `AlpacaIex`, `AlpacaSip`, or `AlpacaCrypto` for market data feeds
  - Use `AlpacaBroker` for execution
  - Migration: Replace `ExchangeId::Alpaca` with the appropriate specific variant
- **BREAKING**: `AlpacaBracketOrderRequest` and `AlpacaBracketOrderResult` marked `#[non_exhaustive]`
  ([#69](https://github.com/Niqnil/rustrade/issues/69)).
  - Allows future field additions without breaking downstream code
  - Struct literal construction no longer works; use `AlpacaBracketOrderRequest::new()` constructor
  - Optional stop-loss limit price: chain `.with_stop_loss_limit_price(price)` after construction

### Fixed

- **IBKR integration tests no longer leave zombie connections** ([#63](https://github.com/Niqnil/rustrade/issues/63)):
  - Added `disconnect()` method to `IbkrHistoricalData`, `IbkrMarketStream`, and `IbkrClient`
    for explicit connection cleanup
  - Added `Drop` implementations that call `disconnect()` to ensure IB Gateway releases
    client IDs even when tests panic or exit abruptly
  - Added `#[serial]` attribute to all IBKR integration tests to prevent parallel execution
    conflicts when sharing IB Gateway connections
  - Previously, repeated test runs would fail with "client id already in use" until IB Gateway
    was restarted

## [0.1.0]

Initial release of rustrade, a fork of [barter-rs](https://github.com/barter-rs/barter-rs).

### Added

- **Hyperliquid support**: Full perpetuals and spot trading via `hyperliquid` feature
- **Interactive Brokers support**: Market data and execution via `ibkr` feature
- **Alpaca support**: Equities, options, and crypto execution via `alpaca` feature
- **Binance support**: Spot market data and execution via `binance` feature
- Structured error types with transient/permanent classification for retry logic
- Order state tracking with `Filled`, `Cancelled`, and `Expired` variants

### Changed

- Renamed crate ecosystem from `barter-*` to `rustrade-*`
- Bumped all crate versions to 0.1.0 for fresh namespace
- Updated minimum supported Rust version to 1.95

### Fork Attribution

This release is based on barter-rs v0.12.4. See [NOTICE](NOTICE) for full attribution.
