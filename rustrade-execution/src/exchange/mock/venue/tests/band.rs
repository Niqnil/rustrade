//! An instrument its feed reports a price band for, such as a Limit Up-Limit Down band: how the
//! venue records it, and what it does with orders arriving, resting, held and amended at the band
//! under each [`BandPolicy`].

use super::{
    amend::{amend, amended, price},
    *,
};
use crate::{
    error::{Bound, BoundsViolation, OrderField},
    fill::BandPolicy,
    market::VenuePriceBand,
    order::amend::AmendPatch,
    slippage::SlippageConfig,
};

/// A venue under `policy`, holding 10 BTC and 10,000 USDT, quoting BTCUSDT 99/101 at `time(1)`.
fn venue_under(policy: BandPolicy) -> SimulatedVenue {
    venue_configured(spot_config("10", "10000", FeeModelConfig::default()).with_band_policy(policy))
}

/// A venue under `config`, quoting BTCUSDT 99/101 at `time(1)`.
fn venue_configured(config: MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(quoted(&mut venue, 1, "99", "101").is_empty());
    venue
}

/// Feeds a fresh quote of BTCUSDT at `time(seconds)`.
fn quoted(
    venue: &mut SimulatedVenue,
    seconds: i64,
    bid: &str,
    ask: &str,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book(bid, ask)),
        time(seconds),
    )
}

/// A band up to `upper` and down to `lower`, `""` for no limit on that side.
fn band(upper: &str, lower: &str) -> VenuePriceBand {
    let side = |price: &str| (!price.is_empty()).then(|| d(price));
    VenuePriceBand::new(side(upper), side(lower))
}

/// Reports `band` for BTCUSDT at `time(seconds)`, as a feed's band event reaches the venue: the
/// price it holds carried along, and nothing fresh.
fn report(
    venue: &mut SimulatedVenue,
    seconds: i64,
    band: VenuePriceBand,
) -> Vec<UnindexedAccountEvent> {
    let snapshot = venue
        .market(&instrument_name())
        .map(|market| market.snapshot)
        .unwrap_or_default();
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(snapshot)
            .with_fresh(false)
            .with_band(Some(band)),
        time(seconds),
    )
}

/// [`venue_under`] `policy`, with a band of 98 to 100 reported at `time(2)`: the 101 offer is
/// beyond it, the 99 bid within it.
fn banded_under(policy: BandPolicy) -> SimulatedVenue {
    let mut venue = venue_under(policy);
    assert!(report(&mut venue, 2, band("100", "98")).is_empty());
    venue
}

fn recorded_band(venue: &SimulatedVenue) -> VenuePriceBand {
    venue.market(&instrument_name()).unwrap().band
}

fn buy(
    cid: &str,
    quantity: &str,
    price: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    limit_request(cid, Side::Buy, quantity, price, gtc())
}

fn sell(
    cid: &str,
    quantity: &str,
    price: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    limit_request(cid, Side::Sell, quantity, price, gtc())
}

fn market(
    cid: &str,
    side: Side,
    quantity: &str,
) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut request = request(instrument_name(), side, quantity, None);
    request.key.cid = ClientOrderId::new(cid);
    request.state.time_in_force = TimeInForce::ImmediateOrCancel;
    request
}

fn trade_prices(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::Trade(trade) => Some(trade.price),
            _ => None,
        })
        .collect()
}

fn resting_price(venue: &SimulatedVenue, cid: &str) -> Option<Decimal> {
    venue
        .account
        .orders()
        .get(&ClientOrderId::new(cid))
        .and_then(|order| order.price)
}

/// Asserts the open was cancelled on arrival, unfilled and resting nowhere.
fn cancelled_unfilled(venue: &SimulatedVenue, outcome: &OpenOutcome, cid: &str) {
    assert!(
        matches!(
            outcome.response.state,
            OrderState::Inactive(InactiveOrderState::Cancelled(_))
        ),
        "{:?}",
        outcome.response.state
    );
    assert!(trade_prices(&outcome.events).is_empty(), "nothing trades");
    assert_eq!(resting_price(venue, cid), None, "nothing rests");
}

/// The band refusal an open was answered with, having moved nothing.
fn band_refusal(venue: &SimulatedVenue, outcome: &OpenOutcome) -> BoundsViolation {
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert!(venue.trades(time(0)).is_empty(), "nothing trades");
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OutsidePriceBand(violation),
        ))) => *violation,
        other => panic!("expected OutsidePriceBand, got: {other:?}"),
    }
}

fn free_quote(venue: &SimulatedVenue) -> Decimal {
    venue.balances(&[quote_asset()])[0].balance.free
}

fn quote_asset() -> AssetNameExchange {
    crate::exchange::mock::fixtures::quote()
}

// --- What the venue records ------------------------------------------------------------------

#[test]
fn a_venue_clips_at_the_band_unless_configured_to_refuse() {
    assert_eq!(
        spot_config("10", "10000", FeeModelConfig::default()).band_policy,
        BandPolicy::Clip
    );
    assert_eq!(BandPolicy::default(), BandPolicy::Clip);
}

#[test]
fn the_venue_records_each_band_reported_keeps_it_without_one_and_clears_it_on_an_empty_one() {
    let mut venue = venue_under(BandPolicy::Clip);
    assert_eq!(recorded_band(&venue), VenuePriceBand::NONE);

    assert!(report(&mut venue, 2, band("100", "98")).is_empty());
    assert_eq!(recorded_band(&venue), band("100", "98"));

    // A quote reports no band, and keeps the one heard.
    assert!(quoted(&mut venue, 3, "99", "99.5").is_empty());
    assert_eq!(recorded_band(&venue), band("100", "98"));

    assert!(report(&mut venue, 4, VenuePriceBand::NONE).is_empty());
    assert_eq!(recorded_band(&venue), VenuePriceBand::NONE);
}

#[test]
fn a_band_reaches_only_the_side_an_order_trades_toward() {
    assert_eq!(band("100", "98").limit_for(Side::Buy), Some(d("100")));
    assert_eq!(band("100", "98").limit_for(Side::Sell), Some(d("98")));
    assert_eq!(band("100", "").limit_for(Side::Sell), None);
    assert_eq!(VenuePriceBand::NONE.limit_for(Side::Buy), None);
}

#[test]
fn a_split_restates_the_band() {
    let mut venue = banded_under(BandPolicy::Clip);

    let _ = venue.apply_corporate_action(
        "split-1",
        &instrument_name(),
        &rustrade_instrument::corporate_action::CorporateActionKind::StockSplit {
            ratio: rustrade_instrument::corporate_action::SplitRatio::new(d("2")).unwrap(),
        },
        rustrade_instrument::corporate_action::SplitRoundingPolicy::Fractional,
        time(3),
    );

    assert_eq!(recorded_band(&venue), band("50", "49"));
}

// --- Clip: arriving orders -------------------------------------------------------------------

#[test]
fn a_limit_buy_priced_through_the_band_rests_at_its_own_limit_while_the_offer_is_beyond_it() {
    let mut venue = banded_under(BandPolicy::Clip);

    let outcome = venue.open_order(buy("through", "1", "105"));

    assert!(
        trade_prices(&outcome.events).is_empty(),
        "the 101 offer is beyond the band"
    );
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert_eq!(
        resting_price(&venue, "through"),
        Some(d("105")),
        "its terms are kept"
    );
}

#[test]
fn a_limit_buy_priced_through_the_band_fills_against_an_offer_within_it() {
    let mut venue = banded_under(BandPolicy::Clip);
    assert!(quoted(&mut venue, 3, "99", "99.5").is_empty());

    let outcome = venue.open_order(buy("through", "1", "105"));

    assert_eq!(filled_trade(&outcome).price, d("99.5"));
}

#[test]
fn a_market_buy_whose_offer_is_beyond_the_band_is_cancelled_unfilled() {
    let mut venue = banded_under(BandPolicy::Clip);

    let outcome = venue.open_order(market("now", Side::Buy, "1"));

    cancelled_unfilled(&venue, &outcome, "now");
}

#[test]
fn a_market_sell_whose_bid_is_beyond_the_band_is_cancelled_unfilled() {
    let mut venue = banded_under(BandPolicy::Clip);
    assert!(quoted(&mut venue, 3, "97", "99").is_empty());

    let outcome = venue.open_order(market("now", Side::Sell, "1"));

    cancelled_unfilled(&venue, &outcome, "now");
}

#[test]
fn a_band_with_no_limit_on_a_side_leaves_that_side_alone() {
    let mut venue = venue_under(BandPolicy::Clip);
    assert!(report(&mut venue, 2, band("", "100")).is_empty());

    let outcome = venue.open_order(market("now", Side::Buy, "1"));

    assert_eq!(filled_trade(&outcome).price, d("101"));
}

#[test]
fn slippage_never_fills_a_market_order_beyond_the_band() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_slippage(SlippageConfig::fixed(d("0.01")).unwrap());
    let mut venue = venue_configured(config);
    assert!(report(&mut venue, 2, band("101.5", "")).is_empty());

    // 101 slipped by 1% is 102.01, beyond the band's 101.5.
    let outcome = venue.open_order(market("now", Side::Buy, "1"));

    assert_eq!(filled_trade(&outcome).price, d("101.5"));
}

#[test]
fn a_fill_or_kill_market_order_is_cancelled_whole_unless_it_fills_within_the_band() {
    let mut venue = banded_under(BandPolicy::Clip);
    let mut request = market("kill", Side::Buy, "1");
    request.state.time_in_force = TimeInForce::FillOrKill;

    let outcome = venue.open_order(request);

    cancelled_unfilled(&venue, &outcome, "kill");
}

// --- Clip: resting orders --------------------------------------------------------------------

#[test]
fn a_resting_buy_priced_through_the_band_fills_at_the_band_and_is_charged_only_that() {
    let mut venue = banded_under(BandPolicy::Clip);
    let outcome = venue.open_order(buy("through", "1", "105"));
    assert!(trade_prices(&outcome.events).is_empty());
    assert_eq!(free_quote(&venue), d("9895"), "held at its own limit");

    // The offer comes within the band: the order fills at the band's 100, not its own 105,
    // which would trade beyond the band.
    let events = quoted(&mut venue, 3, "99", "99.5");

    assert_eq!(trade_prices(&events), vec![d("100")]);
    assert_eq!(
        free_quote(&venue),
        d("9900"),
        "the rest of its hold is released"
    );
}

#[test]
fn a_resting_sell_priced_through_the_band_fills_at_the_band() {
    let mut venue = banded_under(BandPolicy::Clip);
    assert!(quoted(&mut venue, 3, "97", "99").is_empty());
    let outcome = venue.open_order(sell("through", "1", "95"));
    assert!(
        trade_prices(&outcome.events).is_empty(),
        "the 97 bid is beyond the band"
    );

    let events = quoted(&mut venue, 4, "98.5", "99");

    assert_eq!(trade_prices(&events), vec![d("98")]);
}

#[test]
fn a_band_that_widens_crosses_the_resting_orders_it_now_reaches() {
    let mut venue = banded_under(BandPolicy::Clip);
    let outcome = venue.open_order(buy("through", "1", "105"));
    assert!(trade_prices(&outcome.events).is_empty());

    // No new quote: the band alone moves past the 101 offer.
    let events = report(&mut venue, 3, band("102", "98"));

    assert_eq!(trade_prices(&events), vec![d("102")]);
}

#[test]
fn a_resting_order_within_the_band_fills_at_its_own_limit() {
    let mut venue = banded_under(BandPolicy::Clip);
    let outcome = venue.open_order(buy("inside", "1", "99.5"));
    assert!(trade_prices(&outcome.events).is_empty());

    let events = quoted(&mut venue, 3, "98.5", "99");

    assert_eq!(trade_prices(&events), vec![d("99.5")]);
}

// --- Clip: amends and held orders ------------------------------------------------------------

#[test]
fn an_amend_through_the_band_is_made_and_trades_no_further_than_it() {
    let mut venue = banded_under(BandPolicy::Clip);
    assert!(trade_prices(&venue.open_order(buy("resting", "1", "95")).events).is_empty());

    let outcome = amend(&mut venue, "resting", price("105"));

    assert_eq!(amended(&outcome).price, Some(d("105")));
    assert!(
        trade_prices(&outcome.events).is_empty(),
        "the 101 offer is beyond the band"
    );
    assert_eq!(resting_price(&venue, "resting"), Some(d("105")));
}

#[test]
fn a_held_market_order_released_on_a_bar_beyond_the_band_is_cancelled() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    let bar = |open: &str| {
        MarketObservation::new(MarketSnapshot::from_last_price(Some(d(open))))
            .with_bar(Some(MarketBar::new(d(open), d(open), d(open), d(open))))
    };
    assert!(
        venue
            .apply_market(&instrument_name(), bar("100"), time(1))
            .is_empty()
    );
    assert!(report(&mut venue, 2, band("100", "98")).is_empty());
    let held = venue.open_order(market("held", Side::Buy, "1"));
    assert!(
        trade_prices(&held.events).is_empty(),
        "held for the next bar"
    );

    let events = venue.apply_market(&instrument_name(), bar("101"), time(3));

    assert!(
        trade_prices(&events).is_empty(),
        "the bar opened beyond the band"
    );
    assert_eq!(resting_price(&venue, "held"), None);
    assert!(!venue.account.orders().holds(&instrument_name()));
}

// --- Reject ----------------------------------------------------------------------------------

#[test]
fn a_limit_order_priced_through_the_band_is_refused_naming_the_band() {
    let mut venue = banded_under(BandPolicy::Reject);

    let buy = venue.open_order(buy("buy", "1", "105"));
    assert_eq!(
        band_refusal(&venue, &buy),
        BoundsViolation::new(OrderField::Price, Bound::Max, d("100"), d("105"))
    );

    let sell = venue.open_order(sell("sell", "1", "95"));
    assert_eq!(
        band_refusal(&venue, &sell),
        BoundsViolation::new(OrderField::Price, Bound::Min, d("98"), d("95"))
    );
}

#[test]
fn a_limit_order_at_the_band_is_accepted() {
    let mut venue = banded_under(BandPolicy::Reject);

    let outcome = venue.open_order(buy("edge", "1", "100"));

    assert_eq!(resting_price(&venue, "edge"), Some(d("100")));
    assert!(trade_prices(&outcome.events).is_empty());
}

#[test]
fn a_market_order_under_reject_trades_within_the_band_as_under_clip() {
    let mut venue = banded_under(BandPolicy::Reject);

    let outcome = venue.open_order(market("now", Side::Buy, "1"));

    cancelled_unfilled(&venue, &outcome, "now");
}

#[test]
fn an_amend_repricing_through_the_band_is_refused_and_one_leaving_the_price_is_made() {
    let mut venue = venue_under(BandPolicy::Reject);
    assert!(trade_prices(&venue.open_order(buy("resting", "2", "95")).events).is_empty());
    // The band moves below the resting order's price while it rests.
    assert!(report(&mut venue, 2, band("94", "90")).is_empty());

    let repriced = amend(&mut venue, "resting", price("96"));
    assert!(repriced.events.is_empty());
    assert!(
        matches!(
            &repriced.response.state,
            Err(OrderError::Rejected(ApiError::OutsidePriceBand(violation)))
                if *violation == BoundsViolation::new(OrderField::Price, Bound::Max, d("94"), d("96"))
        ),
        "{:?}",
        repriced.response.state
    );

    let lowered = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("1")),
    );
    assert_eq!(amended(&lowered).quantity, d("1"));
}

#[test]
fn outside_the_price_band_says_which_limit_the_price_broke() {
    let error: UnindexedApiError = ApiError::OutsidePriceBand(BoundsViolation::new(
        OrderField::Price,
        Bound::Max,
        d("100"),
        d("105"),
    ));

    assert_eq!(
        error.to_string(),
        "outside the price band: price 105 is above the maximum 100"
    );
}
