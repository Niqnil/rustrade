//! An instrument its feed reports halted, paused or quoting only: what the venue does with orders
//! arriving, resting, held and amended under each [`HaltPolicy`], and how it resumes.

use super::{
    amend::{amend, amended, price},
    *,
};
use crate::fill::HaltPolicy;

/// A venue under `policy`, holding 10 BTC and 10,000 USDT, whose BTCUSDT last traded at 100 at
/// `time(1)`.
fn venue_under(policy: HaltPolicy) -> SimulatedVenue {
    venue_configured(spot_config("10", "10000", FeeModelConfig::default()).with_halt_policy(policy))
}

/// A venue under `config`, whose BTCUSDT last traded at 100 at `time(1)`.
fn venue_configured(config: MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(observe(&mut venue, 1, traded("100")).is_empty());
    venue
}

/// Reports BTCUSDT in `state` at `time(seconds)`, as a feed's status event reaches the venue: the
/// price it holds carried along, and nothing fresh.
fn report(
    venue: &mut SimulatedVenue,
    seconds: i64,
    state: VenueTradingState,
) -> Vec<UnindexedAccountEvent> {
    let snapshot = venue
        .market(&instrument_name())
        .map(|market| market.snapshot)
        .unwrap_or_default();
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(snapshot)
            .with_fresh(false)
            .with_trading(Some(state)),
        time(seconds),
    )
}

/// [`venue_under`] `policy`, with BTCUSDT reported halted at `time(2)`.
fn halted_under(policy: HaltPolicy) -> SimulatedVenue {
    let mut venue = venue_under(policy);
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    venue
}

/// Why an open was refused on arrival, having moved nothing.
fn open_refusal(venue: &SimulatedVenue, outcome: &OpenOutcome) -> UnindexedApiError {
    assert!(
        outcome.events.is_empty(),
        "a refused open reports nothing: {:?}",
        outcome.events
    );
    assert!(venue.trades(time(0)).is_empty(), "nothing trades");
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(error))) => {
            error.clone()
        }
        other => panic!("expected the open to be refused, got: {other:?}"),
    }
}

/// The client order id and price of each trade in `events`, in order.
fn fills(events: &[UnindexedAccountEvent]) -> Vec<(String, Decimal)> {
    trades_in(events)
        .iter()
        .map(|trade| {
            (
                trade
                    .client_order_id
                    .as_ref()
                    .map(|cid| cid.0.to_string())
                    .unwrap_or_default(),
                trade.price,
            )
        })
        .collect()
}

fn is_queued(venue: &SimulatedVenue, cid: &str) -> bool {
    venue.account.orders().is_queued(&ClientOrderId::new(cid))
}

fn holds(venue: &SimulatedVenue) -> bool {
    venue.account.orders().holds(&instrument_name())
}

fn cancel(venue: &mut SimulatedVenue, cid: &str) -> CancelOutcome {
    venue.cancel_order(OrderEvent {
        key: OrderKey {
            exchange: EXCHANGE,
            instrument: instrument_name(),
            strategy: StrategyId::new("test"),
            cid: ClientOrderId::new(cid),
        },
        state: RequestCancel { id: None },
    })
}

fn gtd(seconds: i64) -> TimeInForce {
    TimeInForce::GoodTillDate {
        expiry: time(seconds),
    }
}

// --- What the venue records ----------------------------------------------------------------

#[test]
fn a_venue_holds_orders_during_a_halt_unless_configured_to_refuse_them() {
    assert_eq!(
        spot_config("10", "10000", FeeModelConfig::default()).halt_policy,
        HaltPolicy::Hold
    );
    assert_eq!(HaltPolicy::default(), HaltPolicy::Hold);
}

#[test]
fn an_instrument_never_reported_trades() {
    let venue = venue_under(HaltPolicy::Hold);
    let market = venue.market(&instrument_name()).unwrap();

    assert_eq!(
        (market.trading, market.resumed_at, market.matches()),
        (VenueTradingState::Trading, None, true)
    );
}

#[test]
fn the_venue_records_each_state_reported_and_the_resume_until_a_fresh_observation() {
    let mut venue = venue_under(HaltPolicy::Hold);
    let state = |venue: &SimulatedVenue| {
        let market = venue.market(&instrument_name()).unwrap();
        (market.trading, market.resumed_at, market.matches())
    };

    assert!(report(&mut venue, 2, VenueTradingState::Paused).is_empty());
    assert_eq!(state(&venue), (VenueTradingState::Paused, None, false));

    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());
    assert_eq!(
        state(&venue),
        (VenueTradingState::Trading, Some(time(3)), false)
    );

    // Halted again before anything was observed: no resume is pending any more.
    assert!(report(&mut venue, 4, VenueTradingState::Halted).is_empty());
    assert_eq!(state(&venue), (VenueTradingState::Halted, None, false));

    // A fresh observation while halted resumes nothing.
    assert!(observe(&mut venue, 5, traded("101")).is_empty());
    assert_eq!(state(&venue), (VenueTradingState::Halted, None, false));

    assert!(report(&mut venue, 6, VenueTradingState::QuoteOnly).is_empty());
    assert!(report(&mut venue, 7, VenueTradingState::Trading).is_empty());
    // An observation that is not fresh is not the first the venue matches against.
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(traded("102")).with_fresh(false),
                time(8),
            )
            .is_empty()
    );
    assert_eq!(
        state(&venue),
        (VenueTradingState::Trading, Some(time(7)), false)
    );

    assert!(observe(&mut venue, 9, traded("103")).is_empty());
    assert_eq!(state(&venue), (VenueTradingState::Trading, None, true));
}

#[test]
fn a_repeated_report_of_trading_is_no_resume_and_fills_on_arrival() {
    let mut venue = venue_under(HaltPolicy::Hold);
    assert!(report(&mut venue, 2, VenueTradingState::Trading).is_empty());
    assert_eq!(venue.market(&instrument_name()).unwrap().resumed_at, None);

    let outcome = venue.open_order(gtc_buy("now", "1"));

    assert_eq!(filled_trade(&outcome).price, d("100"));
}

/// A second report of trading after a resume neither ends the resume window nor moves it: the
/// price the venue holds is still from before the halt.
#[test]
fn a_repeated_report_of_trading_after_a_resume_keeps_the_resume_window() {
    let mut venue = halted_under(HaltPolicy::Hold);
    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());
    assert!(report(&mut venue, 4, VenueTradingState::Trading).is_empty());
    assert_eq!(
        venue.market(&instrument_name()).unwrap().resumed_at,
        Some(time(3))
    );

    let outcome = venue.open_order(gtc_buy("held", "1"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);

    let events = observe(&mut venue, 5, traded("102"));
    assert_eq!(fills(&events), [("held".to_owned(), d("102"))]);
}

#[test]
fn an_observation_reporting_no_state_keeps_the_halt() {
    let mut venue = halted_under(HaltPolicy::Hold);

    // A trade carries no state.
    assert!(observe(&mut venue, 3, traded("101")).is_empty());
    let outcome = venue.open_order(gtc_buy("held", "1"));

    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert!(holds(&venue));
}

// --- Hold ----------------------------------------------------------------------------------

#[test]
fn under_hold_a_market_order_is_held_open_and_fills_at_the_first_trade_after_the_resume() {
    let mut venue = halted_under(HaltPolicy::Hold);

    let outcome = venue.open_order(gtc_buy("held", "1"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert_eq!(
        outcome.events.len(),
        1,
        "it owes the one balance its hold restates"
    );
    assert_eq!(
        balance_of(&outcome.events[0]).balance.free,
        d("9900"),
        "held at the price the venue holds"
    );
    assert!(holds(&venue));

    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());
    assert!(holds(&venue), "the resume alone releases nothing");

    let events = observe(&mut venue, 4, traded("110"));
    let trade = trades_in(&events)[0];
    assert_eq!(
        (trade.price, trade.quantity, trade.time_exchange),
        (d("110"), d("1"), time(4)),
        "filled at the first market after the resume, stamped at it"
    );
    assert!(!holds(&venue));
    assert_eq!(total_base(&venue), d("11"));
}

#[test]
fn under_hold_observations_during_the_halt_cross_nothing_however_far_they_move() {
    let mut venue = venue_under(HaltPolicy::Hold);
    let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "99", gtc()));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    let _ = venue.open_order(gtc_buy("held", "1"));

    assert!(report(&mut venue, 3, VenueTradingState::QuoteOnly).is_empty());
    assert!(observe(&mut venue, 4, book("89", "90")).is_empty());
    assert!(observe(&mut venue, 5, traded("90")).is_empty());
    assert!(is_queued(&venue, "resting") && holds(&venue));
    assert_eq!(
        venue.market(&instrument_name()).unwrap().snapshot,
        traded("90"),
        "the price still moves"
    );

    assert!(report(&mut venue, 6, VenueTradingState::Trading).is_empty());
    let events = observe(&mut venue, 7, traded("95"));
    assert_eq!(
        fills(&events),
        [
            ("resting".to_owned(), d("99")),
            ("held".to_owned(), d("95"))
        ],
        "the resting order is crossed at its limit, then the held one released"
    );
}

#[test]
fn under_hold_an_order_after_the_resume_report_waits_for_a_market_observed_after_it() {
    let mut venue = halted_under(HaltPolicy::Hold);
    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());

    // The venue holds 100 from before the halt: neither may trade against it.
    let market = venue.open_order(gtc_buy("market", "1"));
    assert_eq!(rested_open(&market).filled_quantity, Decimal::ZERO);
    let limit = venue.open_order(limit_request("limit", Side::Buy, "1", "101", gtc()));
    assert_eq!(rested_open(&limit).filled_quantity, Decimal::ZERO);
    assert!(holds(&venue) && is_queued(&venue, "limit"));

    let events = observe(&mut venue, 4, traded("100.5"));
    assert_eq!(
        fills(&events),
        [
            ("limit".to_owned(), d("101")),
            ("market".to_owned(), d("100.5"))
        ]
    );
}

#[test]
fn under_hold_a_limit_order_rests_uncrossed_whatever_the_halted_market_shows() {
    let mut venue = halted_under(HaltPolicy::Hold);

    for (cid, time_in_force) in [("taker", gtc()), ("maker", post_only())] {
        let outcome = venue.open_order(limit_request(cid, Side::Buy, "1", "105", time_in_force));
        assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
        assert_eq!(
            outcome.events.len(),
            1,
            "only its hold: {:?}",
            outcome.events
        );
        assert!(is_queued(&venue, cid), "{cid} rests on the book");
    }
    assert!(!holds(&venue));
    assert!(venue.trades(time(0)).is_empty());

    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());
    let events = observe(&mut venue, 4, traded("100"));
    assert_eq!(
        fills(&events),
        [
            ("taker".to_owned(), d("105")),
            ("maker".to_owned(), d("105"))
        ],
        "each at its own limit, as any resting order"
    );
}

#[test]
fn under_hold_an_immediate_order_is_refused_as_not_trading() {
    let mut venue = halted_under(HaltPolicy::Hold);

    for request in [
        ioc_buy("ioc", "1"),
        limit_request("fok", Side::Buy, "1", "105", TimeInForce::FillOrKill),
    ] {
        let cid = request.key.cid.0.to_string();
        let outcome = venue.open_order(request);
        match open_refusal(&venue, &outcome) {
            ApiError::NotTrading(VenueTradingState::Halted, reason) => {
                assert!(
                    reason.contains(&cid) && reason.contains("Halted"),
                    "{reason}"
                )
            }
            other => panic!("expected NotTrading, got: {other:?}"),
        }
    }
    assert!(!holds(&venue));
}

#[test]
fn under_hold_an_immediate_order_after_the_resume_report_is_refused_until_a_market_is_observed() {
    let mut venue = halted_under(HaltPolicy::Hold);
    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());

    let outcome = venue.open_order(ioc_buy("ioc", "1"));
    match open_refusal(&venue, &outcome) {
        ApiError::OrderRejected(reason) => assert!(reason.contains("resumed"), "{reason}"),
        other => panic!("expected OrderRejected, got: {other:?}"),
    }

    assert!(observe(&mut venue, 4, traded("101")).is_empty());
    let outcome = venue.open_order(ioc_buy("ioc", "1"));
    assert_eq!(filled_trade(&outcome).price, d("101"));
}

#[test]
fn under_hold_an_order_past_its_deadline_expires_rather_than_waits() {
    let mut venue = halted_under(HaltPolicy::Hold);

    let outcome = venue.open_order(limit_request("late", Side::Buy, "1", "90", gtd(2)));

    assert!(matches!(
        outcome.response.state,
        OrderState::Inactive(InactiveOrderState::Expired(_))
    ));
    assert!(!is_queued(&venue, "late"));
}

#[test]
fn under_hold_an_amend_during_the_halt_is_made_and_trades_nothing() {
    let mut venue = venue_under(HaltPolicy::Hold);
    let _ = venue.open_order(limit_request("plain", Side::Buy, "1", "90", gtc()));
    let _ = venue.open_order(limit_request("maker", Side::Buy, "1", "90", post_only()));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());

    // Both through the 100 the venue holds.
    for cid in ["plain", "maker"] {
        let outcome = amend(&mut venue, cid, price("105"));
        assert_eq!(amended(&outcome).price, Some(d("105")), "{cid}");
        assert!(
            trades_in(&outcome.events).is_empty(),
            "{cid} trades nothing"
        );
        assert!(is_queued(&venue, cid), "{cid} still rests");
    }

    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());
    let events = observe(&mut venue, 4, traded("100"));
    assert_eq!(
        fills(&events),
        [
            ("plain".to_owned(), d("105")),
            ("maker".to_owned(), d("105"))
        ]
    );
}

#[test]
fn under_hold_with_stale_wait_an_amend_during_a_long_halt_is_made() {
    const MAX_AGE: Duration = Duration::from_secs(10);
    let mut venue = venue_configured(
        spot_config("10", "10000", FeeModelConfig::default())
            .with_stale_market(StaleMarketPolicy::Wait { max_age: MAX_AGE }),
    );
    let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    // Last observed fresh at `time(1)`: stale from `time(12)`.
    advance(&mut venue, time(20));

    let outcome = amend(&mut venue, "resting", price("95"));

    assert_eq!(amended(&outcome).price, Some(d("95")));
}

#[test]
fn under_hold_a_cancel_takes_back_a_held_and_a_resting_order() {
    let mut venue = venue_under(HaltPolicy::Hold);
    let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    let _ = venue.open_order(gtc_buy("held", "1"));

    for cid in ["held", "resting"] {
        let outcome = cancel(&mut venue, cid);
        assert!(
            outcome.response.state.is_ok(),
            "{cid}: {:?}",
            outcome.response
        );
    }
    assert!(!holds(&venue) && !is_queued(&venue, "resting"));
    assert_eq!(free_quote_of(&venue), d("10000"));
}

#[test]
fn a_deadline_retires_a_resting_order_during_a_halt() {
    let mut venue = venue_under(HaltPolicy::Hold);
    let _ = venue.open_order(limit_request("dated", Side::Buy, "1", "90", gtd(5)));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());

    let events = venue.advance_time(time(5));

    assert!(
        events.iter().any(|event| matches!(
            &event.kind,
            AccountEventKind::OrderSnapshot(report)
                if matches!(report.0.order.state, OrderState::Inactive(InactiveOrderState::Expired(_)))
        )),
        "{events:?}"
    );
    assert!(!is_queued(&venue, "dated"));
}

// --- Reject --------------------------------------------------------------------------------

#[test]
fn under_reject_an_order_is_refused_naming_the_state() {
    let mut venue = venue_under(HaltPolicy::Reject);
    assert!(report(&mut venue, 2, VenueTradingState::Paused).is_empty());

    for request in [
        gtc_buy("market", "1"),
        limit_request("limit", Side::Buy, "1", "90", gtc()),
    ] {
        let cid = request.key.cid.0.to_string();
        let outcome = venue.open_order(request);
        match open_refusal(&venue, &outcome) {
            ApiError::NotTrading(VenueTradingState::Paused, reason) => assert!(
                reason.contains(&cid) && reason.contains("HaltPolicy::Reject"),
                "{reason}"
            ),
            other => panic!("expected NotTrading, got: {other:?}"),
        }
    }
    assert!(!holds(&venue) && !is_queued(&venue, "limit"));
}

#[test]
fn under_reject_an_amend_is_refused_and_a_cancel_passes() {
    let mut venue = venue_under(HaltPolicy::Reject);
    let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(report(&mut venue, 2, VenueTradingState::QuoteOnly).is_empty());

    let outcome = amend(&mut venue, "resting", price("95"));
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert!(
        matches!(
            &outcome.response.state,
            Err(OrderError::Rejected(ApiError::NotTrading(
                VenueTradingState::QuoteOnly,
                _
            )))
        ),
        "{:?}",
        outcome.response.state
    );
    assert_eq!(
        venue
            .account
            .orders()
            .get(&ClientOrderId::new("resting"))
            .unwrap()
            .price,
        Some(d("90"))
    );

    assert!(cancel(&mut venue, "resting").response.state.is_ok());
    assert!(!is_queued(&venue, "resting"));
}

#[test]
fn under_reject_an_order_after_the_resume_report_is_held_rather_than_refused() {
    let mut venue = halted_under(HaltPolicy::Reject);
    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());

    let outcome = venue.open_order(gtc_buy("held", "1"));
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);

    let events = observe(&mut venue, 4, traded("102"));
    assert_eq!(fills(&events), [("held".to_owned(), d("102"))]);
}

/// Once the feed reports trading again, an amend is made under `Reject` as under `Hold`, against
/// an empty market until the first observation after the resume.
#[test]
fn under_reject_an_amend_after_the_resume_report_is_made_and_trades_nothing() {
    let mut venue = venue_under(HaltPolicy::Reject);
    let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "90", gtc()));
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    assert!(report(&mut venue, 3, VenueTradingState::Trading).is_empty());

    // Through the 100 the venue holds from before the halt.
    let outcome = amend(&mut venue, "resting", price("105"));
    assert_eq!(amended(&outcome).price, Some(d("105")));
    assert!(
        trades_in(&outcome.events).is_empty(),
        "{:?}",
        outcome.events
    );

    let events = observe(&mut venue, 4, traded("100"));
    assert_eq!(fills(&events), [("resting".to_owned(), d("105"))]);
}

// --- Held for the next bar ------------------------------------------------------------------

/// A venue holding market orders for the next bar, fed a bar closing at 100 at `time(1)`, with
/// `held` placed and BTCUSDT reported halted at `time(2)`.
fn bar_venue_halted_holding(
    held: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
) -> SimulatedVenue {
    let mut venue = venue_holding(NextBarPrice::Open, "10000");
    let outcome = venue.open_order(held);
    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
    assert!(report(&mut venue, 2, VenueTradingState::Halted).is_empty());
    venue
}

fn bar_observation(bar: MarketBar) -> MarketObservation {
    MarketObservation::new(MarketSnapshot::from_last_price(Some(bar.close))).with_bar(Some(bar))
}

#[test]
fn under_next_bar_a_bar_during_the_halt_releases_nothing_and_the_first_after_the_resume_does() {
    let mut venue = bar_venue_halted_holding(gtc_buy("held", "1"));
    let halted_bar = ohlc("101", "102", "100", "101");
    assert!(!venue.fills_ahead_of(
        &instrument_name(),
        &bar_observation(halted_bar),
        venue.time_exchange()
    ));
    assert!(feed_bar(&mut venue, 3, halted_bar).is_empty());
    assert!(holds(&venue));

    let resume = MarketObservation::new(traded("101"))
        .with_fresh(false)
        .with_trading(Some(VenueTradingState::Trading));
    assert!(!venue.fills_ahead_of(&instrument_name(), &resume, venue.time_exchange()));
    assert!(report(&mut venue, 4, VenueTradingState::Trading).is_empty());

    let first = ohlc("103", "106", "102", "105");
    assert!(venue.fills_ahead_of(
        &instrument_name(),
        &bar_observation(first),
        venue.time_exchange()
    ));
    let events = feed_bar(&mut venue, 5, first);
    assert_eq!(fills(&events), [("held".to_owned(), d("103"))]);
}

#[test]
fn under_next_bar_a_bar_reporting_the_halt_releases_nothing() {
    let mut venue = venue_holding(NextBarPrice::Open, "10000");
    let _ = venue.open_order(gtc_buy("held", "1"));
    let halting = bar_observation(ohlc("101", "102", "100", "101"))
        .with_trading(Some(VenueTradingState::Halted));

    assert!(!venue.fills_ahead_of(&instrument_name(), &halting, venue.time_exchange()));
    assert!(
        venue
            .apply_market(&instrument_name(), halting, time(2))
            .is_empty()
    );
    assert!(holds(&venue));
}

#[test]
fn under_next_bar_a_bar_during_the_halt_cancels_an_immediate_order_held_for_it() {
    let mut venue = bar_venue_halted_holding(ioc_buy("ioc", "1"));

    let events = feed_bar(&mut venue, 3, ohlc("101", "102", "100", "101"));

    assert!(trades_in(&events).is_empty());
    assert!(
        matches!(
            order_of(events.last().unwrap()).state,
            OrderState::Inactive(InactiveOrderState::Cancelled(_))
        ),
        "{events:?}"
    );
    assert!(!holds(&venue));
}

fn free_quote_of(venue: &SimulatedVenue) -> Decimal {
    venue.balances(&[quote()])[0].balance.free
}
