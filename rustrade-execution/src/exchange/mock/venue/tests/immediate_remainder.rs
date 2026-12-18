//! How the venue ends the part of an order that was asked to trade now and could not, under each
//! [`ImmediateRemainder`]: a limit order's immediate-or-cancel or fill-or-kill remainder, and a
//! market order's leftover. Only how the order ended differs between the two settings (its last
//! state, and so the answer to a later cancel of it): each scenario runs under both, and the runs
//! are compared.

use super::*;
use crate::{
    error::OpenRefusal,
    fill::{ImmediateRemainder, PostOnlyCrossing},
    order::state::EndReason,
};

/// How an order ended, with what it carried.
#[derive(Debug, PartialEq)]
enum Ending {
    Cancelled {
        filled: Option<Decimal>,
        reason: Option<EndReason>,
    },
    Expired {
        filled: Option<Decimal>,
        reason: Option<EndReason>,
    },
    Other(String),
}

fn ending_of(state: &InactiveOrderState<AssetNameExchange, InstrumentNameExchange>) -> Ending {
    match state {
        InactiveOrderState::Cancelled(cancelled) => Ending::Cancelled {
            filled: cancelled.filled_quantity,
            reason: cancelled.reason.clone(),
        },
        InactiveOrderState::Expired(expired) => Ending::Expired {
            filled: expired.filled_quantity,
            reason: expired.reason.clone(),
        },
        other => Ending::Other(format!("{other:?}")),
    }
}

fn ending(state: &UnindexedOrderState) -> Ending {
    match state {
        OrderState::Inactive(inactive) => ending_of(inactive),
        other => Ending::Other(format!("{other:?}")),
    }
}

/// One scenario's result under one setting.
struct Run {
    /// Everything the venue reported but the order's own terminal state.
    events: Vec<UnindexedAccountEvent>,
    ended: Ending,
    venue: SimulatedVenue,
    key: UnindexedOrderKey,
}

impl Run {
    /// An order that ended on arrival: its response is its end.
    fn arrived(venue: SimulatedVenue, outcome: OpenOutcome) -> Self {
        Self {
            ended: ending(&outcome.response.state),
            key: outcome.response.key,
            events: outcome.events,
            venue,
        }
    }

    /// An order held and then ended by `events`, whose last is the order's own terminal snapshot.
    fn held(venue: SimulatedVenue, mut events: Vec<UnindexedAccountEvent>, cid: &str) -> Self {
        let last = events.pop().expect("the order is reported last");
        let order = order_of(&last);
        assert_eq!(order.key.cid, ClientOrderId::new(cid));
        Self {
            ended: ending(&order.state),
            key: order.key.clone(),
            events,
            venue,
        }
    }

    /// What the account holds, by asset.
    fn holdings(&self) -> Vec<(String, Decimal, Decimal)> {
        self.venue
            .balances(&[])
            .into_iter()
            .map(|balance| {
                (
                    balance.asset.name().to_string(),
                    balance.balance.free,
                    balance.balance.total,
                )
            })
            .collect()
    }

    /// A cancel of the order after it ended, and the venue's answer to it.
    fn cancel_again(&mut self) -> UnindexedOrderResponseCancel {
        let outcome = self.venue.cancel_order(OrderEvent {
            key: self.key.clone(),
            state: RequestCancel { id: None },
        });
        assert!(outcome.events.is_empty(), "a refused cancel moves nothing");
        outcome.response
    }

    /// Whether the venue's ledger, which answers a later lookup, records the order as it was
    /// reported.
    fn ledger_agrees(&self) -> bool {
        self.venue
            .account
            .order_ended(&self.key.cid)
            .is_some_and(|ended| ending_of(&ended.state) == self.ended)
    }
}

/// Runs `scenario` under both settings and checks they differ only in how the order ended: the
/// same events in the same order, the same balances, nothing left open, the ledger recording each
/// ending as reported, and a later cancel answered by how the order ended. `filled` is what the
/// order filled, and `reason` is the one `Expired` gives.
fn assert_only_the_ending_differs(
    scenario: impl Fn(ImmediateRemainder) -> Run,
    filled: &str,
    reason: EndReason,
) {
    let cancelled = scenario(ImmediateRemainder::Cancelled);
    let expired = scenario(ImmediateRemainder::Expired);

    assert_eq!(
        cancelled.ended,
        Ending::Cancelled {
            filled: Some(d(filled)),
            // Alpaca and IBKR, whose ending this is, name no reason for it.
            reason: None
        }
    );
    assert_eq!(
        expired.ended,
        Ending::Expired {
            filled: Some(d(filled)),
            reason: Some(reason)
        }
    );
    assert!(cancelled.ledger_agrees(), "{:?}", cancelled.ended);
    assert!(expired.ledger_agrees(), "{:?}", expired.ended);

    assert_eq!(
        format!("{:?}", cancelled.events),
        format!("{:?}", expired.events),
        "the events, and their order, do not depend on how the order ended"
    );
    assert_eq!(cancelled.holdings(), expired.holdings());
    for run in [&cancelled, &expired] {
        assert!(run.venue.orders_open(&[]).unwrap().is_empty());
        assert!(!run.venue.account.orders().holds(&instrument_name()));
    }

    // A later cancel is answered by how the order ended, so it is the one place the two differ
    // beyond the order's own state.
    let mut cancelled = cancelled;
    let mut expired = expired;
    assert!(
        matches!(
            cancelled.cancel_again().state,
            Err(OrderError::Rejected(ApiError::OrderAlreadyCancelled))
        ),
        "a cancel of an order that ended cancelled"
    );
    assert!(
        matches!(
            expired.cancel_again().state,
            Err(OrderError::Rejected(ApiError::OrderAlreadyExpired))
        ),
        "a cancel of an order that ended expired"
    );
}

// -------------------------------------------------------------------------------------------
// On arrival.
// -------------------------------------------------------------------------------------------

/// A venue under `policy`, fed one book offering 47900 with `depth`.
fn offering(policy: ImmediateRemainder, depth: MarketDepth) -> SimulatedVenue {
    offering_under(
        spot_config_with_fill(
            "10",
            "1000000",
            maker_taker_fee(),
            SimFillConfig::BidAsk(BidAskFillModel),
        )
        .with_immediate_remainder(policy),
        depth,
    )
}

/// A venue under `config`, fed one book offering 47900 with `depth`.
fn offering_under(config: MockExecutionConfig, depth: MarketDepth) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(book("47800", "47900")).with_depth(depth),
                time(1)
            )
            .is_empty()
    );
    venue
}

fn arrival(
    policy: ImmediateRemainder,
    depth: MarketDepth,
    request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
) -> Run {
    let mut venue = offering(policy, depth);
    let outcome = venue.open_order(request);
    Run::arrived(venue, outcome)
}

#[test]
fn a_non_marketable_immediate_order_expires_as_unfilled_and_a_fill_or_kill_the_same() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, TimeInForce::FillOrKill] {
        assert_only_the_ending_differs(
            |policy| {
                // Below the offer of 47900, so it does not cross.
                let run = arrival(
                    policy,
                    sized("5"),
                    limit_request("ioc", Side::Buy, "1", "47000", time_in_force),
                );
                assert!(run.events.is_empty(), "nothing was reserved or traded");
                run
            },
            "0",
            EndReason::ImmediateUnfilled,
        );
    }
}

#[test]
fn an_immediate_or_cancel_order_the_book_fills_in_part_expires_carrying_the_part() {
    assert_only_the_ending_differs(
        |policy| {
            let run = arrival(
                policy,
                sized("0.4"),
                limit_request(
                    "ioc",
                    Side::Buy,
                    "1",
                    "48000",
                    TimeInForce::ImmediateOrCancel,
                ),
            );
            assert_eq!(
                run.events.len(),
                3,
                "both balances and the trade: {:?}",
                run.events
            );
            assert_eq!(trade_of(&run.events[2]).quantity, d("0.4"));
            run
        },
        "0.4",
        EndReason::ImmediateUnfilled,
    );
}

#[test]
fn a_fill_or_kill_order_the_book_is_too_thin_for_expires_having_traded_nothing() {
    assert_only_the_ending_differs(
        |policy| {
            let run = arrival(
                policy,
                sized("0.4"),
                limit_request("fok", Side::Buy, "1", "48000", TimeInForce::FillOrKill),
            );
            assert!(run.events.is_empty(), "{:?}", run.events);
            assert!(run.venue.trades(time(0)).is_empty());
            run
        },
        "0",
        EndReason::ImmediateUnfilled,
    );
}

#[test]
fn a_sell_ends_as_a_buy_does() {
    // The bid is 47800 here, so a sell limited at 47000 crosses and one at 48000 does not.
    assert_only_the_ending_differs(
        |policy| {
            arrival(
                policy,
                sized("0.4"),
                limit_request(
                    "ioc",
                    Side::Sell,
                    "1",
                    "47000",
                    TimeInForce::ImmediateOrCancel,
                ),
            )
        },
        "0.4",
        EndReason::ImmediateUnfilled,
    );
    assert_only_the_ending_differs(
        |policy| {
            arrival(
                policy,
                sized("0.4"),
                limit_request(
                    "ioc",
                    Side::Sell,
                    "1",
                    "48000",
                    TimeInForce::ImmediateOrCancel,
                ),
            )
        },
        "0",
        EndReason::ImmediateUnfilled,
    );
}

#[test]
fn a_market_order_the_book_fills_in_part_expires_for_want_of_liquidity() {
    // The market order is built with an immediate time in force, which carries no weight for a
    // market order: the reason follows its kind.
    for time_in_force in [
        TimeInForce::ImmediateOrCancel,
        TimeInForce::FillOrKill,
        gtc(),
    ] {
        // Fill-or-kill trades nothing in part, so it is the one that fills none of it.
        let filled = match time_in_force {
            TimeInForce::FillOrKill => "0",
            _ => "0.4",
        };
        assert_only_the_ending_differs(
            |policy| {
                let mut request = buy_request("1", None);
                request.state.time_in_force = time_in_force;
                arrival(policy, sized("0.4"), request)
            },
            filled,
            EndReason::InsufficientLiquidity,
        );
    }
}

#[test]
fn a_market_order_the_book_has_no_size_for_expires_having_traded_nothing() {
    assert_only_the_ending_differs(
        |policy| {
            let run = arrival(policy, sized("0"), buy_request("1", None));
            assert!(run.events.is_empty(), "{:?}", run.events);
            run
        },
        "0",
        EndReason::InsufficientLiquidity,
    );
}

#[test]
fn an_order_the_book_fills_whole_ends_as_filled_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        for request in [
            buy_request("0.4", None),
            limit_request(
                "ioc",
                Side::Buy,
                "0.4",
                "48000",
                TimeInForce::ImmediateOrCancel,
            ),
            limit_request("fok", Side::Buy, "0.4", "48000", TimeInForce::FillOrKill),
        ] {
            let run = arrival(policy, sized("0.4"), request);
            assert!(
                matches!(run.ended, Ending::Other(ref state) if state.contains("FullyFilled")),
                "{policy:?}: {:?}",
                run.ended
            );
        }
    }
}

/// What becomes of a crossing post-only order is [`PostOnlyCrossing`]'s to say, whatever the
/// venue does with an immediate remainder: it never asked to trade now.
#[test]
fn a_post_only_order_that_would_take_liquidity_is_cancelled_under_every_immediate_remainder() {
    for policy in [
        ImmediateRemainder::Cancelled,
        ImmediateRemainder::Expired,
        ImmediateRemainder::RefusedWhenUnfilled,
    ] {
        let config = spot_config_with_fill(
            "10",
            "1000000",
            maker_taker_fee(),
            SimFillConfig::BidAsk(BidAskFillModel),
        )
        .with_immediate_remainder(policy)
        .with_post_only_crossing(PostOnlyCrossing::Cancelled);
        let mut venue = offering_under(config, sized("5"));
        let outcome = venue.open_order(limit_request("post", Side::Buy, "1", "48000", post_only()));
        let run = Run::arrived(venue, outcome);
        assert_eq!(
            run.ended,
            Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::PostOnlyWouldTake)
            },
            "{policy:?}"
        );
        assert!(run.events.is_empty());
        assert!(run.ledger_agrees());
    }
}

#[test]
fn a_cancel_the_sender_asked_for_is_cancelled_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let mut venue = offering(policy, sized("5"));
        let rested = venue.open_order(limit_request("rest", Side::Buy, "1", "47000", gtc()));
        assert!(matches!(rested.response.state, OrderState::Active(_)));

        let _ = venue.cancel_order(OrderEvent {
            key: rested.response.key.clone(),
            state: RequestCancel { id: None },
        });
        let ended = venue
            .account
            .order_ended(&rested.response.key.cid)
            .expect("the order has ended");
        assert_eq!(
            ending_of(&ended.state),
            Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::Requested)
            },
            "{policy:?}"
        );
    }
}

#[test]
fn an_order_the_execution_range_stops_keeps_its_own_reason_under_either_setting() {
    // The reference band is the venue's, and the order is a limit order taking liquidity outside
    // it: its reason does not follow the immediate remainder.
    use crate::rules::{Multipliers, OrderRules, ReferenceBand, ReferenceSource, SideMultipliers};
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let sides = |down: &str, up: &str| Multipliers::new(Some(d(down)), Some(d(up)));
        let band = ReferenceBand::new(
            SideMultipliers::new(sides("0.5", "1.2"), sides("0.8", "2")),
            SideMultipliers::new(sides("0.85", "1.15"), sides("0.85", "1.15")),
        )
        .with_reference(ReferenceSource::TradeMean {
            window: Duration::from_secs(300),
        });
        let config = spot_config("10", "10000", FeeModelConfig::default())
            .with_order_rules(
                instrument_name(),
                OrderRules::default().with_reference_band(band),
            )
            .with_immediate_remainder(policy);
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        advance(&mut venue, time(1));
        assert!(
            venue
                .apply_market(
                    &instrument_name(),
                    MarketObservation::new(book("99", "101")),
                    time(1)
                )
                .is_empty()
        );
        // A trade at 100 sets the reference: the execution range is 85 to 115.
        assert!(
            venue
                .apply_market(
                    &instrument_name(),
                    MarketObservation::new(book("99", "101"))
                        .with_trade(Some(MarketTrade::new(d("100")))),
                    time(2)
                )
                .is_empty()
        );
        // The ask moves to 120, outside the range, and a buy limited at 120 would take it.
        assert!(
            venue
                .apply_market(
                    &instrument_name(),
                    MarketObservation::new(book("119", "120")),
                    time(3)
                )
                .is_empty()
        );
        let outcome = venue.open_order(limit_request(
            "ioc",
            Side::Buy,
            "1",
            "120",
            TimeInForce::ImmediateOrCancel,
        ));
        let run = Run::arrived(venue, outcome);
        assert_eq!(
            run.ended,
            Ending::Expired {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::OutsideExecutionRange)
            },
            "{policy:?}"
        );
    }
}

#[test]
fn the_default_ends_every_immediate_remainder_as_cancelled() {
    let config = spot_config_with_fill(
        "10",
        "1000000",
        maker_taker_fee(),
        SimFillConfig::BidAsk(BidAskFillModel),
    );
    assert_eq!(config.immediate_remainder, ImmediateRemainder::Cancelled);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(book("47800", "47900")).with_depth(sized("0.4")),
                time(1)
            )
            .is_empty()
    );

    let partial = venue.open_order(limit_request(
        "ioc",
        Side::Buy,
        "1",
        "48000",
        TimeInForce::ImmediateOrCancel,
    ));
    assert!(
        matches!(
            ending(&partial.response.state),
            Ending::Cancelled { filled: Some(filled), reason: None } if filled == d("0.4")
        ),
        "{:?}",
        partial.response.state
    );
    let market = venue.open_order(buy_request("1", None));
    assert!(matches!(
        ending(&market.response.state),
        Ending::Cancelled { .. }
    ));
}

// -------------------------------------------------------------------------------------------
// A market order held for the next bar.
// -------------------------------------------------------------------------------------------

/// A venue under `policy` that holds market orders for the next bar, fed one bar at `time(1)` that
/// closed at 100. With `waiting`, it also waits for a bar something traded in.
fn holding(policy: ImmediateRemainder, usdt: &str, waiting: bool) -> SimulatedVenue {
    let mut config = next_bar_config(usdt, NextBarPrice::Open).with_immediate_remainder(policy);
    if waiting {
        config = config.with_stale_market(StaleMarketPolicy::Wait { max_age: MAX_AGE });
    }
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(feed_bar(&mut venue, 1, ohlc("95", "105", "90", "100")).is_empty());
    venue
}

/// An order held, then released by a bar of `depth` at `time(2)`.
fn released_by_a_bar(
    policy: ImmediateRemainder,
    time_in_force: TimeInForce,
    depth: MarketDepth,
) -> Run {
    let mut venue = holding(policy, "10000", false);
    let held = venue.open_order(market_order("held", Side::Buy, "1", time_in_force));
    assert!(matches!(held.response.state, OrderState::Active(_)));
    let events = feed_bar_sized(&mut venue, 2, ohlc("102", "110", "98", "108"), depth);
    Run::held(venue, events, "held")
}

#[test]
fn a_held_market_order_a_thin_bar_fills_in_part_expires_for_want_of_liquidity() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, gtc()] {
        assert_only_the_ending_differs(
            |policy| {
                let run = released_by_a_bar(policy, time_in_force, sized("0.4"));
                assert_eq!(
                    run.events.len(),
                    3,
                    "both balances and the trade: {:?}",
                    run.events
                );
                assert_eq!(trade_of(&run.events[2]).quantity, d("0.4"));
                run
            },
            "0.4",
            EndReason::InsufficientLiquidity,
        );
    }
}

#[test]
fn a_held_fill_or_kill_order_a_thin_bar_cannot_fill_whole_expires_having_traded_nothing() {
    assert_only_the_ending_differs(
        |policy| {
            let run = released_by_a_bar(policy, TimeInForce::FillOrKill, sized("0.4"));
            assert_eq!(
                run.events.len(),
                1,
                "the released hold, then the order: {:?}",
                run.events
            );
            assert_eq!(balance_of(&run.events[0]).balance.free, d("10000"));
            run
        },
        "0",
        EndReason::InsufficientLiquidity,
    );
}

#[test]
fn a_held_market_order_a_bar_with_no_size_cannot_fill_expires_having_traded_nothing() {
    assert_only_the_ending_differs(
        |policy| released_by_a_bar(policy, TimeInForce::ImmediateOrCancel, sized("0")),
        "0",
        EndReason::InsufficientLiquidity,
    );
}

#[test]
fn a_held_order_a_bar_fills_whole_ends_as_filled_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let run = released_by_a_bar(policy, TimeInForce::ImmediateOrCancel, sized("1"));
        assert!(
            matches!(run.ended, Ending::Other(ref state) if state.contains("FullyFilled")),
            "{policy:?}: {:?}",
            run.ended
        );
    }
}

/// An idle bar: a bar something did not trade in, which releases nothing.
fn idle_bar(venue: &mut SimulatedVenue) -> Vec<UnindexedAccountEvent> {
    let bar = ohlc("100", "100", "100", "100");
    let snapshot = MarketSnapshot::from_last_price(Some(bar.close));
    venue.apply_market(
        &instrument_name(),
        MarketObservation::new(snapshot)
            .with_bar(Some(bar))
            .with_fresh(false),
        time(2),
    )
}

#[test]
fn a_held_immediate_order_an_idle_bar_drops_expires_having_traded_nothing() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, TimeInForce::FillOrKill] {
        assert_only_the_ending_differs(
            |policy| {
                let mut venue = holding(policy, "10000", true);
                let _ = venue.open_order(market_order("held", Side::Buy, "1", time_in_force));
                let events = idle_bar(&mut venue);
                let run = Run::held(venue, events, "held");
                assert_eq!(
                    run.events.len(),
                    1,
                    "the released hold, then the order: {:?}",
                    run.events
                );
                run
            },
            "0",
            EndReason::InsufficientLiquidity,
        );
    }
}

#[test]
fn an_idle_bar_leaves_a_held_patient_order_held_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let mut venue = holding(policy, "10000", true);
        let _ = venue.open_order(market_order("patient", Side::Buy, "1", gtc()));
        assert!(idle_bar(&mut venue).is_empty());
        assert_eq!(
            venue.account.orders().held_on(&instrument_name()),
            [ClientOrderId::new("patient")]
        );
    }
}

#[test]
fn a_held_order_the_account_can_no_longer_afford_is_cancelled_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        // 100 is held at the close the order arrived on, and the bar opens at 110.
        let mut venue = holding(policy, "105", false);
        let _ = venue.open_order(market_order(
            "held",
            Side::Buy,
            "1",
            TimeInForce::ImmediateOrCancel,
        ));
        let events = feed_bar_sized(&mut venue, 2, ohlc("110", "112", "108", "111"), sized("5"));
        let run = Run::held(venue, events, "held");
        assert_eq!(
            run.ended,
            Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::InsufficientFunds)
            },
            "{policy:?}"
        );
        assert!(run.ledger_agrees());
    }
}

#[test]
fn a_held_market_order_the_release_cannot_price_is_cancelled_under_either_setting() {
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let config = spot_config_with_fill(
            "10",
            "1000000",
            maker_taker_fee(),
            SimFillConfig::BidAsk(BidAskFillModel),
        )
        .with_stale_market(StaleMarketPolicy::Wait { max_age: MAX_AGE })
        .with_immediate_remainder(policy);
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        advance(&mut venue, time(1));
        assert!(
            venue
                .apply_market(
                    &instrument_name(),
                    MarketObservation::new(book("47800", "47900")),
                    time(1)
                )
                .is_empty()
        );

        // The market is now stale, so a patient market order is held for a fresh observation.
        advance(&mut venue, time(12));
        let held = venue.open_order(market_order("held", Side::Buy, "1", gtc()));
        assert!(matches!(held.response.state, OrderState::Active(_)));

        // The fresh observation shows a bid and no offer: no one is selling, so a buy has no
        // price, however near the last trade.
        let one_sided = MarketSnapshot {
            best_bid: Some(d("47800")),
            best_ask: None,
            last_price: Some(d("47850")),
        };
        let events = venue.apply_market(
            &instrument_name(),
            MarketObservation::new(one_sided),
            time(13),
        );
        let run = Run::held(venue, events, "held");
        assert_eq!(
            run.ended,
            Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::Unpriceable)
            },
            "{policy:?}"
        );
        assert_eq!(run.events.len(), 1, "the released hold: {:?}", run.events);
        assert!(run.ledger_agrees());
    }
}

#[test]
fn an_order_a_liquidation_cancels_is_cancelled_under_either_setting() {
    use crate::margin::{MarginEffect, SpotMarginConfig, SpotMarginLiquidation};
    for policy in [ImmediateRemainder::Cancelled, ImmediateRemainder::Expired] {
        let config = config_from_balances(
            vec![funded(base(), Decimal::ZERO), funded(quote(), d("10000"))],
            FeeModelConfig::default(),
        )
        .with_spot_margin(
            SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow)
                .unwrap()
                .with_liquidation(SpotMarginLiquidation::new(d("1.1"), d("0")).unwrap())
                .unwrap(),
        )
        .with_immediate_remainder(policy);
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        advance(&mut venue, time(1));
        let tick = |venue: &mut SimulatedVenue, price: &str, seconds: i64| {
            venue.apply_market(
                &instrument_name(),
                MarketObservation::new(traded(price)),
                time(seconds),
            )
        };
        assert!(tick(&mut venue, "10000", 1).is_empty());
        // A short, and a sell resting above the market that the liquidation will cancel.
        assert_eq!(
            filled_trade(&venue.open_order(sell_request("1", None))).quantity,
            d("1")
        );
        let rested = venue.open_order(limit_request("resting", Side::Sell, "0.1", "20000", gtc()));
        assert!(matches!(rested.response.state, OrderState::Active(_)));

        let events = tick(&mut venue, "18200", 2);

        let cancelled = events
            .iter()
            .filter_map(|event| match &event.kind {
                AccountEventKind::OrderSnapshot(report)
                    if report.0.order.key.cid == ClientOrderId::new("resting") =>
                {
                    Some(ending(&report.0.order.state))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            cancelled,
            [Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: Some(EndReason::Liquidation)
            }],
            "{policy:?}"
        );
    }
}

#[test]
fn a_market_order_the_price_band_stops_expires_for_want_of_liquidity() {
    assert_only_the_ending_differs(
        |policy| {
            let config = spot_config("10", "10000", FeeModelConfig::default())
                .with_immediate_remainder(policy);
            let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
            advance(&mut venue, time(1));
            let snapshot = book("99", "101");
            assert!(
                venue
                    .apply_market(
                        &instrument_name(),
                        MarketObservation::new(snapshot),
                        time(1)
                    )
                    .is_empty()
            );
            // The band tops out at 100, and the 101 offer is beyond it.
            assert!(
                venue
                    .apply_market(
                        &instrument_name(),
                        MarketObservation::new(snapshot)
                            .with_fresh(false)
                            .with_band(Some(VenuePriceBand::new(Some(d("100")), Some(d("98"))))),
                        time(2)
                    )
                    .is_empty()
            );
            let outcome = venue.open_order(buy_request("1", None));
            assert!(outcome.events.is_empty(), "{:?}", outcome.events);
            Run::arrived(venue, outcome)
        },
        "0",
        EndReason::InsufficientLiquidity,
    );
}

// -------------------------------------------------------------------------------------------
// Refused when unfilled.
// -------------------------------------------------------------------------------------------

/// What an arrival refused by the venue answered, or a panic naming what it answered instead.
fn refusal_of(outcome: &OpenOutcome) -> OpenRefusal {
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OpenRefused(refusal),
        ))) => *refusal,
        other => panic!("expected an open refusal, got: {other:?}"),
    }
}

/// Opens `request` on a venue under [`ImmediateRemainder::RefusedWhenUnfilled`] offering `depth`,
/// and checks it is refused for `expected`, with nothing reserved, traded, booked or reported, and
/// no order id used.
fn assert_refused(
    depth: MarketDepth,
    request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
    expected: OpenRefusal,
) {
    let mut venue = offering(ImmediateRemainder::RefusedWhenUnfilled, depth);
    let cid = request.key.cid.clone();
    let before = format!("{:?}", venue.balances(&[]));

    let outcome = venue.open_order(request);

    assert_eq!(refusal_of(&outcome), expected);
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert_eq!(format!("{:?}", venue.balances(&[])), before);
    assert!(venue.orders_open(&[]).unwrap().is_empty());
    assert!(venue.trades(time(0)).is_empty());
    assert!(!venue.account.orders().contains(&cid));
    assert!(
        venue.account.order_ended(&cid).is_none(),
        "a refusal leaves no record of the order, as any other refusal on arrival"
    );

    // The refusal took no order id, so the next order gets the one it would have on a venue that
    // refused nothing, and its client order id is free to use.
    let resting = || limit_request(cid.0.as_str(), Side::Buy, "1", "47000", gtc());
    let after = venue.open_order(resting());
    let control =
        offering(ImmediateRemainder::RefusedWhenUnfilled, sized("5")).open_order(resting());
    assert_eq!(rested_open(&after).id, rested_open(&control).id);
}

#[test]
fn an_immediate_limit_order_the_market_does_not_cross_is_refused_as_unfilled() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, TimeInForce::FillOrKill] {
        // Below the offer of 47900.
        assert_refused(
            sized("5"),
            limit_request("ioc", Side::Buy, "1", "47000", time_in_force),
            OpenRefusal::ImmediateUnfilled,
        );
        // A sell above the bid of 47800.
        assert_refused(
            sized("5"),
            limit_request("ioc", Side::Sell, "1", "48000", time_in_force),
            OpenRefusal::ImmediateUnfilled,
        );
    }
}

#[test]
fn an_immediate_limit_order_the_book_has_no_size_for_is_refused_as_unfilled() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, TimeInForce::FillOrKill] {
        assert_refused(
            sized("0"),
            limit_request("ioc", Side::Buy, "1", "48000", time_in_force),
            OpenRefusal::ImmediateUnfilled,
        );
    }
}

#[test]
fn a_fill_or_kill_order_the_book_is_too_thin_for_is_refused_having_traded_nothing() {
    assert_refused(
        sized("0.4"),
        limit_request("fok", Side::Buy, "1", "48000", TimeInForce::FillOrKill),
        OpenRefusal::ImmediateUnfilled,
    );
}

#[test]
fn a_market_order_the_book_has_no_size_for_is_refused_for_want_of_liquidity() {
    // The reason follows the kind, whatever the time in force the market order carries.
    for time_in_force in [
        TimeInForce::ImmediateOrCancel,
        TimeInForce::FillOrKill,
        gtc(),
    ] {
        let mut request = buy_request("1", None);
        request.state.time_in_force = time_in_force;
        assert_refused(sized("0"), request, OpenRefusal::InsufficientLiquidity);
    }
    // A fill-or-kill market order the book is too thin for trades nothing, and is refused too.
    let mut request = buy_request("1", None);
    request.state.time_in_force = TimeInForce::FillOrKill;
    assert_refused(sized("0.4"), request, OpenRefusal::InsufficientLiquidity);
}

#[test]
fn a_market_order_the_price_band_stops_is_refused_for_want_of_liquidity() {
    let config = spot_config("10", "10000", FeeModelConfig::default())
        .with_immediate_remainder(ImmediateRemainder::RefusedWhenUnfilled);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    let snapshot = book("99", "101");
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(snapshot),
                time(1)
            )
            .is_empty()
    );
    // The band tops out at 100, and the 101 offer is beyond it.
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(snapshot)
                    .with_fresh(false)
                    .with_band(Some(VenuePriceBand::new(Some(d("100")), Some(d("98"))))),
                time(2)
            )
            .is_empty()
    );

    let outcome = venue.open_order(buy_request("1", None));

    assert_eq!(refusal_of(&outcome), OpenRefusal::InsufficientLiquidity);
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
}

/// What the order filled stays filled: only the part that could not trade is ended, as
/// [`ImmediateRemainder::Cancelled`] ends it, with no reason.
#[test]
fn an_order_the_book_fills_in_part_keeps_its_fill_and_has_the_rest_cancelled_without_a_reason() {
    for request in [
        limit_request(
            "ioc",
            Side::Buy,
            "1",
            "48000",
            TimeInForce::ImmediateOrCancel,
        ),
        buy_request("1", None),
    ] {
        let run = arrival(
            ImmediateRemainder::RefusedWhenUnfilled,
            sized("0.4"),
            request,
        );
        assert_eq!(
            run.ended,
            Ending::Cancelled {
                filled: Some(d("0.4")),
                reason: None
            }
        );
        assert_eq!(
            run.events.len(),
            3,
            "both balances and the trade: {:?}",
            run.events
        );
        assert_eq!(trade_of(&run.events[2]).quantity, d("0.4"));
        assert!(run.ledger_agrees());
        assert!(run.venue.orders_open(&[]).unwrap().is_empty());
    }
}

#[test]
fn an_order_the_book_fills_whole_is_filled_under_refused_when_unfilled() {
    for request in [
        buy_request("0.4", None),
        limit_request(
            "ioc",
            Side::Buy,
            "0.4",
            "48000",
            TimeInForce::ImmediateOrCancel,
        ),
        limit_request("fok", Side::Buy, "0.4", "48000", TimeInForce::FillOrKill),
    ] {
        let run = arrival(
            ImmediateRemainder::RefusedWhenUnfilled,
            sized("0.4"),
            request,
        );
        assert!(
            matches!(run.ended, Ending::Other(ref state) if state.contains("FullyFilled")),
            "{:?}",
            run.ended
        );
    }
}

/// An order the venue held was acknowledged, so it cannot be refused when it is released: one that
/// then trades nothing is ended as [`ImmediateRemainder::Cancelled`] ends it.
#[test]
fn a_held_order_that_trades_nothing_at_its_release_is_cancelled_not_refused() {
    let cases = [
        (TimeInForce::ImmediateOrCancel, sized("0")),
        (TimeInForce::FillOrKill, sized("0.4")),
        (TimeInForce::ImmediateOrCancel, sized("0.4")),
    ];
    for (time_in_force, depth) in cases {
        let refused = released_by_a_bar(
            ImmediateRemainder::RefusedWhenUnfilled,
            time_in_force,
            depth,
        );
        let cancelled = released_by_a_bar(ImmediateRemainder::Cancelled, time_in_force, depth);
        assert!(
            matches!(refused.ended, Ending::Cancelled { reason: None, .. }),
            "{time_in_force:?}: {:?}",
            refused.ended
        );
        assert_eq!(refused.ended, cancelled.ended, "{time_in_force:?}");
        assert_eq!(
            format!("{:?}", refused.events),
            format!("{:?}", cancelled.events),
            "{time_in_force:?}"
        );
        assert!(refused.ledger_agrees());
    }
}

#[test]
fn a_held_immediate_order_an_idle_bar_drops_is_cancelled_not_refused() {
    for time_in_force in [TimeInForce::ImmediateOrCancel, TimeInForce::FillOrKill] {
        let mut venue = holding(ImmediateRemainder::RefusedWhenUnfilled, "10000", true);
        let _ = venue.open_order(market_order("held", Side::Buy, "1", time_in_force));
        let events = idle_bar(&mut venue);
        let run = Run::held(venue, events, "held");
        assert_eq!(
            run.ended,
            Ending::Cancelled {
                filled: Some(Decimal::ZERO),
                reason: None
            },
            "{time_in_force:?}"
        );
        assert!(run.ledger_agrees());
    }
}
