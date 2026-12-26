//! IBKR paper flat check: fails when the paper account has an open order or a position.
//!
//! The IBKR paper workflow runs it after the live tests, so an order or position a test left
//! behind fails that run instead of poisoning the next one. It reads IB's own listings through
//! ibapi, not through the client under test.
//!
//! The workflow's log is public, so it names only the symbols involved: no account id, quantity,
//! price or balance.
//!
//! # Running
//!
//! Needs IB Gateway or TWS logged in to a **paper** account, on `127.0.0.1:$IBKR_PORT` (default
//! 4002, the Gateway's paper port). It places nothing.
//!
//! ```bash
//! cargo test -p rustrade-execution --features ibkr --test ibkr_paper_flat -- --ignored
//! ```
#![cfg(feature = "ibkr")]
#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test: panics are the correct failure mode

use ibapi::{accounts::PositionUpdate, client::blocking::Client, orders::Orders};
use std::{collections::BTreeSet, time::Duration};

/// How long to wait for each listing's next message. A listing is complete only when IB sends its
/// end marker; one that stalls past this fails the check, since a cut-off listing could hide a
/// leftover.
const LISTING_TIMEOUT: Duration = Duration::from_secs(5);

/// Away from the execution tests' client ids (200 upwards by default).
const CLIENT_ID: i32 = 990;

fn address() -> String {
    let port: u16 = std::env::var("IBKR_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(4002);
    format!("127.0.0.1:{port}")
}

/// The paper account holds no position and has no open order.
///
/// It checks the whole account, not only what the tests placed: a position or order left by any
/// other session on the same paper username fails it too, until someone closes it.
#[test]
#[ignore = "needs IB Gateway logged in to a paper account"]
fn paper_account_is_flat() {
    let client = Client::connect(&address(), CLIENT_ID).expect("connect to IB Gateway");

    let mut positions = BTreeSet::new();
    let mut positions_ended = false;
    for update in client
        .positions()
        .expect("request positions")
        .timeout_iter_data(LISTING_TIMEOUT)
    {
        match update.expect("read positions") {
            PositionUpdate::Position(p) if p.position != 0.0 => {
                positions.insert(p.contract.symbol.to_string());
            }
            PositionUpdate::Position(_) => {}
            PositionUpdate::End => {
                positions_ended = true;
                break;
            }
        }
    }
    assert!(
        positions_ended,
        "the positions listing stalled before its end"
    );

    let mut open_orders = BTreeSet::new();
    let listing = client.all_open_orders().expect("request open orders");
    for item in listing.timeout_iter_data(LISTING_TIMEOUT) {
        match item.expect("read open orders") {
            // An order IB lists in a final state no longer rests; any other state is open,
            // `ApiPending` and unknown states included.
            Orders::OpenOrder(d) if !d.order_state.status.is_terminal() => {
                open_orders.insert(d.contract.symbol.to_string());
            }
            Orders::OpenOrder(_) | Orders::OrderStatus(_) => {}
        }
    }
    // IB's end marker ends the subscription; a timeout leaves it open.
    assert!(
        listing.is_terminated(),
        "the open orders listing stalled before its end"
    );

    println!(
        "positions in {} symbol(s), open orders in {} symbol(s)",
        positions.len(),
        open_orders.len()
    );
    assert!(
        positions.is_empty() && open_orders.is_empty(),
        "paper account not flat: positions in {positions:?}, open orders in {open_orders:?}"
    );
    println!("FLAT");
}
