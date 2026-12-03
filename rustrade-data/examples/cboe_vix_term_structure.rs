//! The VIX term structure from Cboe: the latest close of each VIX index, then every listed VX
//! futures contract with its expiry and latest settlement.
//!
//! No account or key is needed. Five requests in all, paced one a second.
//!
//! ```bash
//!   cargo run -p rustrade-data --example cboe_vix_term_structure --features cboe
//! ```
//!
//! # ⚠️ Data use: personal, non-commercial only
//! This example's MIT licence covers the code, not the data it retrieves. Cboe's website terms
//! (<https://www.cboe.com/terms/>) allow the data for your personal non-commercial use only.
//! Without Cboe's written consent, do not copy or store it for others, redistribute or
//! republish it, or build a product, service or index from it.

use rustrade_data::exchange::cboe::{CboeClient, CboeIndex, VxStatus};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = CboeClient::new()?;

    for index in [CboeIndex::VIX9D, CboeIndex::VIX, CboeIndex::VIX3M] {
        let history = client.index_history(&index).await?;
        match history.last() {
            Some(day) => println!("{index:<6} {}  close {}", day.date, day.close),
            None => println!("{index:<6} no history"),
        }
    }

    let listed: Vec<_> = client
        .vx_expirations()
        .await?
        .into_iter()
        .filter(|contract| contract.status == VxStatus::Listed)
        .collect();
    for contract in &listed {
        let settle = contract
            .price
            .map_or_else(|| "none yet".to_owned(), |price| price.to_string());
        println!(
            "{:<8} {:?}  expires {}  settle {settle}",
            contract.symbol, contract.kind, contract.expiry
        );
    }
    println!("{} listed VX contracts", listed.len());
    Ok(())
}
