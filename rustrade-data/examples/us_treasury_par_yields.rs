//! Treasury's daily par yield curve for a range of dates.
//!
//! Reads the par yields (constant maturity Treasury rates, in percent) for every business day in
//! the range and prints one line per day. No account or key is needed; the rates are a work of
//! the US federal government.
//!
//! Run it with a start and an end date (both included):
//!
//! ```bash
//!   cargo run -p rustrade-data --example us_treasury_par_yields --features us-treasury -- 2026-11-02 2026-11-30
//! ```

use jiff::civil::Date;
use rustrade_data::exchange::us_treasury::UsTreasuryClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(start), Some(end)) = (args.next(), args.next()) else {
        eprintln!("usage: us_treasury_par_yields <start YYYY-MM-DD> <end YYYY-MM-DD>");
        std::process::exit(2);
    };
    let (start, end): (Date, Date) = (start.parse()?, end.parse()?);

    let client = UsTreasuryClient::new()?;
    let curves = client.par_yield_curve(start..=end).await?;
    for curve in &curves {
        let yields: Vec<String> = curve
            .iter()
            .map(|(tenor, value)| format!("{tenor} {value}"))
            .collect();
        println!("{}  {}", curve.date, yields.join(", "));
    }
    println!("{} business days", curves.len());
    Ok(())
}
