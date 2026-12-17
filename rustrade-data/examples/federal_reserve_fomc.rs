//! The FOMC's meetings for a range of years, with each policy statement's release time.
//!
//! Prints one line per meeting: its days, kind, whether projections go with it, whether it is
//! tentative, and when its statement was released (`date only` where the press release states no
//! time, as from 2008 to 2015). No account or key is needed. Source: Board of Governors of the
//! Federal Reserve System.
//!
//! Run it with a first and a last year (both included). It reads one page per year before the
//! current calendar's first year, and one press release per statement, one request a second:
//!
//! ```bash
//!   cargo run -p rustrade-data --example federal_reserve_fomc --features federal-reserve -- 2025 2027
//! ```

use rustrade_data::exchange::federal_reserve::FederalReserveClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(first), Some(last)) = (args.next(), args.next()) else {
        eprintln!("usage: federal_reserve_fomc <first year> <last year>");
        std::process::exit(2);
    };
    let (first, last): (i16, i16) = (first.parse()?, last.parse()?);

    let client = FederalReserveClient::new()?;
    for meeting in client.fomc_meetings(first..=last).await? {
        let released = match &meeting.statement {
            Some(statement) => {
                let release = client.statement_release(statement).await?;
                match release.released_at {
                    Some(instant) => instant.to_string(),
                    None => format!("{} (date only)", release.date),
                }
            }
            None => "no statement".to_owned(),
        };
        println!(
            "{} to {}  {:?}{}{}  {released}",
            meeting.first_day,
            meeting.last_day,
            meeting.kind,
            if meeting.projections {
                ", projections"
            } else {
                ""
            },
            if meeting.tentative { ", tentative" } else { "" },
        );
    }
    Ok(())
}
