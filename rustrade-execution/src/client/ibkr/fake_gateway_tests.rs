//! A stand-in IB Gateway for tests of the client's own requests: enough of the TWS wire protocol,
//! hand-encoded, to connect and to answer the account reads.

use super::*;
use rust_decimal_macros::dec;
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

/// Added to the message ID of every protobuf frame.
const PROTOBUF: u32 = 200;

/// A protobuf message's fields, by tag. Only the two wire types these requests use.
#[derive(Debug, Default)]
struct Fields {
    ints: Vec<(u64, u64)>,
    texts: Vec<(u64, String)>,
}

impl Fields {
    fn parse(mut body: &[u8]) -> Self {
        fn varint(body: &mut &[u8]) -> u64 {
            let (mut value, mut shift) = (0, 0);
            loop {
                let (&byte, rest) = body.split_first().unwrap();
                *body = rest;
                value |= u64::from(byte & 0x7f) << shift;
                if byte < 0x80 {
                    return value;
                }
                shift += 7;
            }
        }
        let mut fields = Self::default();
        while !body.is_empty() {
            let key = varint(&mut body);
            let value = varint(&mut body);
            match key & 7 {
                0 => fields.ints.push((key >> 3, value)),
                2 => {
                    let (text, rest) = body.split_at(usize::try_from(value).unwrap());
                    body = rest;
                    let text = String::from_utf8(text.to_vec()).unwrap();
                    fields.texts.push((key >> 3, text));
                }
                wire => panic!("wire type {wire}"),
            }
        }
        fields
    }

    fn int(&self, tag: u64) -> Option<u64> {
        self.ints.iter().find(|(t, _)| *t == tag).map(|(_, v)| *v)
    }

    fn text(&self, tag: u64) -> Option<&str> {
        self.texts
            .iter()
            .find(|(t, _)| *t == tag)
            .map(|(_, v)| v.as_str())
    }
}

/// Encoder for a protobuf message whose values are all shorter than 128 bytes.
#[derive(Default)]
struct Message(Vec<u8>);

impl Message {
    fn int(mut self, tag: u8, mut value: u64) -> Self {
        self.0.push(tag << 3);
        while value > 0x7f {
            self.0.push(u8::try_from(value & 0x7f).unwrap() | 0x80);
            value >>= 7;
        }
        self.0.push(u8::try_from(value).unwrap());
        self
    }

    fn text(mut self, tag: u8, value: &str) -> Self {
        self.0.push(tag << 3 | 2);
        let length = u8::try_from(value.len()).unwrap();
        assert!(length < 0x80);
        self.0.push(length);
        self.0.extend_from_slice(value.as_bytes());
        self
    }
}

/// What the client asked for.
#[derive(Debug, Default)]
struct Asked {
    /// Requests for the login's accounts.
    account_lists: usize,
    /// Account summary requests, which IB answers twice per connection.
    summaries: usize,
    /// Each account updates request: its account, and whether it is ledger-only.
    updates: Vec<(Option<String>, bool)>,
    /// IDs of the account updates requests not cancelled yet.
    live_updates: HashSet<u64>,
}

/// A gateway for a login that manages `DU1` and `DU2`, serving every connection until it is
/// [cut](Self::cut) or the test process ends.
struct FakeGateway {
    port: u16,
    asked: Arc<Mutex<Asked>>,
    /// The connections served, or `None` once cut.
    served: Arc<Mutex<Option<Vec<TcpStream>>>>,
}

impl FakeGateway {
    const ACCOUNTS: &str = "DU1,DU2";

    fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let asked = Arc::new(Mutex::new(Asked::default()));
        let served = Arc::new(Mutex::new(Some(Vec::new())));
        let (shared, connections) = (Arc::clone(&asked), Arc::clone(&served));
        thread::spawn(move || {
            for stream in listener.incoming() {
                let stream = stream.unwrap();
                // Once cut, a new connection is closed before the handshake.
                let Some(connections) = &mut *connections.lock() else {
                    continue;
                };
                connections.push(stream.try_clone().unwrap());
                let asked = Arc::clone(&shared);
                // Ends with an error when the client hangs up.
                thread::spawn(move || Self::serve(stream, &asked));
            }
        });
        Self {
            port,
            asked,
            served,
        }
    }

    /// Drop every connection, and let no reconnect succeed.
    fn cut(&self) {
        for stream in self.served.lock().take().unwrap() {
            stream.shutdown(Shutdown::Both).unwrap();
        }
    }

    fn frame(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
        let mut length = [0; 4];
        stream.read_exact(&mut length)?;
        let mut frame = vec![0; u32::from_be_bytes(length) as usize];
        stream.read_exact(&mut frame)?;
        Ok(frame)
    }

    fn serve(mut stream: TcpStream, asked: &Mutex<Asked>) -> io::Result<()> {
        let mut magic = [0; 4];
        stream.read_exact(&mut magic)?;
        assert_eq!(&magic, b"API\0");
        Self::frame(&mut stream)?; // The versions the client speaks.
        let ack = b"226\x0020261223 07:00:00 EST\0";
        stream.write_all(&u32::try_from(ack.len()).unwrap().to_be_bytes())?;
        stream.write_all(ack)?;

        loop {
            let frame = Self::frame(&mut stream)?;
            let (id, body) = frame.split_at(4);
            let id = u32::from_be_bytes(id.try_into().unwrap()) - PROTOBUF;
            let fields = Fields::parse(body);
            let mut send = |id: u32, message: Message| {
                let mut frame = u32::try_from(message.0.len() + 4)
                    .unwrap()
                    .to_be_bytes()
                    .to_vec();
                frame.extend_from_slice(&(id + PROTOBUF).to_be_bytes());
                frame.extend_from_slice(&message.0);
                stream.write_all(&frame)
            };
            let request = fields.int(1).unwrap_or_default();
            match id {
                // Start API: the next order ID, then the accounts.
                71 => {
                    send(9, Message::default().int(1, 1))?;
                    send(15, Message::default().text(1, Self::ACCOUNTS))?;
                }
                // Managed accounts.
                17 => {
                    asked.lock().account_lists += 1;
                    send(15, Message::default().text(1, Self::ACCOUNTS))?;
                }
                // All open orders: none.
                16 => send(53, Message::default())?,
                // Positions of an account: none.
                74 => send(72, Message::default().int(1, request))?,
                // Account summary. IB refuses the third on a connection, cancelled or not.
                62 => {
                    asked.lock().summaries += 1;
                    let refusal = Message::default().int(1, request).int(3, 322);
                    send(
                        4,
                        refusal.text(4, "Maximum number of account summary requests"),
                    )?;
                }
                // Account updates of an account.
                76 => {
                    let account = fields.text(2).map(str::to_owned);
                    let ledger_only = fields.int(4) == Some(1);
                    {
                        let mut asked = asked.lock();
                        asked.updates.push((account.clone(), ledger_only));
                        asked.live_updates.insert(request);
                    }
                    let account = account.unwrap_or_default();
                    let mut rows = vec![
                        ("TotalCashBalance", "1000", "USD"),
                        ("AccruedCash", "3", "USD"),
                        ("ExchangeRate", "1", "USD"),
                        ("TotalCashBalance", "50", "EUR"),
                        ("ExchangeRate", "2", "EUR"),
                        ("TotalCashBalance", "1100", "BASE"),
                    ];
                    if !ledger_only {
                        rows.push(("AccruedCash", "77", "USD"));
                        rows.push(("AvailableFunds", "500", "USD"));
                    }
                    for (key, value, currency) in rows {
                        let row = Message::default().int(1, request).text(2, &account);
                        let row = row.text(4, key).text(5, value).text(6, currency);
                        send(73, row)?;
                    }
                    send(74, Message::default().int(1, request))?;
                }
                // Cancel of account updates.
                77 => {
                    asked.lock().live_updates.remove(&request);
                }
                // Other cancels, and requests these tests make no use of.
                _ => {}
            }
        }
    }

    async fn connect(&self) -> IbkrClient {
        let config = IbkrConfig::new("127.0.0.1", self.port, 1, "");
        tokio::task::spawn_blocking(move || IbkrClient::connect_sync(config).unwrap())
            .await
            .unwrap()
    }
}

/// Balances can be read any number of times on a connection, alone or in a snapshot, and no read
/// leaves a request live behind it.
#[tokio::test]
async fn balances_are_read_repeatedly_on_one_connection() {
    let gateway = FakeGateway::start();
    let client = gateway.connect().await;

    for n in 0..4 {
        let balances = client.fetch_balances(&[]).await.unwrap();
        let read: Vec<_> = balances
            .iter()
            .map(|b| (b.asset.as_ref(), b.balance.total, b.balance.free))
            .collect();
        assert_eq!(
            read,
            [
                ("EUR", dec!(100), dec!(100)),
                ("USD", dec!(2000), dec!(1000))
            ],
            "read {n}"
        );
    }
    let usd = AssetNameExchange::from("USD");
    let only_usd = client
        .fetch_balances(std::slice::from_ref(&usd))
        .await
        .unwrap();
    assert_eq!(only_usd.len(), 1, "{only_usd:?}");
    assert_eq!(only_usd[0].asset, usd);
    assert_eq!(only_usd[0].balance.accrued, Some(dec!(6)));

    gateway.asked.lock().account_lists = 0;
    let snapshot = client.account_snapshot(&[], &[]).await.unwrap();
    assert_eq!(snapshot.balances.len(), 2, "{:?}", snapshot.balances);

    // The cancel of the last request may still be on its way.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gateway.asked.lock().live_updates.is_empty() {
        assert!(Instant::now() < deadline, "{:?}", gateway.asked.lock());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let asked = gateway.asked.lock();
    assert_eq!(asked.account_lists, 1, "one list serves the whole snapshot");
    assert_eq!(asked.summaries, 0);
    // Six reads, each of both listings of both accounts, and nothing else.
    let one_read = [("DU1", true), ("DU1", false), ("DU2", true), ("DU2", false)];
    let expected: Vec<_> = (0..6)
        .flat_map(|_| one_read)
        .map(|(account, ledger_only)| (Some(account.to_owned()), ledger_only))
        .collect();
    assert_eq!(asked.updates, expected);
}

/// A client that has shut down says so at once, and that a retry cannot help.
#[tokio::test]
async fn balances_on_a_client_that_has_shut_down_fail_at_once() {
    let gateway = FakeGateway::start();
    let client = gateway.connect().await;
    client.disconnect();

    let started = Instant::now();
    for result in [
        client.fetch_balances(&[]).await.map(|_| ()),
        client.account_snapshot(&[], &[]).await.map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(UnindexedClientError::Internal(_))),
            "{result:?}"
        );
    }
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(gateway.asked.lock().account_lists, 0);
}

/// While `ibapi` reconnects after a dropped connection, the reads fail at once, as transient.
/// `ibapi` would hold a request for the login's accounts until the reconnect ends, or for 30 s.
#[tokio::test]
async fn balances_during_a_reconnect_fail_at_once_as_transient() {
    let gateway = FakeGateway::start();
    let client = gateway.connect().await;
    gateway.cut();
    let deadline = Instant::now() + Duration::from_secs(10);
    while client.client.is_connected() {
        assert!(Instant::now() < deadline, "the client did not see the drop");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for read in ["fetch_balances", "account_snapshot"] {
        let started = Instant::now();
        let result = match read {
            "fetch_balances" => client.fetch_balances(&[]).await.map(|_| ()),
            _ => client.account_snapshot(&[], &[]).await.map(|_| ()),
        };
        assert!(
            matches!(
                result,
                Err(UnindexedClientError::Connectivity(
                    ConnectivityError::Socket(_)
                ))
            ),
            "{read}: {result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5), "{read}");
    }
    client.disconnect();
}
