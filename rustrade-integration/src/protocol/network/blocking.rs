//! [`NetworkOptions::connect_tcp_blocking`]: the blocking counterpart of the WebSocket dial, for a
//! client whose transport is a plain `std` socket (a venue gateway spoken to over blocking I/O).

use super::NetworkOptions;
use socket2::{Domain, Socket, Type};
use std::{
    io,
    net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs},
    time::Duration,
};

impl NetworkOptions {
    /// A blocking TCP connection to `host`:`port`, made from the options' local address and
    /// bounded by their connect timeout, with `TCP_NODELAY` on. For a client whose transport is a
    /// `std` socket; an async client dials with
    /// [`connect_with`](crate::protocol::websocket::connect_with) or
    /// [`dial`](crate::protocol::websocket::dial).
    ///
    /// - **Local address**: the socket is bound to it before it connects, and only the host's
    ///   addresses of its family are tried (see [`with_local_address`](Self::with_local_address)).
    /// - **Connect timeout**: bounds each address's TCP connect, the timeout divided between the
    ///   addresses to try, as the async dial does. With none set, a connect waits as long as the
    ///   operating system lets it. Resolving the host is not bounded: `std` offers no bound.
    /// - **TLS**: not applied; the connection is plain TCP, so a client that takes this refuses
    ///   the option with [`ensure_supported`](Self::ensure_supported).
    ///
    /// The host's addresses are tried one after another, in the resolver's order, until one
    /// connects: unlike the async dial, the two address families are not raced. An IPv6 address may
    /// be given in the brackets that `host:port` notation needs (`[::1]`).
    ///
    /// # Blocking
    /// This blocks the calling thread for the DNS lookup and each connect. From async code, call it
    /// inside `tokio::task::spawn_blocking`, or dial with the async functions named above.
    ///
    /// # Errors
    /// An [`io::Error`] when the host does not resolve; when it has no address of the local
    /// address's family ([`io::ErrorKind::NotConnected`]); when an address's share of the connect
    /// timeout ran out ([`io::ErrorKind::TimedOut`]); or when no address accepts the connection,
    /// the last attempt's error. A failure with a local address set names it.
    pub fn connect_tcp_blocking(&self, host: &str, port: u16) -> io::Result<TcpStream> {
        // `host:port` notation brackets an IPv6 address, which the resolver does not take.
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        let resolved = (host, port).to_socket_addrs().map_err(|error| {
            io::Error::new(error.kind(), format!("resolving {host}:{port}: {error}"))
        })?;
        let local = self.local_address();
        let addresses: Vec<SocketAddr> = resolved
            .filter(|address| local.is_none_or(|local| local.is_ipv4() == address.is_ipv4()))
            .collect();
        // What is reported when no address was tried; each failed attempt replaces it.
        let mut last = no_address_of_family(host, local);
        let Some(share) = attempt_timeout(self.connect_timeout(), addresses.len()) else {
            return Err(last);
        };

        for address in addresses {
            match connect_from(address, local, share) {
                Ok(stream) => return Ok(stream),
                Err(error) => last = describe(error, address, local),
            }
        }
        Err(last)
    }
}

/// Each of `addresses` addresses' share of `timeout`: `Some(None)` for no bound, `None` when
/// there is no address to try.
fn attempt_timeout(timeout: Option<Duration>, addresses: usize) -> Option<Option<Duration>> {
    let count = u32::try_from(addresses).ok().filter(|count| *count > 0)?;
    Some(timeout.map(|timeout| timeout / count))
}

/// One connect to `address`, bound to `local` when set, within `timeout` when set.
fn connect_from(
    address: SocketAddr,
    local: Option<IpAddr>,
    timeout: Option<Duration>,
) -> io::Result<TcpStream> {
    // `Socket::connect_timeout` refuses a zero timeout as an invalid argument, and a zero bound
    // leaves no time to connect: fail before opening a socket.
    if timeout.is_some_and(|timeout| timeout.is_zero()) {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the connect timeout leaves no time to connect",
        ));
    }
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, None)?;
    if let Some(local) = local {
        socket.bind(&SocketAddr::new(local, 0).into())?;
    }
    match timeout {
        Some(timeout) => socket.connect_timeout(&address.into(), timeout)?,
        None => socket.connect(&address.into())?,
    }
    let stream = TcpStream::from(socket);
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// `error` naming the address that failed and, when set, the local address.
fn describe(error: io::Error, address: SocketAddr, local: Option<IpAddr>) -> io::Error {
    let from = local.map_or_else(String::new, |local| format!(" (connecting from {local})"));
    io::Error::new(
        error.kind(),
        format!("connecting to {address}: {error}{from}"),
    )
}

/// No address of `host` is of the local address's family, or `host` resolved to none.
fn no_address_of_family(host: &str, local: Option<IpAddr>) -> io::Error {
    let message = match local {
        Some(local) => {
            let family = if local.is_ipv4() { "IPv4" } else { "IPv6" };
            format!(
                "{host} has no {family} address to connect to (connecting from {local}, which \
                 tries only the host's {family} addresses)"
            )
        }
        None => format!("{host} resolved to no address"),
    };
    io::Error::new(io::ErrorKind::NotConnected, message)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report
mod tests {
    use super::*;
    use std::{
        net::{Ipv4Addr, TcpListener},
        thread,
    };

    #[test]
    fn the_timeout_is_divided_between_the_addresses_to_try() {
        let second = Duration::from_secs(1);

        assert_eq!(attempt_timeout(Some(second), 2), Some(Some(second / 2)));
        assert_eq!(attempt_timeout(Some(second), 1), Some(Some(second)));
        assert_eq!(attempt_timeout(None, 3), Some(None));
        assert_eq!(attempt_timeout(Some(second), 0), None);
    }

    #[test]
    fn a_connection_reaches_the_host_with_nodelay_on() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();

        let stream = NetworkOptions::default()
            .with_connect_timeout(Duration::from_secs(5))
            .connect_tcp_blocking("127.0.0.1", port)
            .unwrap();

        assert!(stream.nodelay().unwrap());
        assert_eq!(listener.accept().unwrap().1, stream.local_addr().unwrap());
    }

    /// The loopback address 127.0.0.2, which Linux routes to the loopback interface.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_connection_is_made_from_the_local_address() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let local = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
        let server = thread::spawn(move || listener.accept().unwrap().1);

        let stream = NetworkOptions::default()
            .with_local_address(local)
            .connect_tcp_blocking("127.0.0.1", port)
            .unwrap();
        drop(stream);

        assert_eq!(server.join().unwrap().ip(), local);
    }

    #[test]
    fn a_host_with_no_address_of_the_local_addresss_family_is_refused() {
        let options = NetworkOptions::default().with_local_address(IpAddr::V4(Ipv4Addr::LOCALHOST));

        let error = options.connect_tcp_blocking("::1", 9).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::NotConnected);
        assert!(
            error.to_string().contains("connecting from 127.0.0.1"),
            "{error}"
        );
    }

    #[test]
    fn a_bracketed_ipv6_address_is_dialled() {
        // Port 9 on the IPv6 loopback, which this host may lack: either way the failure is an
        // attempt to connect, not a failed lookup of "[::1]".
        let error = NetworkOptions::default()
            .with_connect_timeout(Duration::from_secs(5))
            .connect_tcp_blocking("[::1]", 9)
            .unwrap_err();

        assert!(
            error.to_string().contains("connecting to [::1]:9"),
            "{error}"
        );
    }

    #[test]
    fn a_host_that_does_not_resolve_is_named_in_the_error() {
        let error = NetworkOptions::default()
            .connect_tcp_blocking("[::1", 9)
            .unwrap_err();

        assert!(error.to_string().contains("resolving [::1:9"), "{error}");
    }

    #[test]
    fn a_refused_connection_names_the_address_and_the_local_address() {
        // A port nothing listens on: bind one, note it, and close it.
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let options = NetworkOptions::default().with_local_address(IpAddr::V4(Ipv4Addr::LOCALHOST));

        let error = options.connect_tcp_blocking("127.0.0.1", port).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let message = error.to_string();
        assert!(
            message.contains(&format!("connecting to 127.0.0.1:{port}")),
            "{message}"
        );
        assert!(message.contains("(connecting from 127.0.0.1)"), "{message}");
    }

    // No test lets a connect time out: that needs an address that never answers, which depends on
    // the host's network. The split of the timeout and the zero bound are tested; the expiry itself
    // is `socket2`'s.
    #[test]
    fn a_zero_connect_timeout_fails_without_connecting() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();

        let error = NetworkOptions::default()
            .with_connect_timeout(Duration::ZERO)
            .connect_tcp_blocking("127.0.0.1", port)
            .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(listener.accept().is_err(), "a connection was made");
    }
}
