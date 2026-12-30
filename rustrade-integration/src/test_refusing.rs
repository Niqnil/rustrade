//! A local address that refuses connections, for tests of a connection that fails.

use std::net::{Ipv4Addr, SocketAddr};
use tokio::net::TcpSocket;

/// A loopback address that refuses every connection for as long as the returned socket lives.
///
/// The socket is bound but never listens, so its port stays taken and Linux refuses a connect to
/// it; another system may leave the connect unanswered instead. A port bound and then released can
/// be taken by a server another test starts meanwhile, which would answer.
pub(crate) fn refusing_addr() -> (TcpSocket, SocketAddr) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let address = socket.local_addr().unwrap();
    (socket, address)
}
