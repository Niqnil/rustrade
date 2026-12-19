//! The default `wss://` TLS uses the process-default rustls `CryptoProvider` when the application
//! installed one. A test binary of its own, because installing a process default is global to the
//! process.

#![allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report

use rustls::crypto::aws_lc_rs;
use rustrade_integration::protocol::websocket::connect;
use std::time::Duration;
use tokio::{io::AsyncReadExt, net::TcpListener};

const TLS13_AES_128_GCM_SHA256: u16 = 0x1301;
const TLS13_AES_256_GCM_SHA384: u16 = 0x1302;

#[tokio::test]
async fn the_default_tls_uses_the_process_default_crypto_provider() {
    // aws-lc-rs's provider cut to one cipher suite, so the ClientHello shows which provider made
    // it: aws-lc-rs's own default, which the connect falls back to, offers several.
    let mut provider = aws_lc_rs::default_provider();
    provider.cipher_suites = vec![aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256];
    provider.install_default().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut hello = vec![0_u8; 4096];
        let read = stream.read(&mut hello).await.unwrap();
        hello.truncate(read);
        hello
    });

    let result = connect(format!("wss://localhost:{port}")).await;

    assert!(result.is_err(), "the endpoint never answers the handshake");
    let hello = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("nothing connected to the endpoint")
        .unwrap();
    let suites = cipher_suites(&hello);
    assert!(suites.contains(&TLS13_AES_128_GCM_SHA256), "{suites:x?}");
    assert!(!suites.contains(&TLS13_AES_256_GCM_SHA384), "{suites:x?}");
}

/// The cipher suites a TLS ClientHello record offers.
fn cipher_suites(hello: &[u8]) -> Vec<u16> {
    assert_eq!(hello[0], 0x16, "not a TLS handshake record");
    // Record header (5 bytes), handshake header (4), legacy version (2), random (32).
    let mut at = 5 + 4 + 2 + 32;
    let session_id = usize::from(hello[at]);
    at += 1 + session_id;
    let length = usize::from(u16::from_be_bytes([hello[at], hello[at + 1]]));
    at += 2;
    (at..at + length)
        .step_by(2)
        .map(|i| u16::from_be_bytes([hello[i], hello[i + 1]]))
        .collect()
}
