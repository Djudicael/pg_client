#![cfg(all(
    not(target_arch = "wasm32"),
    feature = "tokio-transport",
    feature = "tls"
))]

//! In-process TLS regression tests using loopback `TcpListener` + `rustls::ServerConnection`.
//!
//! These tests run without Docker/Podman and exercise the real TLS transport end-to-end:
//! - Writes larger than rustls's 64 KiB `DEFAULT_BUFFER_LIMIT` (1 MiB single `write_all`)
//! - Reads larger than rustls's 4 KiB `READ_SIZE` (1 MiB in large chunks)
//! - Custom CA verification (`SslMode::VerifyFull` with `ca_cert`)
//! - Mutual TLS (`client_cert` + `client_key`)
//! - `Connection::connect` wiring of `ca_cert`, `client_cert`, `client_key`, and `require_auth`

use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig, ServerConnection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use wasi_pg_client::error::PgError;
use wasi_pg_client::transport::{
    negotiate_tls, AsyncTransport, SslMode, TlsConfig, TokioTcpTransport,
};
use wasi_pg_client::{Config, Connection, RequireAuth};

// Self-signed ECDSA P-256 test PKI valid 2020-01-01..2120-01-01.
// Server cert SAN: DNS:localhost, IP:127.0.0.1.
const TEST_CA_CERT_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBlTCCATygAwIBAgIBATAKBggqhkjOPQQDAjAhMR8wHQYDVQQDDBZ3YXNpLXBn
LWNsaWVudC10ZXN0LWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAwMTAxMDAwMDAw
WjAhMR8wHQYDVQQDDBZ3YXNpLXBnLWNsaWVudC10ZXN0LWNhMFkwEwYHKoZIzj0C
AQYIKoZIzj0DAQcDQgAEe40g9vVjiOtR5rJkV2V+i0ZZBRnkP8RtWmsqXw1HWRZp
7e/rw3IDDw/9Ogddv1g7JL3Gki0MzGS5FVHz+dX4CaNjMGEwDwYDVR0TAQH/BAUw
AwEB/zAOBgNVHQ8BAf8EBAMCAQYwHQYDVR0OBBYEFASwbWKz2FKVUjA8slTDeu9b
Jhl6MB8GA1UdIwQYMBaAFASwbWKz2FKVUjA8slTDeu9bJhl6MAoGCCqGSM49BAMC
A0cAMEQCIHa94aS6AcfZd3kRjRo9+QNHWr770oedQ6Cs7h8qXB69AiBRswyvsNKW
4QmQzIecrjGBXqAhss56nE4TH49CJH4tnw==
-----END CERTIFICATE-----
";

const TEST_SERVER_CERT_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBtzCCAVygAwIBAgIBAjAKBggqhkjOPQQDAjAhMR8wHQYDVQQDDBZ3YXNpLXBn
LWNsaWVudC10ZXN0LWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAwMTAxMDAwMDAw
WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNC
AARsvTqAlg9PuuN+VsGp1Ayz2R9ZMz5CgsAukFrAOOmDeJY0O+jTxycCE4dncvfQ
I/QzJhdKp2zALbr4Gi0IoUZlo4GPMIGMMAkGA1UdEwQCMAAwDgYDVR0PAQH/BAQD
AgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGCCWxvY2FsaG9zdIcE
fwAAATAdBgNVHQ4EFgQUel64bIDvPXLwZh8/ou5im2DFTc0wHwYDVR0jBBgwFoAU
BLBtYrPYUpVSMDyyVMN671smGXowCgYIKoZIzj0EAwIDSQAwRgIhAKeEgR/QULE0
3aUazejOg2Y09kYIqYdmaljtEFOjivDCAiEAvEDY/4xgholixgjIP7xZlaB8UYG8
jReRe/SKsl01kKA=
-----END CERTIFICATE-----
";

const TEST_SERVER_KEY_PEM: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTQIU0Nm4CJppfgqa
PRDXAT3qAAziahbPv++zZV+eNZqhRANCAARsvTqAlg9PuuN+VsGp1Ayz2R9ZMz5C
gsAukFrAOOmDeJY0O+jTxycCE4dncvfQI/QzJhdKp2zALbr4Gi0IoUZl
-----END PRIVATE KEY-----
";

const TEST_CLIENT_CERT_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBlzCCAT2gAwIBAgIBAzAKBggqhkjOPQQDAjAhMR8wHQYDVQQDDBZ3YXNpLXBn
LWNsaWVudC10ZXN0LWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAwMTAxMDAwMDAw
WjATMREwDwYDVQQDDAhwb3N0Z3JlczBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IA
BAFN3LkSFaJ+awEDbsGlcswFoV+dQPrM40yjWEYIoRUsfoPZKs8yS63VEf451+EN
hUVEcem/dZx9dBPu502b/vujcjBwMAkGA1UdEwQCMAAwDgYDVR0PAQH/BAQDAgeA
MBMGA1UdJQQMMAoGCCsGAQUFBwMCMB0GA1UdDgQWBBTPv+c1tkrmp6xV9i/sIZkC
qlyNVDAfBgNVHSMEGDAWgBQEsG1is9hSlVIwPLJUw3rvWyYZejAKBggqhkjOPQQD
AgNIADBFAiEAuWnkoR7UJN2/n4Mc/EnLuGYdQ6kL9YGoZw1BrOnZILQCIHfKly+w
PfVsLip13QvjlrrghDKcQ0KoCRry0btpOG3D
-----END CERTIFICATE-----
";

const TEST_CLIENT_KEY_PEM: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgn8Fjh1y+3Ux6+q7w
0AA+0/SJi+Ru3Uh4A1vkMM0Z6Z+hRANCAAQBTdy5EhWifmsBA27BpXLMBaFfnUD6
zONMo1hGCKEVLH6D2SrPMkut1RH+OdfhDYVFRHHpv3WcfXQT7udNm/77
-----END PRIVATE KEY-----
";

fn server_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[cfg(feature = "tls-aws-lc-rs")]
    {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }
    #[cfg(all(not(feature = "tls-aws-lc-rs"), feature = "tls-pure"))]
    {
        Arc::new(rustls_pure::provider())
    }
}

fn build_server_config(require_client_auth: bool) -> Arc<ServerConfig> {
    let provider = server_crypto_provider();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(TEST_SERVER_CERT_PEM)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse server cert");
    let key = PrivateKeyDer::from_pem_slice(TEST_SERVER_KEY_PEM).expect("parse server key");

    let builder = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions");

    let config = if require_client_auth {
        let mut root_store = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(TEST_CA_CERT_PEM) {
            root_store
                .add(cert.expect("parse ca cert"))
                .expect("add ca cert");
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(root_store),
            server_crypto_provider(),
        )
        .build()
        .expect("build client verifier");
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .expect("build mTLS server config")
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .expect("build TLS server config")
    };

    Arc::new(config)
}

async fn accept_pg_ssl_and_handshake(
    stream: &mut TcpStream,
    server_config: Arc<ServerConfig>,
) -> std::io::Result<ServerConnection> {
    // 1. Read PostgreSQL 8-byte SSLRequest and answer 'S'.
    let mut ssl_req = [0u8; 8];
    stream.read_exact(&mut ssl_req).await?;
    assert_eq!(ssl_req, [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]);
    stream.write_all(b"S").await?;
    stream.flush().await?;

    // 2. Drive rustls ServerConnection handshake.
    let mut conn = ServerConnection::new(server_config).expect("create ServerConnection");
    let mut net_buf = [0u8; 16 * 1024];
    let mut out_buf = Vec::new();
    while conn.is_handshaking() {
        while conn.wants_write() {
            out_buf.clear();
            conn.write_tls(&mut out_buf)?;
            if !out_buf.is_empty() {
                stream.write_all(&out_buf).await?;
            }
        }
        stream.flush().await?;
        if conn.wants_read() {
            let n = stream.read(&mut net_buf).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "EOF during server TLS handshake",
                ));
            }
            let mut slice = &net_buf[..n];
            while !slice.is_empty() {
                let consumed = conn.read_tls(&mut slice)?;
                if consumed == 0 {
                    break;
                }
                conn.process_new_packets()
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            }
        }
    }
    while conn.wants_write() {
        out_buf.clear();
        conn.write_tls(&mut out_buf)?;
        if !out_buf.is_empty() {
            stream.write_all(&out_buf).await?;
        }
    }
    stream.flush().await?;
    Ok(conn)
}

async fn server_tls_read_exact(
    stream: &mut TcpStream,
    conn: &mut ServerConnection,
    len: usize,
) -> std::io::Result<Vec<u8>> {
    let mut plaintext = Vec::with_capacity(len);
    let mut plain_chunk = [0u8; 16 * 1024];
    let mut net_buf = [0u8; 32 * 1024];
    let mut out_buf = Vec::new();

    while plaintext.len() < len {
        let want = (len - plaintext.len()).min(plain_chunk.len());
        match conn.reader().read(&mut plain_chunk[..want]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "TLS EOF",
                ));
            }
            Ok(n) => {
                plaintext.extend_from_slice(&plain_chunk[..n]);
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }

        // Flush any pending TLS control records (e.g. NewSessionTicket)
        while conn.wants_write() {
            out_buf.clear();
            conn.write_tls(&mut out_buf)?;
            if !out_buf.is_empty() {
                stream.write_all(&out_buf).await?;
            }
        }

        let n = stream.read(&mut net_buf).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "TCP EOF",
            ));
        }
        let mut slice = &net_buf[..n];
        while !slice.is_empty() {
            let consumed = conn.read_tls(&mut slice)?;
            if consumed == 0 {
                break;
            }
            conn.process_new_packets()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            while plaintext.len() < len {
                let want = (len - plaintext.len()).min(plain_chunk.len());
                match conn.reader().read(&mut plain_chunk[..want]) {
                    Ok(0) => break,
                    Ok(m) => plaintext.extend_from_slice(&plain_chunk[..m]),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e),
                }
            }
        }
    }
    Ok(plaintext)
}

async fn server_tls_write_all(
    stream: &mut TcpStream,
    conn: &mut ServerConnection,
    data: &[u8],
) -> std::io::Result<()> {
    let mut offset = 0;
    let mut out_buf = Vec::new();
    while offset < data.len() {
        let written = conn.writer().write(&data[offset..])?;
        offset += written;
        while conn.wants_write() {
            out_buf.clear();
            conn.write_tls(&mut out_buf)?;
            if !out_buf.is_empty() {
                stream.write_all(&out_buf).await?;
            }
        }
    }
    stream.flush().await?;
    Ok(())
}

#[tokio::test]
async fn test_tls_large_bidirectional_transfer_over_1mib() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let server_config = build_server_config(false);

    // 1 MiB payloads (well above rustls's 64 KiB write buffer cap and 4 KiB read slice size)
    let payload_len = 1_048_576usize;
    let client_payload: Vec<u8> = (0..payload_len)
        .map(|i| ((i * 31 + 17) & 0xFF) as u8)
        .collect();
    let server_payload: Vec<u8> = (0..payload_len)
        .map(|i| ((i * 73 + 5) & 0xFF) as u8)
        .collect();

    let expected_from_client = client_payload.clone();
    let to_send_from_server = server_payload.clone();

    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut conn = accept_pg_ssl_and_handshake(&mut stream, server_config)
            .await
            .expect("server TLS handshake");

        let received = server_tls_read_exact(&mut stream, &mut conn, expected_from_client.len())
            .await
            .expect("server read 1 MiB");
        assert_eq!(received.len(), expected_from_client.len());
        assert_eq!(received, expected_from_client);

        server_tls_write_all(&mut stream, &mut conn, &to_send_from_server)
            .await
            .expect("server write 1 MiB");
    });

    timeout(Duration::from_secs(10), async {
        let tcp = TokioTcpTransport::connect("127.0.0.1", addr.port())
            .await
            .expect("tcp connect");
        let tls_config = TlsConfig::new(SslMode::VerifyFull, "localhost")
            .ca_cert(TEST_CA_CERT_PEM.to_vec())
            .accept_invalid_certs(false);

        let mut transport = negotiate_tls(tcp, &tls_config)
            .await
            .expect("client TLS handshake with custom CA");
        assert!(transport.is_tls());
        let info = transport.tls_info().expect("tls_info");
        assert!(
            info.peer_certificate.is_some(),
            "peer certificate DER should be captured for channel binding"
        );
        let cb = transport
            .tls_server_end_point()
            .expect("tls-server-end-point channel binding");
        assert_eq!(cb.len(), 32, "ECDSA-SHA256 cert binding should be SHA-256");

        // Single 1 MiB write_all exercises rustls buffer draining inside write_all.
        transport
            .write_all(&client_payload)
            .await
            .expect("client write_all 1 MiB");
        transport.flush().await.expect("client flush");

        // Read 1 MiB back; exercises draining full ciphertext buffer past 4 KiB READ_SIZE.
        let mut received = vec![0u8; payload_len];
        transport
            .read_exact(&mut received)
            .await
            .expect("client read_exact 1 MiB");
        assert_eq!(received, server_payload);
    })
    .await
    .expect("1 MiB bidirectional TLS test must not spin or hang");

    server_task.await.expect("server task panicked");
}

#[tokio::test]
async fn test_tls_custom_ca_rejected_when_missing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let server_config = build_server_config(false);

    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let _ = accept_pg_ssl_and_handshake(&mut stream, server_config).await;
    });

    let tcp = TokioTcpTransport::connect("127.0.0.1", addr.port())
        .await
        .expect("tcp connect");
    let tls_config = TlsConfig::new(SslMode::VerifyFull, "localhost").accept_invalid_certs(false);

    let res = negotiate_tls(tcp, &tls_config).await;
    assert!(
        res.is_err(),
        "VerifyFull without custom CA must reject private CA cert"
    );

    let _ = server_task.await;
}

#[tokio::test]
async fn test_tls_mtls_client_cert_and_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let server_config = build_server_config(true);

    let server_task = tokio::spawn(async move {
        // 1. First client presents valid client cert -> succeeds
        {
            let (mut stream, _) = listener.accept().await.expect("accept 1");
            let mut conn = accept_pg_ssl_and_handshake(&mut stream, Arc::clone(&server_config))
                .await
                .expect("mTLS handshake 1 should succeed");
            let msg = server_tls_read_exact(&mut stream, &mut conn, 4)
                .await
                .expect("read ping");
            assert_eq!(&msg, b"ping");
            server_tls_write_all(&mut stream, &mut conn, b"pong")
                .await
                .expect("write pong");
        }
        // 2. Second client omits client cert -> fails
        {
            let (mut stream, _) = listener.accept().await.expect("accept 2");
            let res = accept_pg_ssl_and_handshake(&mut stream, server_config).await;
            assert!(
                res.is_err(),
                "server must reject client without certificate"
            );
        }
    });

    // 1. Valid mTLS client
    {
        let tcp = TokioTcpTransport::connect("127.0.0.1", addr.port())
            .await
            .expect("tcp connect 1");
        let tls_config = TlsConfig::new(SslMode::VerifyFull, "localhost")
            .ca_cert(TEST_CA_CERT_PEM.to_vec())
            .client_cert(TEST_CLIENT_CERT_PEM.to_vec())
            .client_key(TEST_CLIENT_KEY_PEM.to_vec());

        let mut transport = negotiate_tls(tcp, &tls_config)
            .await
            .expect("mTLS handshake should succeed");
        transport.write_all(b"ping").await.expect("write ping");
        transport.flush().await.expect("flush ping");
        let mut pong = [0u8; 4];
        transport.read_exact(&mut pong).await.expect("read pong");
        assert_eq!(&pong, b"pong");
    }

    // 2. Client missing client cert/key
    {
        let tcp = TokioTcpTransport::connect("127.0.0.1", addr.port())
            .await
            .expect("tcp connect 2");
        let tls_config =
            TlsConfig::new(SslMode::VerifyFull, "localhost").ca_cert(TEST_CA_CERT_PEM.to_vec());

        // TLS 1.3 delivers the server's certificate_required alert either during
        // handshake or on the first read after handshake.
        match negotiate_tls(tcp, &tls_config).await {
            Err(_) => {}
            Ok(mut transport) => {
                let mut buf = [0u8; 4];
                assert!(
                    transport.read(&mut buf).await.is_err(),
                    "mTLS server must reject connection without client cert"
                );
            }
        }
    }

    server_task.await.expect("server task panicked");
}

#[tokio::test]
async fn test_connection_connect_uses_custom_ca_and_enforces_require_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let server_config = build_server_config(false);

    // Mock PostgreSQL server that accepts TLS and responds with immediate AuthenticationOk.
    let server_task = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut conn = accept_pg_ssl_and_handshake(&mut stream, Arc::clone(&server_config))
                .await
                .expect("handshake");

            // Read 4-byte startup length, then the rest of StartupMessage.
            let len_bytes = server_tls_read_exact(&mut stream, &mut conn, 4)
                .await
                .expect("read startup len");
            let total_len =
                u32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]])
                    as usize;
            let _body = server_tls_read_exact(&mut stream, &mut conn, total_len - 4)
                .await
                .expect("read startup body");

            // Send AuthenticationOk ('R', len=8, code=0) + ReadyForQuery ('Z', len=5, 'I')
            let mut reply = Vec::new();
            reply.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
            reply.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
            let _ = server_tls_write_all(&mut stream, &mut conn, &reply).await;
        }
    });

    // 1. Config::ca_cert reaches apply_tls and verifies IP SAN 127.0.0.1 under VerifyFull.
    let config_ok = Config::new()
        .host("127.0.0.1")
        .port(addr.port())
        .user("postgres")
        .database("test")
        .ssl_mode(SslMode::VerifyFull)
        .ca_cert(TEST_CA_CERT_PEM.to_vec())
        .require_auth(RequireAuth::Any);
    let conn = Connection::connect(&config_ok)
        .await
        .expect("Connection::connect should succeed with custom CA");
    assert!(conn.is_idle());
    drop(conn);

    // 2. Same server with require_auth(true) rejects unauthenticated AuthenticationOk.
    let config_strict = Config::new()
        .host("127.0.0.1")
        .port(addr.port())
        .user("postgres")
        .database("test")
        .ssl_mode(SslMode::VerifyFull)
        .ca_cert(TEST_CA_CERT_PEM.to_vec())
        .require_auth(RequireAuth::ScramSha256);
    let err = match Connection::connect(&config_strict).await {
        Ok(_) => panic!("require_auth(ScramSha256) must reject immediate AuthenticationOk"),
        Err(e) => e,
    };
    assert!(
        matches!(&err, PgError::Auth(msg) if msg.contains("require_auth")),
        "expected PgError::Auth mentioning require_auth, got: {err:?}"
    );

    server_task.await.expect("server task panicked");
}
