//! The paged fault path must trust the same CAs as the store.
//!
//! The store's client reads the platform trust store, so `SSL_CERT_FILE` can
//! add a private CA. The fault path signs and sends its own requests. When it
//! trusted only the public web roots, a cell behind a private-CA endpoint
//! listed, planned and mapped, and then failed its first page read with
//! "disk I/O error" on every activation.
//!
//! One test in its own binary: it sets a process-wide environment variable,
//! and the roots are loaded once per process.
#![cfg(feature = "s3")]

use celld_ltx::{FileInfo, ObjectStoreClient, ObjectStoreConfig, TXID};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

const OBJECT: &[u8] = b"0123456789abcdef";

struct Authority {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

fn authority() -> Authority {
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let pem = params.self_signed(&key).unwrap().pem();
    Authority {
        pem,
        issuer: Issuer::new(params, key),
    }
}

/// Serves `OBJECT` ranges over TLS with a certificate for 127.0.0.1.
fn serve(authority: &Authority) -> String {
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .signed_by(&key, &authority.issuer)
        .unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
    let config = Arc::new(config);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let connection = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut tls = rustls::StreamOwned::new(connection, socket.unwrap());
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match tls.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => request.extend_from_slice(&chunk[..n]),
                }
            }
            let request = String::from_utf8_lossy(&request).to_lowercase();
            let Some(range) = request.split("range: bytes=").nth(1) else {
                continue;
            };
            let (first, last) = range.lines().next().unwrap().split_once('-').unwrap();
            let body = &OBJECT[first.parse().unwrap()..=last.trim().parse().unwrap()];
            let head = format!(
                "HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = tls.write_all(head.as_bytes());
            let _ = tls.write_all(body);
            let _ = tls.flush();
        }
    });
    endpoint
}

fn read(endpoint: String) -> celld_ltx::Result<Vec<u8>> {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let client = ObjectStoreClient::new(ObjectStoreConfig {
        bucket: "bucket".into(),
        path: "cells/Example:1/ltx/e1".into(),
        region: "auto".into(),
        endpoint,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        force_path_style: true,
        ..Default::default()
    });
    let reader = runtime.block_on(client.blocking_range_reader())?;
    let info = FileInfo {
        level: 0,
        min_txid: TXID(1),
        max_txid: TXID(1),
        pre_apply_checksum: Default::default(),
        post_apply_checksum: Default::default(),
        size: OBJECT.len() as i64,
        created_at: None,
    };
    reader.read_range(&info, 4, 8)
}

#[test]
fn faults_trust_the_platform_roots_and_nothing_else() {
    let trusted = authority();
    let mut bundle = tempfile::NamedTempFile::new().unwrap();
    bundle.write_all(trusted.pem.as_bytes()).unwrap();
    std::env::set_var("SSL_CERT_FILE", bundle.path());

    assert_eq!(read(serve(&trusted)).unwrap(), &OBJECT[4..12]);

    // Reading the platform roots must not turn verification off.
    let error = read(serve(&authority())).unwrap_err().to_string();
    assert!(error.contains("certificate"), "unexpected error: {error}");
}
