// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Process-isolated TLS regression tests for GDCH custom CA certificate pinning.
//!
//! Kept in a separate integration test binary so mutating `SSL_CERT_FILE` cannot
//! interfere with unrelated unit tests running in parallel.

#![cfg(all(feature = "gdch", feature = "default-rustls-provider"))]

#[cfg(test)]
mod tests {
    use google_cloud_auth::credentials::gdch;
    use google_cloud_gax::retry_policy::NeverRetry;
    use p256::pkcs8::LineEnding;
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use serde_json::json;
    use serial_test::serial;
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, LazyLock};
    use std::time::Duration;

    type TestResult = anyhow::Result<()>;

    // Self-signed ECDSA P-256 test CA ("CN=Test CA A", valid 2025-2060).
    const TEST_CA_A_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkDCCATWgAwIBAgIUdXK7Jel4K2vpxKPbD/7UJl/okaswCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJVGVzdCBDQSBBMCAXDTI1MDEwMTAwMDAwMFoYDzIwNjAwMTAx
MDAwMDAwWjAUMRIwEAYDVQQDDAlUZXN0IENBIEEwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAT7qbHdu3L21bSMJOykq68jmwXj1FT+1GrY2XP7toznK0s+CbueKwPi
HcuB9LilNkRtQ7jbHk3/QP/+gEk6zfDSo2MwYTAdBgNVHQ4EFgQUWFUiwrxNdaAD
ljzRjgyKCgDIlokwHwYDVR0jBBgwFoAUWFUiwrxNdaADljzRjgyKCgDIlokwDwYD
VR0TAQH/BAUwAwEB/zAOBgNVHQ8BAf8EBAMCAQYwCgYIKoZIzj0EAwIDSQAwRgIh
ANXXIhDHZzeLgHrZC8OQnBGBQytSWAro2tlNs31OqO4sAiEAjxO2abHKkJ6YOeSn
sW0UcPAZuqGmKsmxvPgRjCCp30Q=
-----END CERTIFICATE-----
";

    // ECDSA P-256 server cert signed by Test CA A ("CN=localhost",
    // SAN=DNS:localhost,IP:127.0.0.1, valid 2025-2060).
    const TEST_SERVER_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBvjCCAWWgAwIBAgIUNz8oWm5tutCAhBpG3ISyJviX5M4wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJVGVzdCBDQSBBMCAXDTI1MDEwMTAwMDAwMFoYDzIwNjAwMTAx
MDAwMDAwWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAScLTMeLd7TDc15LFVoKnJuXRB3C6W5rSaQFvI4hVfLmyzzE9BU48h+
XYKw9Q1ArNJOQ6aJ33MKGJRhxbxAOaL5o4GSMIGPMAwGA1UdEwEB/wQCMAAwDgYD
VR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGCCWxv
Y2FsaG9zdIcEfwAAATAdBgNVHQ4EFgQUPZURW5Yf3FJH9bmVWZEoWquOGVkwHwYD
VR0jBBgwFoAUWFUiwrxNdaADljzRjgyKCgDIlokwCgYIKoZIzj0EAwIDRwAwRAIg
XpB/a8RqI7P/erfliPfsyxyvffrQjMYdHh6iZMSC7TkCIF115uYUVItDSOI09Mtb
5385hoWnoRISFac5jSbbK8mR
-----END CERTIFICATE-----
";

    // PKCS#8 DER-encoded ECDSA P-256 private key for TEST_SERVER_CERT_PEM.
    const TEST_SERVER_KEY_DER: &[u8] = &[
        0x30, 0x81, 0x87, 0x02, 0x01, 0x00, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d,
        0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x04, 0x6d, 0x30,
        0x6b, 0x02, 0x01, 0x01, 0x04, 0x20, 0x7a, 0x0e, 0x0a, 0xea, 0xb3, 0x42, 0x0c, 0xa0, 0x24,
        0xa6, 0xc9, 0x5a, 0xce, 0x1e, 0xac, 0x43, 0xfe, 0x0b, 0xbe, 0xeb, 0x2f, 0x5b, 0xb2, 0xea,
        0xe8, 0x70, 0x01, 0x98, 0x0d, 0x51, 0xe2, 0xe2, 0xa1, 0x44, 0x03, 0x42, 0x00, 0x04, 0x9c,
        0x2d, 0x33, 0x1e, 0x2d, 0xde, 0xd3, 0x0d, 0xcd, 0x79, 0x2c, 0x55, 0x68, 0x2a, 0x72, 0x6e,
        0x5d, 0x10, 0x77, 0x0b, 0xa5, 0xb9, 0xad, 0x26, 0x90, 0x16, 0xf2, 0x38, 0x85, 0x57, 0xcb,
        0x9b, 0x2c, 0xf3, 0x13, 0xd0, 0x54, 0xe3, 0xc8, 0x7e, 0x5d, 0x82, 0xb0, 0xf5, 0x0d, 0x40,
        0xac, 0xd2, 0x4e, 0x43, 0xa6, 0x89, 0xdf, 0x73, 0x0a, 0x18, 0x94, 0x61, 0xc5, 0xbc, 0x40,
        0x39, 0xa2, 0xf9,
    ];

    // Self-signed ECDSA P-256 test CA ("CN=Test CA B", valid 2025-2060),
    // unrelated to Test CA A.
    const TEST_CA_B_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBjzCCATWgAwIBAgIUG2xFUkW5DgUPPmjU1NGRoFFYB4UwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJVGVzdCBDQSBCMCAXDTI1MDEwMTAwMDAwMFoYDzIwNjAwMTAx
MDAwMDAwWjAUMRIwEAYDVQQDDAlUZXN0IENBIEIwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAASiHMVrRhOSDI3ELjV15Gw2n9ivmOQ9dKIyf+ejfbd1OJVeZylUmU+D
Sjoref+9Q2sMsc/Zd5VLaCyVm2yIt7ydo2MwYTAdBgNVHQ4EFgQUPeg1rXWyTRpn
Wb5d2CQLltk77DMwHwYDVR0jBBgwFoAUPeg1rXWyTRpnWb5d2CQLltk77DMwDwYD
VR0TAQH/BAUwAwEB/zAOBgNVHQ8BAf8EBAMCAQYwCgYIKoZIzj0EAwIDSAAwRQIg
c1QyXzCbGrTxBnx6uEnFl/q73kDnCYROfEIfGBU6yFMCIQCPZbuLwZ4rEIdJDGHG
DprMI25l8pl4BdlWQgK++LgshA==
-----END CERTIFICATE-----
";

    static TEST_GDCH_SIGNING_KEY_PEM: LazyLock<String> = LazyLock::new(|| {
        let secret_key_bytes = [
            0x4c, 0x0c, 0x11, 0x6e, 0x6e, 0xb0, 0x07, 0xbd, 0x48, 0x0c, 0xc0, 0x48, 0xc0, 0x1f,
            0xac, 0x3d, 0x82, 0x82, 0x0e, 0x6c, 0x3d, 0x76, 0x61, 0x4d, 0x06, 0x4e, 0xdb, 0x05,
            0x26, 0x6c, 0x75, 0xdf,
        ];
        p256::SecretKey::from_bytes((&secret_key_bytes).into())
            .expect("valid P-256 test key")
            .to_sec1_pem(LineEnding::LF)
            .expect("encode P-256 key to PEM")
            .to_string()
    });

    struct TlsStsServer {
        port: u16,
        shutdown: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl TlsStsServer {
        fn start(response_body: String) -> anyhow::Result<Self> {
            let certs: Vec<CertificateDer<'static>> =
                CertificateDer::pem_slice_iter(TEST_SERVER_CERT_PEM.as_bytes())
                    .collect::<Result<_, _>>()?;
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(TEST_SERVER_KEY_DER.to_vec()));
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut server_config = rustls::ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(certs, key)?;
            server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
            let server_config = Arc::new(server_config);

            let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            let port = listener.local_addr()?.port();
            let shutdown = Arc::new(AtomicBool::new(false));
            let server_shutdown = Arc::clone(&shutdown);

            let handle = std::thread::spawn(move || {
                let Ok((mut tcp, _)) = listener.accept() else {
                    return;
                };
                if server_shutdown.load(Ordering::Acquire) {
                    return;
                }
                let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));
                let Ok(mut conn) = rustls::ServerConnection::new(server_config) else {
                    return;
                };
                let mut tls = rustls::Stream::new(&mut conn, &mut tcp);

                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                let header_end = loop {
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            request.extend_from_slice(&buf[..n]);
                            if let Some(pos) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                                break pos + 4;
                            }
                        }
                    }
                };
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                while request.len() < header_end + content_length {
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                if tls.write_all(response.as_bytes()).is_err() {
                    return;
                }
                let _ = tls.flush();
                conn.send_close_notify();
                while conn.wants_write() {
                    if conn.write_tls(&mut tcp).is_err() {
                        break;
                    }
                }
            });

            Ok(Self {
                port,
                shutdown,
                handle: Some(handle),
            })
        }

        fn token_uri(&self) -> String {
            format!("https://127.0.0.1:{}/authenticate", self.port)
        }
    }

    impl Drop for TlsStsServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Release);
            // Wake `listener.accept()` if the client failed before connecting.
            let _ = std::net::TcpStream::connect(("127.0.0.1", self.port));
            if let Some(handle) = self.handle.take() {
                if std::thread::panicking() {
                    let _ = handle.join();
                } else {
                    handle.join().expect("TLS server thread panicked");
                }
            }
        }
    }

    fn sample_token_response_json() -> String {
        json!({
            "access_token": "tls_example_token",
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "token_type": "Bearer",
            "expires_in": 3600,
        })
        .to_string()
    }

    fn gdch_key_json(token_uri: String, ca_cert_path: Option<String>) -> serde_json::Value {
        let mut key = json!({
            "type": "gdch_service_account",
            "format_version": "1",
            "project": "test-project",
            "private_key_id": "test-key-id",
            "private_key": TEST_GDCH_SIGNING_KEY_PEM.as_str(),
            "name": "test-service-identity",
            "token_uri": token_uri,
        });
        if let Some(path) = ca_cert_path {
            key["ca_cert_path"] = json!(path);
        }
        key
    }

    fn find_rustls_error<'a>(
        mut err: &'a (dyn std::error::Error + 'static),
    ) -> Option<&'a rustls::Error> {
        loop {
            if let Some(rustls_err) = err.downcast_ref::<rustls::Error>() {
                return Some(rustls_err);
            }
            if let Some(io_err) = err.downcast_ref::<std::io::Error>()
                && let Some(inner) = io_err.get_ref()
            {
                err = inner;
                continue;
            }
            err = err.source()?;
        }
    }

    async fn assert_custom_ca_trusted(ca_pem: &str) -> TestResult {
        let ca_file = tempfile::NamedTempFile::new()?;
        std::fs::write(ca_file.path(), ca_pem)?;
        let ca_path = ca_file.path().to_string_lossy().into_owned();

        let server = TlsStsServer::start(sample_token_response_json())?;
        let creds = gdch::Builder::new(
            "test-audience",
            gdch_key_json(server.token_uri(), Some(ca_path)),
        )
        .with_retry_policy(NeverRetry)
        .build_access_token_credentials()?;

        let token = creds.access_token().await?;
        drop(server);

        assert_eq!(token.token, "tls_example_token");
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn gdch_custom_ca_single_cert() -> TestResult {
        assert_custom_ca_trusted(TEST_CA_A_PEM).await
    }

    #[tokio::test]
    #[serial]
    async fn gdch_custom_ca_multi_cert_bundle() -> TestResult {
        // Place the unrelated CA first to verify all certificates in the bundle are loaded.
        let bundle = format!("{TEST_CA_B_PEM}\n{TEST_CA_A_PEM}");
        assert_custom_ca_trusted(&bundle).await
    }

    #[tokio::test]
    #[serial]
    async fn gdch_custom_ca_untrusted() -> TestResult {
        let ca_file = tempfile::NamedTempFile::new()?;
        std::fs::write(ca_file.path(), TEST_CA_B_PEM)?;
        let ca_path = ca_file.path().to_string_lossy().into_owned();

        let server = TlsStsServer::start(sample_token_response_json())?;
        let creds = gdch::Builder::new(
            "test-audience",
            gdch_key_json(server.token_uri(), Some(ca_path)),
        )
        .with_retry_policy(NeverRetry)
        .build_access_token_credentials()?;

        let err = creds.access_token().await.unwrap_err();
        drop(server);

        let tls_err = find_rustls_error(&err);
        assert!(
            matches!(
                tls_err,
                Some(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnknownIssuer
                ))
            ),
            "expected UnknownIssuer TLS error, got: {err:?}"
        );
        Ok(())
    }

    // `rustls-platform-verifier` reads `SSL_CERT_FILE` on Linux/non-Apple Unix;
    // macOS and Windows use native OS trust stores and ignore `SSL_CERT_FILE`.
    #[cfg(all(unix, not(target_vendor = "apple"), not(target_os = "android")))]
    #[tokio::test]
    #[serial]
    async fn gdch_custom_ca_does_not_trust_system_roots() -> TestResult {
        use scoped_env::ScopedEnv;

        let ca_a_file = tempfile::NamedTempFile::new()?;
        std::fs::write(ca_a_file.path(), TEST_CA_A_PEM)?;
        let ca_a_path = ca_a_file.path().to_string_lossy().into_owned();

        let ca_b_file = tempfile::NamedTempFile::new()?;
        std::fs::write(ca_b_file.path(), TEST_CA_B_PEM)?;
        let ca_b_path = ca_b_file.path().to_string_lossy().into_owned();

        let _ssl_cert_file = ScopedEnv::set("SSL_CERT_FILE", &ca_a_path);
        let _ssl_cert_dir = ScopedEnv::remove("SSL_CERT_DIR");

        // Control: without `ca_cert_path`, GDCH uses system roots (including `SSL_CERT_FILE`)
        // and trusts the server signed by Test CA A.
        let control_server = TlsStsServer::start(sample_token_response_json())?;
        let control_creds = gdch::Builder::new(
            "test-audience",
            gdch_key_json(control_server.token_uri(), None),
        )
        .with_retry_policy(NeverRetry)
        .build_access_token_credentials()?;
        let token = control_creds.access_token().await?;
        drop(control_server);
        assert_eq!(token.token, "tls_example_token");

        // Regression: with `ca_cert_path` pinned to Test CA B, the server signed by
        // Test CA A must be rejected even though Test CA A is in `SSL_CERT_FILE`.
        let pinned_server = TlsStsServer::start(sample_token_response_json())?;
        let pinned_creds = gdch::Builder::new(
            "test-audience",
            gdch_key_json(pinned_server.token_uri(), Some(ca_b_path)),
        )
        .with_retry_policy(NeverRetry)
        .build_access_token_credentials()?;
        let err = pinned_creds.access_token().await.unwrap_err();
        drop(pinned_server);

        let tls_err = find_rustls_error(&err);
        assert!(
            matches!(
                tls_err,
                Some(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnknownIssuer
                ))
            ),
            "expected UnknownIssuer TLS error when system roots are excluded, got: {err:?}"
        );
        Ok(())
    }
}
