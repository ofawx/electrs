//! Connecting to an Electrum server over tcp, ssl, ws or wss.
//!
//! TCP and SSL carry newline-delimited JSON; WS and WSS carry one JSON message
//! (single call or batch) per WebSocket text frame.

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadHalf, WriteHalf,
};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type BoxStream = Box<dyn Stream>;
type Ws = WebSocketStream<BoxStream>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Ssl,
    Ws,
    Wss,
}

impl Transport {
    fn tls(self) -> bool {
        matches!(self, Transport::Ssl | Transport::Wss)
    }
    fn websocket(self) -> bool {
        matches!(self, Transport::Ws | Transport::Wss)
    }
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Transport::Tcp => "tcp",
            Transport::Ssl => "ssl",
            Transport::Ws => "ws",
            Transport::Wss => "wss",
        })
    }
}

/// Where and how to connect. Cheap to clone (TLS config is shared).
#[derive(Clone)]
pub struct Endpoint {
    pub transport: Transport,
    pub host: String,
    pub port: u16,
    pub url: String,
    tls: Option<Arc<rustls::ClientConfig>>,
    connect_timeout: Duration,
}

impl Endpoint {
    /// Parse `tcp://host:port`, `ssl://host:port`, `ws://host:port[/path]` or
    /// `wss://host:port[/path]`. A bare `host:port` means tcp.
    pub fn parse(
        url: &str,
        insecure: bool,
        ca_file: Option<&Path>,
        connect_timeout: Duration,
    ) -> Result<Self> {
        let full = if url.contains("://") {
            url.to_owned()
        } else {
            format!("tcp://{url}")
        };
        let parsed = url::Url::parse(&full).with_context(|| format!("invalid server URL {url}"))?;
        let transport = match parsed.scheme() {
            "tcp" | "t" => Transport::Tcp,
            "ssl" | "tls" | "s" => Transport::Ssl,
            "ws" => Transport::Ws,
            "wss" => Transport::Wss,
            other => bail!("unsupported scheme {other:?} (use tcp, ssl, ws or wss)"),
        };
        let host = parsed
            .host_str()
            .ok_or_else(|| anyhow!("missing host in {url}"))?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        let port = match (parsed.port(), transport) {
            (Some(p), _) => p,
            (None, Transport::Tcp) => 50001,
            (None, Transport::Ssl) => 50002,
            (None, Transport::Ws) => 80,
            (None, Transport::Wss) => 443,
        };
        let tls = if transport.tls() {
            Some(Arc::new(tls_config(insecure, ca_file)?))
        } else {
            None
        };
        Ok(Self {
            transport,
            host,
            port,
            url: full,
            tls,
            connect_timeout,
        })
    }

    pub async fn connect(&self) -> Result<(WireWriter, WireReader)> {
        tokio::time::timeout(self.connect_timeout, self.connect_inner())
            .await
            .map_err(|_| anyhow!("connect timeout"))?
    }

    async fn connect_inner(&self) -> Result<(WireWriter, WireReader)> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
        tcp.set_nodelay(true)?;
        let stream: BoxStream = match &self.tls {
            Some(cfg) => {
                let name = ServerName::try_from(self.host.clone())
                    .map_err(|e| anyhow!("invalid TLS server name {}: {e}", self.host))?;
                let tls = TlsConnector::from(cfg.clone())
                    .connect(name, tcp)
                    .await
                    .context("TLS handshake")?;
                Box::new(tls)
            }
            None => Box::new(tcp),
        };
        if self.transport.websocket() {
            let config = WebSocketConfig::default()
                .max_message_size(Some(1 << 30))
                .max_frame_size(Some(1 << 30));
            let (ws, _resp) = tokio_tungstenite::client_async_with_config(
                self.url.as_str(),
                stream,
                Some(config),
            )
            .await
            .context("WebSocket handshake")?;
            let (sink, stream) = ws.split();
            Ok((WireWriter::Ws(sink), WireReader::Ws(stream)))
        } else {
            let (r, w) = tokio::io::split(stream);
            Ok((
                WireWriter::Line(w),
                WireReader::Line(BufReader::with_capacity(1 << 16, r), String::new()),
            ))
        }
    }
}

pub enum WireWriter {
    Line(WriteHalf<BoxStream>),
    Ws(SplitSink<Ws, Message>),
}

impl WireWriter {
    /// Send one JSON message (single request or batch).
    pub async fn send(&mut self, msg: String) -> io::Result<()> {
        match self {
            WireWriter::Line(w) => {
                let mut buf = msg.into_bytes();
                buf.push(b'\n');
                w.write_all(&buf).await?;
                w.flush().await
            }
            WireWriter::Ws(s) => s.send(Message::text(msg)).await.map_err(io::Error::other),
        }
    }

    /// Send several messages; for line transports they are coalesced into one write.
    pub async fn send_many(&mut self, msgs: Vec<String>) -> io::Result<()> {
        match self {
            WireWriter::Line(w) => {
                let mut buf = Vec::with_capacity(msgs.iter().map(|m| m.len() + 1).sum());
                for m in msgs {
                    buf.extend_from_slice(m.as_bytes());
                    buf.push(b'\n');
                }
                w.write_all(&buf).await?;
                w.flush().await
            }
            WireWriter::Ws(s) => {
                for m in msgs {
                    s.feed(Message::text(m)).await.map_err(io::Error::other)?;
                }
                s.flush().await.map_err(io::Error::other)
            }
        }
    }

    pub async fn close(&mut self) {
        match self {
            WireWriter::Line(w) => {
                let _ = w.shutdown().await;
            }
            WireWriter::Ws(s) => {
                let _ = s.close().await;
            }
        }
    }
}

pub enum WireReader {
    Line(BufReader<ReadHalf<BoxStream>>, String),
    Ws(SplitStream<Ws>),
}

impl WireReader {
    /// Next JSON message, or `None` on EOF.
    pub async fn recv(&mut self) -> io::Result<Option<String>> {
        match self {
            WireReader::Line(r, buf) => loop {
                buf.clear();
                if r.read_line(buf).await? == 0 {
                    return Ok(None);
                }
                let line = buf.trim();
                if !line.is_empty() {
                    return Ok(Some(line.to_owned()));
                }
            },
            WireReader::Ws(s) => loop {
                match s.next().await {
                    None => return Ok(None),
                    Some(Err(e)) => return Err(io::Error::other(e)),
                    Some(Ok(Message::Text(t))) => return Ok(Some(t.as_str().to_owned())),
                    Some(Ok(Message::Binary(b))) => {
                        return Ok(Some(String::from_utf8_lossy(&b).into_owned()))
                    }
                    Some(Ok(Message::Close(_))) => return Ok(None),
                    Some(Ok(_)) => continue, // ping/pong handled by tungstenite
                }
            },
        }
    }
}

// ring avoids the cmake/C toolchain needs of aws-lc-rs; the deprecation only
// concerns post-quantum key exchange, which is irrelevant for benchmarking.
#[allow(deprecated)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_config(insecure: bool, ca_file: Option<&Path>) -> Result<rustls::ClientConfig> {
    let provider = provider();
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let config = if insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
            .with_no_client_auth()
    } else {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(path) = ca_file {
            let pem = std::fs::read(path).with_context(|| format!("reading {path:?}"))?;
            for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
                roots.add(cert?)?;
            }
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    };
    Ok(config)
}

/// Accepts any server certificate (for self-signed servers). Signatures are still checked.
#[derive(Debug)]
struct NoVerify(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
