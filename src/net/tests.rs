//! Integration tests of the network layer with a mock handler (no bitcoind needed).

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;

use std::{
    io::{Read, Write},
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use super::{
    session::{self, RequestStream, ResponseSink},
    tls::{self, TlsState},
    Handler, NetConfig, Server, Transport,
};
use crate::{config::Limits, metrics::Metrics};

/// Requests are plain text commands (the network layer does not parse JSON):
/// `echo X`, `multi N`, `sleep MS`, `big BYTES`, `panic`.
#[derive(Default)]
struct Mock {
    notified: Mutex<Vec<Option<u32>>>,
}

impl Handler for Mock {
    type Session = ();
    type Update = u32;

    fn new_session(&self) {}

    fn handle(&self, _session: &mut (), request: String) -> Vec<String> {
        let (cmd, arg) = request.split_once(' ').unwrap_or((&request, ""));
        match cmd {
            "echo" => vec![arg.to_owned()],
            "multi" => (0..arg.parse().unwrap()).map(|i| i.to_string()).collect(),
            "sleep" => {
                std::thread::sleep(Duration::from_millis(arg.parse().unwrap()));
                vec!["slept".to_owned()]
            }
            "big" => vec!["x".repeat(arg.parse().unwrap())],
            "panic" => panic!("mock panic"),
            _ => vec![format!("unknown {}", request)],
        }
    }

    fn notify(&self, _session: &mut (), update: Option<&u32>) -> Vec<String> {
        self.notified.lock().unwrap().push(update.copied());
        match update {
            Some(n) => vec![format!("update {}", n)],
            None => vec!["lagged".to_owned()],
        }
    }
}

fn limits() -> Limits {
    Limits {
        max_clients: 100,
        max_clients_per_ip: 0,
        max_request_bytes: 10_000,
        max_subscriptions_per_client: 0,
        max_subscriptions: 0,
        client_idle_timeout: Duration::from_secs(60),
        client_write_timeout: Duration::from_secs(10),
        client_send_queue: 100,
        client_send_queue_bytes: 1 << 20,
        rpc_threads: 4,
        rpc_cost_rate: 0.0,
        rpc_cost_burst: 0.0,
    }
}

struct Certs {
    _dir: tempfile::TempDir,
    cert_file: std::path::PathBuf,
    key_file: std::path::PathBuf,
    cert_der: rustls::pki_types::CertificateDer<'static>,
}

fn write_cert(cert_file: &Path, key_file: &Path) -> rustls::pki_types::CertificateDer<'static> {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    std::fs::write(cert_file, cert.pem()).unwrap();
    std::fs::write(key_file, signing_key.serialize_pem()).unwrap();
    cert.der().clone()
}

fn certs() -> Certs {
    let dir = tempfile::tempdir().unwrap();
    let cert_file = dir.path().join("cert.pem");
    let key_file = dir.path().join("key.pem");
    let cert_der = write_cert(&cert_file, &key_file);
    Certs {
        _dir: dir,
        cert_file,
        key_file,
        cert_der,
    }
}

struct TestServer {
    server: Server<Mock>,
    handler: Arc<Mock>,
    certs: Option<Certs>,
}

impl TestServer {
    fn start(transports: &[Transport], limits: Limits) -> Self {
        let certs = transports.iter().any(|t| t.uses_tls()).then(certs);
        let config = NetConfig {
            listeners: transports
                .iter()
                .map(|&t| ("127.0.0.1:0".parse().unwrap(), t))
                .collect(),
            tls_cert_file: certs.as_ref().map(|c| c.cert_file.clone()),
            tls_key_file: certs.as_ref().map(|c| c.key_file.clone()),
            limits,
        };
        let metrics = Metrics::new("127.0.0.1:0".parse().unwrap()).unwrap();
        let handler = Arc::new(Mock::default());
        let server = Server::start(Arc::clone(&handler), config, &metrics).unwrap();
        Self {
            server,
            handler,
            certs,
        }
    }

    fn addr(&self, transport: Transport) -> SocketAddr {
        self.server
            .local_addrs()
            .iter()
            .find(|(_, t)| *t == transport)
            .unwrap()
            .0
    }

    fn clients(&self) -> usize {
        self.server.shared.conns.total()
    }

    fn wait_clients(&self, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.clients() != n {
            assert!(
                Instant::now() < deadline,
                "{} != {} clients",
                self.clients(),
                n
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Connect with the given transport, using the server's own framing code.
    async fn connect(&self, transport: Transport) -> Client {
        let tcp = TcpStream::connect(self.addr(transport)).await.unwrap();
        let tls = |tcp: TcpStream| async move {
            let cert = self.certs.as_ref().unwrap().cert_der.clone();
            let mut roots = rustls::RootCertStore::empty();
            roots.add(cert).unwrap();
            let config = rustls::ClientConfig::builder_with_provider(tls::crypto_provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(name, tcp)
                .await
                .unwrap()
        };
        let (rx, tx) = match transport {
            Transport::Tcp => session::lines(tcp, usize::MAX),
            Transport::Ssl => session::lines(tls(tcp).await, usize::MAX),
            Transport::Ws => {
                let (ws, _) = tokio_tungstenite::client_async("ws://localhost/", tcp)
                    .await
                    .unwrap();
                session::websocket(ws)
            }
            Transport::Wss => {
                let (ws, _) = tokio_tungstenite::client_async("wss://localhost/", tls(tcp).await)
                    .await
                    .unwrap();
                session::websocket(ws)
            }
        };
        Client { rx, tx }
    }
}

struct Client {
    rx: RequestStream,
    tx: ResponseSink,
}

impl Client {
    async fn send(&mut self, msg: &str) {
        self.tx.send(msg.to_owned()).await.unwrap();
    }

    /// Next message, or None if disconnected. Panics after 10s.
    async fn recv(&mut self) -> Option<String> {
        let next = tokio::time::timeout(Duration::from_secs(10), self.rx.next())
            .await
            .expect("recv timed out");
        next.and_then(|r| r.ok())
    }

    /// Send a request and return its response, skipping notifications.
    async fn call(&mut self, msg: &str) -> String {
        self.send(msg).await;
        loop {
            let msg = self.recv().await.expect("disconnected");
            if !(msg.starts_with("update ") || msg == "lagged") {
                return msg;
            }
        }
    }

    async fn assert_disconnected(&mut self) {
        loop {
            match self.recv().await {
                None => return,
                Some(msg) if msg.starts_with("update ") || msg == "lagged" => continue,
                Some(msg) => panic!("unexpected message {:?}", msg),
            }
        }
    }
}

/// Client-side runtime (the server runs its own).
fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn check_transport(transport: Transport) {
    let server = TestServer::start(&[transport], limits());
    let rt = rt();
    rt.block_on(async {
        let mut c = server.connect(transport).await;
        assert_eq!(c.call("echo hello").await, "hello");
        c.send("multi 3").await;
        for i in 0..3 {
            assert_eq!(c.recv().await.unwrap(), i.to_string());
        }
        // pipelined requests are answered in order
        for i in 0..10 {
            c.send(&format!("echo {}", i)).await;
        }
        for i in 0..10 {
            assert_eq!(c.recv().await.unwrap(), i.to_string());
        }
    });
    let mut c = rt.block_on(async {
        let mut c = server.connect(transport).await;
        c.call("echo subscribed").await; // the session exists
        c
    });
    server.server.publish(7);
    rt.block_on(async {
        assert_eq!(c.recv().await.unwrap(), "update 7");
    });
    server.server.shutdown();
    rt.block_on(c.assert_disconnected());
}

#[test]
fn tcp() {
    check_transport(Transport::Tcp);
}

#[test]
fn ws() {
    check_transport(Transport::Ws);
}

#[test]
fn ssl() {
    check_transport(Transport::Ssl);
}

#[test]
fn wss() {
    check_transport(Transport::Wss);
}

#[test]
fn all_transports_together() {
    let all = [
        Transport::Tcp,
        Transport::Ssl,
        Transport::Ws,
        Transport::Wss,
    ];
    let server = TestServer::start(&all, limits());
    let rt = rt();
    rt.block_on(async {
        for t in all {
            let mut c = server.connect(t).await;
            assert_eq!(c.call(&format!("echo {}", t.label())).await, t.label());
        }
    });
}

#[test]
fn ws_ping_and_binary() {
    let server = TestServer::start(&[Transport::Ws], limits());
    let rt = rt();
    rt.block_on(async {
        let tcp = TcpStream::connect(server.addr(Transport::Ws))
            .await
            .unwrap();
        let (mut ws, _) = tokio_tungstenite::client_async("ws://localhost/", tcp)
            .await
            .unwrap();
        use tokio_tungstenite::tungstenite::Message;
        ws.send(Message::Ping(b"hi".to_vec().into())).await.unwrap();
        ws.send(Message::Binary(b"echo bin".to_vec().into()))
            .await
            .unwrap();
        let mut got_pong = false;
        loop {
            match ws.next().await.unwrap().unwrap() {
                Message::Pong(data) => {
                    assert_eq!(&data[..], b"hi");
                    got_pong = true;
                }
                Message::Text(text) => {
                    assert_eq!(text.as_str(), "bin");
                    break;
                }
                msg => panic!("unexpected {:?}", msg),
            }
        }
        assert!(got_pong);
    });
}

#[test]
fn slow_request_does_not_delay_others() {
    let server = TestServer::start(&[Transport::Tcp], limits());
    let rt = rt();
    rt.block_on(async {
        let mut a = server.connect(Transport::Tcp).await;
        let mut b = server.connect(Transport::Tcp).await;
        a.send("sleep 2000").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let start = Instant::now();
        for _ in 0..10 {
            assert_eq!(b.call("echo b").await, "b");
        }
        assert!(start.elapsed() < Duration::from_millis(1000));
        assert_eq!(a.recv().await.unwrap(), "slept");
    });
}

#[test]
fn non_reading_client_is_disconnected() {
    let mut limits = limits();
    limits.client_write_timeout = Duration::from_millis(500);
    limits.client_send_queue = 4;
    limits.max_request_bytes = 100;
    let server = TestServer::start(&[Transport::Tcp], limits);
    let rt = rt();
    let addr = server.addr(Transport::Tcp);
    // `a` keeps requesting 1MB responses and never reads them
    let mut a = std::net::TcpStream::connect(addr).unwrap();
    for _ in 0..50 {
        a.write_all(b"big 1000000\n").unwrap();
    }
    rt.block_on(async {
        let mut b = server.connect(Transport::Tcp).await;
        for _ in 0..10 {
            assert_eq!(b.call("echo b").await, "b");
        }
        server.wait_clients(1); // `a` was disconnected
        assert_eq!(b.call("echo b").await, "b");
    });
    // the server closed the connection: reading eventually hits EOF or a reset
    a.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        match a.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(_) => continue,
        }
    }
}

#[test]
fn slow_client_notifications_disconnect() {
    // the write timeout is long: the full queue must disconnect the client first
    let mut limits = limits();
    limits.client_send_queue = 2;
    limits.client_write_timeout = Duration::from_secs(30);
    let server = TestServer::start(&[Transport::Tcp], limits);
    let mut a = std::net::TcpStream::connect(server.addr(Transport::Tcp)).unwrap();
    a.write_all(b"big 20000000\n").unwrap(); // blocks the writer on the socket
    server.wait_clients(1);
    std::thread::sleep(Duration::from_millis(500));
    let start = Instant::now();
    for i in 0..10 {
        server.server.publish(i);
    }
    server.wait_clients(0);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn send_queue_is_bounded_in_bytes() {
    // Plenty of message slots, but a small byte budget: a client stuck on one
    // huge response cannot have more queued for it, so notifications disconnect it.
    let mut limits = limits();
    limits.client_send_queue = 1000;
    limits.client_send_queue_bytes = 64 * 1024;
    limits.client_write_timeout = Duration::from_secs(30);
    let server = TestServer::start(&[Transport::Tcp], limits);
    let mut a = std::net::TcpStream::connect(server.addr(Transport::Tcp)).unwrap();
    a.write_all(b"big 20000000\n").unwrap(); // larger than the budget: sent alone, blocks the writer
    server.wait_clients(1);
    std::thread::sleep(Duration::from_millis(500));
    let start = Instant::now();
    for i in 0..3 {
        server.server.publish(i);
    }
    server.wait_clients(0);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn response_larger_than_byte_budget_is_delivered() {
    let mut limits = limits();
    limits.client_send_queue_bytes = 1000;
    let server = TestServer::start(&[Transport::Tcp, Transport::Ws], limits);
    let rt = rt();
    rt.block_on(async {
        for t in [Transport::Tcp, Transport::Ws] {
            let mut c = server.connect(t).await;
            for _ in 0..3 {
                assert_eq!(c.call("big 200000").await.len(), 200000);
            }
            assert_eq!(c.call("echo ok").await, "ok");
        }
    });
}

#[test]
fn oversize_request_disconnects() {
    let mut limits = limits();
    limits.max_request_bytes = 1000;
    let server = TestServer::start(&[Transport::Tcp, Transport::Ws], limits);
    let rt = rt();
    rt.block_on(async {
        for t in [Transport::Tcp, Transport::Ws] {
            let mut c = server.connect(t).await;
            assert_eq!(
                c.call(&format!("echo {}", "y".repeat(900))).await.len(),
                900
            );
            let _ = c.tx.send(format!("echo {}", "y".repeat(2000))).await;
            c.assert_disconnected().await;
        }
        // invalid UTF-8 also disconnects
        let mut c = server.connect(Transport::Tcp).await;
        let mut raw = std::net::TcpStream::connect(server.addr(Transport::Tcp)).unwrap();
        raw.write_all(b"echo \xff\xfe\n").unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        assert_eq!(raw.read(&mut [0u8; 16]).unwrap_or(0), 0);
        assert_eq!(c.call("echo ok").await, "ok");
    });
}

#[test]
fn per_ip_connection_cap() {
    let mut limits = limits();
    limits.max_clients_per_ip = 2;
    check_connection_cap(limits);
}

#[test]
fn global_connection_cap() {
    let mut limits = limits();
    limits.max_clients = 2;
    check_connection_cap(limits);
}

fn check_connection_cap(limits: Limits) {
    let server = TestServer::start(&[Transport::Tcp], limits);
    let rt = rt();
    rt.block_on(async {
        let mut a = server.connect(Transport::Tcp).await;
        let mut b = server.connect(Transport::Tcp).await;
        assert_eq!(a.call("echo a").await, "a");
        assert_eq!(b.call("echo b").await, "b");
        let mut c = server.connect(Transport::Tcp).await;
        let _ = c.tx.send("echo c".to_owned()).await;
        c.assert_disconnected().await;
        drop(a);
        server.wait_clients(1);
        let mut d = server.connect(Transport::Tcp).await;
        assert_eq!(d.call("echo d").await, "d");
    });
}

#[test]
fn over_budget_client_is_throttled() {
    let mut limits = limits();
    limits.rpc_cost_rate = 1.0;
    limits.rpc_cost_burst = 0.2;
    let server = TestServer::start(&[Transport::Tcp], limits);
    let rt = rt();
    rt.block_on(async {
        let mut c = server.connect(Transport::Tcp).await;
        assert_eq!(c.call("sleep 500").await, "slept"); // budget now about -0.3s
        let start = Instant::now();
        assert_eq!(c.call("echo x").await, "x");
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(200), "{:?}", elapsed);
        // the budget is per IP: a new connection is throttled too
        c.call("sleep 500").await;
        let mut d = server.connect(Transport::Tcp).await;
        let start = Instant::now();
        assert_eq!(d.call("echo y").await, "y");
        assert!(start.elapsed() >= Duration::from_millis(200));
    });
}

#[test]
fn lagging_session_gets_notify_none() {
    let server = TestServer::start(&[Transport::Tcp], limits());
    let rt = rt();
    rt.block_on(async {
        let mut c = server.connect(Transport::Tcp).await;
        assert_eq!(c.call("echo x").await, "x");
        c.send("sleep 500").await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        for i in 0..(super::UPDATES_CAPACITY as u32 * 3) {
            server.server.publish(i);
        }
        assert_eq!(c.recv().await.unwrap(), "slept");
        assert_eq!(c.recv().await.unwrap(), "lagged");
        // then the updates still in the channel
        let last = super::UPDATES_CAPACITY as u32 * 3 - 1;
        loop {
            let msg = c.recv().await.unwrap();
            if msg == format!("update {}", last) {
                break;
            }
        }
    });
    assert!(server.handler.notified.lock().unwrap().contains(&None));
}

#[test]
fn idle_timeout() {
    let mut limits = limits();
    limits.client_idle_timeout = Duration::from_millis(600);
    let server = TestServer::start(&[Transport::Tcp], limits);
    let rt = rt();
    rt.block_on(async {
        let mut idle = server.connect(Transport::Tcp).await;
        let mut active = server.connect(Transport::Tcp).await;
        let start = Instant::now();
        // notifications do not keep a connection alive, requests do
        while start.elapsed() < Duration::from_millis(1500) {
            assert_eq!(active.call("echo x").await, "x");
            server.server.publish(1);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        idle.assert_disconnected().await;
        assert!(start.elapsed() < Duration::from_secs(3));
        assert_eq!(active.call("echo y").await, "y");
    });
}

#[test]
fn panicking_request_disconnects_only_that_client() {
    let server = TestServer::start(&[Transport::Tcp], limits());
    let rt = rt();
    rt.block_on(async {
        let mut a = server.connect(Transport::Tcp).await;
        let mut b = server.connect(Transport::Tcp).await;
        a.send("panic").await;
        a.assert_disconnected().await;
        assert_eq!(b.call("echo b").await, "b");
        let mut c = server.connect(Transport::Tcp).await;
        assert_eq!(c.call("echo c").await, "c");
    });
}

#[test]
fn tls_requires_valid_files() -> Result<()> {
    let metrics = Metrics::new("127.0.0.1:0".parse().unwrap()).unwrap();
    let config = |cert: Option<&Path>, key: Option<&Path>| NetConfig {
        listeners: vec![("127.0.0.1:0".parse().unwrap(), Transport::Ssl)],
        tls_cert_file: cert.map(Path::to_owned),
        tls_key_file: key.map(Path::to_owned),
        limits: limits(),
    };
    let handler = Arc::new(Mock::default());
    assert!(Server::start(Arc::clone(&handler), config(None, None), &metrics).is_err());
    let certs = certs();
    let garbage = certs._dir.path().join("garbage.pem");
    std::fs::write(&garbage, "not a pem file")?;
    let bad = config(Some(&certs.cert_file), Some(&garbage));
    assert!(Server::start(Arc::clone(&handler), bad, &metrics).is_err());
    Ok(())
}

#[test]
fn tls_reload() -> Result<()> {
    let certs = certs();
    let state = TlsState::with_check_interval(
        certs.cert_file.clone(),
        certs.key_file.clone(),
        Duration::ZERO,
    )?;
    state.acceptor();
    assert_eq!(state.generation(), 0);

    let touch = |path: &Path, secs: u64| -> Result<()> {
        let mtime = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(secs);
        std::fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(mtime)?;
        Ok(())
    };
    // a broken key is not loaded, the previous configuration is kept
    std::fs::write(&certs.key_file, "broken")?;
    touch(&certs.key_file, 1_000_000)?;
    state.acceptor();
    assert_eq!(state.generation(), 0);

    // a renewed certificate is picked up
    write_cert(&certs.cert_file, &certs.key_file);
    touch(&certs.cert_file, 2_000_000)?;
    touch(&certs.key_file, 2_000_000)?;
    state.acceptor();
    assert_eq!(state.generation(), 1);
    state.acceptor();
    assert_eq!(state.generation(), 1);
    Ok(())
}
