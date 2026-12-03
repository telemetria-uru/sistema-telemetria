//! Interceptor contra tráfico real en loopback. Necesita el permiso CAP_NET_RAW.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use agent::Agent;
use common::{Recorded, TestServer, config, free_port, wait_until};
use telemetry_proto::v1::telemetry_service_client::TelemetryServiceClient;
use telemetry_proto::v1::{HeartbeatRequest, MetricSample, Protocol, RequestStats};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

/// Servicio HTTP/1.1: `/ok`, `/chunked` (300 KB), `/huge` (30 MB), `/close` (sin longitud) y `/error`. Responde tras `delay`.
fn http_service(addr: &str, delay: Duration) -> SocketAddr {
    let listener = TcpListener::bind(addr).unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve(stream, delay));
        }
    });
    addr
}

fn serve(mut stream: TcpStream, delay: Duration) {
    stream.set_nodelay(true).unwrap();
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    loop {
        let (mut path, mut body) = (String::new(), 0);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if path.is_empty() {
                path = line.split(' ').nth(1).unwrap().to_owned();
            } else if let Some(length) = line.strip_prefix("Content-Length: ") {
                body = length.trim().parse().unwrap();
            } else if line == "\r\n" {
                break;
            }
        }
        reader.read_exact(&mut vec![0; body]).unwrap();
        thread::sleep(delay);
        match path.as_str() {
            "/ok" => write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello").unwrap(),
            "/error" => write!(
                stream,
                "HTTP/1.1 500 Error\r\nContent-Length: 4\r\n\r\nfail"
            )
            .unwrap(),
            "/close" => {
                write!(stream, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nbye").unwrap();
                return;
            }
            "/huge" => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: 30000003\r\n\r\n"
                )
                .unwrap();
                stream.write_all(&vec![b'x'; 30_000_000]).unwrap();
                stream.write_all(b"end").unwrap();
            }
            "/chunked" => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                )
                .unwrap();
                for _ in 0..3 {
                    write!(stream, "186a0\r\n").unwrap();
                    stream.write_all(&[b'x'; 100_000]).unwrap();
                    write!(stream, "\r\n").unwrap();
                }
                write!(stream, "0\r\n\r\n").unwrap();
            }
            path => panic!("unexpected path {path}"),
        }
    }
}

struct HttpClient {
    stream: TcpStream,
    /// Latencia que mide el cliente, en milisegundos.
    latencies: Vec<f64>,
}

impl HttpClient {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            latencies: Vec::new(),
        }
    }

    /// Envía una petición y lee hasta el final de la respuesta, que se reconoce por sus últimos bytes.
    fn request(&mut self, path: &str, body: usize, end: &[u8]) {
        let start = Instant::now();
        let head = format!("POST {path} HTTP/1.1\r\nHost: test\r\nContent-Length: {body}\r\n\r\n");
        self.stream.write_all(head.as_bytes()).unwrap();
        self.stream.write_all(&vec![b'b'; body]).unwrap();
        let (mut tail, mut chunk) = (Vec::new(), vec![0; 64 * 1024]);
        while !tail.ends_with(end) {
            let len = self.stream.read(&mut chunk).unwrap();
            assert!(len > 0, "connection closed before the end of {path}");
            tail.extend_from_slice(&chunk[..len]);
            let excess = tail.len().saturating_sub(16);
            tail.drain(..excess);
        }
        self.latencies.push(start.elapsed().as_secs_f64() * 1000.0);
    }
}

/// Repite una petición en todas las conexiones a la vez y las devuelve abiertas.
async fn repeat(
    path: &'static str,
    count: usize,
    end: &'static [u8],
    clients: Vec<HttpClient>,
) -> Vec<HttpClient> {
    let mut tasks = JoinSet::new();
    for mut client in clients {
        tasks.spawn_blocking(move || {
            for _ in 0..count {
                client.request(path, 0, end);
            }
            client
        });
    }
    tasks.join_all().await
}

struct RunningAgent {
    recorded: Arc<Recorded>,
    _server: TestServer,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl RunningAgent {
    async fn start(ports: &[u16]) -> Self {
        // Si una prueba falla, muestra si la captura perdió datos.
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let recorded = Arc::new(Recorded::default());
        let server = TestServer::start(0, recorded.clone());
        let config = config(server.addr.port(), &format!("service_ports = {ports:?}"));
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(Agent::new(config).run(async {
            let _ = stopped.await;
        }));
        // La captura se abre antes de la primera muestra.
        wait_until("first batch", Duration::from_secs(10), || {
            recorded.samples() > 0
        })
        .await;
        Self {
            recorded,
            _server: server,
            stop: Some(stop),
            task,
        }
    }

    fn samples(&self) -> Vec<MetricSample> {
        let batches = self.recorded.batches.lock().unwrap();
        batches.iter().flat_map(|b| b.samples.clone()).collect()
    }

    /// Espera a que se envíen las últimas peticiones y devuelve todas las muestras.
    async fn finish(mut self) -> Vec<MetricSample> {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        self.stop.take().unwrap().send(()).unwrap();
        (&mut self.task).await.unwrap().unwrap();
        self.samples()
    }
}

#[derive(Debug, Default)]
struct Totals {
    total: u32,
    errors: u32,
    /// Latencia de cada petición: punto medio de su intervalo, en orden creciente.
    latencies: Vec<f64>,
}

fn totals(samples: &[MetricSample], protocol: Protocol) -> Totals {
    let mut sum = Totals::default();
    let of_protocol = |stats: &&RequestStats| stats.protocol == i32::from(protocol);
    for stats in samples
        .iter()
        .flat_map(|s| s.requests.iter().filter(of_protocol))
    {
        sum.total += stats.total;
        sum.errors += stats.errors;
        for bucket in &stats.latency_histogram {
            let middle = 0.05 * 1.05f64.powi(bucket.index as i32) * 1.025;
            sum.latencies.extend(vec![middle; bucket.count as usize]);
        }
    }
    sum.latencies.sort_by(f64::total_cmp);
    assert_eq!(sum.latencies.len(), sum.total as usize);
    sum
}

fn percentile(sorted: &[f64], p: usize) -> f64 {
    sorted[(sorted.len() - 1) * p / 100]
}

#[tokio::test(flavor = "multi_thread")]
async fn http1_requests_are_counted_exactly() {
    let v4 = http_service("127.0.0.1:0", Duration::from_millis(20));
    let v6 = http_service("[::1]:0", Duration::from_millis(20));
    let agent = RunningAgent::start(&[v4.port(), v6.port()]).await;

    let clients: Vec<_> = (0..10)
        .map(|i| {
            tokio::task::spawn_blocking(move || {
                let addr = if i % 2 == 0 { v4 } else { v6 };
                let mut client = HttpClient::connect(addr);
                for n in 0..50 {
                    match n % 10 {
                        0 => client.request("/error", 0, b"fail"),
                        // Cuerpos mayores que un segmento en los dos sentidos.
                        5 => client.request("/chunked", 200_000, b"0\r\n\r\n"),
                        _ => client.request("/ok", 10, b"hello"),
                    }
                }
                client.request("/close", 0, b"bye");
                client.latencies
            })
        })
        .collect();
    let mut measured = Vec::new();
    for client in clients {
        measured.extend(client.await.unwrap());
    }
    measured.sort_by(f64::total_cmp);

    let samples = agent.finish().await;
    let http1 = totals(&samples, Protocol::Http1);
    assert_eq!((http1.total, http1.errors), (510, 50));
    assert_eq!(totals(&samples, Protocol::Grpc).total, 0);
    // El cliente añade su propio tiempo: la latencia del servicio nunca es mayor que la que él mide.
    let (p50, client_p50) = (percentile(&http1.latencies, 50), percentile(&measured, 50));
    assert!(
        http1.latencies[0] >= 20.0 * 0.97,
        "{:?}",
        http1.latencies[0]
    );
    assert!(
        p50 < client_p50 * 1.03 && p50 > client_p50 * 0.8,
        "interceptor {p50} ms, client {client_p50} ms"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn grpc_calls_are_counted_exactly() {
    let service = Arc::new(Recorded::default());
    service.reject_one_in.store(20, Ordering::SeqCst);
    service.delay_ms.store(10, Ordering::SeqCst);
    let server = TestServer::start(0, service.clone());
    let agent = RunningAgent::start(&[server.addr.port()]).await;

    // Cuatro conexiones con 25 llamadas simultáneas cada una.
    let mut calls = JoinSet::new();
    for _ in 0..4 {
        let client = TelemetryServiceClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap();
        for _ in 0..25 {
            let mut client = client.clone();
            calls.spawn(async move {
                let mut failed = 0;
                for n in 0..20 {
                    let request = HeartbeatRequest {
                        node_id: format!("node-{n}"),
                        ..Default::default()
                    };
                    failed += u32::from(client.heartbeat(request).await.is_err());
                }
                failed
            });
        }
    }
    let failed: u32 = calls.join_all().await.into_iter().sum();
    assert_eq!(failed, 100);

    let samples = agent.finish().await;
    let grpc = totals(&samples, Protocol::Grpc);
    assert_eq!((grpc.total, grpc.errors), (2000, 100));
    assert_eq!(totals(&samples, Protocol::Http1).total, 0);
    assert!(grpc.latencies[0] >= 10.0 * 0.97, "{:?}", grpc.latencies[0]);
}

/// Loopback mueve mucho más que un enlace de 1 Gbps: si la captura no da abasto, se recupera enseguida.
#[tokio::test(flavor = "multi_thread")]
async fn counting_is_exact_again_after_an_overload() {
    let service = http_service("127.0.0.1:0", Duration::ZERO);
    let agent = RunningAgent::start(&[service.port()]).await;
    let clients = (0..8).map(|_| HttpClient::connect(service)).collect();
    let clients = repeat("/huge", 5, b"end", clients).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let before = totals(&agent.samples(), Protocol::Http1).total;
    // Las mismas conexiones, justo después de la sobrecarga.
    repeat("/ok", 50, b"hello", clients).await;
    let samples = agent.finish().await;
    let total = totals(&samples, Protocol::Http1).total;
    eprintln!("overload: {before} of 40 requests counted");
    assert_eq!(total - before, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_new_connections_to_the_service_are_counted() {
    let service = http_service("127.0.0.1:0", Duration::ZERO);
    let other = http_service("127.0.0.1:0", Duration::ZERO);
    let mut earlier = HttpClient::connect(service);
    earlier.request("/ok", 0, b"hello");
    let agent = RunningAgent::start(&[service.port()]).await;

    earlier.request("/ok", 0, b"hello");
    HttpClient::connect(other).request("/ok", 0, b"hello");
    HttpClient::connect(service).request("/ok", 0, b"hello");

    let samples = agent.finish().await;
    assert_eq!(totals(&samples, Protocol::Http1).total, 1);
    // Cada segundo informa ambos protocolos, aunque no haya peticiones.
    assert!(samples.iter().all(|s| s.requests.len() == 2));
}

#[tokio::test]
async fn an_unknown_interface_stops_the_agent_at_startup() {
    let mut config = config(free_port(), "service_ports = [8080]");
    config.iface = "nope0".into();
    let result = Agent::new(config).run(std::future::pending()).await;
    assert!(result.is_err());
}
