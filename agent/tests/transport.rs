//! Transporte de extremo a extremo contra un servidor gRPC de prueba.
#![cfg(target_os = "linux")] // Los recolectores leen /proc.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use agent::Agent;
use common::{Recorded, TestServer, config, free_port, wait_until};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const LIMIT: Duration = Duration::from_secs(20);

struct RunningAgent {
    stop: oneshot::Sender<()>,
    task: JoinHandle<anyhow::Result<()>>,
}

fn start_agent(port: u16, extra: &str) -> RunningAgent {
    let (stop, stopped) = oneshot::channel();
    let agent = Agent::new(config(port, extra));
    let task = tokio::spawn(agent.run(async {
        let _ = stopped.await;
    }));
    RunningAgent { stop, task }
}

impl RunningAgent {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }
}

fn assert_consecutive(seqs: &[u64]) {
    let expected: Vec<u64> = (1..=seqs.len() as u64).collect();
    assert_eq!(seqs, expected);
}

#[tokio::test]
async fn every_batch_is_acknowledged_over_a_single_stream() {
    let recorded = Arc::new(Recorded::default());
    let server = TestServer::start(0, recorded.clone());
    let agent = start_agent(server.addr.port(), "");
    wait_until("7 batches", LIMIT, || recorded.seqs().len() >= 7).await;
    agent.stop().await;

    assert_consecutive(&recorded.seqs());
    assert_eq!(recorded.streams.load(Ordering::SeqCst), 1);
    let batches = recorded.batches.lock().unwrap();
    let start = batches[0].agent_start_ms;
    assert!(
        batches
            .iter()
            .all(|b| b.node_id == "node-test" && b.agent_start_ms == start)
    );
    // El latido inicial y el de los 5 s.
    let heartbeats = recorded.heartbeats.lock().unwrap();
    assert!(heartbeats.len() >= 2, "{} heartbeats", heartbeats.len());
    let gap = heartbeats[1].timestamp_ms - heartbeats[0].timestamp_ms;
    assert!((4_800..5_500).contains(&gap), "{gap} ms between heartbeats");
}

#[tokio::test]
async fn delivers_what_was_sampled_before_the_server_was_up() {
    let port = free_port();
    let agent = start_agent(port, "");
    tokio::time::sleep(Duration::from_millis(3_500)).await;

    let recorded = Arc::new(Recorded::default());
    let _server = TestServer::start(port, recorded.clone());
    wait_until("buffered batches", LIMIT, || recorded.seqs().len() >= 5).await;
    agent.stop().await;
    assert_consecutive(&recorded.seqs());
}

#[tokio::test]
async fn resends_unacknowledged_batches_in_order_after_a_crash() {
    let before = Arc::new(Recorded::default());
    let server = TestServer::start(0, before.clone());
    let port = server.addr.port();
    let agent = start_agent(port, "");
    wait_until("acknowledged batches", LIMIT, || before.seqs().len() >= 2).await;

    // Lotes recibidos por el servidor cuyo acuse nunca llega al agente.
    before.withhold_acks.store(true, Ordering::SeqCst);
    let acknowledged = before.seqs().len() as u64;
    wait_until("unacknowledged batches", LIMIT, || {
        before.seqs().len() as u64 >= acknowledged + 2
    })
    .await;
    server.kill();
    tokio::time::sleep(Duration::from_secs(2)).await;

    let after = Arc::new(Recorded::default());
    let _server = TestServer::start(port, after.clone());
    wait_until("resent batches", LIMIT, || after.seqs().len() >= 5).await;
    agent.stop().await;

    let resent = after.seqs();
    assert!(
        resent[0] <= acknowledged + 1,
        "first resent batch: {} after {acknowledged} acks",
        resent[0]
    );
    let expected: Vec<u64> = (resent[0]..resent[0] + resent.len() as u64).collect();
    assert_eq!(resent, expected, "order or gaps after the crash");
    // El latido se envía antes de reabrir el flujo, para que el servidor registre el nodo.
    assert!(!after.heartbeats.lock().unwrap().is_empty());
}

#[tokio::test]
async fn keeps_only_the_newest_batches_when_the_buffer_is_full() {
    let port = free_port();
    let agent = start_agent(port, "buffer_capacity = 2");
    tokio::time::sleep(Duration::from_millis(5_500)).await;

    let recorded = Arc::new(Recorded::default());
    let _server = TestServer::start(port, recorded.clone());
    wait_until("newest batches", LIMIT, || recorded.seqs().len() >= 3).await;
    agent.stop().await;

    let seqs = recorded.seqs();
    assert!(seqs[0] > 1, "the oldest batch was kept: {seqs:?}");
    assert!(seqs.windows(2).all(|w| w[1] == w[0] + 1), "{seqs:?}");
}

#[tokio::test]
async fn works_when_the_server_sends_headers_after_the_first_batch() {
    let recorded = Arc::new(Recorded::default());
    recorded.late_headers.store(true, Ordering::SeqCst);
    let server = TestServer::start(0, recorded.clone());
    let agent = start_agent(server.addr.port(), "");
    wait_until("3 batches", LIMIT, || recorded.seqs().len() >= 3).await;
    agent.stop().await;
    assert_consecutive(&recorded.seqs());
}

#[tokio::test]
async fn stopping_delivers_the_incomplete_batch() {
    let recorded = Arc::new(Recorded::default());
    let server = TestServer::start(0, recorded.clone());
    let mut config = config(server.addr.port(), "");
    config.batch_interval_s = 10;
    tokio::time::timeout(
        LIMIT,
        Agent::new(config).run(tokio::time::sleep(Duration::from_millis(3_400))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(recorded.seqs(), [1]);
    assert_eq!(recorded.samples(), 3);
}

#[tokio::test]
async fn stopping_without_a_server_does_not_hang() {
    let agent = start_agent(free_port(), "");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    tokio::time::timeout(Duration::from_secs(5), agent.stop())
        .await
        .expect("the agent did not stop in time");
}
