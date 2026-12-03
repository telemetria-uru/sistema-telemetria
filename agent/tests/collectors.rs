//! Recolectores contra el núcleo real, con cargas de magnitud conocida.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use agent::collectors::{
    Collector, CpuCollector, DiskCollector, LoadCollector, MemoryCollector, NetCollector,
    SelfMonitor,
};
use telemetry_proto::v1::MetricSample;

fn collect(collector: &mut dyn Collector) -> MetricSample {
    let mut sample = MetricSample::default();
    collector.collect(&mut sample).unwrap();
    sample
}

/// Memoria recién liberada que cada CPU guarda para reutilizarla. El núcleo la cuenta como usada, así que
/// una reserva atendida desde ahí no aumenta la RAM usada.
fn cpu_lists_bytes() -> u64 {
    let zones = std::fs::read_to_string("/proc/zoneinfo").unwrap();
    let pages: u64 = zones
        .lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix("count:")?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .sum();
    pages * rustix::param::page_size() as u64
}

// Una sola prueba: las cargas en paralelo se contaminarían entre sí.
#[test]
fn readings_match_known_loads() {
    // CPU: un hilo ocupado durante 1 s equivale a un núcleo completo. En una máquina virtual el anfitrión
    // puede quitarle parte de ese segundo, y entonces se repite la medida.
    let tx_bytes = Arc::new(AtomicU64::new(1_000));
    let mut cpu = CpuCollector::new().unwrap();
    let mut own = SelfMonitor::new(tx_bytes.clone()).unwrap();
    tx_bytes.fetch_add(4_321, Ordering::Relaxed);
    assert_eq!(collect(&mut own).agent.unwrap().telemetry_tx_bytes, 4_321);
    let mut readings = Vec::new();
    let reflected = (0..5).any(|_| {
        collect(&mut cpu);
        collect(&mut own);
        let start = Instant::now();
        let mut n = 0u64;
        while start.elapsed() < Duration::from_secs(1) {
            n = std::hint::black_box(n + 1);
        }
        let usage = collect(&mut cpu).cpu.unwrap();
        let agent_pct = collect(&mut own).agent.unwrap().cpu_pct;
        let one_core = 100.0 / usage.per_core_pct.len() as f32;
        // El hilo pudo cambiar de núcleo: la suma de los núcleos sí debe contenerlo.
        let matches = usage.total_pct > one_core * 0.8
            && usage.per_core_pct.iter().sum::<f32>() > 80.0
            && (agent_pct - one_core).abs() < one_core * 0.15;
        readings.push((usage, agent_pct));
        matches
    });
    assert!(reflected, "one busy core was not reflected: {readings:?}");

    // Memoria: reservar y tocar 64 MiB se refleja en la RAM del nodo y en la residente del proceso.
    let mut memory = MemoryCollector::default();
    let first = collect(&mut memory).memory.unwrap();
    // Es una medida de todo el nodo: si otro proceso reserva o libera a la vez, se repite.
    let mut growths = Vec::new();
    let reflected = (0..5).any(|_| {
        let before = collect(&mut memory).memory.unwrap().ram_used_bytes - cpu_lists_bytes();
        let rss_before = collect(&mut own).agent.unwrap().rss_bytes;
        let block = std::hint::black_box(vec![1u8; 64 << 20]);
        let after = collect(&mut memory).memory.unwrap().ram_used_bytes - cpu_lists_bytes();
        let rss = collect(&mut own).agent.unwrap().rss_bytes - rss_before;
        drop(block);
        assert!((60 << 20..70 << 20).contains(&rss), "rss grew {rss} bytes");
        growths.push(after as i64 - before as i64);
        (56 << 20..72 << 20).contains(growths.last().unwrap())
    });
    assert!(reflected, "used memory grew {growths:?} bytes, not 64 MiB");
    let second = collect(&mut memory).memory.unwrap();
    assert!(first.swap_total_bytes.is_some() && second.swap_total_bytes.is_none());

    // Red: 20 MiB por loopback; el sobrante son las cabeceras TCP/IP.
    const SENT: usize = 20 << 20;
    let mut net = NetCollector::new("lo").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let sender = std::thread::spawn(move || {
        TcpStream::connect(addr)
            .unwrap()
            .write_all(&vec![0; SENT])
            .unwrap();
    });
    let mut received = Vec::new();
    listener
        .accept()
        .unwrap()
        .0
        .read_to_end(&mut received)
        .unwrap();
    sender.join().unwrap();
    let sample = collect(&mut net);
    let lo = sample.net.iter().find(|i| i.iface == "lo").unwrap();
    assert!(
        (SENT as u64..SENT as u64 * 105 / 100).contains(&lo.rx_bytes),
        "{lo:?}"
    );
    assert_eq!(lo.rx_bytes, lo.tx_bytes);

    let load = collect(&mut LoadCollector).load.unwrap();
    assert!(load.load1 >= 0.0 && load.load15 >= 0.0);
    let disks = collect(&mut DiskCollector::new(vec!["/".into()])).disks;
    assert!(disks[0].used_bytes > 0 && disks[0].used_bytes < disks[0].total_bytes);
}

#[test]
fn an_unknown_interface_is_rejected_at_startup() {
    assert!(NetCollector::new("nope0").is_err());
}
