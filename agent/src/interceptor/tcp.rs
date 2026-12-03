use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use super::stream::{Direction, Nanos};

const SECOND: Nanos = 1_000_000_000;
/// Una conexión sin tráfico durante este tiempo se da por terminada.
const IDLE_TIMEOUT: Nanos = 600 * SECOND;
/// Datos adelantados por sentido; al superarlos, lo que falta se da por perdido.
const MAX_OUT_OF_ORDER: usize = 1 << 20;
const MAX_CONNECTIONS: usize = 10_000;

const FIN: u8 = 0x01;
const SYN: u8 = 0x02;
const RST: u8 = 0x04;
const ACK: u8 = 0x10;

const PROTO_TCP: u8 = 6;

/// Segmento TCP extraído de un paquete IP.
#[derive(Debug, Clone, PartialEq)]
pub struct Segment<'a> {
    pub src: SocketAddr,
    pub dst: SocketAddr,
    pub seq: u32,
    pub ack: u32,
    pub flags: u8,
    pub payload: &'a [u8],
    pub at: Nanos,
    /// Lo envió este nodo.
    pub outgoing: bool,
}

impl<'a> Segment<'a> {
    /// `None` si no es un segmento TCP completo.
    pub fn parse(packet: &'a [u8], at: Nanos, outgoing: bool) -> Option<Self> {
        let (src, dst, tcp): (IpAddr, IpAddr, &[u8]) = match packet.first()? >> 4 {
            4 => {
                let header_len = usize::from(packet[0] & 0x0f) * 4;
                let total_len = usize::from(be16(packet, 2)?);
                let fragment = be16(packet, 6)? & 0x3fff;
                if header_len < 20 || *packet.get(9)? != PROTO_TCP || fragment != 0 {
                    return None;
                }
                let address = |at| Some(Ipv4Addr::from(be32(packet, at)?));
                // Con segmentación en la tarjeta (TSO) un paquete enorme puede declarar longitud 0.
                let end = if total_len == 0 {
                    packet.len()
                } else {
                    total_len
                };
                (
                    address(12)?.into(),
                    address(16)?.into(),
                    packet.get(header_len..end)?,
                )
            }
            6 => {
                let payload_len = usize::from(be16(packet, 4)?);
                if *packet.get(6)? != PROTO_TCP {
                    return None;
                }
                let address = |at: usize| {
                    let bytes: [u8; 16] = packet.get(at..at + 16)?.try_into().ok()?;
                    Some(Ipv6Addr::from(bytes))
                };
                let end = if payload_len == 0 {
                    packet.len()
                } else {
                    40 + payload_len
                };
                (
                    address(8)?.into(),
                    address(24)?.into(),
                    packet.get(40..end)?,
                )
            }
            _ => return None,
        };
        let data_offset = usize::from(tcp.get(12)? >> 4) * 4;
        if data_offset < 20 {
            return None;
        }
        Some(Self {
            src: SocketAddr::new(src, be16(tcp, 0)?),
            dst: SocketAddr::new(dst, be16(tcp, 2)?),
            seq: be32(tcp, 4)?,
            ack: be32(tcp, 8)?,
            flags: tcp[13],
            payload: tcp.get(data_offset..)?,
            at,
            outgoing,
        })
    }

    fn has(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }
}

fn be16(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes(bytes.get(at..at + 2)?.try_into().ok()?))
}

fn be32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

/// Consumidor de los datos de una conexión, ya en orden y sin repeticiones.
pub trait StreamHandler: Default {
    type Event;

    fn on_data(&mut self, direction: Direction, data: &[u8], at: Nanos, out: &mut Vec<Self::Event>);
    /// El emisor de este sentido cerró y todos sus datos ya se entregaron.
    fn on_close(&mut self, direction: Direction, at: Nanos, out: &mut Vec<Self::Event>);
    /// Se perdieron `missing` bytes. `false`: la conexión no se puede seguir analizando.
    fn on_gap(&mut self, direction: Direction, missing: u64) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ConnKey {
    client: SocketAddr,
    server: SocketAddr,
}

struct Connection<H> {
    client_isn: u32,
    to_server: Flow,
    to_client: Flow,
    last_activity: Nanos,
    handler: H,
}

/// Un sentido de la conexión.
#[derive(Debug, Default)]
struct Flow {
    /// Siguiente byte esperado; se desconoce hasta ver el primer segmento de este sentido.
    next: Option<u32>,
    /// Segmentos adelantados, por distancia absoluta desde el inicio del flujo.
    ahead: BTreeMap<u64, (Vec<u8>, Nanos)>,
    ahead_bytes: usize,
    /// Bytes entregados: posición absoluta de `next`.
    delivered: u64,
    /// Posición absoluta del FIN.
    fin: Option<u64>,
    closed: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TcpStats {
    /// Huecos que la captura dejó en alguna conexión.
    pub gaps: u64,
    /// Conexiones que no se pueden analizar: por un hueco o por superar el límite.
    pub lost: u64,
    /// Segmentos con datos de conexiones que no se registraron al establecerse.
    pub untracked: u64,
}

/// Reconstruye las conexiones hacia los servicios de este nodo, desde su establecimiento.
pub struct TcpReassembler<H> {
    conns: HashMap<ConnKey, Connection<H>>,
    service_ports: Vec<u16>,
    pub stats: TcpStats,
}

impl<H: StreamHandler> TcpReassembler<H> {
    pub fn new(service_ports: Vec<u16>) -> Self {
        Self {
            conns: HashMap::new(),
            service_ports,
            stats: TcpStats::default(),
        }
    }

    #[cfg(test)]
    fn connections(&self) -> usize {
        self.conns.len()
    }

    pub fn push(&mut self, segment: &Segment<'_>, out: &mut Vec<H::Event>) {
        let to_server = ConnKey {
            client: segment.src,
            server: segment.dst,
        };
        if segment.has(SYN) && !segment.has(ACK) {
            self.open(to_server, segment);
            return;
        }
        let to_client = ConnKey {
            client: segment.dst,
            server: segment.src,
        };
        // Las conexiones anteriores al agente no están registradas.
        let (key, direction) = if self.conns.contains_key(&to_server) {
            (to_server, Direction::ToServer)
        } else if self.conns.contains_key(&to_client) {
            (to_client, Direction::ToClient)
        } else {
            self.stats.untracked += u64::from(!segment.payload.is_empty());
            return;
        };
        if segment.has(RST) {
            self.conns.remove(&key);
            return;
        }
        let Some(conn) = self.conns.get_mut(&key) else {
            return;
        };
        conn.last_activity = segment.at;
        let Connection {
            to_server: up,
            to_client: down,
            handler,
            ..
        } = conn;
        let (flow, opposite, opposite_direction) = match direction {
            Direction::ToServer => (&mut *up, &mut *down, Direction::ToClient),
            Direction::ToClient => (&mut *down, &mut *up, Direction::ToServer),
        };
        // El receptor confirma datos que aquí no se vieron: la captura los perdió y no van a llegar.
        // Se comprueba antes que los datos, porque la siguiente petición confirma la respuesta anterior.
        let mut keep = true;
        if segment.has(ACK) {
            let acked = opposite.position(segment.ack);
            let gaps = opposite.skip_lost(acked, opposite_direction, handler, out, &mut keep);
            self.stats.gaps += gaps;
            opposite.close_if_complete(segment.at, opposite_direction, handler, out);
        }
        if keep {
            flow.push(segment, direction, handler, out);
            if flow.ahead_bytes > MAX_OUT_OF_ORDER {
                let first = flow.ahead.first_key_value().map(|(&start, _)| start);
                self.stats.gaps += flow.skip_lost(first, direction, handler, out, &mut keep);
            }
            flow.close_if_complete(segment.at, direction, handler, out);
        }
        self.stats.lost += u64::from(!keep);
        if !keep || (up.closed && down.closed) {
            self.conns.remove(&key);
        }
    }

    /// Libera las conexiones sin actividad.
    pub fn evict_idle(&mut self, now: Nanos) {
        self.conns
            .retain(|_, conn| now.saturating_sub(conn.last_activity) < IDLE_TIMEOUT);
    }

    fn open(&mut self, key: ConnKey, syn: &Segment<'_>) {
        // Un SYN que sale de este nodo abre una conexión hacia otro servidor.
        if syn.outgoing || !self.service_ports.contains(&key.server.port()) {
            return;
        }
        // El mismo SYN repetido es una retransmisión; con otro número inicial, una conexión nueva.
        if self
            .conns
            .get(&key)
            .is_some_and(|conn| conn.client_isn == syn.seq)
        {
            return;
        }
        if self.conns.len() >= MAX_CONNECTIONS {
            self.stats.lost += 1;
            return;
        }
        let mut conn = Connection {
            client_isn: syn.seq,
            to_server: Flow::default(),
            to_client: Flow::default(),
            last_activity: syn.at,
            handler: H::default(),
        };
        conn.to_server.next = Some(syn.seq.wrapping_add(1));
        self.conns.insert(key, conn);
    }
}

impl Flow {
    /// Posición absoluta de un número de secuencia; `None` si es anterior al inicio del flujo.
    fn position(&mut self, seq: u32) -> Option<u64> {
        let next = *self.next.get_or_insert(seq);
        // Distancia con signo: los números de secuencia dan la vuelta cada 4 GiB.
        let distance = i64::from(seq.wrapping_sub(next) as i32);
        self.delivered.checked_add_signed(distance)
    }

    fn push<H: StreamHandler>(
        &mut self,
        segment: &Segment<'_>,
        direction: Direction,
        handler: &mut H,
        out: &mut Vec<H::Event>,
    ) {
        // SYN ocupa un número de secuencia.
        let seq = segment.seq.wrapping_add(u32::from(segment.has(SYN)));
        let Some(start) = self.position(seq) else {
            return;
        };
        let payload = segment.payload;
        if segment.has(FIN) {
            self.fin.get_or_insert(start + payload.len() as u64);
        }
        if payload.is_empty() {
            return;
        }
        if start <= self.delivered {
            self.deliver(start, payload, segment.at, direction, handler, out);
            self.drain(direction, handler, out);
        } else {
            self.store(start, payload, segment.at);
        }
    }

    /// Salta los bytes que faltan hasta `until` y entrega los que sí se recibieron. Devuelve los huecos.
    fn skip_lost<H: StreamHandler>(
        &mut self,
        until: Option<u64>,
        direction: Direction,
        handler: &mut H,
        out: &mut Vec<H::Event>,
        keep: &mut bool,
    ) -> u64 {
        // FIN también se confirma, pero no es un byte de datos.
        let until = until.unwrap_or(0).min(self.fin.unwrap_or(u64::MAX));
        let mut gaps = 0;
        while *keep && self.delivered < until {
            let first = self.ahead.first_key_value().map(|(&start, _)| start);
            let missing = first.unwrap_or(until).min(until) - self.delivered;
            gaps += 1;
            *keep = handler.on_gap(direction, missing);
            self.advance(missing);
            if *keep {
                self.drain(direction, handler, out);
            }
        }
        gaps
    }

    fn store(&mut self, start: u64, payload: &[u8], at: Nanos) {
        // Entre dos copias con el mismo inicio se conserva la más larga.
        let known = self.ahead.get(&start).map_or(0, |(data, _)| data.len());
        if payload.len() > known {
            self.ahead.insert(start, (payload.to_vec(), at));
            self.ahead_bytes += payload.len() - known;
        }
    }

    fn drain<H: StreamHandler>(
        &mut self,
        direction: Direction,
        handler: &mut H,
        out: &mut Vec<H::Event>,
    ) {
        while let Some(entry) = self.ahead.first_entry()
            && *entry.key() <= self.delivered
        {
            let (start, (data, at)) = entry.remove_entry();
            self.ahead_bytes -= data.len();
            self.deliver(start, &data, at, direction, handler, out);
        }
    }

    /// Entrega la parte de `payload` que aún no se había entregado.
    fn deliver<H: StreamHandler>(
        &mut self,
        start: u64,
        payload: &[u8],
        at: Nanos,
        direction: Direction,
        handler: &mut H,
        out: &mut Vec<H::Event>,
    ) {
        let repeated = (self.delivered - start) as usize;
        if let Some(new) = payload.get(repeated..)
            && !new.is_empty()
        {
            self.advance(new.len() as u64);
            handler.on_data(direction, new, at, out);
        }
    }

    fn advance(&mut self, bytes: u64) {
        self.delivered += bytes;
        self.next = self.next.map(|next| next.wrapping_add(bytes as u32));
    }

    fn close_if_complete<H: StreamHandler>(
        &mut self,
        at: Nanos,
        direction: Direction,
        handler: &mut H,
        out: &mut Vec<H::Event>,
    ) {
        if !self.closed && self.fin.is_some_and(|fin| fin <= self.delivered) {
            self.closed = true;
            handler.on_close(direction, at, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::Direction::{ToClient, ToServer};
    use super::*;

    const CLIENT: &str = "10.0.0.9:40000";
    const SERVER: &str = "10.0.0.1:8080";

    #[derive(Debug, PartialEq, Clone)]
    enum Event {
        Data(Direction, Vec<u8>, Nanos),
        Close(Direction),
    }

    #[derive(Default)]
    struct Recorder {
        gaps: usize,
    }

    impl StreamHandler for Recorder {
        type Event = Event;

        fn on_data(&mut self, direction: Direction, data: &[u8], at: Nanos, out: &mut Vec<Event>) {
            out.push(Event::Data(direction, data.to_vec(), at));
        }

        fn on_close(&mut self, direction: Direction, _: Nanos, out: &mut Vec<Event>) {
            out.push(Event::Close(direction));
        }

        // El primer hueco se tolera y el segundo no.
        fn on_gap(&mut self, _: Direction, _: u64) -> bool {
            self.gaps += 1;
            self.gaps == 1
        }
    }

    /// `push` completa el número de confirmación.
    fn segment(
        direction: Direction,
        flags: u8,
        seq: u32,
        payload: &[u8],
        at: Nanos,
    ) -> Segment<'_> {
        let (client, server) = (CLIENT.parse().unwrap(), SERVER.parse().unwrap());
        let (src, dst) = match direction {
            ToServer => (client, server),
            ToClient => (server, client),
        };
        Segment {
            src,
            dst,
            seq,
            ack: 0,
            flags,
            payload,
            at,
            outgoing: direction == ToClient,
        }
    }

    /// Envía un segmento que solo confirma lo que ya se vio.
    fn push(tcp: &mut TcpReassembler<Recorder>, mut segment: Segment<'_>, out: &mut Vec<Event>) {
        let (src, dst) = (segment.src, segment.dst);
        let find = |client, server| tcp.conns.get(&ConnKey { client, server });
        let opposite = find(src, dst)
            .map(|conn| &conn.to_client)
            .or_else(|| find(dst, src).map(|conn| &conn.to_server));
        segment.ack = opposite.and_then(|flow| flow.next).unwrap_or(0);
        tcp.push(&segment, out);
    }

    struct Wire {
        tcp: TcpReassembler<Recorder>,
        out: Vec<Event>,
    }

    impl Wire {
        /// Conexión establecida: cada sentido empieza en el número inicial más uno.
        fn connected(client_isn: u32, server_isn: u32) -> Self {
            let mut wire = Self {
                tcp: TcpReassembler::new(vec![8080]),
                out: Vec::new(),
            };
            wire.send(segment(ToServer, SYN, client_isn, b"", 0));
            wire.send(segment(ToClient, SYN | ACK, server_isn, b"", 0));
            wire
        }

        fn send(&mut self, segment: Segment<'_>) {
            push(&mut self.tcp, segment, &mut self.out);
        }

        fn confirm(&mut self, direction: Direction, seq: u32, ack: u32) {
            let mut segment = segment(direction, ACK, seq, b"", 1);
            segment.ack = ack;
            self.tcp.push(&segment, &mut self.out);
        }

        fn text(&self, wanted: Direction) -> String {
            let bytes = self.out.iter().filter_map(|event| match event {
                Event::Data(direction, data, _) if *direction == wanted => Some(data.clone()),
                _ => None,
            });
            String::from_utf8(bytes.flatten().collect()).unwrap()
        }
    }

    #[test]
    fn delivers_both_directions_and_releases_on_fin() {
        let mut wire = Wire::connected(100, 900);
        wire.send(segment(ToServer, ACK, 101, b"hello", 1));
        wire.send(segment(ToClient, ACK, 901, b"world", 2));
        wire.send(segment(ToServer, ACK | FIN, 106, b"", 3));
        assert_eq!(wire.tcp.connections(), 1);
        wire.send(segment(ToClient, ACK | FIN, 906, b"!", 4));
        assert_eq!(
            (wire.text(ToServer), wire.text(ToClient)),
            ("hello".into(), "world!".into())
        );
        assert_eq!(wire.out.last(), Some(&Event::Close(ToClient)));
        assert_eq!(wire.tcp.connections(), 0);
    }

    #[test]
    fn reorders_and_removes_retransmissions() {
        let mut wire = Wire::connected(u32::MAX - 3, 0);
        // El número de secuencia da la vuelta a mitad del mensaje.
        let start = u32::MAX - 2;
        wire.send(segment(
            ToServer,
            ACK | FIN,
            start.wrapping_add(6),
            b"gh",
            1,
        ));
        wire.send(segment(ToServer, ACK, start.wrapping_add(3), b"def", 2));
        wire.send(segment(ToServer, ACK, start, b"ab", 3));
        wire.send(segment(ToServer, ACK, start, b"abcd", 4));
        wire.send(segment(ToServer, ACK, start, b"abcdef", 5));
        assert_eq!(wire.text(ToServer), "abcdefgh");
        // Cada dato conserva la marca del paquete en que llegó.
        let times: Vec<Nanos> = wire
            .out
            .iter()
            .filter_map(|e| match e {
                Event::Data(_, _, at) => Some(*at),
                _ => None,
            })
            .collect();
        assert_eq!(times, [3, 4, 2, 1]);
        assert_eq!(wire.out.last(), Some(&Event::Close(ToServer)));
    }

    #[test]
    fn ignores_connections_that_did_not_start_here() {
        let mut tcp = TcpReassembler::<Recorder>::new(vec![8080]);
        let mut out = Vec::new();
        // Datos sin establecimiento, SYN saliente y SYN hacia otro puerto.
        tcp.push(&segment(ToServer, ACK, 5, b"GET", 1), &mut out);
        let mut outgoing = segment(ToServer, SYN, 5, b"", 2);
        outgoing.outgoing = true;
        tcp.push(&outgoing, &mut out);
        let mut other = segment(ToServer, SYN, 5, b"", 3);
        other.dst = "10.0.0.1:22".parse().unwrap();
        tcp.push(&other, &mut out);
        assert!(out.is_empty() && tcp.connections() == 0);
    }

    #[test]
    fn loopback_copies_are_delivered_once() {
        let mut tcp = TcpReassembler::<Recorder>::new(vec![8080]);
        let mut out = Vec::new();
        for (direction, flags, seq, data) in [
            (ToServer, SYN, 10, ""),
            (ToClient, SYN | ACK, 20, ""),
            (ToServer, ACK, 11, "ping"),
            (ToClient, ACK, 21, "pong"),
        ] {
            for outgoing in [true, false] {
                let mut copy = segment(direction, flags, seq, data.as_bytes(), 1);
                copy.outgoing = outgoing;
                push(&mut tcp, copy, &mut out);
            }
        }
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn a_reused_port_starts_a_new_connection() {
        let mut wire = Wire::connected(100, 900);
        wire.send(segment(ToServer, ACK, 101, b"old", 1));
        wire.send(segment(ToServer, SYN, 100, b"", 2)); // retransmisión: no reinicia
        wire.send(segment(ToServer, ACK, 104, b"+", 3));
        wire.send(segment(ToServer, SYN, 5000, b"", 4));
        wire.send(segment(ToServer, ACK, 5001, b"new", 5));
        assert_eq!(wire.text(ToServer), "old+new");
    }

    #[test]
    fn keep_alive_probes_and_resets() {
        let mut wire = Wire::connected(100, 900);
        wire.send(segment(ToServer, ACK, 100, b"", 1));
        wire.send(segment(ToServer, ACK, 100, b"\0", 2));
        wire.send(segment(ToServer, ACK, 101, b"x", 3));
        assert_eq!(wire.text(ToServer), "x");
        wire.send(segment(ToClient, RST, 901, b"", 4));
        assert_eq!(wire.tcp.connections(), 0);
    }

    fn stats(gaps: u64, lost: u64) -> TcpStats {
        TcpStats {
            gaps,
            lost,
            untracked: 0,
        }
    }

    #[test]
    fn data_confirmed_by_the_receiver_but_never_seen_is_skipped() {
        let mut wire = Wire::connected(0, 0);
        wire.send(segment(ToServer, ACK, 1, b"a", 1));
        wire.send(segment(ToServer, ACK, 10, b"c", 2));
        // El servidor aún no recibe lo que falta: puede ser desorden de la red.
        wire.confirm(ToClient, 1, 2);
        assert_eq!(
            (wire.text(ToServer), wire.tcp.stats),
            ("a".into(), stats(0, 0))
        );
        // Ya lo recibió: la captura lo perdió.
        wire.confirm(ToClient, 1, 11);
        assert_eq!(
            (wire.text(ToServer), wire.tcp.stats),
            ("ac".into(), stats(1, 0))
        );
        // Los datos siguientes continúan en su sitio, aunque lleguen repetidos.
        wire.send(segment(ToServer, ACK, 10, b"cd", 3));
        assert_eq!(wire.text(ToServer), "acd");
        // El segundo hueco no se tolera: se abandona la conexión.
        wire.confirm(ToClient, 1, 20);
        assert_eq!((wire.tcp.stats, wire.tcp.connections()), (stats(2, 1), 0));
    }

    #[test]
    fn confirming_the_fin_is_not_a_gap() {
        let mut wire = Wire::connected(0, 0);
        wire.send(segment(ToServer, ACK | FIN, 1, b"a", 1));
        wire.confirm(ToClient, 1, 3);
        assert_eq!(wire.tcp.stats, stats(0, 0));
    }

    #[test]
    fn too_much_data_ahead_of_a_gap_gives_it_up() {
        let mut wire = Wire::connected(0, 0);
        wire.send(segment(ToServer, ACK, 5, &vec![b'x'; MAX_OUT_OF_ORDER], 1));
        assert_eq!(wire.tcp.stats, stats(0, 0));
        wire.send(segment(ToServer, ACK, 5 + MAX_OUT_OF_ORDER as u32, b"y", 2));
        assert_eq!(wire.tcp.stats, stats(1, 0));
        assert_eq!(wire.text(ToServer).len(), MAX_OUT_OF_ORDER + 1);
    }

    #[test]
    fn idle_connections_are_released() {
        let mut wire = Wire::connected(0, 0);
        wire.tcp.evict_idle(IDLE_TIMEOUT - 1);
        assert_eq!(wire.tcp.connections(), 1);
        wire.tcp.evict_idle(IDLE_TIMEOUT);
        assert_eq!(wire.tcp.connections(), 0);
    }

    fn ipv4(payload: &[u8], padding: usize) -> Vec<u8> {
        let mut packet = vec![0x45, 0];
        packet.extend((40 + payload.len() as u16).to_be_bytes());
        packet.extend([0, 0, 0x40, 0, 64, PROTO_TCP, 0, 0, 10, 0, 0, 9, 10, 0, 0, 1]);
        packet.extend(40000u16.to_be_bytes());
        packet.extend(8080u16.to_be_bytes());
        packet.extend(7u32.to_be_bytes());
        packet.extend([0, 0, 0, 0, 0x50, ACK, 0, 0, 0, 0, 0, 0]);
        packet.extend(payload);
        packet.extend(vec![0; padding]);
        packet
    }

    #[test]
    fn parses_ip_packets_without_the_link_padding() {
        let packet = ipv4(b"hi", 4);
        let parsed = Segment::parse(&packet, 1, false).unwrap();
        assert_eq!(parsed, segment(ToServer, ACK, 7, b"hi", 1));

        let mut v6 = vec![0x60, 0, 0, 0, 0, 22, PROTO_TCP, 64];
        v6.extend([0; 15]);
        v6.push(1);
        v6.extend([0; 15]);
        v6.push(1);
        v6.extend(&ipv4(b"hi", 0)[20..]);
        let parsed = Segment::parse(&v6, 1, false).unwrap();
        assert_eq!(
            (parsed.src.to_string(), parsed.payload),
            ("[::1]:40000".into(), &b"hi"[..])
        );
    }

    proptest! {
        #[test]
        fn never_panics_on_arbitrary_packets(mut packet in prop::collection::vec(any::<u8>(), 0..120), version in 4u8..7) {
            if let Some(first) = packet.first_mut() {
                *first = version << 4 | (*first & 0x0f);
            }
            let _ = Segment::parse(&packet, 0, false);
        }

        /// Segmentos desordenados, solapados y repetidos: se entrega el mensaje exacto.
        #[test]
        fn any_arrival_order_rebuilds_the_stream(
            isn in any::<u32>(),
            len in 1usize..200,
            cuts in prop::collection::vec((0usize..200, 1usize..40), 0..60),
            order in any::<prop::sample::Index>(),
        ) {
            let message: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
            let mut parts: Vec<(usize, usize)> = cuts.into_iter().filter(|(start, _)| *start < len)
                .map(|(start, size)| (start, (start + size).min(len))).collect();
            let middle = order.index(parts.len() + 1);
            // Garantiza que todos los bytes lleguen alguna vez.
            for start in (0..len).step_by(7) {
                parts.insert(middle.min(parts.len()), (start, (start + 7).min(len)));
            }
            let mut wire = Wire::connected(isn, 0);
            for (start, end) in parts {
                let seq = isn.wrapping_add(1 + start as u32);
                wire.send(segment(ToServer, ACK, seq, &message[start..end], 1));
            }
            prop_assert_eq!(wire.text(ToServer).into_bytes(), message);
        }
    }
}
