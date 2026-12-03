use super::http1::{Http1Decoder, starts_request};
use super::http2::{Http2Decoder, PREFACE};
use super::stream::{Direction, Exchange, Nanos};
use super::tcp::StreamHandler;

/// Datos del servidor anteriores a los primeros bytes del cliente: en HTTP/2 puede empezar él con SETTINGS.
const MAX_EARLY: usize = 16 * 1024;

/// Identifica el protocolo de una conexión por sus primeros bytes y la entrega a su decodificador.
#[derive(Debug)]
pub enum ConnectionDecoder {
    Unknown {
        client: Vec<u8>,
        client_at: Nanos,
        server: Vec<(Vec<u8>, Nanos)>,
    },
    Http1(Http1Decoder),
    Http2(Box<Http2Decoder>),
    /// Otro protocolo (p. ej. TLS) o un flujo que dejó de ser válido.
    Ignored,
}

impl Default for ConnectionDecoder {
    fn default() -> Self {
        Self::Unknown {
            client: Vec::new(),
            client_at: 0,
            server: Vec::new(),
        }
    }
}

impl ConnectionDecoder {
    fn decode(&mut self, direction: Direction, data: &[u8], at: Nanos, out: &mut Vec<Exchange>) {
        let result = match self {
            Self::Http1(decoder) => decoder.decode(direction, data, at, out),
            Self::Http2(decoder) => decoder.decode(direction, data, at, out),
            Self::Unknown { .. } | Self::Ignored => Ok(()),
        };
        if result.is_err() {
            *self = Self::Ignored;
        }
    }

    /// `None` mientras los bytes recibidos no basten para decidir.
    fn detect(start: &[u8]) -> Option<Self> {
        let compared = start.len().min(PREFACE.len());
        if start[..compared] == PREFACE[..compared] {
            return (compared == PREFACE.len()).then(|| Self::Http2(Box::default()));
        }
        if starts_request(start) {
            return Some(Self::Http1(Http1Decoder::default()));
        }
        // Aún puede ser un método HTTP incompleto.
        let incomplete = start.len() < 18
            && start
                .iter()
                .position(|b| !b.is_ascii_uppercase())
                .is_none_or(|end| end + 1 == start.len() && start[end] == b' ');
        (!incomplete).then_some(Self::Ignored)
    }
}

impl StreamHandler for ConnectionDecoder {
    type Event = Exchange;

    fn on_data(&mut self, direction: Direction, data: &[u8], at: Nanos, out: &mut Vec<Exchange>) {
        let Self::Unknown {
            client,
            client_at,
            server,
        } = self
        else {
            return self.decode(direction, data, at, out);
        };
        if direction == Direction::ToClient {
            let early: usize = server.iter().map(|(data, _)| data.len()).sum();
            if early + data.len() > MAX_EARLY {
                *self = Self::Ignored;
            } else {
                server.push((data.to_vec(), at));
            }
            return;
        }
        // El inicio de la petición es la llegada de su primer byte, aunque el método venga partido.
        if client.is_empty() {
            *client_at = at;
        }
        client.extend_from_slice(data);
        let Some(decoder) = Self::detect(client) else {
            return;
        };
        let (client, client_at) = (std::mem::take(client), *client_at);
        let server = std::mem::take(server);
        *self = decoder;
        self.decode(Direction::ToServer, &client, client_at, out);
        for (data, at) in server {
            self.decode(Direction::ToClient, &data, at, out);
        }
    }

    fn on_close(&mut self, direction: Direction, at: Nanos, out: &mut Vec<Exchange>) {
        if let (Self::Http1(decoder), Direction::ToClient) = (self, direction) {
            decoder.server_closed(at, out);
        }
    }

    fn on_gap(&mut self, direction: Direction, missing: u64) -> bool {
        match self {
            Self::Http1(decoder) => {
                decoder.skip_missing(direction, missing);
                true
            }
            Self::Http2(decoder) => decoder.skip_missing(direction, missing),
            Self::Unknown { .. } | Self::Ignored => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::Direction::{ToClient, ToServer};
    use super::*;

    fn kind(start: &[u8]) -> &'static str {
        match ConnectionDecoder::detect(start) {
            None => "undecided",
            Some(ConnectionDecoder::Http1(_)) => "http1",
            Some(ConnectionDecoder::Http2(_)) => "http2",
            Some(_) => "ignored",
        }
    }

    #[test]
    fn detects_the_protocol_by_its_first_bytes() {
        for (start, expected) in [
            (&b"GET / HTTP/1.1"[..], "http1"),
            (b"POST /", "http1"),
            (b"OPTIONS *", "http1"),
            (b"P", "undecided"),
            (b"PO", "undecided"),
            (b"GET ", "undecided"),
            (&PREFACE[..10], "undecided"),
            (PREFACE, "http2"),
            (b"\x16\x03\x01\x02", "ignored"),
            (b"SSH-2.0", "ignored"),
            (b"hello", "ignored"),
        ] {
            assert_eq!(
                kind(start),
                expected,
                "{:?}",
                String::from_utf8_lossy(start)
            );
        }
    }

    #[test]
    fn request_split_in_the_method_keeps_its_first_timestamp() {
        let mut decoder = ConnectionDecoder::default();
        let mut out = Vec::new();
        for (at, part) in [(5, "G"), (6, "ET"), (7, " / HTTP/1.1\r\n"), (8, "\r\n")] {
            decoder.on_data(ToServer, part.as_bytes(), at, &mut out);
        }
        decoder.on_data(
            ToClient,
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            9,
            &mut out,
        );
        assert_eq!((out[0].started, out[0].ended), (5, 9));
    }

    #[test]
    fn server_settings_may_arrive_before_the_client_preface() {
        let mut decoder = ConnectionDecoder::default();
        let mut out = Vec::new();
        decoder.on_data(ToClient, &[0, 0, 0, 4, 0, 0, 0, 0, 0], 1, &mut out);
        decoder.on_data(ToServer, PREFACE, 2, &mut out);
        assert!(matches!(decoder, ConnectionDecoder::Http2(_)));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(3_000))]

        /// El tráfico de la red no es de confianza: ningún contenido puede detener el agente.
        #[test]
        fn never_panics_on_arbitrary_streams(
            start in prop_oneof![
                Just(PREFACE.to_vec()),
                Just(b"GET / HTTP/1.1\r\n\r\n".to_vec()),
                Just(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec()),
                Just(vec![]),
            ],
            parts in prop::collection::vec((any::<bool>(), chunk()), 0..20),
        ) {
            let mut decoder = ConnectionDecoder::default();
            let mut out = Vec::new();
            decoder.on_data(ToServer, &start, 0, &mut out);
            for (at, (up, data)) in (1..).zip(&parts) {
                decoder.on_data(if *up { ToServer } else { ToClient }, data, at, &mut out);
            }
            decoder.on_gap(ToServer, 5);
            decoder.on_close(ToClient, 99, &mut out);
        }
    }

    /// Bytes al azar, tramas HTTP/2 con contenido al azar y fragmentos de HTTP/1.1.
    fn chunk() -> impl Strategy<Value = Vec<u8>> {
        let frame = (
            prop::collection::vec(any::<u8>(), 0..40),
            0u8..10,
            any::<u8>(),
            0u8..4,
        )
            .prop_map(|(payload, kind, flags, stream)| {
                let mut out = vec![0, 0, payload.len() as u8, kind, flags, 0, 0, 0, stream];
                out.extend(payload);
                out
            });
        let text = prop::sample::select(vec![
            "HTTP/1.1 200 OK\r\n",
            "Content-Length: 5\r\n",
            "Transfer-Encoding: chunked\r\n",
            "\r\n",
            "5\r\nhello\r\n",
            "0\r\n\r\n",
            "GET / HTTP/1.1\r\n",
            "HTTP/1.1 100 Continue\r\n\r\n",
            "HTTP/1.1 101 X\r\n\r\n",
            "ffffff",
        ]);
        prop_oneof![
            prop::collection::vec(any::<u8>(), 0..60),
            frame,
            text.prop_map(|t| t.as_bytes().to_vec()),
        ]
    }
}
