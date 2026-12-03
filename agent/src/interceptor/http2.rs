use std::collections::HashMap;

use telemetry_proto::v1::Protocol;

use super::hpack::{Decoder as HpackDecoder, Name};
use super::stream::{Direction, Exchange, Nanos, ProtocolError};

/// Primeros bytes que envía todo cliente HTTP/2.
pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const FRAME_HEADER: usize = 9;
/// Bloque de encabezados completo, con sus tramas CONTINUATION.
const MAX_HEADER_BLOCK: usize = 256 * 1024;
const MAX_STREAMS: usize = 10_000;

const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const PUSH_PROMISE: u8 = 0x5;
const CONTINUATION: u8 = 0x9;

const END_STREAM: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;

type Result<T> = std::result::Result<T, ProtocolError>;

/// Decodificador de HTTP/2 para gRPC: sigue las tramas y los encabezados, y omite los mensajes.
/// Las peticiones HTTP/2 que no son gRPC se ignoran.
#[derive(Debug, Default)]
pub struct Http2Decoder {
    client: Side,
    server: Side,
    /// Llamadas gRPC sin terminar, por número de stream.
    calls: HashMap<u32, Call>,
    preface_seen: usize,
}

#[derive(Debug, Default)]
struct Side {
    frames: FrameReader,
    hpack: HpackDecoder,
    /// Bloque de encabezados repartido en varias tramas.
    block: Option<HeaderBlock>,
}

#[derive(Debug)]
struct HeaderBlock {
    stream: u32,
    end_stream: bool,
    /// PUSH_PROMISE: solo se decodifica para mantener la tabla HPACK.
    promise: bool,
    started: Nanos,
    bytes: Vec<u8>,
}

#[derive(Debug)]
struct Call {
    started: Nanos,
    http_ok: bool,
    grpc_ok: bool,
}

#[derive(Debug, Default)]
struct Headers {
    is_grpc: bool,
    status: Option<bool>,
    informational: bool,
    grpc_status: Option<bool>,
}

impl Http2Decoder {
    pub fn decode(
        &mut self,
        direction: Direction,
        mut data: &[u8],
        at: Nanos,
        out: &mut Vec<Exchange>,
    ) -> Result<()> {
        if direction == Direction::ToServer && self.preface_seen < PREFACE.len() {
            let len = (PREFACE.len() - self.preface_seen).min(data.len());
            if data[..len] != PREFACE[self.preface_seen..self.preface_seen + len] {
                return Err(ProtocolError);
            }
            self.preface_seen += len;
            data = &data[len..];
        }
        let (side, calls) = match direction {
            Direction::ToServer => (&mut self.client, &mut self.calls),
            Direction::ToClient => (&mut self.server, &mut self.calls),
        };
        let Side {
            frames,
            hpack,
            block,
        } = side;
        frames.read(data, at, |frame| {
            on_frame(direction, frame, hpack, block, calls, out)
        })
    }

    /// Faltan bytes del flujo. Solo se puede continuar si eran contenido de un mensaje: la tabla HPACK
    /// depende de todos los encabezados anteriores.
    pub fn skip_missing(&mut self, direction: Direction, missing: u64) -> bool {
        let frames = match direction {
            Direction::ToServer => &mut self.client.frames,
            Direction::ToClient => &mut self.server.frames,
        };
        let inside = frames.header_len == FRAME_HEADER
            && !frames.is_header_frame()
            && frames.remaining as u64 > missing;
        if inside {
            frames.remaining -= missing as usize;
        }
        inside
    }
}

fn on_frame(
    direction: Direction,
    frame: Frame<'_>,
    hpack: &mut HpackDecoder,
    block: &mut Option<HeaderBlock>,
    calls: &mut HashMap<u32, Call>,
    out: &mut Vec<Exchange>,
) -> Result<()> {
    // Entre HEADERS y END_HEADERS solo puede haber CONTINUATION del mismo stream.
    if let Some(open) = block
        && (frame.kind != CONTINUATION || frame.stream != open.stream)
    {
        return Err(ProtocolError);
    }
    match frame.kind {
        HEADERS | PUSH_PROMISE => {
            let fragment = header_fragment(&frame)?;
            *block = Some(HeaderBlock {
                stream: frame.stream,
                end_stream: frame.kind == HEADERS && frame.flags & END_STREAM != 0,
                promise: frame.kind == PUSH_PROMISE,
                started: frame.started,
                bytes: fragment.to_vec(),
            });
        }
        CONTINUATION => {
            let open = block.as_mut().ok_or(ProtocolError)?;
            if open.bytes.len() + frame.payload.len() > MAX_HEADER_BLOCK {
                return Err(ProtocolError);
            }
            open.bytes.extend_from_slice(frame.payload);
        }
        DATA => {
            if direction == Direction::ToClient && frame.flags & END_STREAM != 0 {
                finish(calls, frame.stream, frame.ended, out);
            }
            return Ok(());
        }
        // Llamada cancelada o rechazada antes de terminar: el cliente no recibe un estado OK.
        RST_STREAM => {
            if let Some(call) = calls.get_mut(&frame.stream) {
                call.grpc_ok = false;
                finish(calls, frame.stream, frame.ended, out);
            }
            return Ok(());
        }
        _ => return Ok(()),
    }
    if frame.flags & END_HEADERS == 0 {
        return Ok(());
    }
    let Some(complete) = block.take() else {
        return Ok(());
    };
    let headers = decode_headers(hpack, &complete.bytes)?;
    if complete.promise {
        return Ok(());
    }
    match direction {
        Direction::ToServer => {
            if headers.is_grpc {
                if calls.len() >= MAX_STREAMS {
                    return Err(ProtocolError);
                }
                calls.entry(complete.stream).or_insert(Call {
                    started: complete.started,
                    http_ok: false,
                    grpc_ok: false,
                });
            }
        }
        Direction::ToClient => {
            if let Some(call) = calls.get_mut(&complete.stream)
                && !headers.informational
            {
                call.http_ok = headers.status.unwrap_or(call.http_ok);
                call.grpc_ok = headers.grpc_status.unwrap_or(call.grpc_ok);
            }
            if complete.end_stream {
                finish(calls, complete.stream, frame.ended, out);
            }
        }
    }
    Ok(())
}

fn finish(calls: &mut HashMap<u32, Call>, stream: u32, at: Nanos, out: &mut Vec<Exchange>) {
    if let Some(call) = calls.remove(&stream) {
        out.push(Exchange {
            protocol: Protocol::Grpc,
            started: call.started,
            ended: at,
            // Sin grpc-status la llamada no terminó correctamente.
            ok: call.http_ok && call.grpc_ok,
        });
    }
}

fn decode_headers(hpack: &mut HpackDecoder, block: &[u8]) -> Result<Headers> {
    let mut headers = Headers::default();
    hpack
        .decode(block, |name, value| match name {
            Name::Status => {
                headers.informational = value.starts_with(b"1");
                headers.status = Some(value == b"200");
            }
            Name::ContentType => headers.is_grpc = value.starts_with(b"application/grpc"),
            Name::GrpcStatus => headers.grpc_status = Some(value == b"0"),
            Name::Other => {}
        })
        .map_err(|_| ProtocolError)?;
    Ok(headers)
}

/// Parte de HEADERS o PUSH_PROMISE que pertenece al bloque HPACK, sin relleno ni prioridad.
fn header_fragment<'a>(frame: &Frame<'a>) -> Result<&'a [u8]> {
    let mut payload = frame.payload;
    let mut padding = 0;
    if frame.flags & PADDED != 0 {
        let (&length, rest) = payload.split_first().ok_or(ProtocolError)?;
        padding = length as usize;
        payload = rest;
    }
    let fixed = match frame.kind {
        PUSH_PROMISE => 4,
        _ if frame.flags & PRIORITY != 0 => 5,
        _ => 0,
    };
    let end = payload.len().checked_sub(padding).ok_or(ProtocolError)?;
    payload.get(fixed..end).ok_or(ProtocolError)
}

struct Frame<'a> {
    kind: u8,
    flags: u8,
    stream: u32,
    /// Vacío en las tramas cuyo contenido no se analiza.
    payload: &'a [u8],
    /// Llegada del primer y del último byte de la trama.
    started: Nanos,
    ended: Nanos,
}

/// Separa las tramas de un sentido de la conexión.
#[derive(Debug, Default)]
struct FrameReader {
    header: [u8; FRAME_HEADER],
    header_len: usize,
    started: Nanos,
    /// Contenido recibido en parte; solo en las tramas de encabezados.
    payload: Vec<u8>,
    /// Bytes de contenido que faltan por recibir.
    remaining: usize,
}

impl FrameReader {
    fn read(
        &mut self,
        mut data: &[u8],
        at: Nanos,
        mut on_frame: impl FnMut(Frame<'_>) -> Result<()>,
    ) -> Result<()> {
        while !data.is_empty() {
            if self.header_len < FRAME_HEADER {
                if self.header_len == 0 {
                    self.started = at;
                }
                let len = (FRAME_HEADER - self.header_len).min(data.len());
                self.header[self.header_len..self.header_len + len].copy_from_slice(&data[..len]);
                self.header_len += len;
                data = &data[len..];
                if self.header_len < FRAME_HEADER {
                    return Ok(());
                }
                let [a, b, c, ..] = self.header;
                self.remaining = u32::from_be_bytes([0, a, b, c]) as usize;
                if self.is_header_frame() && self.remaining > MAX_HEADER_BLOCK {
                    return Err(ProtocolError);
                }
            }
            let (chunk, rest) = data.split_at(self.remaining.min(data.len()));
            data = rest;
            self.remaining -= chunk.len();
            // Caso habitual: la trama llega entera y no hace falta copiarla.
            let buffered = !self.payload.is_empty();
            if self.is_header_frame() && (buffered || self.remaining > 0) {
                self.payload.extend_from_slice(chunk);
            }
            if self.remaining > 0 {
                return Ok(());
            }
            let payload = match (self.is_header_frame(), buffered) {
                (false, _) => &[][..],
                (true, false) => chunk,
                (true, true) => &self.payload,
            };
            let [_, _, _, kind, flags, s0, s1, s2, s3] = self.header;
            on_frame(Frame {
                kind,
                flags,
                // El bit superior está reservado.
                stream: u32::from_be_bytes([s0, s1, s2, s3]) & 0x7fff_ffff,
                payload,
                started: self.started,
                ended: at,
            })?;
            self.payload.clear();
            self.header_len = 0;
        }
        Ok(())
    }

    fn is_header_frame(&self) -> bool {
        matches!(self.header[3], HEADERS | PUSH_PROMISE | CONTINUATION)
    }
}

#[cfg(test)]
mod tests {
    use super::Direction::{ToClient, ToServer};
    use super::*;

    fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        out.extend([kind, flags]);
        out.extend(stream.to_be_bytes());
        out.extend(payload);
        out
    }

    fn literal(name: &str, value: &str) -> Vec<u8> {
        let mut out = vec![0, name.len() as u8];
        out.extend(name.bytes());
        out.push(value.len() as u8);
        out.extend(value.bytes());
        out
    }

    const STATUS_200: &[u8] = &[0x88];

    fn request(stream: u32) -> Vec<u8> {
        frame(
            HEADERS,
            END_HEADERS,
            stream,
            &literal("content-type", "application/grpc+proto"),
        )
    }

    fn response(stream: u32) -> Vec<u8> {
        frame(HEADERS, END_HEADERS, stream, STATUS_200)
    }

    fn trailers(stream: u32, status: &str) -> Vec<u8> {
        frame(
            HEADERS,
            END_HEADERS | END_STREAM,
            stream,
            &literal("grpc-status", status),
        )
    }

    fn run(steps: &[(Direction, Vec<u8>)]) -> Vec<(Nanos, Nanos, bool)> {
        let mut decoder = Http2Decoder::default();
        let mut out = Vec::new();
        decoder.decode(ToServer, PREFACE, 0, &mut out).unwrap();
        for (at, (direction, data)) in (1..).zip(steps) {
            decoder.decode(*direction, data, at, &mut out).unwrap();
        }
        out.iter().map(|e| (e.started, e.ended, e.ok)).collect()
    }

    #[test]
    fn unary_call_ends_with_its_trailers() {
        let exchanges = run(&[
            (ToServer, frame(0x4, 0, 0, &[])),
            (ToServer, request(1)),
            (ToServer, frame(DATA, END_STREAM, 1, b"question")),
            (ToClient, response(1)),
            (ToClient, frame(DATA, 0, 1, b"answer")),
            (ToClient, trailers(1, "0")),
        ]);
        assert_eq!(exchanges, [(2, 6, true)]);
    }

    #[test]
    fn multiplexed_calls_are_told_apart() {
        let exchanges = run(&[
            (ToServer, [request(1), request(3)].concat()),
            (ToServer, request(5)),
            (ToClient, [response(5), trailers(5, "0")].concat()),
            (ToClient, response(1)),
            (ToClient, [response(3), trailers(3, "14")].concat()),
            (ToClient, trailers(1, "0")),
        ]);
        assert_eq!(exchanges, [(2, 3, true), (1, 5, false), (1, 6, true)]);
    }

    #[test]
    fn failures_are_any_outcome_other_than_grpc_ok() {
        let only_trailers = [STATUS_200, &literal("grpc-status", "5")].concat();
        let http_error = [literal(":status", "503"), literal("grpc-status", "0")].concat();
        let last = END_HEADERS | END_STREAM;
        let exchanges = run(&[
            (ToServer, [1, 3, 5, 7, 9].map(request).concat()),
            (ToClient, frame(HEADERS, last, 1, &only_trailers)),
            (ToClient, frame(HEADERS, last, 3, &http_error)),
            // Termina sin grpc-status.
            (
                ToClient,
                [response(5), frame(DATA, END_STREAM, 5, b"x")].concat(),
            ),
            // Cancelada por el cliente y rechazada por el servidor.
            (ToServer, frame(RST_STREAM, 0, 7, &[0, 0, 0, 8])),
            (ToClient, frame(RST_STREAM, 0, 9, &[0, 0, 0, 7])),
        ]);
        let oks: Vec<bool> = exchanges.iter().map(|e| e.2).collect();
        assert_eq!(oks, [false; 5]);
    }

    #[test]
    fn reset_after_the_response_is_not_counted_again() {
        let exchanges = run(&[
            (ToServer, request(1)),
            (
                ToClient,
                [
                    response(1),
                    trailers(1, "0"),
                    frame(RST_STREAM, 0, 1, &[0; 4]),
                ]
                .concat(),
            ),
        ]);
        assert_eq!(exchanges, [(1, 2, true)]);
    }

    #[test]
    fn requests_that_are_not_grpc_are_ignored() {
        let exchanges = run(&[
            (
                ToServer,
                frame(
                    HEADERS,
                    END_HEADERS | END_STREAM,
                    1,
                    &literal("accept", "text/html"),
                ),
            ),
            (
                ToClient,
                frame(HEADERS, END_HEADERS | END_STREAM, 1, STATUS_200),
            ),
        ]);
        assert!(exchanges.is_empty());
    }

    #[test]
    fn padding_priority_and_continuation_are_removed_from_the_block() {
        let block = literal("content-type", "application/grpc");
        let (first, second) = block.split_at(7);
        let padded = [&[3], &[0; 5][..], first, &[0; 3]].concat();
        let exchanges = run(&[
            (ToServer, frame(HEADERS, PADDED | PRIORITY, 1, &padded)),
            (ToServer, frame(CONTINUATION, END_HEADERS, 1, second)),
            (ToClient, [response(1), trailers(1, "0")].concat()),
        ]);
        assert_eq!(exchanges, [(1, 3, true)]);
    }

    #[test]
    fn the_result_does_not_depend_on_how_tcp_splits_the_data() {
        let to_server = [
            PREFACE,
            &request(1),
            &frame(DATA, END_STREAM, 1, &[7; 300]),
            &request(3),
        ]
        .concat();
        let to_client = [
            response(1),
            frame(DATA, 0, 1, &[0xff; 700]),
            trailers(1, "0"),
            response(3),
            frame(DATA, 0, 3, &[]),
            trailers(3, "13"),
        ]
        .concat();
        for size in 1..=to_client.len() {
            let (mut decoder, mut out) = (Http2Decoder::default(), Vec::new());
            for part in to_server.chunks(size) {
                decoder.decode(ToServer, part, 1, &mut out).unwrap();
            }
            for part in to_client.chunks(size) {
                decoder.decode(ToClient, part, 2, &mut out).unwrap();
            }
            let oks: Vec<bool> = out.iter().map(|e| e.ok).collect();
            assert_eq!(oks, [true, false], "segments of {size} bytes");
        }
    }

    #[test]
    fn losing_part_of_a_message_does_not_lose_the_call() {
        let (mut decoder, mut out) = (Http2Decoder::default(), Vec::new());
        decoder.decode(ToServer, PREFACE, 0, &mut out).unwrap();
        decoder.decode(ToServer, &request(1), 1, &mut out).unwrap();
        let message = [response(1), frame(DATA, 0, 1, &[7; 1000])].concat();
        let (start, end) = message.split_at(message.len() - 10);
        decoder
            .decode(ToClient, &start[..start.len() - 500], 2, &mut out)
            .unwrap();
        assert!(decoder.skip_missing(ToClient, 500));
        decoder
            .decode(ToClient, &[end, &trailers(1, "0")].concat(), 3, &mut out)
            .unwrap();
        assert_eq!((out.len(), out[0].ok), (1, true));
        // Entre tramas pudo haber encabezados.
        assert!(!decoder.skip_missing(ToClient, 1));
    }

    #[test]
    fn invalid_frames_stop_the_analysis() {
        let oversized_padding = frame(HEADERS, END_HEADERS | PADDED, 1, &[200, 1, 2]);
        let interleaved = [frame(HEADERS, 0, 1, &[]), frame(DATA, 0, 1, b"x")].concat();
        let huge = [0xff, 0xff, 0xff, HEADERS, 0, 0, 0, 0, 1, 0];
        let bad_hpack = frame(HEADERS, END_HEADERS, 1, &[0x80]);
        for data in [&oversized_padding[..], &interleaved, &huge, &bad_hpack] {
            let mut decoder = Http2Decoder::default();
            decoder
                .decode(ToServer, PREFACE, 0, &mut Vec::new())
                .unwrap();
            assert_eq!(
                decoder.decode(ToServer, data, 0, &mut Vec::new()),
                Err(ProtocolError)
            );
        }
    }
}
