use std::collections::VecDeque;

use telemetry_proto::v1::Protocol;

use super::stream::{Direction, Exchange, Nanos, ProtocolError};

/// Encabezados de un mensaje: los servidores habituales admiten entre 8 y 64 KiB.
const MAX_HEAD: usize = 64 * 1024;
const MAX_HEADERS: usize = 128;
/// Línea de tamaño o de cola en un cuerpo por fragmentos.
const MAX_CHUNK_LINE: usize = 8 * 1024;
const MAX_PIPELINED: usize = 1024;

type Result<T> = std::result::Result<T, ProtocolError>;

/// Decodificador de HTTP/1.1: analiza los encabezados y omite los cuerpos.
#[derive(Debug, Default)]
pub struct Http1Decoder {
    requests: MessageReader,
    responses: MessageReader,
    /// Peticiones sin respuesta, en orden de llegada.
    pending: VecDeque<Request>,
    /// Respuesta en curso: petición a la que corresponde y código de estado.
    current: Option<(Request, u16)>,
    /// Tras CONNECT o un cambio de protocolo el flujo ya no es HTTP.
    tunnel: bool,
}

#[derive(Debug, Clone, Copy)]
struct Request {
    started: Nanos,
    kind: RequestKind,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum RequestKind {
    Head,
    Connect,
    Other,
}

impl Http1Decoder {
    pub fn decode(
        &mut self,
        direction: Direction,
        data: &[u8],
        at: Nanos,
        out: &mut Vec<Exchange>,
    ) -> Result<()> {
        if self.tunnel {
            return Ok(());
        }
        match direction {
            Direction::ToServer => self.on_request_data(data, at),
            Direction::ToClient => self.on_response_data(data, at, out),
        }
    }

    /// El servidor cerró su lado: termina la respuesta cuyo cuerpo llega hasta el cierre.
    pub fn server_closed(&mut self, at: Nanos, out: &mut Vec<Exchange>) {
        if matches!(self.responses.state, State::UntilClose) {
            self.responses.state = State::Head;
            self.finish(at, out);
        }
    }

    /// Faltan bytes del flujo. Dentro de un cuerpo no afectan; si no, se abandona lo que estaba en curso
    /// y se busca la siguiente petición.
    pub fn skip_missing(&mut self, direction: Direction, missing: u64) {
        let reader = match direction {
            Direction::ToServer => &mut self.requests,
            Direction::ToClient => &mut self.responses,
        };
        if !self.tunnel && !reader.skip_missing(missing) {
            self.pending.clear();
            self.current = None;
            self.requests = MessageReader::seeking();
            self.responses = MessageReader::seeking();
        }
    }

    fn on_request_data(&mut self, mut data: &[u8], at: Nanos) -> Result<()> {
        if self.requests.is_seeking() {
            if !starts_request(data) {
                return Ok(());
            }
            self.requests.state = State::Head;
        }
        loop {
            self.requests.skip_body(&mut data)?;
            if self.requests.in_body() || data.is_empty() {
                return Ok(());
            }
            let pending = &mut self.pending;
            let found = self.requests.read_head(&mut data, at, |head, started| {
                let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                let mut request = httparse::Request::new(&mut headers);
                request.parse(head).map_err(|_| ProtocolError)?;
                let kind = match request.method {
                    Some("HEAD") => RequestKind::Head,
                    Some("CONNECT") => RequestKind::Connect,
                    _ => RequestKind::Other,
                };
                if pending.len() >= MAX_PIPELINED {
                    return Err(ProtocolError);
                }
                pending.push_back(Request { started, kind });
                // Una petición sin longitud declarada no tiene cuerpo.
                Ok(body_of(request.headers)?.unwrap_or(State::Head))
            })?;
            if !found {
                return Ok(());
            }
        }
    }

    fn on_response_data(
        &mut self,
        mut data: &[u8],
        at: Nanos,
        out: &mut Vec<Exchange>,
    ) -> Result<()> {
        if self.responses.is_seeking() {
            // Antes de la siguiente petición solo puede llegar el resto de una respuesta perdida.
            if self.pending.is_empty() || !data.starts_with(b"HTTP/1.") {
                return Ok(());
            }
            self.responses.state = State::Head;
        }
        loop {
            let was_in_body = self.responses.in_body();
            self.responses.skip_body(&mut data)?;
            if self.responses.in_body() {
                return Ok(());
            }
            if was_in_body {
                self.finish(at, out);
            }
            if data.is_empty() {
                return Ok(());
            }
            let (pending, current, tunnel) =
                (&mut self.pending, &mut self.current, &mut self.tunnel);
            let found = self.responses.read_head(&mut data, at, |head, _| {
                let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                let mut response = httparse::Response::new(&mut headers);
                response.parse(head).map_err(|_| ProtocolError)?;
                let code = response.code.ok_or(ProtocolError)?;
                // 100 Continue y similares preceden a la respuesta definitiva.
                if (100..200).contains(&code) && code != 101 {
                    return Ok(State::Head);
                }
                // Sin petición asociada (p. ej. un 408 por inactividad) no hay nada que medir.
                *current = pending.pop_front().map(|request| (request, code));
                let kind = current.map_or(RequestKind::Other, |(request, _)| request.kind);
                *tunnel =
                    code == 101 || (kind == RequestKind::Connect && (200..300).contains(&code));
                if *tunnel || kind == RequestKind::Head || code == 204 || code == 304 {
                    return Ok(State::Head);
                }
                Ok(body_of(response.headers)?.unwrap_or(State::UntilClose))
            })?;
            if !found {
                return Ok(());
            }
            if !self.responses.in_body() {
                self.finish(at, out);
            }
            if self.tunnel {
                return Ok(());
            }
        }
    }

    fn finish(&mut self, at: Nanos, out: &mut Vec<Exchange>) {
        if let Some((request, code)) = self.current.take() {
            out.push(Exchange {
                protocol: Protocol::Http1,
                started: request.started,
                ended: at,
                ok: code < 400,
            });
        }
    }
}

/// `true` si los datos empiezan por una línea de petición: método en mayúsculas, espacio y destino.
pub fn starts_request(data: &[u8]) -> bool {
    let method = data.iter().take_while(|b| b.is_ascii_uppercase()).count();
    (3..=16).contains(&method)
        && data.get(method) == Some(&b' ')
        && data
            .get(method + 1)
            .is_some_and(|&b| b == b'/' || b == b'*' || b.is_ascii_alphanumeric())
}

/// Cuerpo según los encabezados; `None` si no declaran longitud. `Transfer-Encoding` tiene prioridad.
fn body_of(headers: &[httparse::Header<'_>]) -> Result<Option<State>> {
    let mut length = None;
    for header in headers {
        if header.name.eq_ignore_ascii_case("transfer-encoding") {
            let value = header.value.to_ascii_lowercase();
            if value.trim_ascii_end().ends_with(b"chunked") {
                return Ok(Some(State::Chunked(Chunk::Size {
                    value: 0,
                    digits: 0,
                    line: 0,
                })));
            }
            return Ok(None);
        }
        if header.name.eq_ignore_ascii_case("content-length") {
            let value = std::str::from_utf8(header.value).map_err(|_| ProtocolError)?;
            let value: u64 = value.trim().parse().map_err(|_| ProtocolError)?;
            length = Some(if value == 0 {
                State::Head
            } else {
                State::Length(value)
            });
        }
    }
    Ok(length)
}

/// Lee los mensajes de un sentido de la conexión.
#[derive(Debug, Default)]
struct MessageReader {
    state: State,
    /// Encabezados recibidos en parte.
    head: Vec<u8>,
    /// Llegada del primer byte del mensaje.
    started: Nanos,
}

#[derive(Debug, Default)]
enum State {
    #[default]
    Head,
    Length(u64),
    Chunked(Chunk),
    UntilClose,
    Seeking,
}

#[derive(Debug)]
enum Chunk {
    Size {
        value: u64,
        digits: u8,
        line: usize,
    },
    Data(u64),
    /// Fin de línea tras los datos del fragmento.
    DataEnd,
    /// Campos de cola tras el último fragmento: terminan en una línea vacía.
    Trailer {
        line: usize,
        total: usize,
    },
}

impl MessageReader {
    fn seeking() -> Self {
        Self {
            state: State::Seeking,
            ..Default::default()
        }
    }

    fn is_seeking(&self) -> bool {
        matches!(self.state, State::Seeking)
    }

    fn in_body(&self) -> bool {
        matches!(
            self.state,
            State::Length(_) | State::Chunked(_) | State::UntilClose
        )
    }

    /// Reúne los encabezados y, si están completos, pasa al estado que indica `parse`.
    fn read_head(
        &mut self,
        data: &mut &[u8],
        at: Nanos,
        parse: impl FnOnce(&[u8], Nanos) -> Result<State>,
    ) -> Result<bool> {
        if self.head.is_empty() {
            // Se admite un fin de línea sobrante entre mensajes.
            while let [b'\r' | b'\n', rest @ ..] = *data {
                *data = rest;
            }
            if data.is_empty() {
                return Ok(false);
            }
            self.started = at;
            // Caso habitual: los encabezados llegan en un solo segmento y no hace falta copiarlos.
            if let Some(end) = head_end(data, 0) {
                let (head, rest) = data.split_at(end);
                *data = rest;
                self.state = parse(head, at)?;
                return Ok(true);
            }
        }
        let known = self.head.len();
        let room = (MAX_HEAD + 4).saturating_sub(known).min(data.len());
        self.head.extend_from_slice(&data[..room]);
        let Some(end) = head_end(&self.head, known.saturating_sub(3)) else {
            if self.head.len() > MAX_HEAD {
                return Err(ProtocolError);
            }
            *data = &[];
            return Ok(false);
        };
        *data = &data[end - known..];
        let mut head = std::mem::take(&mut self.head);
        head.truncate(end);
        self.state = parse(&head, self.started)?;
        Ok(true)
    }

    /// `true` si los bytes que faltan son del cuerpo en curso y no incluyen su final.
    fn skip_missing(&mut self, missing: u64) -> bool {
        match &mut self.state {
            State::Length(remaining) | State::Chunked(Chunk::Data(remaining))
                if *remaining > missing =>
            {
                *remaining -= missing;
                true
            }
            State::UntilClose => true,
            _ => false,
        }
    }

    /// Avanza por el cuerpo sin analizarlo; al terminar vuelve a `Head`.
    fn skip_body(&mut self, data: &mut &[u8]) -> Result<()> {
        match &mut self.state {
            State::Head | State::Seeking => {}
            State::UntilClose => *data = &[],
            State::Length(remaining) => {
                advance(data, remaining);
                if *remaining == 0 {
                    self.state = State::Head;
                }
            }
            State::Chunked(chunk) => {
                if chunk.skip(data)? {
                    self.state = State::Head;
                }
            }
        }
        Ok(())
    }
}

impl Chunk {
    /// `true` cuando termina el cuerpo.
    fn skip(&mut self, data: &mut &[u8]) -> Result<bool> {
        loop {
            if let Self::Data(remaining) = self {
                advance(data, remaining);
                if *remaining > 0 {
                    return Ok(false);
                }
                *self = Self::DataEnd;
            }
            let Some((&byte, rest)) = data.split_first() else {
                return Ok(false);
            };
            *data = rest;
            match self {
                Self::Data(_) => {}
                Self::DataEnd => match byte {
                    b'\r' => {}
                    b'\n' => {
                        *self = Self::Size {
                            value: 0,
                            digits: 0,
                            line: 0,
                        }
                    }
                    _ => return Err(ProtocolError),
                },
                Self::Size {
                    value,
                    digits,
                    line,
                } => {
                    *line += 1;
                    if byte == b'\n' {
                        if *digits == 0 {
                            return Err(ProtocolError);
                        }
                        *self = match *value {
                            0 => Self::Trailer { line: 0, total: 0 },
                            size => Self::Data(size),
                        };
                    } else if *line == usize::from(*digits) + 1
                        && let Some(digit) = (byte as char).to_digit(16)
                    {
                        // Hasta 15 dígitos no hay desbordamiento.
                        if *digits == 15 {
                            return Err(ProtocolError);
                        }
                        *value = *value << 4 | u64::from(digit);
                        *digits += 1;
                    } else if *digits == 0 || *line > MAX_CHUNK_LINE {
                        return Err(ProtocolError);
                    }
                    // Lo que sigue a los dígitos son extensiones del fragmento, que se omiten.
                }
                Self::Trailer { line, total } => {
                    *total += 1;
                    match byte {
                        b'\n' if *line == 0 => return Ok(true),
                        b'\n' => *line = 0,
                        b'\r' => {}
                        _ => *line += 1,
                    }
                    if *total > MAX_HEAD {
                        return Err(ProtocolError);
                    }
                }
            }
        }
    }
}

fn advance(data: &mut &[u8], remaining: &mut u64) {
    let skipped = (*remaining).min(data.len() as u64);
    *data = &data[skipped as usize..];
    *remaining -= skipped;
}

/// Posición siguiente a la línea vacía que cierra los encabezados.
fn head_end(data: &[u8], from: usize) -> Option<usize> {
    data[from..]
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| from + position + 4)
}

#[cfg(test)]
mod tests {
    use super::Direction::{ToClient, ToServer};
    use super::*;

    /// (inicio, fin, éxito) de cada petición. El instante de cada tramo es su posición en la lista.
    fn run(steps: &[(Direction, &str)]) -> Vec<(Nanos, Nanos, bool)> {
        let mut decoder = Http1Decoder::default();
        run_with(&mut decoder, steps, 0)
    }

    fn run_with(
        decoder: &mut Http1Decoder,
        steps: &[(Direction, &str)],
        from: Nanos,
    ) -> Vec<(Nanos, Nanos, bool)> {
        let mut out = Vec::new();
        for (at, (direction, data)) in (from..).zip(steps) {
            decoder
                .decode(*direction, data.as_bytes(), at, &mut out)
                .unwrap();
        }
        out.iter().map(|e| (e.started, e.ended, e.ok)).collect()
    }

    const GET: (Direction, &str) = (ToServer, "GET / HTTP/1.1\r\nHost: a\r\n\r\n");

    #[test]
    fn content_length_response_ends_with_its_last_byte() {
        let exchanges = run(&[
            GET,
            (ToClient, "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n"),
            (ToClient, "01234"),
            (ToClient, "56789"),
        ]);
        assert_eq!(exchanges, [(0, 3, true)]);
    }

    #[test]
    fn keep_alive_connection_yields_one_exchange_per_request() {
        let exchanges = run(&[
            GET,
            (ToClient, "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok"),
            (ToServer, "POST /x HTTP/1.1\r\nContent-Length: 3\r\n\r\n"),
            (ToServer, "abc"),
            (
                ToClient,
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n",
            ),
            GET,
            (
                ToClient,
                "HTTP/1.1 404 Not Found\r\nContent-Length: 1\r\n\r\nx",
            ),
        ]);
        assert_eq!(exchanges, [(0, 1, true), (2, 4, false), (5, 6, false)]);
    }

    #[test]
    fn chunked_bodies_with_extensions_and_trailers() {
        let exchanges = run(&[
            (
                ToServer,
                "PUT / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nGET \r\n0\r\n\r\n",
            ),
            (
                ToClient,
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n5;ext=1\r\nhe",
            ),
            (ToClient, "llo\r"),
            (ToClient, "\nA\r\n0123456789\r\n0\r\nX-Trailer: v\r\n"),
            (ToClient, "\r\n"),
            GET,
            (ToClient, "HTTP/1.1 204 No Content\r\n\r\n"),
        ]);
        assert_eq!(exchanges, [(0, 4, true), (5, 6, true)]);
    }

    #[test]
    fn responses_without_body_do_not_consume_the_next_message() {
        let exchanges = run(&[
            (ToServer, "HEAD / HTTP/1.1\r\n\r\n"),
            (ToClient, "HTTP/1.1 200 OK\r\nContent-Length: 5000\r\n\r\n"),
            GET,
            (
                ToClient,
                "HTTP/1.1 304 Not Modified\r\nContent-Length: 77\r\n\r\n",
            ),
            GET,
            (ToClient, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
        ]);
        assert_eq!(exchanges, [(0, 1, true), (2, 3, true), (4, 5, true)]);
    }

    #[test]
    fn pipelined_requests_are_answered_in_order() {
        let exchanges = run(&[
            (ToServer, "GET /1 HTTP/1.1\r\n\r\nGET /2 HTTP/1.1\r\n\r\n"),
            GET,
            (
                ToClient,
                "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\naHTTP/1.1 503 Busy\r\nContent-Length: 1\r\n\r\nb",
            ),
            (ToClient, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nc"),
        ]);
        assert_eq!(exchanges, [(0, 2, true), (0, 2, false), (1, 3, true)]);
    }

    #[test]
    fn continue_is_not_the_final_response() {
        let exchanges = run(&[
            (
                ToServer,
                "POST / HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n",
            ),
            (ToClient, "HTTP/1.1 100 Continue\r\n\r\n"),
            (ToServer, "ab"),
            (
                ToClient,
                "HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n",
            ),
        ]);
        assert_eq!(exchanges, [(0, 3, true)]);
    }

    #[test]
    fn response_without_length_ends_when_the_server_closes() {
        let mut decoder = Http1Decoder::default();
        let steps = [
            GET,
            (ToClient, "HTTP/1.0 200 OK\r\n\r\nsome"),
            (ToClient, " data"),
        ];
        assert!(run_with(&mut decoder, &steps, 0).is_empty());
        let mut out = Vec::new();
        decoder.server_closed(9, &mut out);
        assert_eq!((out[0].started, out[0].ended, out[0].ok), (0, 9, true));
        decoder.server_closed(10, &mut out);
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn upgraded_connections_count_once_and_are_then_ignored() {
        let exchanges = run(&[
            (ToServer, "GET /ws HTTP/1.1\r\nUpgrade: websocket\r\n\r\n"),
            (
                ToClient,
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n\u{1}\u{2}",
            ),
            (ToServer, "\u{3}\u{4} binary"),
            (ToClient, "more"),
        ]);
        assert_eq!(exchanges, [(0, 1, true)]);
    }

    #[test]
    fn the_result_does_not_depend_on_how_tcp_splits_the_data() {
        let request = "POST /a HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\nGET /b HTTP/1.1\r\n\r\n";
        let response = "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n0123456789abcdef\r\n0\r\n\r\nHTTP/1.1 500 Error\r\nContent-Length: 4\r\n\r\nfail";
        for size in 1..=response.len() {
            let mut decoder = Http1Decoder::default();
            let mut out = Vec::new();
            for part in request.as_bytes().chunks(size) {
                decoder.decode(ToServer, part, 1, &mut out).unwrap();
            }
            for part in response.as_bytes().chunks(size) {
                decoder.decode(ToClient, part, 2, &mut out).unwrap();
            }
            let oks: Vec<bool> = out.iter().map(|e| e.ok).collect();
            assert_eq!(oks, [true, false], "segments of {size} bytes");
        }
    }

    #[test]
    fn recovers_at_the_next_request_after_losing_data() {
        let mut decoder = Http1Decoder::default();
        let response = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npart";
        run_with(&mut decoder, &[GET, (ToClient, response)], 0);
        // Faltan más bytes que los que quedaban del cuerpo.
        decoder.skip_missing(ToClient, 97);
        let exchanges = run_with(
            &mut decoder,
            &[
                (ToClient, "rest of a lost response"),
                (ToServer, "rest of a lost request"),
                GET,
                (ToClient, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"),
            ],
            10,
        );
        assert_eq!(exchanges, [(12, 13, true)]);
    }

    #[test]
    fn losing_part_of_a_body_does_not_lose_the_request() {
        let chunked = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n64\r\npart";
        let length = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npart";
        for (response, end) in [(length, "z"), (chunked, "z\r\n0\r\n\r\n")] {
            let mut decoder = Http1Decoder::default();
            run_with(&mut decoder, &[GET, (ToClient, response)], 0);
            decoder.skip_missing(ToClient, 95);
            let exchanges = run_with(&mut decoder, &[(ToClient, end)], 5);
            assert_eq!(exchanges, [(0, 5, true)]);
        }
    }

    #[test]
    fn invalid_messages_stop_the_analysis() {
        let too_long = format!("GET / HTTP/1.1\r\nX: {}", "a".repeat(MAX_HEAD));
        for data in [
            "GET / HTTP/9.9\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: x\r\n\r\n",
            "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
            "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffffff\r\n",
            &too_long,
        ] {
            let result =
                Http1Decoder::default().decode(ToServer, data.as_bytes(), 0, &mut Vec::new());
            assert_eq!(result, Err(ProtocolError), "{:.60}", data);
        }
    }
}
