//! Decodificador HPACK (RFC 7541) reducido a las cabeceras que necesita el interceptor.
//!
//! Mantiene la tabla dinámica completa, porque los índices dependen de ella, pero solo conserva el
//! valor de las cabeceras de interés: las demás (cookies, credenciales…) no se guardan decodificadas.

use std::collections::VecDeque;
use std::sync::LazyLock;

/// Cabeceras de interés para clasificar una petición.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Name {
    Status,
    ContentType,
    GrpcStatus,
    Other,
}

impl Name {
    fn from_bytes(name: &[u8]) -> Self {
        match name {
            b":status" => Self::Status,
            b"content-type" => Self::ContentType,
            b"grpc-status" => Self::GrpcStatus,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct HpackError;

type Result<T> = std::result::Result<T, HpackError>;

/// Sobrecarga por entrada que fija la RFC 7541 (sección 4.1).
const ENTRY_OVERHEAD: usize = 32;
const DEFAULT_TABLE_SIZE: usize = 4096;
/// Límite propio para la memoria de una conexión; gRPC usa 4 KiB por defecto.
const MAX_TABLE_SIZE: usize = 1 << 20;

#[derive(Debug, Clone)]
struct Entry {
    name: Name,
    name_len: usize,
    value_len: usize,
    /// Vacío salvo en las cabeceras de interés.
    value: Vec<u8>,
}

impl Entry {
    fn size(&self) -> usize {
        self.name_len + self.value_len + ENTRY_OVERHEAD
    }
}

#[derive(Debug)]
pub struct Decoder {
    table: VecDeque<Entry>,
    size: usize,
    max_size: usize,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            table: VecDeque::new(),
            size: 0,
            max_size: DEFAULT_TABLE_SIZE,
        }
    }
}

impl Decoder {
    /// Decodifica un bloque completo e informa solo las cabeceras de interés.
    pub fn decode(&mut self, mut block: &[u8], mut found: impl FnMut(Name, &[u8])) -> Result<()> {
        while let Some(&first) = block.first() {
            if first & 0x80 != 0 {
                let index = integer(&mut block, 7)?;
                self.with_entry(index, |name, _, _, value| {
                    if name != Name::Other {
                        found(name, value);
                    }
                })?;
            } else if first & 0xc0 == 0x40 {
                let entry = self.literal(&mut block, 6)?;
                if entry.name != Name::Other {
                    found(entry.name, &entry.value);
                }
                self.insert(entry);
            } else if first & 0xe0 == 0x20 {
                let max_size = integer(&mut block, 5)?;
                if max_size > MAX_TABLE_SIZE {
                    return Err(HpackError);
                }
                self.max_size = max_size;
                self.evict();
            } else {
                let entry = self.literal(&mut block, 4)?;
                if entry.name != Name::Other {
                    found(entry.name, &entry.value);
                }
            }
        }
        Ok(())
    }

    fn literal(&self, block: &mut &[u8], prefix: u8) -> Result<Entry> {
        let index = integer(block, prefix)?;
        let (name, name_len) = if index == 0 {
            let raw = RawString::read(block)?;
            let mut name = Vec::new();
            let len = raw.decode(Some(&mut name))?;
            (Name::from_bytes(&name), len)
        } else {
            self.with_entry(index, |name, name_len, _, _| (name, name_len))?
        };
        let raw = RawString::read(block)?;
        let mut value = Vec::new();
        let value_len = raw.decode((name != Name::Other).then_some(&mut value))?;
        Ok(Entry {
            name,
            name_len,
            value_len,
            value,
        })
    }

    /// Entrada por índice: primero la tabla estática y después la dinámica, de la más reciente a la más antigua.
    fn with_entry<T>(
        &self,
        index: usize,
        read: impl FnOnce(Name, usize, usize, &[u8]) -> T,
    ) -> Result<T> {
        let index = index.checked_sub(1).ok_or(HpackError)?;
        if let Some((name, value)) = STATIC_TABLE.get(index) {
            let name_kind = Name::from_bytes(name.as_bytes());
            return Ok(read(name_kind, name.len(), value.len(), value.as_bytes()));
        }
        let entry = self
            .table
            .get(index - STATIC_TABLE.len())
            .ok_or(HpackError)?;
        Ok(read(
            entry.name,
            entry.name_len,
            entry.value_len,
            &entry.value,
        ))
    }

    fn insert(&mut self, entry: Entry) {
        self.size += entry.size();
        self.table.push_front(entry);
        self.evict();
    }

    fn evict(&mut self) {
        while self.size > self.max_size {
            let Some(entry) = self.table.pop_back() else {
                return;
            };
            self.size -= entry.size();
        }
    }
}

/// Entero con prefijo de `prefix` bits (RFC 7541, sección 5.1).
fn integer(block: &mut &[u8], prefix: u8) -> Result<usize> {
    let mask = (1usize << prefix) - 1;
    let (&first, mut rest) = block.split_first().ok_or(HpackError)?;
    let mut value = first as usize & mask;
    if value == mask {
        for shift in [0, 7, 14, 21] {
            let (&byte, tail) = rest.split_first().ok_or(HpackError)?;
            rest = tail;
            value += (byte as usize & 0x7f) << shift;
            if byte & 0x80 == 0 {
                *block = rest;
                return Ok(value);
            }
        }
        return Err(HpackError);
    }
    *block = rest;
    Ok(value)
}

struct RawString<'a> {
    huffman: bool,
    bytes: &'a [u8],
}

impl<'a> RawString<'a> {
    fn read(block: &mut &'a [u8]) -> Result<Self> {
        let huffman = block.first().ok_or(HpackError)? & 0x80 != 0;
        let len = integer(block, 7)?;
        let (bytes, rest) = block.split_at_checked(len).ok_or(HpackError)?;
        *block = rest;
        Ok(Self { huffman, bytes })
    }

    /// Longitud del texto decodificado, que se escribe en `out` solo si hace falta.
    fn decode(&self, out: Option<&mut Vec<u8>>) -> Result<usize> {
        if self.huffman {
            return huffman(self.bytes, out);
        }
        if let Some(out) = out {
            out.extend_from_slice(self.bytes);
        }
        Ok(self.bytes.len())
    }
}

const MAX_CODE_LEN: usize = 30;
const EOS: u16 = 256;

/// El código Huffman de HPACK es canónico: basta con la longitud de cada símbolo para reconstruirlo.
struct HuffmanTable {
    /// Símbolos ordenados por longitud de código y valor.
    symbols: Vec<u16>,
    /// Por longitud: primer código, cantidad de códigos y posición del primero en `symbols`.
    lengths: [(u32, u32, usize); MAX_CODE_LEN + 1],
}

static HUFFMAN: LazyLock<HuffmanTable> = LazyLock::new(|| {
    let mut symbols: Vec<u16> = (0..=EOS).collect();
    symbols.sort_by_key(|&symbol| (CODE_LENGTHS[symbol as usize], symbol));
    let mut lengths = [(0, 0, 0); MAX_CODE_LEN + 1];
    let (mut code, mut position) = (0u32, 0);
    for (len, slot) in lengths.iter_mut().enumerate() {
        code <<= 1;
        let count = CODE_LENGTHS.iter().filter(|&&l| l as usize == len).count();
        *slot = (code, count as u32, position);
        code += count as u32;
        position += count;
    }
    HuffmanTable { symbols, lengths }
});

fn huffman(bytes: &[u8], mut out: Option<&mut Vec<u8>>) -> Result<usize> {
    let table = &*HUFFMAN;
    let (mut code, mut len, mut decoded) = (0u32, 0usize, 0usize);
    for &byte in bytes {
        for bit in (0..8).rev() {
            code = code << 1 | u32::from(byte >> bit & 1);
            len += 1;
            let &(first, count, position) = table.lengths.get(len).ok_or(HpackError)?;
            let offset = code.wrapping_sub(first);
            if offset < count {
                let symbol = table.symbols[position + offset as usize];
                if symbol == EOS {
                    return Err(HpackError);
                }
                if let Some(out) = out.as_deref_mut() {
                    out.push(symbol as u8);
                }
                decoded += 1;
                (code, len) = (0, 0);
            }
        }
    }
    // El relleno son los primeros bits de EOS: menos de 8 y todos en uno.
    if len >= 8 || code != (1 << len) - 1 {
        return Err(HpackError);
    }
    Ok(decoded)
}

/// Longitud en bits del código de cada byte y de EOS (RFC 7541, apéndice B).
#[rustfmt::skip]
const CODE_LENGTHS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
    6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
    13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
    15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
    20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
    22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
    26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
    20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
    30,
];

/// Tabla estática (RFC 7541, apéndice A).
#[rustfmt::skip]
const STATIC_TABLE: [(&str, &str); 61] = [
    (":authority", ""), (":method", "GET"), (":method", "POST"), (":path", "/"), (":path", "/index.html"),
    (":scheme", "http"), (":scheme", "https"), (":status", "200"), (":status", "204"), (":status", "206"),
    (":status", "304"), (":status", "400"), (":status", "404"), (":status", "500"), ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"), ("accept-language", ""), ("accept-ranges", ""), ("accept", ""),
    ("access-control-allow-origin", ""), ("age", ""), ("allow", ""), ("authorization", ""),
    ("cache-control", ""), ("content-disposition", ""), ("content-encoding", ""), ("content-language", ""),
    ("content-length", ""), ("content-location", ""), ("content-range", ""), ("content-type", ""),
    ("cookie", ""), ("date", ""), ("etag", ""), ("expect", ""), ("expires", ""), ("from", ""), ("host", ""),
    ("if-match", ""), ("if-modified-since", ""), ("if-none-match", ""), ("if-range", ""),
    ("if-unmodified-since", ""), ("last-modified", ""), ("link", ""), ("location", ""), ("max-forwards", ""),
    ("proxy-authenticate", ""), ("proxy-authorization", ""), ("range", ""), ("referer", ""), ("refresh", ""),
    ("retry-after", ""), ("server", ""), ("set-cookie", ""), ("strict-transport-security", ""),
    ("transfer-encoding", ""), ("user-agent", ""), ("vary", ""), ("via", ""), ("www-authenticate", ""),
];

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    type Found = Vec<(Name, Vec<u8>)>;

    fn decode(decoder: &mut Decoder, block: &[u8]) -> Result<Found> {
        let mut found = Found::new();
        decoder.decode(block, |name, value| found.push((name, value.to_vec())))?;
        Ok(found)
    }

    fn huffman_text(hex: &str) -> String {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let mut out = Vec::new();
        let len = huffman(&bytes, Some(&mut out)).unwrap();
        assert_eq!(len, out.len());
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn huffman_examples_of_the_rfc() {
        assert_eq!(huffman_text("f1e3c2e5f23a6ba0ab90f4ff"), "www.example.com");
        assert_eq!(huffman_text("a8eb10649cbf"), "no-cache");
        assert_eq!(huffman_text("25a849e95ba97d7f"), "custom-key");
        assert_eq!(
            huffman_text("d07abe941054d444a8200595040b8166e082a62d1bff"),
            "Mon, 21 Oct 2013 20:13:21 GMT"
        );
        assert_eq!(huffman_text("640eff"), "307");
    }

    /// Respuestas del apéndice C.6: tabla de 256 bytes con expulsiones.
    #[test]
    fn status_survives_table_evictions() {
        let mut decoder = Decoder {
            max_size: 256,
            ..Default::default()
        };
        let first = b"\x48\x82\x64\x02\x58\x85\xae\xc3\x77\x1a\x4b\x61\x96\xd0\x7a\xbe\x94\x10\x54\xd4\x44\xa8\x20\x05\x95\x04\x0b\x81\x66\xe0\x82\xa6\x2d\x1b\xff\x6e\x91\x9d\x29\xad\x17\x18\x63\xc7\x8f\x0b\x97\xc8\xe9\xae\x82\xae\x43\xd3";
        assert_eq!(
            decode(&mut decoder, first).unwrap(),
            [(Name::Status, b"302".to_vec())]
        );
        assert_eq!(decoder.size, 222);
        let second = b"\x48\x83\x64\x0e\xff\xc1\xc0\xbf";
        assert_eq!(
            decode(&mut decoder, second).unwrap(),
            [(Name::Status, b"307".to_vec())]
        );
        assert_eq!(decoder.size, 222);
    }

    #[test]
    fn values_of_other_headers_are_not_kept() {
        let mut decoder = Decoder::default();
        decode(&mut decoder, b"\x40\x0aset-cookie\x06secret").unwrap();
        assert!(decoder.table[0].value.is_empty());
        assert_eq!(decoder.size, 10 + 6 + 32);
    }

    /// Codificador mínimo para generar bloques válidos.
    #[derive(Debug, Clone)]
    enum Field {
        Indexed(usize),
        Literal {
            name: String,
            value: String,
            indexed: bool,
        },
        NamedBy {
            index: usize,
            value: String,
            indexed: bool,
        },
        Resize(usize),
    }

    fn encode_int(out: &mut Vec<u8>, pattern: u8, prefix: u8, mut value: usize) {
        let mask = (1 << prefix) - 1;
        if value < mask {
            out.push(pattern | value as u8);
            return;
        }
        out.push(pattern | mask as u8);
        value -= mask;
        while value >= 128 {
            out.push(value as u8 | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    fn encode_str(out: &mut Vec<u8>, text: &str) {
        // Las cadenas de longitud par van con Huffman y las demás, en claro.
        if !text.len().is_multiple_of(2) {
            encode_int(out, 0, 7, text.len());
            out.extend_from_slice(text.as_bytes());
            return;
        }
        let mut bits = Vec::new();
        for byte in text.bytes() {
            let len = CODE_LENGTHS[byte as usize] as usize;
            let (first, _, position) = HUFFMAN.lengths[len];
            let offset = HUFFMAN.symbols[position..]
                .iter()
                .position(|&s| s == u16::from(byte))
                .unwrap();
            let code = first + offset as u32;
            bits.extend((0..len).rev().map(|bit| code >> bit & 1 == 1));
        }
        while bits.len() % 8 != 0 {
            bits.push(true);
        }
        encode_int(out, 0x80, 7, bits.len() / 8);
        out.extend(
            bits.chunks(8)
                .map(|byte| byte.iter().fold(0u8, |acc, &bit| acc << 1 | u8::from(bit))),
        );
    }

    fn encode(fields: &[Field]) -> Vec<u8> {
        let mut out = Vec::new();
        for field in fields {
            match field {
                Field::Indexed(index) => encode_int(&mut out, 0x80, 7, *index),
                Field::Literal {
                    name,
                    value,
                    indexed,
                } => {
                    out.push(if *indexed { 0x40 } else { 0x10 });
                    encode_str(&mut out, name);
                    encode_str(&mut out, value);
                }
                Field::NamedBy {
                    index,
                    value,
                    indexed,
                } => {
                    if *indexed {
                        encode_int(&mut out, 0x40, 6, *index);
                    } else {
                        encode_int(&mut out, 0, 4, *index);
                    }
                    encode_str(&mut out, value);
                }
                // Un bloque no puede terminar con un cambio de tamaño: le sigue un encabezado.
                Field::Resize(size) => {
                    encode_int(&mut out, 0x20, 5, *size);
                    out.push(0x88);
                }
            }
        }
        out
    }

    fn field() -> impl Strategy<Value = Field> {
        let name = prop_oneof![
            Just(":status".to_owned()),
            Just("grpc-status".to_owned()),
            Just("content-type".to_owned()),
            "[a-z-]{1,40}",
        ];
        // Índices estáticos y los primeros de la tabla dinámica, que es donde puede haber entradas.
        let index = || prop_oneof![1usize..62, 62usize..66];
        let indexed = || prop::bool::weighted(0.8);
        prop_oneof![
            4 => index().prop_map(Field::Indexed),
            8 => (name, "[ -~]{0,60}", indexed())
                .prop_map(|(name, value, indexed)| Field::Literal { name, value, indexed }),
            8 => (index(), "[ -~]{0,60}", indexed())
                .prop_map(|(index, value, indexed)| Field::NamedBy { index, value, indexed }),
            1 => (0usize..600).prop_map(Field::Resize),
        ]
    }

    /// Compara con una implementación independiente, campo a campo y con la misma tabla dinámica.
    fn assert_same_as_reference(blocks: &[Vec<u8>], same_errors: bool) {
        let (mut ours, mut reference) = (Decoder::default(), loona_hpack::Decoder::new());
        // Sin el mismo límite, la referencia acepta tablas que nuestro decodificador rechaza a propósito.
        reference.set_max_allowed_table_size(MAX_TABLE_SIZE);
        for block in blocks {
            let result = decode(&mut ours, block);
            let Ok(expected) = reference.decode(block) else {
                // Tras un error la conexión se abandona, así que no hay nada más que comparar.
                assert!(!same_errors || result.is_err(), "block {block:02x?}");
                return;
            };
            let expected: Found = expected
                .into_iter()
                .map(|(name, value)| (Name::from_bytes(&name), value))
                .filter(|(name, _)| *name != Name::Other)
                .collect();
            assert_eq!(result.as_ref(), Ok(&expected), "block {block:02x?}");
        }
    }

    #[test]
    fn table_size_above_the_limit_is_an_error() {
        let resize = |size| {
            let mut block = Vec::new();
            encode_int(&mut block, 0x20, 5, size);
            block.push(0x88);
            block
        };
        assert!(decode(&mut Decoder::default(), &resize(MAX_TABLE_SIZE)).is_ok());
        assert!(decode(&mut Decoder::default(), &resize(MAX_TABLE_SIZE + 1)).is_err());
        assert_same_as_reference(&[resize(MAX_TABLE_SIZE + 1)], true);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2_000))]

        #[test]
        fn matches_the_reference_on_valid_blocks(
            fields in prop::collection::vec(field(), 1..60)
        ) {
            let blocks: Vec<_> = fields.chunks(1).map(encode).collect();
            assert_same_as_reference(&blocks, true);
        }

        #[test]
        fn never_panics_on_arbitrary_bytes(
            blocks in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..6)
        ) {
            assert_same_as_reference(&blocks, false);
            let mut decoder = Decoder::default();
            for block in &blocks {
                let _ = decode(&mut decoder, block);
            }
        }
    }
}
