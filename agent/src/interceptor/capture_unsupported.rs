//! Permite compilar y probar el resto del agente fuera de Linux.

use std::io;

use anyhow::{Result, bail};

use super::stream::Nanos;

pub struct PacketCapture;

pub struct Packet<'a> {
    pub bytes: &'a [u8],
    pub at: Nanos,
    pub outgoing: bool,
}

impl PacketCapture {
    pub fn open(_: &str, _: &[u16]) -> Result<Self> {
        bail!("packet capture is only available on Linux")
    }

    pub fn next_packet(&mut self) -> io::Result<Option<Packet<'_>>> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub fn dropped(&self) -> u32 {
        0
    }

    pub fn is_stale(&self) -> bool {
        false
    }
}
