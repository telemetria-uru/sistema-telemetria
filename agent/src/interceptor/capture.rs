//! Captura pasiva de paquetes con un socket AF_PACKET. Necesita el permiso CAP_NET_RAW.
#![allow(unsafe_code)] // Estas opciones del socket solo están disponibles a través de libc.

use std::ffi::CString;
use std::io;
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr;

use anyhow::{Context, Result};
use libc::{c_int, c_void, socklen_t};
use tracing::warn;

use super::filter::{self, Instruction, SNAPLEN};
use super::stream::Nanos;

/// Cola del núcleo: absorbe ráfagas mientras el agente procesa.
const QUEUE_BYTES: c_int = 4 << 20;

pub struct PacketCapture {
    socket: OwnedFd,
    iface: CString,
    ifindex: u32,
    packet: Box<[u8]>,
}

/// Paquete IP con la marca de tiempo que le puso el núcleo.
pub struct Packet<'a> {
    pub bytes: &'a [u8],
    pub at: Nanos,
    pub outgoing: bool,
}

impl PacketCapture {
    pub fn open(iface: &str, ports: &[u16]) -> Result<Self> {
        let iface_name = CString::new(iface)?;
        let ifindex = interface_index(&iface_name);
        anyhow::ensure!(ifindex != 0, "interface {iface} does not exist");

        // Con protocolo 0 no llega nada hasta `bind`: ningún paquete se cuela sin filtrar.
        // SAFETY: sin punteros; el descriptor devuelto es nuevo y pasa a ser de OwnedFd.
        let socket = unsafe {
            let fd = libc::socket(libc::AF_PACKET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0);
            if fd < 0 {
                return Err(io::Error::last_os_error())
                    .context("cannot open the capture socket (is CAP_NET_RAW granted?)");
            }
            OwnedFd::from_raw_fd(fd)
        };

        let mut program = filter::program(ports);
        const _: () = assert!(size_of::<Instruction>() == size_of::<libc::sock_filter>());
        let fprog = libc::sock_fprog {
            len: program.len() as u16,
            filter: program.as_mut_ptr().cast(),
        };
        set_option(&socket, libc::SOL_SOCKET, libc::SO_ATTACH_FILTER, &fprog)
            .context("cannot attach the capture filter")?;
        set_option(&socket, libc::SOL_SOCKET, libc::SO_TIMESTAMPNS, &1)
            .context("cannot enable kernel timestamps")?;
        // Sin tráfico, `next_packet` vuelve cada medio segundo para atender las tareas periódicas.
        let timeout = libc::timeval {
            tv_sec: 0,
            tv_usec: 500_000,
        };
        set_option(&socket, libc::SOL_SOCKET, libc::SO_RCVTIMEO, &timeout)
            .context("cannot set the capture timeout")?;
        // Superar net.core.rmem_max exige CAP_NET_ADMIN; sin él se toma el máximo permitido.
        if set_option(
            &socket,
            libc::SOL_SOCKET,
            libc::SO_RCVBUFFORCE,
            &QUEUE_BYTES,
        )
        .is_err()
        {
            set_option(&socket, libc::SOL_SOCKET, libc::SO_RCVBUF, &QUEUE_BYTES)
                .context("cannot set the capture queue size")?;
            if let Ok(max) = std::fs::read_to_string("/proc/sys/net/core/rmem_max")
                && max.trim().parse().is_ok_and(|max: c_int| max < QUEUE_BYTES)
            {
                warn!(
                    wanted = QUEUE_BYTES,
                    allowed = max.trim(),
                    "small capture queue, raise net.core.rmem_max to avoid losing packets in bursts"
                );
            }
        }

        // SAFETY: `sockaddr_ll` solo tiene enteros; todo ceros es un valor válido.
        let mut address: libc::sockaddr_ll = unsafe { zeroed() };
        address.sll_family = libc::AF_PACKET as u16;
        address.sll_protocol = (libc::ETH_P_ALL as u16).to_be();
        address.sll_ifindex = ifindex as c_int;
        // SAFETY: `address` es una dirección válida de la longitud indicada.
        let bound = unsafe {
            libc::bind(
                socket.as_raw_fd(),
                ptr::from_ref(&address).cast(),
                size_of::<libc::sockaddr_ll>() as socklen_t,
            )
        };
        if bound < 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("cannot capture on interface {iface}"));
        }
        Ok(Self {
            socket,
            iface: iface_name,
            ifindex,
            packet: vec![0; SNAPLEN as usize].into(),
        })
    }

    /// Siguiente paquete, o `None` si no llega ninguno en medio segundo.
    pub fn next_packet(&mut self) -> io::Result<Option<Packet<'_>>> {
        // Alineado para `cmsghdr`; sobra para la única marca de tiempo que se solicita.
        let mut control = [0u64; 16];
        let mut iov = libc::iovec {
            iov_base: self.packet.as_mut_ptr().cast(),
            iov_len: self.packet.len(),
        };
        // SAFETY: ambas estructuras admiten todo ceros.
        let (mut address, mut message): (libc::sockaddr_ll, libc::msghdr) =
            unsafe { (zeroed(), zeroed()) };
        message.msg_name = ptr::from_mut(&mut address).cast();
        message.msg_namelen = size_of::<libc::sockaddr_ll>() as socklen_t;
        message.msg_iov = &mut iov;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = size_of_val(&control) as _;

        // SAFETY: todos los punteros de `message` apuntan a memoria viva con la longitud declarada.
        let len = unsafe { libc::recvmsg(self.socket.as_raw_fd(), &mut message, 0) };
        if len < 0 {
            let error = io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::EAGAIN | libc::EINTR) => Ok(None),
                _ => Err(error),
            };
        }
        Ok(Some(Packet {
            at: timestamp(&message).unwrap_or_else(super::now_ns),
            bytes: &self.packet[..len as usize],
            outgoing: address.sll_pkttype == libc::PACKET_OUTGOING,
        }))
    }

    /// Paquetes que el núcleo descartó por tener la cola llena desde la última consulta.
    pub fn dropped(&self) -> u32 {
        // struct tpacket_stats: paquetes y descartes; leerla la pone a cero.
        let mut stats = [0u32; 2];
        let mut len = size_of_val(&stats) as socklen_t;
        // SAFETY: `stats` tiene el tamaño que indica `len`.
        let result = unsafe {
            libc::getsockopt(
                self.socket.as_raw_fd(),
                libc::SOL_PACKET,
                libc::PACKET_STATISTICS,
                stats.as_mut_ptr().cast(),
                &mut len,
            )
        };
        if result == 0 { stats[1] } else { 0 }
    }

    /// La interfaz se eliminó y se volvió a crear: este socket ya no recibe nada.
    pub fn is_stale(&self) -> bool {
        interface_index(&self.iface) != self.ifindex
    }
}

/// Índice de la interfaz; 0 si no existe.
fn interface_index(iface: &CString) -> u32 {
    // SAFETY: `iface` termina en cero.
    unsafe { libc::if_nametoindex(iface.as_ptr()) }
}

fn set_option<T>(socket: &OwnedFd, level: c_int, name: c_int, value: &T) -> io::Result<()> {
    // SAFETY: `value` es una referencia válida de `size_of::<T>()` bytes.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            ptr::from_ref(value).cast::<c_void>(),
            size_of::<T>() as socklen_t,
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn timestamp(message: &libc::msghdr) -> Option<Nanos> {
    // SAFETY: `recvmsg` dejó en `message` una lista válida de cabeceras de control.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(message);
        while let Some(control) = header.as_ref() {
            if control.cmsg_level == libc::SOL_SOCKET && control.cmsg_type == libc::SCM_TIMESTAMPNS
            {
                let time: libc::timespec = ptr::read_unaligned(libc::CMSG_DATA(control).cast());
                return Some(time.tv_sec as Nanos * 1_000_000_000 + time.tv_nsec as Nanos);
            }
            header = libc::CMSG_NXTHDR(message, control);
        }
    }
    None
}
