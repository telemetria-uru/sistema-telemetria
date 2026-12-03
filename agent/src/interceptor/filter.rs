//! Filtro BPF clásico: el núcleo solo entrega los paquetes TCP de los puertos del servicio.

/// Instrucción de `struct sock_filter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct Instruction {
    pub code: u16,
    pub jt: u8,
    pub jf: u8,
    pub k: u32,
}

const LD_W_ABS: u16 = 0x20;
const LD_H_ABS: u16 = 0x28;
const LD_B_ABS: u16 = 0x30;
const LD_H_IND: u16 = 0x48;
const LDX_IMM: u16 = 0x01;
/// X = 4 * (byte & 0x0f): longitud de la cabecera IPv4.
const LDX_MSH: u16 = 0xb1;
const JA: u16 = 0x05;
const JEQ: u16 = 0x15;
const JSET: u16 = 0x45;
const RET: u16 = 0x06;

/// Datos del paquete que no están en sus bytes (SKF_AD_*).
const AD_PROTOCOL: u32 = 0xffff_f000;
const AD_PKTTYPE: u32 = 0xffff_f004;
const PACKET_OUTGOING: u32 = 4;

const ETH_IPV4: u32 = 0x0800;
const ETH_IPV6: u32 = 0x86dd;
const TCP: u32 = 6;
/// Desplazamiento del fragmento y bit «más fragmentos».
const FRAGMENT: u32 = 0x3fff;

/// Bytes que se copian de cada paquete: cabe el mayor segmento agregado por la tarjeta.
pub const SNAPLEN: u32 = 256 * 1024;

/// Acepta los paquetes entrantes hacia un puerto del servicio y los salientes desde él. Así quedan fuera
/// las llamadas de este nodo a otros servidores y la segunda copia de cada paquete en loopback.
pub fn program(ports: &[u16]) -> Vec<Instruction> {
    let op = |code, k| Instruction {
        code,
        jt: 0,
        jf: 0,
        k,
    };
    let jump = |code, k, jt, jf| Instruction { code, jt, jf, k };
    let count = ports.len() as u8;
    // Posición de los dos `ret` finales.
    let (reject, accept) = (17 + 2 * count, 18 + 2 * count);
    let to = |at: u8, target: u8| target - at - 1;

    let mut program = vec![
        op(LD_W_ABS, AD_PROTOCOL),
        jump(JEQ, ETH_IPV4, 0, to(1, 8)),
        // IPv4: TCP y sin fragmentar.
        op(LD_B_ABS, 9),
        jump(JEQ, TCP, 0, to(3, reject)),
        op(LD_H_ABS, 6),
        jump(JSET, FRAGMENT, to(5, reject), 0),
        op(LDX_MSH, 0),
        op(JA, to(7, 12).into()),
        // IPv6: TCP sin cabeceras de extensión.
        jump(JEQ, ETH_IPV6, 0, to(8, reject)),
        op(LD_B_ABS, 6),
        jump(JEQ, TCP, 0, to(10, reject)),
        op(LDX_IMM, 40),
        op(LD_W_ABS, AD_PKTTYPE),
        jump(JEQ, PACKET_OUTGOING, 0, to(13, 16 + count)),
        // Saliente: puerto de origen.
        op(LD_H_IND, 0),
    ];
    let compare = |program: &mut Vec<Instruction>| {
        for &port in ports {
            let at = program.len() as u8;
            program.push(jump(JEQ, port.into(), to(at, accept), 0));
        }
    };
    compare(&mut program);
    program.push(op(JA, to(15 + count, reject).into()));
    // Entrante: puerto de destino.
    program.push(op(LD_H_IND, 2));
    compare(&mut program);
    program.push(op(RET, 0));
    program.push(op(RET, SNAPLEN));
    program
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Intérprete con la semántica del núcleo: leer fuera del paquete lo descarta.
    fn run(program: &[Instruction], ethertype: u32, outgoing: bool, packet: &[u8]) -> u32 {
        let (mut a, mut x, mut pc) = (0u32, 0u32, 0usize);
        let load = |at: u32, size: usize| -> Option<u32> {
            let bytes = packet.get(at as usize..at as usize + size)?;
            Some(bytes.iter().fold(0, |acc, &b| acc << 8 | u32::from(b)))
        };
        loop {
            let Instruction { code, jt, jf, k } = program[pc];
            pc += 1;
            let loaded = match code {
                LD_W_ABS if k == AD_PROTOCOL => Some(ethertype),
                LD_W_ABS if k == AD_PKTTYPE => Some(if outgoing { PACKET_OUTGOING } else { 0 }),
                LD_H_ABS => load(k, 2),
                LD_B_ABS => load(k, 1),
                LD_H_IND => load(x + k, 2),
                LDX_IMM => {
                    x = k;
                    continue;
                }
                LDX_MSH => {
                    let Some(byte) = load(k, 1) else { return 0 };
                    x = 4 * (byte & 0x0f);
                    continue;
                }
                JA => {
                    pc += k as usize;
                    continue;
                }
                JEQ | JSET => {
                    let taken = if code == JEQ { a == k } else { a & k != 0 };
                    pc += usize::from(if taken { jt } else { jf });
                    continue;
                }
                RET => return k,
                _ => panic!("unexpected instruction {code:#x}"),
            };
            let Some(value) = loaded else { return 0 };
            a = value;
        }
    }

    fn ipv4(options: usize, src: u16, dst: u16) -> Vec<u8> {
        let mut packet = vec![0; 20 + options];
        packet[0] = 0x40 | (5 + options as u8 / 4);
        packet[9] = 6;
        packet.extend(src.to_be_bytes());
        packet.extend(dst.to_be_bytes());
        packet
    }

    fn ipv6(src: u16, dst: u16) -> Vec<u8> {
        let mut packet = vec![0; 40];
        packet[6] = 6;
        packet.extend(src.to_be_bytes());
        packet.extend(dst.to_be_bytes());
        packet
    }

    #[test]
    fn accepts_only_the_traffic_of_the_service() {
        // Con uno, varios y el máximo de puertos: cambian todos los saltos.
        let many: Vec<u16> = (8000..8032).collect();
        for ports in [&[8000u16][..], &[8000, 8001, 8031], &many] {
            let program = program(ports);
            let accepts = |ethertype, outgoing, packet: &[u8]| {
                run(&program, ethertype, outgoing, packet) == SNAPLEN
            };
            for &port in ports {
                for options in [0, 4, 40] {
                    assert!(accepts(ETH_IPV4, false, &ipv4(options, 40000, port)));
                    assert!(accepts(ETH_IPV4, true, &ipv4(options, port, 40000)));
                    // Llamadas de este nodo a otro servidor, y sus respuestas.
                    assert!(!accepts(ETH_IPV4, true, &ipv4(options, 40000, port)));
                    assert!(!accepts(ETH_IPV4, false, &ipv4(options, port, 40000)));
                }
                assert!(accepts(ETH_IPV6, false, &ipv6(40000, port)));
                assert!(accepts(ETH_IPV6, true, &ipv6(port, 40000)));
                assert!(!accepts(ETH_IPV6, true, &ipv6(40000, port)));
            }
            assert!(!accepts(ETH_IPV4, false, &ipv4(0, 40000, 22)));
            assert!(!accepts(ETH_IPV6, false, &ipv6(40000, 22)));
            assert!(!accepts(0x0806, false, &ipv4(0, 40000, 8000)));
            assert!(!accepts(ETH_IPV4, false, &ipv4(0, 40000, 8000)[..21]));

            let mut udp = ipv4(0, 40000, 8000);
            udp[9] = 17;
            assert!(!accepts(ETH_IPV4, false, &udp));
            let mut fragment = ipv4(0, 40000, 8000);
            fragment[7] = 1;
            assert!(!accepts(ETH_IPV4, false, &fragment));
            // «No fragmentar» es lo habitual y no es un fragmento.
            let mut unfragmented = ipv4(0, 40000, 8000);
            unfragmented[6] = 0x40;
            assert!(accepts(ETH_IPV4, false, &unfragmented));
        }
    }
}
