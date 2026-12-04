use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rand::TryRng;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::protocol::{ClientMsg, P2pSignal};

const CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const PROBE_INTERVAL: Duration = Duration::from_millis(250);
const REPLY_GRACE: Duration = Duration::from_secs(1);
const MAX_ROUTES: usize = 8;
const PROBE: u8 = 1;
const ACK: u8 = 2;
const PACKET_PREFIX: &[u8; 4] = b"TCU1";
const PACKET_SIZE: usize = 37;

type Nonce = [u8; 16];

pub struct LanProbe {
    pub peer: i64,
    pub signals: mpsc::Sender<(u64, P2pSignal)>,
}

pub async fn check_lan(
    local_ip: Ipv4Addr,
    peer: i64,
    ws: mpsc::UnboundedSender<ClientMsg>,
    mut signals: mpsc::Receiver<(u64, P2pSignal)>,
) -> Result<(), String> {
    let socket = UdpSocket::bind(SocketAddrV4::new(local_ip, 0))
        .await
        .map_err(|error| format!("Could not open a LAN socket: {error}"))?;
    let local_address = socket.local_addr().map_err(|error| error.to_string())?;
    let nonce = random_nonce()?;
    // The challenge stays off the signaling channel and must come back via UDP.
    let challenge = random_nonce()?;

    let offer = P2pSignal {
        attempt_id: hex::encode(nonce),
        candidates: vec![local_address],
        reply_to: None,
    };
    ws.send(ClientMsg::P2pSignal {
        to: peer,
        signal: offer,
    })
    .map_err(|_| "Server connection closed".to_string())?;

    let deadline = time::sleep(CHECK_TIMEOUT);
    tokio::pin!(deadline);
    let mut interval = time::interval(PROBE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut routes = HashSet::new();
    let mut confirmed = false;
    // An extra byte lets us reject oversized datagrams even when the OS truncates them.
    let mut buffer = [0; PACKET_SIZE + 1];

    loop {
        tokio::select! {
            _ = &mut deadline => {
                if confirmed {
                    return Ok(());
                }
                return Err("No direct LAN reply. Run the check on both devices while the chat is open.".into());
            }
            incoming = signals.recv() => {
                let Some((from_session, signal)) = incoming else {
                    return Err("Server connection closed".into());
                };
                let mut remote_nonce = [0; 16];
                if hex::decode_to_slice(&signal.attempt_id, &mut remote_nonce).is_err()
                    || signal.reply_to.is_some() && remote_nonce != nonce
                {
                    continue;
                }
                let added = add_routes(&mut routes, signal.candidates, remote_nonce);
                if added && signal.reply_to.is_none() {
                    let reply = P2pSignal {
                        attempt_id: signal.attempt_id,
                        candidates: vec![local_address],
                        reply_to: Some(from_session),
                    };
                    ws.send(ClientMsg::P2pSignal { to: peer, signal: reply })
                        .map_err(|_| "Server connection closed".to_string())?;
                }
            }
            _ = interval.tick() => {
                for &(address, nonce) in &routes {
                    let _ = socket.send_to(&encode_packet(PROBE, nonce, challenge), address).await;
                }
            }
            result = socket.recv_from(&mut buffer) => {
                let (size, address) = result.map_err(|error| format!("LAN socket error: {error}"))?;
                let Some((kind, nonce, echo)) = decode_packet(&buffer[..size]) else { continue };
                if !routes.contains(&(address, nonce)) {
                    continue;
                }
                if kind == PROBE {
                    let _ = socket.send_to(&encode_packet(ACK, nonce, echo), address).await;
                } else if echo == challenge && !confirmed {
                    // Keep acknowledging the peer's probes briefly after our own reply arrives.
                    confirmed = true;
                    deadline.as_mut().reset(Instant::now() + REPLY_GRACE);
                }
            }
        }
    }
}

fn random_nonce() -> Result<Nonce, String> {
    let mut nonce = [0; 16];
    rand::rngs::SysRng
        .try_fill_bytes(&mut nonce)
        .map_err(|error| format!("Could not generate a LAN probe nonce: {error}"))?;
    Ok(nonce)
}

fn add_routes(
    routes: &mut HashSet<(SocketAddr, Nonce)>,
    candidates: Vec<SocketAddr>,
    nonce: Nonce,
) -> bool {
    let before = routes.len();
    for candidate in candidates.into_iter().filter(|address| {
        matches!(address, SocketAddr::V4(address) if address.ip().is_private() && address.port() != 0)
    }) {
        if routes.len() == MAX_ROUTES {
            break;
        }
        routes.insert((candidate, nonce));
    }
    routes.len() != before
}

fn encode_packet(kind: u8, nonce: Nonce, challenge: Nonce) -> [u8; PACKET_SIZE] {
    let mut packet = [0; PACKET_SIZE];
    packet[..4].copy_from_slice(PACKET_PREFIX);
    packet[4] = kind;
    packet[5..21].copy_from_slice(&nonce);
    packet[21..].copy_from_slice(&challenge);
    packet
}

fn decode_packet(packet: &[u8]) -> Option<(u8, Nonce, Nonce)> {
    if packet.len() != PACKET_SIZE || &packet[..4] != PACKET_PREFIX {
        return None;
    }
    let kind = packet[4];
    if !matches!(kind, PROBE | ACK) {
        return None;
    }
    Some((
        kind,
        packet[5..21].try_into().ok()?,
        packet[21..].try_into().ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_frames_have_an_exact_format() {
        let nonce = [3; 16];
        let challenge = [4; 16];
        for kind in [PROBE, ACK] {
            assert_eq!(
                decode_packet(&encode_packet(kind, nonce, challenge)),
                Some((kind, nonce, challenge))
            );
        }
        assert_eq!(decode_packet(&encode_packet(3, nonce, challenge)), None);
        let mut oversized = encode_packet(PROBE, nonce, challenge).to_vec();
        oversized.push(0);
        assert_eq!(decode_packet(&oversized), None);
    }

    #[test]
    fn probes_only_use_a_bounded_set_of_private_ipv4_endpoints() {
        let mut routes = HashSet::new();
        let nonce = [9; 16];
        let candidates = [
            "203.0.113.1:8000",
            "127.0.0.1:8000",
            "[fd00::1]:8000",
            "192.168.1.1:0",
        ]
        .into_iter()
        .map(|address| address.parse().unwrap())
        .collect();
        assert!(!add_routes(&mut routes, candidates, nonce));
        let candidates = (1000..1020)
            .map(|port| SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), port).into())
            .collect();
        assert!(add_routes(&mut routes, candidates, nonce));
        assert_eq!(routes.len(), MAX_ROUTES);
    }
}
