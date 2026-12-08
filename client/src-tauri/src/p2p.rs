#[path = "p2p/direct.rs"]
mod direct;
#[path = "p2p/discovery.rs"]
pub mod discovery;
#[path = "p2p/secure.rs"]
mod secure;
#[path = "p2p/stun.rs"]
mod stun;
#[path = "p2p/text.rs"]
mod text;
#[cfg(test)]
#[path = "p2p/turn.rs"]
mod turn;

use std::collections::HashSet;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rand::TryRng;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::protocol::{ClientMsg, P2pSignal};
pub use direct::{DirectRoute, DirectSender, DirectSessions, DirectTransport};
pub use secure::SecureLanProbe;
use secure::SECURE_PACKET_SIZE;
pub use text::{DirectMessage, TextFrame};

const CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const PROBE_INTERVAL: Duration = Duration::from_millis(250);
const REPLY_GRACE: Duration = Duration::from_secs(1);
const MAX_ROUTES: usize = 8;
const PROBE: u8 = 1;
const ACK: u8 = 2;
const PACKET_PREFIX: &[u8; 4] = b"TCU1";
const PACKET_SIZE: usize = 37;

type Nonce = [u8; 16];

pub type PeerSignal = (u64, P2pSignal);

pub struct LanProbe {
    pub peer: i64,
    pub internet: bool,
    pub signals: mpsc::Sender<PeerSignal>,
}

#[derive(Default)]
struct ProbeDiagnostics {
    peer_signals: usize,
    udp_sent: usize,
    udp_send_errors: usize,
    udp_received: usize,
    candidate_datagrams: usize,
    valid_packets: usize,
}

impl ProbeDiagnostics {
    fn record_send(&mut self, mode: &str, result: std::io::Result<usize>) {
        if result.is_ok() {
            if self.udp_sent == 0 {
                eprintln!("[p2p {mode}] udp=first_datagram_sent");
            }
            self.udp_sent += 1;
        } else {
            self.udp_send_errors += 1;
        }
    }

    fn timeout_reason(&self, has_routes: bool) -> &'static str {
        if self.peer_signals == 0 {
            "no_peer_signal"
        } else if !has_routes {
            "no_usable_candidates"
        } else if self.udp_sent == 0 && self.udp_send_errors > 0 {
            "udp_send_failed"
        } else if self.candidate_datagrams == 0 {
            "no_udp_from_candidate"
        } else if self.valid_packets == 0 {
            "no_valid_probe"
        } else {
            "no_matching_ack"
        }
    }
}

pub async fn check_connection(
    local_ip: Ipv4Addr,
    peer: i64,
    protection: Option<SecureLanProbe>,
    stun_server: Option<SocketAddrV4>,
    ws: mpsc::UnboundedSender<ClientMsg>,
    mut signals: mpsc::Receiver<(u64, P2pSignal)>,
) -> Result<Option<DirectTransport>, String> {
    if stun_server.is_some() && protection.is_none() {
        return Err("Internet P2P checks require a chat pre-shared key".into());
    }
    let mode = match (stun_server.is_some(), protection.is_some()) {
        (true, _) => "internet",
        (false, true) => "encrypted-lan",
        (false, false) => "lan",
    };
    eprintln!("[p2p {mode}] check=started");
    let socket = UdpSocket::bind(SocketAddrV4::new(local_ip, 0))
        .await
        .map_err(|error| format!("Could not open a P2P socket: {error}"))?;
    let local_address = socket.local_addr().map_err(|error| error.to_string())?;
    let stun_candidate = match stun_server {
        Some(server) => {
            eprintln!("[p2p {mode}] stun=started");
            match stun::discover(&socket, server).await {
                Ok(candidate) => {
                    eprintln!("[p2p {mode}] stun=public_mapping_received");
                    if cfg!(debug_assertions) {
                        eprintln!(
                            "[p2p {mode}] stun_mapping local={local_address} public={candidate}"
                        );
                    }
                    Some(candidate)
                }
                Err(error) => {
                    eprintln!("[p2p {mode}] stun=failed reason={error}");
                    return Err(error);
                }
            }
        }
        None => None,
    };
    let candidates = if stun_candidate.is_some() {
        Vec::new()
    } else {
        vec![local_address]
    };
    let nonce = random_nonce()?;
    // The challenge stays off the signaling channel and must come back via UDP.
    let challenge = random_nonce()?;
    let secure = protection.is_some().then_some(true);

    let offer = P2pSignal {
        attempt_id: hex::encode(nonce),
        candidates: candidates.clone(),
        secure,
        stun_candidate,
        reply_to: None,
    };
    ws.send(ClientMsg::P2pSignal {
        to: peer,
        signal: offer,
    })
    .map_err(|_| "Server connection closed".to_string())?;
    eprintln!("[p2p {mode}] signal=offer_queued");

    let deadline = time::sleep(CHECK_TIMEOUT);
    tokio::pin!(deadline);
    let mut interval = time::interval(PROBE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut routes = HashSet::new();
    let mut confirmed_route = None;
    let mut diagnostics = ProbeDiagnostics::default();
    // An extra byte lets us reject oversized datagrams even when the OS truncates them.
    let mut buffer = [0; SECURE_PACKET_SIZE + 1];

    loop {
        tokio::select! {
            _ = &mut deadline => {
                let result = if confirmed_route.is_some() {
                    "confirmed"
                } else {
                    diagnostics.timeout_reason(!routes.is_empty())
                };
                eprintln!(
                    "[p2p {mode}] result={result} peer_signals={} routes={} udp_sent={} udp_send_errors={} udp_received={} candidate_datagrams={} valid_packets={}",
                    diagnostics.peer_signals, routes.len(), diagnostics.udp_sent, diagnostics.udp_send_errors,
                    diagnostics.udp_received, diagnostics.candidate_datagrams, diagnostics.valid_packets,
                );
                if let Some((address, attempt)) = confirmed_route {
                    return Ok(protection.map(|cipher| DirectTransport::new(
                        socket, address, attempt, routes, cipher,
                        if stun_candidate.is_some() { DirectRoute::Internet } else { DirectRoute::Lan },
                    )));
                }
                if stun_candidate.is_some() {
                    return Err("No direct Internet P2P reply. Run the same check on both devices.".into());
                }
                if protection.is_some() {
                    return Err("No authenticated LAN reply. Run the encrypted check on both devices with the same pre-shared key.".into());
                }
                return Err("No direct LAN reply. Run the check on both devices while the chat is open.".into());
            }
            incoming = signals.recv() => {
                let Some((from_session, signal)) = incoming else {
                    return Err("Server connection closed".into());
                };
                if diagnostics.peer_signals == 0 {
                    eprintln!("[p2p {mode}] signal=peer_signal_received");
                }
                diagnostics.peer_signals += 1;
                if signal.secure.unwrap_or(false) != protection.is_some() {
                    continue;
                }
                let mut remote_nonce = [0; 16];
                if hex::decode_to_slice(&signal.attempt_id, &mut remote_nonce).is_err()
                    || signal.reply_to.is_some() && remote_nonce != nonce
                {
                    continue;
                }
                let added = match (stun_candidate, signal.stun_candidate) {
                    (None, None) => add_routes(&mut routes, signal.candidates, remote_nonce),
                    (Some(local), Some(remote)) if remote != local && routes.len() < MAX_ROUTES
                        && stun::is_public_candidate(remote) => routes.insert((remote.into(), remote_nonce)),
                    _ => false,
                };
                if added {
                    eprintln!("[p2p {mode}] signal=routes_added routes={}", routes.len());
                    if cfg!(debug_assertions) {
                        if let Some(remote) = signal.stun_candidate {
                            eprintln!("[p2p {mode}] signal=remote_candidate advertised={remote}");
                        }
                    }
                }
                if added && signal.reply_to.is_none() {
                    let reply = P2pSignal {
                        attempt_id: signal.attempt_id,
                        candidates: candidates.clone(),
                        secure,
                        stun_candidate,
                        reply_to: Some(from_session),
                    };
                    ws.send(ClientMsg::P2pSignal { to: peer, signal: reply })
                        .map_err(|_| "Server connection closed".to_string())?;
                }
            }
            _ = interval.tick(), if confirmed_route.is_none() => {
                for &(address, nonce) in &routes {
                    let frame = encode_probe(protection.as_ref(), PROBE, nonce, challenge)?;
                    diagnostics.record_send(mode, socket.send_to(&frame, address).await);
                }
            }
            result = socket.recv_from(&mut buffer) => {
                let (size, address) = match result {
                    Ok(packet) => packet,
                    // A candidate can vanish while other candidate routes are still usable.
                    Err(error) if matches!(error.kind(), ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused) => continue,
                    Err(error) => return Err(format!("P2P socket error: {error}")),
                };
                diagnostics.udp_received += 1;
                if !routes.iter().any(|(candidate, _)| {
                    *candidate == address || (stun_candidate.is_some() && candidate.ip() == address.ip())
                }) {
                    continue;
                }
                diagnostics.candidate_datagrams += 1;
                let Some((kind, nonce, echo)) = decode_probe(protection.as_ref(), &buffer[..size]) else { continue };
                if !matches!(kind, PROBE | ACK) {
                    continue;
                }
                if !routes.contains(&(address, nonce)) {
                    // Some NATs change the source port when the socket talks to
                    // the peer instead of STUN. Learn it only from an authenticated
                    // probe with an advertised address and attempt.
                    if stun_candidate.is_none() || (kind == ACK && echo != challenge)
                        || !learn_internet_port(&mut routes, address, nonce)
                    {
                        continue;
                    }
                    if cfg!(debug_assertions) {
                        eprintln!("[p2p {mode}] udp=peer_reflexive_candidate observed={address}");
                    }
                }
                diagnostics.valid_packets += 1;
                if kind == PROBE {
                    let frame = encode_probe(protection.as_ref(), ACK, nonce, echo)?;
                    diagnostics.record_send(mode, socket.send_to(&frame, address).await);
                } else if kind == ACK && echo == challenge && confirmed_route.is_none() {
                    if protection.is_some() {
                        eprintln!("[p2p {mode}] udp=authenticated_ack");
                    } else {
                        eprintln!("[p2p {mode}] udp=probe_ack");
                    }
                    // Keep acknowledging the peer's probes briefly after our own reply arrives.
                    confirmed_route = Some((address, nonce));
                    deadline.as_mut().reset(Instant::now() + REPLY_GRACE);
                }
            }
        }
    }
}

fn learn_internet_port(
    routes: &mut HashSet<(SocketAddr, Nonce)>,
    address: SocketAddr,
    nonce: Nonce,
) -> bool {
    let SocketAddr::V4(source) = address else {
        return false;
    };
    if routes.len() >= MAX_ROUTES
        || !stun::is_public_candidate(source)
        || !routes
            .iter()
            .any(|(candidate, attempt)| candidate.ip() == address.ip() && *attempt == nonce)
    {
        return false;
    }
    routes.insert((address, nonce))
}

fn encode_probe(
    protection: Option<&SecureLanProbe>,
    kind: u8,
    nonce: Nonce,
    challenge: Nonce,
) -> Result<Vec<u8>, String> {
    match protection {
        Some(cipher) => cipher
            .seal(kind, nonce, challenge)
            .ok_or_else(|| "Could not encrypt LAN probe".into()),
        None => Ok(encode_packet(kind, nonce, challenge).to_vec()),
    }
}

fn decode_probe(protection: Option<&SecureLanProbe>, packet: &[u8]) -> Option<(u8, Nonce, Nonce)> {
    match protection {
        Some(cipher) => cipher.open(packet),
        None => decode_packet(packet),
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
    fn internet_route_learns_a_new_port_for_the_same_address_and_attempt() {
        let nonce = [3; 16];
        let advertised = "8.8.8.8:4000".parse().unwrap();
        let observed = "8.8.8.8:5000".parse().unwrap();
        let mut routes = HashSet::from([(advertised, nonce)]);
        assert!(!learn_internet_port(&mut routes, observed, [4; 16]));
        assert!(!learn_internet_port(
            &mut routes,
            "1.1.1.1:5000".parse().unwrap(),
            nonce
        ));
        assert!(learn_internet_port(&mut routes, observed, nonce));
        assert!(routes.contains(&(observed, nonce)));
        assert!(!learn_internet_port(&mut routes, observed, nonce));
        for port in 6000..6010 {
            let address = SocketAddr::new(advertised.ip(), port);
            learn_internet_port(&mut routes, address, nonce);
        }
        assert_eq!(routes.len(), MAX_ROUTES);
    }

    #[test]
    fn probe_timeouts_identify_the_last_reached_stage() {
        let mut diagnostics = ProbeDiagnostics::default();
        assert_eq!(diagnostics.timeout_reason(false), "no_peer_signal");

        diagnostics.peer_signals = 1;
        assert_eq!(diagnostics.timeout_reason(false), "no_usable_candidates");

        diagnostics.udp_send_errors = 1;
        assert_eq!(diagnostics.timeout_reason(true), "udp_send_failed");

        diagnostics.udp_sent = 1;
        diagnostics.udp_received = 1;
        assert_eq!(diagnostics.timeout_reason(true), "no_udp_from_candidate");

        diagnostics.candidate_datagrams = 1;
        assert_eq!(diagnostics.timeout_reason(true), "no_valid_probe");

        diagnostics.valid_packets = 1;
        assert_eq!(diagnostics.timeout_reason(true), "no_matching_ack");
    }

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

    #[test]
    fn secure_probes_do_not_accept_plaintext_or_the_reverse() {
        let alice = SecureLanProbe::new(&[1; 32], 10, 20);
        let bob = SecureLanProbe::new(&[1; 32], 20, 10);
        let plain = encode_probe(None, ACK, [2; 16], [3; 16]).unwrap();
        let encrypted = encode_probe(Some(&alice), ACK, [2; 16], [3; 16]).unwrap();
        assert_eq!(decode_probe(Some(&bob), &plain), None);
        assert_eq!(decode_probe(None, &encrypted), None);
        assert_eq!(
            decode_probe(Some(&bob), &encrypted),
            Some((ACK, [2; 16], [3; 16]))
        );
    }
}
