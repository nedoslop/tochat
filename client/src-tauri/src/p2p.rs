#[path = "p2p/attachment.rs"]
mod attachment;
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
#[path = "p2p/turn.rs"]
mod turn;

macro_rules! p2p_debug {
    ($($argument:tt)*) => {{
        #[cfg(debug_assertions)]
        eprintln!($($argument)*);
    }};
}
pub(crate) use p2p_debug;

use std::collections::HashSet;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use rand::TryRng;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::protocol::{ClientMsg, P2pSignal, TurnEndpoint};
pub use attachment::{AttachmentKind, DirectAttachment};
use direct::DatagramSocket;
#[cfg(test)]
pub use direct::DirectSender;
pub use direct::{send_direct_text, DirectRoute, DirectSessions, DirectTransport, FileAttempt};
pub use secure::SecureLanProbe;
use secure::SECURE_PACKET_SIZE;
pub use text::{DirectMessage, TextFrame};
pub use turn::{TurnAccess, TurnCredentials};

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
    pub signals: mpsc::Sender<PeerSignal>,
}

pub enum ProbeNetwork {
    Lan(Ipv4Addr),
    Internet {
        local_ip: Ipv4Addr,
        stun: SocketAddrV4,
    },
    Turn {
        endpoint: TurnEndpoint,
        credentials: Arc<TurnCredentials>,
    },
}

pub fn signal_route(signal: &P2pSignal) -> DirectRoute {
    if signal.turn_candidate.is_some() {
        DirectRoute::Turn
    } else if signal.stun_candidate.is_some() {
        DirectRoute::Internet
    } else {
        DirectRoute::Lan
    }
}

#[cfg(any(test, debug_assertions))]
#[derive(Default)]
struct ProbeDiagnostics {
    peer_signals: usize,
    udp_sent: usize,
    udp_send_errors: usize,
    udp_received: usize,
    candidate_datagrams: usize,
    valid_packets: usize,
}

#[cfg(any(test, debug_assertions))]
impl ProbeDiagnostics {
    #[cfg(debug_assertions)]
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
    network: ProbeNetwork,
    peer: i64,
    protection: Option<SecureLanProbe>,
    ws: mpsc::UnboundedSender<ClientMsg>,
    mut signals: mpsc::Receiver<(u64, P2pSignal)>,
) -> Result<Option<DirectTransport>, String> {
    let route = match &network {
        ProbeNetwork::Lan(_) => DirectRoute::Lan,
        ProbeNetwork::Internet { .. } => DirectRoute::Internet,
        ProbeNetwork::Turn { .. } => DirectRoute::Turn,
    };
    if route != DirectRoute::Lan && protection.is_none() {
        return Err("Internet and TURN checks require a chat pre-shared key".into());
    }
    #[cfg(debug_assertions)]
    let mode = match (route, protection.is_some()) {
        (DirectRoute::Turn, _) => "turn",
        (DirectRoute::Internet, _) => "internet",
        (DirectRoute::Lan, true) => "encrypted-lan",
        (DirectRoute::Lan, false) => "lan",
    };
    p2p_debug!("[p2p {mode}] check=started");
    let (socket, stun_candidate, turn_candidate, turn_endpoint) = match network {
        ProbeNetwork::Lan(ip) => (bind_probe(ip).await?.into(), None, None, None),
        ProbeNetwork::Internet { local_ip, stun } => {
            let socket = bind_probe(local_ip).await?;
            p2p_debug!("[p2p {mode}] stun=started");
            let candidate = stun::discover(&socket, stun).await;
            #[cfg(debug_assertions)]
            if let Err(error) = &candidate {
                eprintln!("[p2p {mode}] stun=failed reason={error}");
            }
            let candidate = candidate?;
            p2p_debug!("[p2p {mode}] stun=public_mapping_received");
            #[cfg(debug_assertions)]
            if let Ok(local_address) = socket.local_addr() {
                eprintln!("[p2p {mode}] stun_mapping local={local_address} public={candidate}");
            }
            (socket.into(), Some(candidate), None, None)
        }
        ProbeNetwork::Turn {
            endpoint,
            credentials,
        } => {
            if endpoint.server != credentials.server {
                return Err("TURN credentials are configured for a different listener".into());
            }
            let relay = turn::TurnSocket::allocate(&credentials)
                .await
                .map_err(|_| "Could not allocate a TURN relay")?;
            let SocketAddr::V4(address) = relay.address() else {
                return Err("The TURN relay must use IPv4".into());
            };
            if !endpoint.permits(address) {
                return Err("The TURN server returned an address outside its relay range".into());
            }
            (
                DatagramSocket::Turn(relay),
                None,
                Some(address),
                Some(endpoint),
            )
        }
    };
    let candidates = if route == DirectRoute::Lan {
        vec![socket.local_addr().map_err(|error| error.to_string())?]
    } else {
        Vec::new()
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
        turn_candidate,
        reply_to: None,
    };
    ws.send(ClientMsg::P2pSignal {
        to: peer,
        signal: offer,
    })
    .map_err(|_| "Server connection closed".to_string())?;
    p2p_debug!("[p2p {mode}] signal=offer_queued");

    let deadline = time::sleep(CHECK_TIMEOUT);
    tokio::pin!(deadline);
    let mut interval = time::interval(PROBE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut routes = HashSet::new();
    let mut confirmed_route = None;
    #[cfg(debug_assertions)]
    let mut diagnostics = ProbeDiagnostics::default();
    // An extra byte lets us reject oversized datagrams even when the OS truncates them.
    let mut buffer = [0; SECURE_PACKET_SIZE + 1];

    loop {
        tokio::select! {
            _ = &mut deadline => {
                #[cfg(debug_assertions)]
                {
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
                }
                if let Some((address, attempt)) = confirmed_route {
                    return Ok(protection.map(|cipher| DirectTransport::new(
                        socket, address, attempt, routes, cipher,
                        route,
                    )));
                }
                if route == DirectRoute::Turn {
                    return Err("No authenticated reply through TURN".into());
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
                #[cfg(debug_assertions)]
                {
                    if diagnostics.peer_signals == 0 {
                        eprintln!("[p2p {mode}] signal=peer_signal_received");
                    }
                    diagnostics.peer_signals += 1;
                }
                if signal_route(&signal) != route || signal.secure.unwrap_or(false) != protection.is_some() {
                    continue;
                }
                let mut remote_nonce = [0; 16];
                if hex::decode_to_slice(&signal.attempt_id, &mut remote_nonce).is_err()
                    || signal.reply_to.is_some() && remote_nonce != nonce
                {
                    continue;
                }
                let added = match route {
                    DirectRoute::Lan => add_routes(&mut routes, signal.candidates, remote_nonce),
                    DirectRoute::Internet => signal.stun_candidate.is_some_and(|remote| {
                        Some(remote) != stun_candidate && routes.len() < MAX_ROUTES
                            && stun::is_public_candidate(remote)
                            && routes.insert((remote.into(), remote_nonce))
                    }),
                    DirectRoute::Turn => signal.turn_candidate.is_some_and(|remote| {
                        Some(remote) != turn_candidate && routes.len() < MAX_ROUTES
                            && turn_endpoint.is_some_and(|endpoint| endpoint.permits(remote))
                            && routes.insert((remote.into(), remote_nonce))
                    }),
                };
                #[cfg(debug_assertions)]
                if added {
                    eprintln!("[p2p {mode}] signal=routes_added routes={}", routes.len());
                    if let Some(remote) = signal.stun_candidate {
                        eprintln!("[p2p {mode}] signal=remote_candidate advertised={remote}");
                    }
                }
                if added && signal.reply_to.is_none() {
                    let reply = P2pSignal {
                        attempt_id: signal.attempt_id,
                        candidates: candidates.clone(),
                        secure,
                        stun_candidate,
                        turn_candidate,
                        reply_to: Some(from_session),
                    };
                    ws.send(ClientMsg::P2pSignal { to: peer, signal: reply })
                        .map_err(|_| "Server connection closed".to_string())?;
                }
            }
            _ = interval.tick(), if confirmed_route.is_none() => {
                for &(address, nonce) in &routes {
                    let frame = encode_probe(protection.as_ref(), PROBE, nonce, challenge)?;
                    let _send_result = socket.send_to(&frame, address).await;
                    #[cfg(debug_assertions)]
                    diagnostics.record_send(mode, _send_result);
                }
            }
            result = socket.recv_from(&mut buffer) => {
                let (size, address) = match result {
                    Ok(packet) => packet,
                    // A candidate can vanish while other candidate routes are still usable.
                    Err(error) if matches!(error.kind(), ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused) => continue,
                    Err(error) => return Err(format!("P2P socket error: {error}")),
                };
                #[cfg(debug_assertions)]
                {
                    diagnostics.udp_received += 1;
                }
                if !routes.iter().any(|(candidate, _)| {
                    *candidate == address || (stun_candidate.is_some() && candidate.ip() == address.ip())
                }) {
                    continue;
                }
                #[cfg(debug_assertions)]
                {
                    diagnostics.candidate_datagrams += 1;
                }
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
                    p2p_debug!("[p2p {mode}] udp=peer_reflexive_candidate observed={address}");
                }
                #[cfg(debug_assertions)]
                {
                    diagnostics.valid_packets += 1;
                }
                if kind == PROBE {
                    let frame = encode_probe(protection.as_ref(), ACK, nonce, echo)?;
                    let _send_result = socket.send_to(&frame, address).await;
                    #[cfg(debug_assertions)]
                    diagnostics.record_send(mode, _send_result);
                } else if kind == ACK && echo == challenge && confirmed_route.is_none() {
                    #[cfg(debug_assertions)]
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

async fn bind_probe(ip: Ipv4Addr) -> Result<UdpSocket, String> {
    UdpSocket::bind(SocketAddrV4::new(ip, 0))
        .await
        .map_err(|error| format!("Could not open a P2P socket: {error}"))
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
