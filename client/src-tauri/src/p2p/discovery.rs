use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use if_addrs::{get_if_addrs, IfAddr};
use tokio::net::UdpSocket;
use tokio::time::{self, MissedTickBehavior};

use super::secure::SECURE_PACKET_SIZE;
use super::{random_nonce, DirectRoute, DirectTransport, Nonce, SecureLanProbe, ACK, PROBE};

const PORT: u16 = 39091;
const MAX_INTERFACES: usize = 8;
const OFFER_WINDOW: Duration = Duration::from_secs(2);
const REPLY_INTERVAL: Duration = Duration::from_millis(350);

#[derive(Clone, Copy)]
struct LanInterface {
    ip: Ipv4Addr,
    mask: u32,
    broadcast: Ipv4Addr,
}

impl LanInterface {
    fn contains(self, source: Ipv4Addr) -> bool {
        let network = u32::from(self.ip) & self.mask;
        let address = u32::from(source);
        source.is_private()
            && address & self.mask == network
            && address != network
            && source != self.broadcast
    }
}

fn interfaces() -> Vec<LanInterface> {
    let mut seen = HashSet::new();
    get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter(|iface| iface.is_oper_up() && !iface.is_p2p())
        .filter_map(|iface| match iface.addr {
            IfAddr::V4(addr) if addr.ip.is_private() => Some(LanInterface {
                ip: addr.ip,
                mask: u32::from(addr.netmask),
                broadcast: addr.broadcast?,
            }),
            _ => None,
        })
        .filter(|iface| iface.contains(iface.ip) && seen.insert(iface.ip))
        .take(MAX_INTERFACES)
        .collect()
}

pub async fn discover(key: &[u8; 32], local: i64, peer: i64) -> Option<DirectTransport> {
    let cipher = SecureLanProbe::discovery(key, local, peer);
    let (socket, address, attempt) = if local < peer {
        let mut offers: FuturesUnordered<_> = interfaces()
            .into_iter()
            .map(|interface| offer(interface, &cipher, PORT))
            .collect();
        loop {
            if let Some(route) = offers.next().await? {
                break route;
            }
        }
    } else {
        let listener = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, PORT)).await.ok()?;
        listen(&listener, &cipher).await?
    };
    Some(DirectTransport::new(
        socket,
        address,
        attempt,
        HashSet::from([(address, attempt)]),
        cipher,
        DirectRoute::Lan,
    ))
}

type Route = (UdpSocket, SocketAddr, Nonce);

async fn offer(interface: LanInterface, cipher: &SecureLanProbe, port: u16) -> Option<Route> {
    let socket = UdpSocket::bind((interface.ip, 0)).await.ok()?;
    socket.set_broadcast(true).ok()?;
    socket.set_ttl(1).ok()?;
    let attempt = random_nonce().ok()?;
    let challenge = random_nonce().ok()?;
    let frame = cipher.seal(PROBE, attempt, challenge)?;
    socket
        .send_to(&frame, (interface.broadcast, port))
        .await
        .ok()?;
    let address = wait_for_ack(
        &socket,
        cipher,
        attempt,
        challenge,
        |source| matches!(source, SocketAddr::V4(source) if interface.contains(*source.ip())),
    )
    .await?;
    Some((socket, address, attempt))
}

async fn listen(listener: &UdpSocket, cipher: &SecureLanProbe) -> Option<Route> {
    let mut buffer = [0; SECURE_PACKET_SIZE + 1];
    loop {
        let (size, source) = listener.recv_from(&mut buffer).await.ok()?;
        let SocketAddr::V4(source) = source else {
            continue;
        };
        if !source.ip().is_private() {
            continue;
        }
        let Some((PROBE, attempt, echo)) = cipher.open(&buffer[..size]) else {
            continue;
        };
        let Some(interface) = interfaces()
            .into_iter()
            .find(|interface| interface.contains(*source.ip()))
        else {
            continue;
        };
        if let Some(route) = respond(interface.ip, source, cipher, attempt, echo).await {
            return Some(route);
        }
    }
}

async fn respond(
    ip: Ipv4Addr,
    source: SocketAddrV4,
    cipher: &SecureLanProbe,
    attempt: Nonce,
    echo: Nonce,
) -> Option<Route> {
    let socket = UdpSocket::bind((ip, 0)).await.ok()?;
    socket.set_ttl(1).ok()?;
    let ack = cipher.seal(ACK, attempt, echo)?;
    let challenge = random_nonce().ok()?;
    let probe = cipher.seal(PROBE, attempt, challenge)?;
    let address = SocketAddr::V4(source);
    // Keep the offer valid until the initiator's transport answers our own challenge.
    let send_replies = async {
        let mut retry = time::interval(REPLY_INTERVAL);
        retry.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            retry.tick().await;
            let _ = socket.send_to(&ack, address).await;
            let _ = socket.send_to(&probe, address).await;
        }
    };
    tokio::select! {
        result = wait_for_ack(&socket, cipher, attempt, challenge, |from| from == address) => {
            result?;
        }
        _ = send_replies => unreachable!(),
    }
    Some((socket, address, attempt))
}

async fn wait_for_ack(
    socket: &UdpSocket,
    cipher: &SecureLanProbe,
    attempt: Nonce,
    challenge: Nonce,
    allowed_source: impl Fn(SocketAddr) -> bool,
) -> Option<SocketAddr> {
    time::timeout(OFFER_WINDOW, async {
        let mut buffer = [0; SECURE_PACKET_SIZE + 1];
        loop {
            let (size, source) = socket.recv_from(&mut buffer).await.ok()?;
            if allowed_source(source)
                && cipher.open(&buffer[..size]) == Some((ACK, attempt, challenge))
            {
                return Some(source);
            }
        }
    })
    .await
    .ok()?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_requires_a_fresh_ack_from_the_authenticated_peer() {
        let alice = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(alice_addr) = alice.local_addr().unwrap() else {
            panic!("expected IPv4 socket");
        };
        let alice_cipher = SecureLanProbe::discovery(&[5; 32], 1, 2);
        let wrong_key = SecureLanProbe::discovery(&[6; 32], 1, 2);
        let bob = SecureLanProbe::discovery(&[5; 32], 2, 1);
        let attempt = [1; 16];
        let alice_challenge = [2; 16];
        let mut server = Box::pin(respond(
            Ipv4Addr::LOCALHOST,
            alice_addr,
            &bob,
            attempt,
            alice_challenge,
        ));
        let mut buffer = [0; SECURE_PACKET_SIZE];
        let (challenge, address) = tokio::select! {
            result = &mut server => panic!("confirmed without a response: {}", result.is_some()),
            reply = time::timeout(OFFER_WINDOW, async {
                loop {
                    let (size, address) = alice.recv_from(&mut buffer).await.unwrap();
                    if let Some((PROBE, received_attempt, challenge)) = alice_cipher.open(&buffer[..size]) {
                        assert_eq!(received_attempt, attempt);
                        break (challenge, address);
                    }
                }
            }) => reply.unwrap(),
        };

        for packet in [
            wrong_key.seal(ACK, attempt, challenge).unwrap(),
            alice_cipher.seal(ACK, attempt, alice_challenge).unwrap(),
        ] {
            alice.send_to(&packet, address).await.unwrap();
        }
        assert!(time::timeout(Duration::from_millis(50), &mut server)
            .await
            .is_err());
        let reply = alice_cipher.seal(ACK, attempt, challenge).unwrap();
        alice.send_to(&reply, address).await.unwrap();
        let (_, authenticated, confirmed_attempt) =
            time::timeout(OFFER_WINDOW, server).await.unwrap().unwrap();
        assert_eq!(authenticated, SocketAddr::V4(alice_addr));
        assert_eq!(confirmed_attempt, attempt);
    }
}
