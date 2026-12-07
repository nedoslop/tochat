use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rand::TryRng;
use tokio::{net::UdpSocket, time};

const HEADER_SIZE: usize = 20;
const COOKIE: u32 = 0x2112_a442;
const BINDING_REQUEST: [u8; 2] = [0x00, 0x01];
const BINDING_SUCCESS: [u8; 2] = [0x01, 0x01];
const XOR_MAPPED_ADDRESS: [u8; 2] = [0x00, 0x20];
const RESPONSE_LIMIT: usize = 1024;

pub(super) async fn discover(
    socket: &UdpSocket,
    server: SocketAddrV4,
) -> Result<SocketAddrV4, String> {
    let mut transaction_id = [0; 12];
    rand::rngs::SysRng
        .try_fill_bytes(&mut transaction_id)
        .map_err(|error| format!("Could not start STUN transaction: {error}"))?;
    let request = binding_request(transaction_id);
    let mut buffer = [0; RESPONSE_LIMIT + 1];
    let mut received_from_server = false;

    for delay_ms in [500, 1000] {
        socket
            .send_to(&request, server)
            .await
            .map_err(|error| format!("Could not send STUN request: {error}"))?;
        let response = time::timeout(Duration::from_millis(delay_ms), async {
            loop {
                let (size, source) = socket.recv_from(&mut buffer).await?;
                if source != SocketAddr::V4(server) {
                    continue;
                }
                received_from_server = true;
                if size > RESPONSE_LIMIT {
                    continue;
                }
                if let Some(address) = binding_response(&buffer[..size], transaction_id) {
                    return Ok::<_, std::io::Error>(address);
                }
            }
        })
        .await;
        if let Ok(result) = response {
            let address =
                result.map_err(|error| format!("Could not receive STUN response: {error}"))?;
            if is_public_candidate(address) {
                return Ok(address);
            }
            return Err("STUN did not report a public IPv4 address".into());
        }
    }
    if received_from_server {
        Err("STUN sent no valid binding response over UDP".into())
    } else {
        Err("STUN did not respond over UDP".into())
    }
}

pub(super) fn is_public_candidate(address: SocketAddrV4) -> bool {
    let ip = address.ip();
    let [first, second, ..] = ip.octets();
    address.port() != 0
        && (1..224).contains(&first)
        && !ip.is_private()
        && !ip.is_loopback()
        && !ip.is_link_local()
        && !ip.is_documentation()
        && !matches!((first, second), (100, 64..=127) | (198, 18..=19))
}

fn binding_request(transaction_id: [u8; 12]) -> [u8; HEADER_SIZE] {
    let mut request = [0; HEADER_SIZE];
    request[..2].copy_from_slice(&BINDING_REQUEST);
    request[4..8].copy_from_slice(&COOKIE.to_be_bytes());
    request[8..].copy_from_slice(&transaction_id);
    request
}

fn binding_response(packet: &[u8], transaction_id: [u8; 12]) -> Option<SocketAddrV4> {
    let (header, mut attributes) = packet.split_at_checked(HEADER_SIZE)?;
    let length = usize::from(u16::from_be_bytes(header[2..4].try_into().ok()?));
    if header[..2] != BINDING_SUCCESS
        || header[4..8] != COOKIE.to_be_bytes()
        || header[8..] != transaction_id
        || length != attributes.len()
        || length % 4 != 0
    {
        return None;
    }

    let mut mapped = None;
    while !attributes.is_empty() {
        let (attribute, rest) = attributes.split_at_checked(4)?;
        let length = usize::from(u16::from_be_bytes(attribute[2..4].try_into().ok()?));
        if attribute[..2] == XOR_MAPPED_ADDRESS && mapped.is_none() {
            let value = rest.get(..length)?;
            if value.len() != 8 || value[1] != 1 {
                return None;
            }
            let port = u16::from_be_bytes(value[2..4].try_into().ok()?) ^ (COOKIE >> 16) as u16;
            let address = u32::from_be_bytes(value[4..8].try_into().ok()?) ^ COOKIE;
            mapped = Some(SocketAddrV4::new(Ipv4Addr::from(address), port));
        }
        attributes = rest.get(length.next_multiple_of(4)..)?;
    }
    mapped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_distinguishes_silence_from_an_invalid_reply() {
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let SocketAddr::V4(server_address) = server.local_addr().unwrap() else {
            unreachable!();
        };
        assert_eq!(
            discover(&client, server_address).await.unwrap_err(),
            "STUN did not respond over UDP",
        );

        // Clear requests from the silent check before testing a new transaction.
        let mut request = [0; HEADER_SIZE];
        while server.try_recv(&mut request).is_ok() {}
        let reply = async {
            loop {
                let (_, from) = server.recv_from(&mut request).await.unwrap();
                server.send_to(b"invalid STUN reply", from).await.unwrap();
            }
        };
        let error = tokio::select! {
            result = discover(&client, server_address) => result.unwrap_err(),
            _ = reply => unreachable!(),
        };
        assert_eq!(error, "STUN sent no valid binding response over UDP");
    }

    #[test]
    fn decodes_the_rfc_5769_ipv4_response() {
        let packet = hex::decode(concat!(
            "0101003c2112a442b7e7a701bc34d686fa87dfae8022000b7465737420766563746f7220",
            "002000080001a147e112a643000800142b91f599fd9e90c38c7489f92af9ba53f06be7d7",
            "80280004c07d4c96"
        ))
        .unwrap();
        let id = packet[8..20].try_into().unwrap();
        assert_eq!(
            binding_response(&packet, id),
            Some("192.0.2.1:32853".parse().unwrap())
        );
        assert_eq!(binding_response(&packet, [0; 12]), None);
        assert_eq!(binding_response(&packet[..packet.len() - 1], id), None);
        let mut bad_attribute = packet.clone();
        bad_attribute[74..76].copy_from_slice(&[0xff, 0xff]);
        assert_eq!(binding_response(&bad_attribute, id), None);
    }

    #[test]
    fn binding_request_uses_the_stun_header() {
        let request = binding_request([7; 12]);
        assert_eq!(&request[..8], &[0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42]);
        assert_eq!(&request[8..], &[7; 12]);
    }

    #[test]
    fn internet_candidates_exclude_local_and_special_addresses() {
        assert!(is_public_candidate("93.184.216.34:49152".parse().unwrap()));
        for address in [
            "127.0.0.1:80",
            "10.1.1.1:443",
            "169.254.169.254:80",
            "100.64.0.1:1",
            "192.0.2.1:4000",
            "224.0.0.1:5000",
            "255.255.255.255:1",
            "93.184.216.34:0",
        ] {
            assert!(!is_public_candidate(address.parse().unwrap()), "{address}");
        }
    }
}
