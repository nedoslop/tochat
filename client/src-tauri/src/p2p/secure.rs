use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    XChaCha20Poly1305, XNonce,
};
use hkdf::Hkdf;
use rand::TryRng;
use sha2::Sha256;

use super::Nonce;

const PREFIX: &[u8; 4] = b"TCS1";
const ATTEMPT_END: usize = PREFIX.len() + 16;
const HEADER_SIZE: usize = ATTEMPT_END + 24;
pub const SECURE_PACKET_SIZE: usize = HEADER_SIZE + 1 + 16 + 16;

pub(super) struct PacketCipher {
    outgoing: XChaCha20Poly1305,
    incoming: XChaCha20Poly1305,
}

impl PacketCipher {
    fn new(domain: &[u8], psk: &[u8; 32], local_id: i64, peer_id: i64) -> Self {
        let hkdf = Hkdf::<Sha256>::new(Some(domain), psk);
        Self {
            outgoing: direction_key(&hkdf, local_id, peer_id),
            incoming: direction_key(&hkdf, peer_id, local_id),
        }
    }

    pub(super) fn seal(&self, header: &[u8], body: &[u8]) -> Option<Vec<u8>> {
        let mut nonce = [0; 24];
        rand::rngs::SysRng.try_fill_bytes(&mut nonce).ok()?;

        let mut frame = Vec::with_capacity(header.len() + nonce.len() + body.len() + 16);
        frame.extend_from_slice(header);
        frame.extend_from_slice(&nonce);
        let ciphertext = self
            .outgoing
            .encrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: body,
                    aad: &frame,
                },
            )
            .ok()?;
        frame.extend_from_slice(&ciphertext);
        Some(frame)
    }

    pub(super) fn open(&self, header_len: usize, frame: &[u8]) -> Option<Vec<u8>> {
        let (header, ciphertext) = frame.split_at_checked(header_len + 24)?;
        let nonce: [u8; 24] = header[header_len..].try_into().ok()?;
        self.incoming
            .decrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: ciphertext,
                    aad: header,
                },
            )
            .ok()
    }
}

pub struct SecureLanProbe {
    probe: PacketCipher,
    pub(super) text: PacketCipher,
}

impl SecureLanProbe {
    pub fn new(psk: &[u8; 32], local_id: i64, peer_id: i64) -> Self {
        Self::with_probe_domain(b"tochat encrypted LAN probe v1", psk, local_id, peer_id)
    }

    pub(super) fn discovery(psk: &[u8; 32], local_id: i64, peer_id: i64) -> Self {
        Self::with_probe_domain(b"tochat LAN discovery v1", psk, local_id, peer_id)
    }

    fn with_probe_domain(domain: &[u8], psk: &[u8; 32], local_id: i64, peer_id: i64) -> Self {
        Self {
            probe: PacketCipher::new(domain, psk, local_id, peer_id),
            text: PacketCipher::new(b"tochat direct text v2", psk, local_id, peer_id),
        }
    }

    pub fn seal(&self, kind: u8, attempt: Nonce, challenge: Nonce) -> Option<Vec<u8>> {
        let mut header = [0; ATTEMPT_END];
        header[..PREFIX.len()].copy_from_slice(PREFIX);
        header[PREFIX.len()..].copy_from_slice(&attempt);
        let mut body = [0; 17];
        body[0] = kind;
        body[1..].copy_from_slice(&challenge);
        self.probe.seal(&header, &body)
    }

    pub fn open(&self, frame: &[u8]) -> Option<(u8, Nonce, Nonce)> {
        if frame.len() != SECURE_PACKET_SIZE || &frame[..PREFIX.len()] != PREFIX {
            return None;
        }
        let body = self.probe.open(ATTEMPT_END, frame)?;
        let (&kind, challenge) = body.split_first()?;
        Some((
            kind,
            frame[PREFIX.len()..ATTEMPT_END].try_into().ok()?,
            challenge.try_into().ok()?,
        ))
    }
}

fn direction_key(hkdf: &Hkdf<Sha256>, sender: i64, recipient: i64) -> XChaCha20Poly1305 {
    let mut info = [0; 16];
    info[..8].copy_from_slice(&sender.to_be_bytes());
    info[8..].copy_from_slice(&recipient.to_be_bytes());
    let mut key = [0; 32];
    hkdf.expand(&info, &mut key)
        .expect("fixed-length directional key");
    XChaCha20Poly1305::new(&key.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peers_open_the_frame_but_a_reflection_or_wrong_peer_cannot() {
        let alice = SecureLanProbe::new(&[1; 32], 10, 20);
        let bob = SecureLanProbe::new(&[1; 32], 20, 10);
        let other_user = SecureLanProbe::new(&[1; 32], 30, 10);
        let other_key = SecureLanProbe::new(&[5; 32], 20, 10);
        let frame = alice.seal(1, [2; 16], [3; 16]).unwrap();
        assert_eq!(frame.len(), SECURE_PACKET_SIZE);
        assert_eq!(bob.open(&frame), Some((1, [2; 16], [3; 16])));
        assert_eq!(alice.open(&frame), None);
        assert_eq!(other_user.open(&frame), None);
        assert_eq!(other_key.open(&frame), None);
        assert_ne!(frame, alice.seal(1, [2; 16], [3; 16]).unwrap());
    }

    #[test]
    fn authenticates_the_attempt_header_and_payload() {
        let alice = SecureLanProbe::new(&[1; 32], 10, 20);
        let bob = SecureLanProbe::new(&[1; 32], 20, 10);
        let frame = alice.seal(2, [4; 16], [5; 16]).unwrap();
        for offset in [
            PREFIX.len(),
            ATTEMPT_END,
            HEADER_SIZE,
            SECURE_PACKET_SIZE - 1,
        ] {
            let mut changed = frame.clone();
            changed[offset] ^= 1;
            assert_eq!(bob.open(&changed), None);
        }
        assert_eq!(bob.open(&frame[..frame.len() - 1]), None);
    }
}
