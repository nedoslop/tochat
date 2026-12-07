use std::io::{self, Write};
use std::sync::mpsc::{self, Receiver, SyncSender};

use kcp::Kcp;

use super::{random_nonce, secure::PacketCipher, Nonce};

const PREFIX: &[u8; 4] = b"TCT1";
const HELLO: u8 = 1;
const READY: u8 = 2;
const SEGMENT: u8 = 3;
const NO_RECIPIENT: Nonce = [0; 16];
const SENDER_OFFSET: usize = PREFIX.len() + 1;
const RECIPIENT_OFFSET: usize = SENDER_OFFSET + 16;
const HEADER_LEN: usize = RECIPIENT_OFFSET + 16;
const KCP_MTU: usize = 1100;
const CONVERSATION: u32 = 1;
const FRAME_OVERHEAD: usize = HEADER_LEN + 24 + 16;
pub(super) const MAX_DATAGRAM: usize = FRAME_OVERHEAD + KCP_MTU;
pub(super) const MAX_TEXT_BYTES: usize = 512;

struct PacketOutput(SyncSender<Vec<u8>>);

impl Write for PacketOutput {
    fn write(&mut self, packet: &[u8]) -> io::Result<usize> {
        self.0.try_send(packet.to_vec()).map_err(io::Error::other)?;
        Ok(packet.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct TextChannel {
    local: Nonce,
    remote: Option<Nonce>,
    kcp: Kcp<PacketOutput>,
    packets: Receiver<Vec<u8>>,
}

impl TextChannel {
    pub(super) fn new() -> Result<Self, String> {
        let (output, packets) = mpsc::sync_channel(64);
        let mut kcp = Kcp::new(CONVERSATION, PacketOutput(output));
        kcp.set_mtu(KCP_MTU).expect("fixed KCP MTU is valid");
        kcp.set_interval(50);
        kcp.set_maximum_resend_times(8);
        Ok(Self {
            local: random_nonce()?,
            remote: None,
            kcp,
            packets,
        })
    }

    pub(super) fn is_frame(packet: &[u8]) -> bool {
        packet.starts_with(PREFIX)
    }

    pub(super) fn ready(&self) -> bool {
        self.remote.is_some()
    }

    pub(super) fn hello(&self, cipher: &PacketCipher) -> Option<Vec<u8>> {
        if self.ready() {
            return None;
        }
        self.seal(cipher, HELLO, NO_RECIPIENT, &[])
    }

    pub(super) fn send(&mut self, text: &str) -> Result<(), &'static str> {
        if !self.ready() {
            return Err("Direct LAN text is not ready on both devices");
        }
        if self.kcp.wait_snd() != 0 {
            return Err("The previous direct test text is still pending");
        }
        self.kcp
            .send(text.as_bytes())
            .map(|_| ())
            .map_err(|_| "Could not queue direct test text")
    }

    pub(super) fn receive(
        &mut self,
        cipher: &PacketCipher,
        frame: &[u8],
        on_text: &impl Fn(String),
    ) -> Result<Option<Vec<u8>>, &'static str> {
        if !Self::is_frame(frame) || !(FRAME_OVERHEAD..=MAX_DATAGRAM).contains(&frame.len()) {
            return Ok(None);
        }
        let sender: Nonce = frame[SENDER_OFFSET..RECIPIENT_OFFSET].try_into().unwrap();
        let recipient: Nonce = frame[RECIPIENT_OFFSET..HEADER_LEN].try_into().unwrap();
        let Some(payload) = cipher.open(HEADER_LEN, frame) else {
            return Ok(None);
        };
        match frame[PREFIX.len()] {
            HELLO if recipient == NO_RECIPIENT && payload.is_empty() => self
                .seal(cipher, READY, sender, &[])
                .map(Some)
                .ok_or("text_encryption_error"),
            // The peer must answer our fresh session nonce before we accept data.
            READY if recipient == self.local && payload.is_empty() => {
                self.remote.get_or_insert(sender);
                Ok(None)
            }
            SEGMENT if recipient == self.local && self.remote == Some(sender) => {
                self.kcp
                    .input(&payload)
                    .map_err(|_| "invalid_kcp_segment")?;
                let mut message = [0; MAX_TEXT_BYTES];
                while let Ok(size) = self.kcp.peeksize() {
                    if !(1..=message.len()).contains(&size) {
                        return Err("invalid_text_size");
                    }
                    let size = self
                        .kcp
                        .recv(&mut message)
                        .map_err(|_| "text_receive_error")?;
                    let text = std::str::from_utf8(&message[..size])
                        .map_err(|_| "invalid_text_encoding")?;
                    on_text(text.to_owned());
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    pub(super) fn update(
        &mut self,
        elapsed_ms: u32,
        cipher: &PacketCipher,
    ) -> Result<Vec<Vec<u8>>, &'static str> {
        let Some(remote) = self.remote else {
            return Ok(Vec::new());
        };
        self.kcp
            .update(elapsed_ms)
            .map_err(|_| "kcp_update_error")?;
        if self.kcp.is_dead_link() {
            return Err("kcp_ack_timeout");
        }
        self.packets
            .try_iter()
            .map(|packet| {
                self.seal(cipher, SEGMENT, remote, &packet)
                    .ok_or("text_encryption_error")
            })
            .collect()
    }

    fn seal(
        &self,
        cipher: &PacketCipher,
        kind: u8,
        recipient: Nonce,
        payload: &[u8],
    ) -> Option<Vec<u8>> {
        let mut header = [0; HEADER_LEN];
        header[..PREFIX.len()].copy_from_slice(PREFIX);
        header[PREFIX.len()] = kind;
        header[SENDER_OFFSET..RECIPIENT_OFFSET].copy_from_slice(&self.local);
        header[RECIPIENT_OFFSET..].copy_from_slice(&recipient);
        cipher.seal(&header, payload)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::p2p::SecureLanProbe;

    #[test]
    fn encrypted_text_survives_packet_loss_and_is_delivered_once() {
        let alice_cipher = SecureLanProbe::new(&[5; 32], 10, 20).text;
        let bob_cipher = SecureLanProbe::new(&[5; 32], 20, 10).text;
        let wrong_cipher = SecureLanProbe::new(&[7; 32], 20, 10).text;
        let mut alice = TextChannel::new().unwrap();
        let mut bob = TextChannel::new().unwrap();
        let received = RefCell::new(Vec::new());
        let save = |text| received.borrow_mut().push(text);
        let no_text = |_| panic!("unexpected text");

        assert!(alice.send("not ready").is_err());
        let hello = alice.hello(&alice_cipher).unwrap();
        assert!(bob
            .receive(&wrong_cipher, &hello, &no_text)
            .unwrap()
            .is_none());
        let ready = bob.receive(&bob_cipher, &hello, &no_text).unwrap().unwrap();
        alice.receive(&alice_cipher, &ready, &no_text).unwrap();
        let hello = bob.hello(&bob_cipher).unwrap();
        let ready = alice
            .receive(&alice_cipher, &hello, &no_text)
            .unwrap()
            .unwrap();
        bob.receive(&bob_cipher, &ready, &no_text).unwrap();

        let text = "Привет по LAN";
        alice.send(text).unwrap();
        assert!(alice.send("still pending").is_err());
        let (first_ms, first) = (0..200)
            .step_by(50)
            .find_map(|ms| {
                alice
                    .update(ms, &alice_cipher)
                    .unwrap()
                    .pop()
                    .map(|packet| (ms, packet))
            })
            .expect("first KCP datagram");
        let mut forged = first.clone();
        *forged.last_mut().unwrap() ^= 1;
        bob.receive(&bob_cipher, &forged, &save).unwrap();
        assert!(received.borrow().is_empty());

        // The first datagram never arrives. Drive KCP until it retransmits.
        let retry = (first_ms + 50..1000)
            .step_by(50)
            .find_map(|ms| alice.update(ms, &alice_cipher).unwrap().pop())
            .expect("KCP retransmission");
        assert!(!retry
            .windows(text.len())
            .any(|part| part == text.as_bytes()));
        bob.receive(&bob_cipher, &retry, &save).unwrap();
        bob.receive(&bob_cipher, &retry, &save).unwrap();
        assert_eq!(&*received.borrow(), &[text]);

        for ack in bob.update(1000, &bob_cipher).unwrap() {
            alice.receive(&alice_cipher, &ack, &no_text).unwrap();
        }
        assert_eq!(alice.kcp.wait_snd(), 0);

        let mut replacement = TextChannel::new().unwrap();
        replacement.receive(&bob_cipher, &ready, &no_text).unwrap();
        replacement.receive(&bob_cipher, &retry, &no_text).unwrap();
        assert!(!replacement.ready());
    }
}
