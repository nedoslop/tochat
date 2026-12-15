use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const FILE_STREAM_HEADER: &str = "x-tochat-file-stream";
pub const MAX_STREAM_MESSAGE_BYTES: usize = 160 * 1024;

pub const P2P_VERSION_HEADER: &str = "x-tochat-p2p-version";
pub const P2P_VERSION: u16 = 1;

pub const TURN_CAPABILITY_HEADER: &str = "x-tochat-turn";
pub const TURN_CREDENTIALS_HEADER: &str = "x-tochat-turn-credentials";
pub const OFFLINE_QUEUE_HEADER: &str = "x-tochat-offline-queue";

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub struct TurnEndpoint {
    pub server: SocketAddrV4,
    pub relay_min: u16,
    pub relay_max: u16,
}

impl TurnEndpoint {
    pub fn permits(self, candidate: SocketAddrV4) -> bool {
        candidate.ip() == self.server.ip()
            && candidate.port() != 0
            && (self.relay_min..=self.relay_max).contains(&candidate.port())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct P2pSignal {
    pub attempt_id: String,
    pub candidates: Vec<SocketAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secure: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stun_candidate: Option<SocketAddrV4>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_candidate: Option<SocketAddrV4>,
    /// Omitted for an offer. An answer targets the session that sent the offer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<u64>,
}

impl P2pSignal {
    pub fn is_valid(&self) -> bool {
        self.attempt_id.len() == 32
            && self.attempt_id.bytes().all(|byte| byte.is_ascii_hexdigit())
            && self.reply_to != Some(0)
            && match (self.stun_candidate, self.turn_candidate) {
                (Some(_), Some(_)) => false,
                (Some(address), None) | (None, Some(address)) => {
                    self.secure == Some(true)
                        && self.candidates.is_empty()
                        && usable_candidate(address.into())
                }
                (None, None) => {
                    (1..=8).contains(&self.candidates.len())
                        && self
                            .candidates
                            .iter()
                            .all(|address| usable_candidate(*address))
                }
            }
    }
}

fn usable_candidate(address: SocketAddr) -> bool {
    let ip = address.ip().to_canonical();
    address.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && ip != IpAddr::V4(Ipv4Addr::BROADCAST)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_candidates_must_be_secure_exclusive_and_inside_the_relay_range() {
        let endpoint = TurnEndpoint {
            server: "93.184.216.34:3479".parse().unwrap(),
            relay_min: 49300,
            relay_max: 49331,
        };
        let address = "93.184.216.34:49300".parse().unwrap();
        let mut signal = P2pSignal {
            attempt_id: "0123456789abcdef0123456789abcdef".into(),
            candidates: Vec::new(),
            secure: Some(true),
            stun_candidate: None,
            turn_candidate: Some(address),
            reply_to: None,
        };
        assert!(signal.is_valid() && endpoint.permits(address));
        assert!(!endpoint.permits("93.184.216.34:3479".parse().unwrap()));
        assert!(!endpoint.permits("93.184.216.35:49300".parse().unwrap()));
        signal.secure = Some(false);
        assert!(!signal.is_valid());
        signal.secure = Some(true);
        signal.stun_candidate = Some(address);
        assert!(!signal.is_valid());
        signal.stun_candidate = None;
        signal.candidates.push("192.168.1.1:5000".parse().unwrap());
        assert!(!signal.is_valid());
    }

    #[test]
    fn a_stun_candidate_requires_a_secure_signal() {
        let mut signal: P2pSignal = serde_json::from_value(serde_json::json!({
            "attempt_id": "0123456789abcdef0123456789abcdef",
            "candidates": [],
            "stun_candidate": "93.184.216.34:49152",
        }))
        .unwrap();
        assert!(!signal.is_valid());
        signal.secure = Some(true);
        assert!(signal.is_valid());
        signal.stun_candidate = Some("93.184.216.34:0".parse().unwrap());
        assert!(!signal.is_valid());
        signal.stun_candidate = None;
        signal.candidates.push("192.168.1.10:5000".parse().unwrap());
        assert!(signal.is_valid());
        assert!(serde_json::to_value(signal)
            .unwrap()
            .get("stun_candidate")
            .is_none());
    }
}

/// Serde default for flags that must be `true` when absent (older peers).
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    #[default]
    Text,
    Image,
    Audio,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UserStatus {
    #[default]
    Online,
    Away,
    Busy,
    Invisible,
}

/// A peer as sent to a client: stable ID + current username.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: i64,
    pub username: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    P2pSignal {
        to: i64,
        signal: P2pSignal,
    },
    FileStream {
        to: i64,
        reply_to: Option<u64>,
        packet: String,
    },
    Send {
        to: i64,
        id: String,
        ts: i64,
        #[serde(default)]
        kind: MessageKind,
        payload: String,
        /// True only when the payload was encrypted by the chat's E2E cipher.
        #[serde(default)]
        encrypted: bool,
    },
    Edit {
        to: i64,
        id: String,
        ts: i64,
        edit_ts: i64,
        #[serde(default)]
        kind: MessageKind,
        payload: String,
    },
    SendToSelf {
        id: String,
        ts: i64,
        edit_ts: i64,
        #[serde(default)]
        kind: MessageKind,
        payload: String,
    },
    PullHistory {
        from: i64,
        since: i64,
        #[serde(default)]
        limit: Option<u32>,
        #[serde(default)]
        before: Option<i64>,
    },
    // NOTE: `history_response` is deliberately NOT part of this enum.
    // It is parsed separately as `HistoryResponseMsg` so the message
    // bodies stay as raw JSON (see below). Internally-tagged enums
    // buffer content during deserialization, which breaks RawValue.
    ListPending,
    DeleteAccount {
        password: String,
    },
    SetStatus {
        status: UserStatus,
    },
    LeaveChat {
        peer: i64,
    },
    BlockUser {
        user_id: i64,
    },
    UnblockUser {
        user_id: i64,
    },
    ListBlocked,
    ReadReceipt {
        to: i64,
        up_to_ts: i64,
    },
    AckDelivery {
        queue_id: i64,
    },
    GetProfile {
        username: String,
    },
    SetProfile {
        #[serde(default)]
        display_name: Option<String>,
        #[serde(default)]
        avatar: Option<String>,
    },
}

/// A history reply, parsed as a PLAIN struct (not via the tagged enum).
///
/// The server never inspects message bodies — it only routes them — so
/// they are kept as `RawValue`: no deserialization of up-to-8-MiB base64
/// strings per part, and no re-serialization on relay. The requester's
/// client validates `from`/`to` of every message anyway, which is why
/// the server needs no typed `StoredMsg` at all.
#[derive(Debug, Deserialize)]
pub struct HistoryResponseMsg {
    pub to: i64,
    pub messages: Vec<Box<RawValue>>,
    /// `false` for intermediate parts of a multi-part history reply,
    /// `true` for the final (or only) part.
    #[serde(default = "default_true")]
    pub done: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    AuthOk {
        user_id: i64,
        username: String,
        last_seen: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        p2p_version: Option<u16>,
        file_stream: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        stun_server: Option<SocketAddrV4>,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_endpoint: Option<TurnEndpoint>,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_credentials: Option<crate::turn::TurnGrant>,
    },
    TurnCredentials {
        credentials: crate::turn::TurnGrant,
    },
    P2pSignal {
        from: i64,
        from_session: u64,
        signal: P2pSignal,
    },
    FileStream {
        from: i64,
        from_session: u64,
        packet: String,
    },
    Peers {
        peers: Vec<PeerInfo>,
    },
    PendingChats {
        users: Vec<PeerInfo>,
    },
    /// Ask the outbound task to fetch the current list in WebSocket order.
    #[serde(skip)]
    RefreshPendingChats,
    PeerOnline {
        user_id: i64,
        status: UserStatus,
    },
    PeerOffline {
        user_id: i64,
    },
    StatusUpdate {
        user_id: i64,
        status: UserStatus,
    },
    Message {
        id: String,
        from: i64,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        queue_id: Option<i64>,
    },
    SendRejected {
        id: String,
        to: i64,
        reason: String,
    },
    NoteMessage {
        id: String,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
    },
    PullHistoryRequest {
        from: i64,
        since: i64,
        #[serde(default)]
        limit: Option<u32>,
        #[serde(default)]
        before: Option<i64>,
    },
    HistoryResponse {
        from: i64,
        /// Raw JSON bodies, relayed verbatim (zero parse / zero re-encode).
        messages: Vec<Box<RawValue>>,
        done: bool,
    },
    ReadReceipt {
        from: i64,
        up_to_ts: i64,
    },
    Error {
        msg: String,
    },
    Close {
        reason: String,
    },
    ChatLeft {
        peer: i64,
    },
    Blocked {
        users: Vec<PeerInfo>,
    },
    Profile {
        user_id: i64,
        username: String,
        #[serde(default)]
        display_name: Option<String>,
        #[serde(default)]
        avatar: Option<String>,
    },
}
