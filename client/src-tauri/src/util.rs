use argon2::Argon2;
use base64::{engine::general_purpose::STANDARD, Engine};
// rand 0.10: `RngCore` was renamed to `Rng` and `TryRngCore` to `TryRng`;
// the OS entropy source is now `rand::rngs::SysRng` (a `TryRng`).
use rand::TryRng;

/// Fixed salt for the shared-password KDF. Both peers must derive the same
/// key from the same password, so the salt is a compile-time constant.
const SALT: &[u8] = b"chat-app-shared-encryption-salt-v1";

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Random 16-byte id, base64-encoded.
pub fn valid_id(id: &str) -> bool {
    id.len() == 24 && STANDARD.decode(id).is_ok_and(|bytes| bytes.len() == 16)
}

pub fn random_id() -> String {
    let mut bytes = [0u8; 16];
    rand::rngs::SysRng
        .try_fill_bytes(&mut bytes)
        .expect("system RNG failed");
    STANDARD.encode(bytes)
}

/// Derives a 32-byte symmetric key from a shared password.
pub fn derive_key(password: &str) -> [u8; 32] {
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), SALT, &mut key)
        .expect("argon2 key derivation");
    key
}

/// Decodes `data:<mime>;base64,<payload>` into raw bytes.
pub fn decode_data_url(url: &str) -> Result<Vec<u8>, String> {
    let rest = url
        .strip_prefix("data:")
        .ok_or_else(|| "not a data url".to_string())?;
    let (meta, payload) = rest
        .split_once(',')
        .ok_or_else(|| "malformed data url".to_string())?;
    if !meta.ends_with(";base64") {
        return Err("only base64 data urls are supported".to_string());
    }
    STANDARD
        .decode(payload.trim())
        .map_err(|e| format!("base64 decode error: {e}"))
}

/// Decodes the bytes of a stored media/file payload.
///
/// New payloads are JSON `{"name": "...", "size": 123, "data": "data:..."}`;
/// plain data URLs are accepted directly. Used by native audio playback so
/// the huge base64 string never has to cross the Tauri IPC boundary.
pub fn decode_payload_bytes(payload: &str) -> Result<Vec<u8>, String> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(payload) {
        if let Some(data) = v.get("data").and_then(|d| d.as_str()) {
            return decode_data_url(data);
        }
    }
    decode_data_url(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the KDF output. Both peers must derive identical keys, so any
    /// change to the salt or Argon2 parameters (including a crate upgrade
    /// that changes `Argon2::default()`) silently breaks every existing
    /// shared-password chat. Vector: Argon2id v19, m=19456, t=2, p=1.
    #[test]
    fn derive_key_matches_known_vector() {
        assert_eq!(
            hex::encode(derive_key("topsecret123")),
            "08a1115d9ac7b9c468b4779a5ea2b8cdac56d5b9037958d027aac43cbabb1682"
        );
    }

    #[test]
    fn random_ids_are_unique() {
        assert_ne!(random_id(), random_id());
    }

    #[test]
    fn payload_bytes_json_and_plain() {
        let url = "data:audio/mpeg;base64,aGVsbG8=";
        let json = format!(r#"{{"name":"a.mp3","data":"{url}"}}"#);
        assert_eq!(decode_payload_bytes(&json).unwrap(), b"hello");
        assert_eq!(decode_payload_bytes(url).unwrap(), b"hello");
        assert!(decode_payload_bytes("ciphertext-garbage").is_err());
    }
}
