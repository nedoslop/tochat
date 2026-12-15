use std::fmt;
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use base64::{engine::general_purpose::STANDARD, Engine};
use hmac::{Hmac, Mac};
use serde::Serialize;
use sha1::Sha1;

use crate::protocol::TURN_CREDENTIALS_HEADER;

const LIFETIME: Duration = Duration::from_secs(60 * 60);
pub const REFRESH_PERIOD: Duration = Duration::from_secs(45 * 60);

#[derive(Clone, Serialize)]
pub struct TurnGrant {
    username: String,
    password: String,
    valid_for_secs: u64,
}

impl fmt::Debug for TurnGrant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TurnGrant")
            .field("valid_for_secs", &self.valid_for_secs)
            .finish_non_exhaustive()
    }
}

pub struct TurnIssuer(Hmac<Sha1>);

impl TurnIssuer {
    pub fn from_file(path: &Path) -> io::Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        let secret = contents.trim_end_matches(['\r', '\n']);
        if secret.is_empty() || secret.contains(['\r', '\n']) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TURN shared secret",
            ));
        }
        Ok(Self(
            Hmac::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any size"),
        ))
    }

    pub fn issue(&self, user_id: i64) -> TurnGrant {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.issue_at(user_id, now)
    }

    fn issue_at(&self, user_id: i64, now: u64) -> TurnGrant {
        let valid_for_secs = LIFETIME.as_secs();
        let username = format!("{}:tochat-{user_id}", now + valid_for_secs);
        let mut mac = self.0.clone();
        mac.update(username.as_bytes());
        TurnGrant {
            username,
            password: STANDARD.encode(mac.finalize().into_bytes()),
            valid_for_secs,
        }
    }
}

// Issuance is enabled only on a loopback listener. The TLS proxy must
// overwrite this header with the scheme of the connection it terminated.
pub fn wants_grant(headers: &HeaderMap) -> bool {
    let mut scheme = headers.get_all("x-forwarded-proto").iter();
    scheme.next().is_some_and(|value| value == "https")
        && scheme.next().is_none()
        && headers
            .get(TURN_CREDENTIALS_HEADER)
            .is_some_and(|value| value == "1")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn grant_matches_coturn_rest_credentials() {
        let issuer = TurnIssuer(Hmac::new_from_slice(b"tochat-test-secret").unwrap());
        let first = issuer.issue_at(42, 300);
        assert_eq!(first.username, "3900:tochat-42");
        assert_eq!(first.password, "QHdEZwSYXTVC18ahVjHawM8j/hE=");
        assert_eq!(first.valid_for_secs, 3600);
        assert!(!format!("{first:?}").contains(&first.password));
        let refreshed = issuer.issue_at(42, 300 + REFRESH_PERIOD.as_secs());
        assert_eq!(refreshed.username, "6600:tochat-42");
        assert_ne!(refreshed.password, first.password);
    }

    #[test]
    fn only_a_tls_proxy_request_with_the_new_capability_qualifies() {
        let mut headers = HeaderMap::new();
        headers.insert(TURN_CREDENTIALS_HEADER, HeaderValue::from_static("1"));
        assert!(!wants_grant(&headers));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));
        assert!(!wants_grant(&headers));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        assert!(wants_grant(&headers));
        headers.append("x-forwarded-proto", HeaderValue::from_static("https"));
        assert!(!wants_grant(&headers));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        assert!(!wants_grant(&headers));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        headers.remove(TURN_CREDENTIALS_HEADER);
        assert!(!wants_grant(&headers));
    }
}
