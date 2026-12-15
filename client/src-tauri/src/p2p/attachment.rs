use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::util::valid_id;

pub(super) const CHUNK_BYTES: usize = 8 * 1024;
const MAX_FILE_BYTES: usize = 16 * 1024 * 1024;
const MAX_IMAGE_BYTES: usize = 8 * 1024 * 1024;
pub(super) const FILE_IDLE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    File,
    Image,
    Audio,
}

impl AttachmentKind {
    pub fn from_kind(value: &str) -> Option<Self> {
        match value {
            "file" => Some(Self::File),
            "image" => Some(Self::Image),
            "audio" => Some(Self::Audio),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Image => "image",
            Self::Audio => "audio",
        }
    }

    fn limit(self) -> usize {
        match self {
            Self::Image => MAX_IMAGE_BYTES,
            Self::Audio | Self::File => MAX_FILE_BYTES,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FileOffer {
    pub id: String,
    pub ts: i64,
    pub kind: AttachmentKind,
    pub name: String,
    mime: String,
    pub size: usize,
    digest: [u8; 32],
}

impl FileOffer {
    pub(super) fn is_valid(&self) -> bool {
        valid_id(&self.id)
            && self.ts > 0
            && self.size <= self.kind.limit()
            && !self.name.is_empty()
            && self.name.len() <= 1024
            && !self
                .name
                .chars()
                .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
            && !matches!(self.name.as_str(), "." | "..")
            && self.mime.len() <= 128
            && self.mime.split_once('/').is_some_and(|(class, subtype)| {
                !class.is_empty()
                    && !subtype.is_empty()
                    && subtype.bytes().all(mime_token)
                    && class.bytes().all(mime_token)
            })
            && match self.kind {
                AttachmentKind::Image => self.mime.starts_with("image/"),
                AttachmentKind::Audio => self.mime.starts_with("audio/"),
                AttachmentKind::File => true,
            }
    }
}

fn mime_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'+' | b'.' | b'_')
}

#[derive(Clone)]
pub struct DirectAttachment {
    pub offer: FileOffer,
    pub(super) bytes: Arc<[u8]>,
}

impl std::fmt::Debug for DirectAttachment {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DirectAttachment")
            .field("size", &self.offer.size)
            .finish()
    }
}

impl DirectAttachment {
    pub fn from_payload(id: String, ts: i64, kind: AttachmentKind, payload: &str) -> Option<Self> {
        #[derive(Deserialize)]
        struct Payload<'a> {
            name: String,
            data: &'a str,
        }

        let payload = serde_json::from_str::<Payload<'_>>(payload).ok()?;
        let (mime, encoded) = payload.data.strip_prefix("data:")?.split_once(";base64,")?;
        let mime = mime
            .split(';')
            .next()
            .filter(|mime| !mime.is_empty())
            .unwrap_or("application/octet-stream");
        if encoded.len() > kind.limit().div_ceil(3) * 4 {
            return None;
        }
        let bytes = STANDARD.decode(encoded).ok()?;
        let offer = FileOffer {
            id,
            ts,
            kind,
            name: payload.name,
            mime: mime.into(),
            size: bytes.len(),
            digest: Sha256::digest(&bytes).into(),
        };
        offer.is_valid().then(|| Self {
            offer,
            bytes: bytes.into(),
        })
    }

    pub fn payload(&self) -> String {
        serde_json::json!({
            "name": self.offer.name,
            "size": self.offer.size,
            "data": format!("data:{};base64,{}", self.offer.mime, STANDARD.encode(&self.bytes)),
        })
        .to_string()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FileChunk {
    pub id: String,
    offset: usize,
    data: String,
}

impl FileChunk {
    pub(super) fn new(id: &str, offset: usize, bytes: &[u8]) -> Self {
        Self {
            id: id.into(),
            offset,
            data: STANDARD.encode(bytes),
        }
    }

    pub(super) fn is_valid(&self) -> bool {
        valid_id(&self.id)
            && self.offset < MAX_FILE_BYTES
            && !self.data.is_empty()
            && self.data.len() <= CHUNK_BYTES.div_ceil(3) * 4
    }
}

#[derive(Default)]
pub(super) struct FileInbox(Option<IncomingFile>);

struct IncomingFile {
    offer: FileOffer,
    bytes: Vec<u8>,
    last_chunk: Instant,
    reservation: OwnedSemaphorePermit,
}

pub(super) enum FileOutcome {
    Pending,
    Rejected(String),
    Complete(DirectAttachment, OwnedSemaphorePermit),
}

impl FileInbox {
    pub(super) fn start(&mut self, offer: FileOffer, capacity: &Arc<Semaphore>) -> FileOutcome {
        if self.0.is_some() {
            return FileOutcome::Rejected(offer.id);
        }
        let Ok(reservation) = capacity.clone().try_acquire_owned() else {
            return FileOutcome::Rejected(offer.id);
        };
        let file = IncomingFile {
            offer,
            bytes: Vec::new(),
            last_chunk: Instant::now(),
            reservation,
        };
        if file.offer.size == 0 {
            return file.complete();
        }
        self.0 = Some(file);
        FileOutcome::Pending
    }

    pub(super) fn append(&mut self, chunk: FileChunk) -> FileOutcome {
        let Some(file) = self.0.as_mut().filter(|file| file.offer.id == chunk.id) else {
            return FileOutcome::Pending;
        };
        let Ok(bytes) = STANDARD.decode(chunk.data) else {
            self.0 = None;
            return FileOutcome::Rejected(chunk.id);
        };
        if chunk.offset != file.bytes.len()
            || bytes.is_empty()
            || bytes.len() > CHUNK_BYTES
            || file.bytes.len() + bytes.len() > file.offer.size
        {
            self.0 = None;
            return FileOutcome::Rejected(chunk.id);
        }
        file.bytes.extend_from_slice(&bytes);
        file.last_chunk = Instant::now();
        if file.bytes.len() == file.offer.size {
            return self.0.take().unwrap().complete();
        }
        FileOutcome::Pending
    }

    pub(super) fn abort(&mut self, id: &str) {
        if self.0.as_ref().is_some_and(|file| file.offer.id == id) {
            self.0 = None;
        }
    }

    pub(super) fn expire(&mut self) -> Option<String> {
        if self
            .0
            .as_ref()
            .is_some_and(|file| file.last_chunk.elapsed() >= FILE_IDLE)
        {
            self.0.take().map(|file| file.offer.id)
        } else {
            None
        }
    }
}

impl IncomingFile {
    fn complete(self) -> FileOutcome {
        let digest: [u8; 32] = Sha256::digest(&self.bytes).into();
        if digest != self.offer.digest {
            return FileOutcome::Rejected(self.offer.id);
        }
        FileOutcome::Complete(
            DirectAttachment {
                offer: self.offer,
                bytes: self.bytes.into(),
            },
            self.reservation,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::random_id;

    fn attachment(kind: AttachmentKind, mime: &str, bytes: &[u8]) -> Option<DirectAttachment> {
        let payload = serde_json::json!({
            "name": "sample.bin",
            "data": format!("data:{mime};base64,{}", STANDARD.encode(bytes)),
        });
        DirectAttachment::from_payload(random_id(), 1, kind, &payload.to_string())
    }

    #[test]
    fn file_limits_and_mime_are_validated() {
        let bytes = vec![42; MAX_FILE_BYTES + 1];
        assert!(attachment(AttachmentKind::File, "", &bytes[..MAX_FILE_BYTES]).is_some());
        assert!(attachment(AttachmentKind::File, "", &bytes).is_none());
        assert!(attachment(AttachmentKind::Audio, "text/html", b"sample").is_none());
        assert!(attachment(
            AttachmentKind::Image,
            "image/png",
            &bytes[..MAX_IMAGE_BYTES + 1]
        )
        .is_none());
    }

    #[tokio::test]
    async fn partial_or_corrupted_files_release_receiver_capacity() {
        let file = attachment(AttachmentKind::File, "application/octet-stream", b"abc123").unwrap();
        let id = &file.offer.id;
        let capacity = Arc::new(Semaphore::new(1));
        let mut inbox = FileInbox::default();
        let mut other_inbox = FileInbox::default();

        assert!(matches!(
            inbox.start(file.offer.clone(), &capacity),
            FileOutcome::Pending
        ));
        assert!(matches!(
            inbox.append(FileChunk::new(id, 0, b"abc")),
            FileOutcome::Pending
        ));
        assert!(matches!(
            other_inbox.start(file.offer.clone(), &capacity),
            FileOutcome::Rejected(_)
        ));
        inbox.abort(id);
        assert_eq!(capacity.available_permits(), 1);
        assert!(matches!(
            inbox.append(FileChunk::new(id, 3, b"123")),
            FileOutcome::Pending
        ));

        assert!(matches!(
            inbox.start(file.offer.clone(), &capacity),
            FileOutcome::Pending
        ));
        assert!(matches!(
            inbox.append(FileChunk::new(id, 2, b"abc")),
            FileOutcome::Rejected(_)
        ));
        assert_eq!(capacity.available_permits(), 1);
        assert!(matches!(
            inbox.start(file.offer.clone(), &capacity),
            FileOutcome::Pending
        ));
        assert!(matches!(
            inbox.append(FileChunk::new(id, 0, b"abc124")),
            FileOutcome::Rejected(_)
        ));
        assert_eq!(capacity.available_permits(), 1);

        assert!(matches!(
            inbox.start(file.offer.clone(), &capacity),
            FileOutcome::Pending
        ));
        inbox.0.as_mut().unwrap().last_chunk = Instant::now() - FILE_IDLE;
        assert_eq!(inbox.expire().as_deref(), Some(id.as_str()));
        assert_eq!(capacity.available_permits(), 1);
    }
}
