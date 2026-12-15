use std::io;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;

use crate::util::{random_id, valid_id};

pub const PART_BYTES: u64 = 16 * 1024 * 1024;
pub const DIRECT_BLOCK: usize = 16 * 1024;
pub const RELAY_BLOCK: usize = 64 * 1024;
pub const RELAY_WINDOW_BLOCKS: usize = 4;
pub const UPLOAD_BLOCK: usize = 256 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct FileInfo {
    pub name: String,
    pub size: u64,
    pub streamed: bool,
}

impl FileInfo {
    pub fn new(name: String, size: u64) -> Result<Self, String> {
        if name.is_empty()
            || matches!(name.as_str(), "." | "..")
            || name.len() > 1024
            || name
                .chars()
                .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
        {
            return Err("Invalid file name".into());
        }
        Ok(Self {
            name,
            size,
            streamed: true,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StreamFrame {
    Open { ts: i64, info: FileInfo },
    Data { offset: u64, data: String },
    End { digest: [u8; 32] },
    Ack { offset: u64 },
    Complete,
    Abort,
    Rejected,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StreamPacket {
    pub id: String,
    pub attempt: String,
    pub frame: StreamFrame,
}

impl StreamPacket {
    pub fn valid(&self, block: usize) -> bool {
        valid_id(&self.id)
            && valid_id(&self.attempt)
            && match &self.frame {
                StreamFrame::Open { ts, info } => {
                    *ts > 0 && info.streamed && FileInfo::new(info.name.clone(), info.size).is_ok()
                }
                StreamFrame::Data { data, .. } => {
                    !data.is_empty() && data.len() <= block.div_ceil(3) * 4
                }
                _ => true,
            }
    }
}

pub fn decode_block(encoded: &str, limit: usize) -> Result<Vec<u8>, String> {
    if encoded.len() > limit.div_ceil(3) * 4 {
        return Err("File block is too large".into());
    }
    let bytes = STANDARD.decode(encoded).map_err(|_| "Invalid file block")?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err("Invalid file block length".into());
    }
    Ok(bytes)
}

pub fn file_path(root: &Path, peer: i64, id: &str, outgoing: bool) -> PathBuf {
    let direction = if outgoing { "out" } else { "in" };
    root.join(format!(
        "{peer}-{direction}-{}",
        hex::encode(Sha256::digest(id.as_bytes()))
    ))
}

/// A partial file lives beside its final copy so publishing is a rename.
pub struct PartialFile(PathBuf);

impl PartialFile {
    pub async fn open(root: &Path) -> io::Result<(File, Self)> {
        tokio::fs::create_dir_all(root).await?;
        let path = root.join(format!(".part-{}", hex::encode(random_id().as_bytes())));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        Ok((file, Self(path)))
    }

    pub async fn publish(self, target: &Path) -> io::Result<()> {
        tokio::fs::rename(&self.0, target).await
    }
}

impl Drop for PartialFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub struct FileSink {
    file: File,
    temp: PartialFile,
    size: u64,
    count: u64,
    digest: Sha256,
}

impl FileSink {
    pub async fn new(root: &Path, size: u64) -> io::Result<Self> {
        let (file, temp) = PartialFile::open(root).await?;
        Ok(Self {
            file,
            temp,
            size,
            count: 0,
            digest: Sha256::new(),
        })
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub async fn append(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let next = self.count.checked_add(bytes.len() as u64);
        if offset != self.count || bytes.is_empty() || next.is_none_or(|next| next > self.size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Wrong file block offset or size",
            ));
        }
        self.file.write_all(bytes).await?;
        self.digest.update(bytes);
        self.count += bytes.len() as u64;
        Ok(())
    }

    pub async fn finish(self, expected: Option<[u8; 32]>) -> io::Result<PartialFile> {
        let digest: [u8; 32] = self.digest.finalize().into();
        if self.count != self.size || expected.is_some_and(|expected| expected != digest) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "File size or checksum mismatch",
            ));
        }
        self.file.sync_all().await?;
        drop(self.file);
        Ok(self.temp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                "tochat-file-test-{}",
                hex::encode(random_id().as_bytes())
            )))
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn a_file_larger_than_one_part_is_stored_in_constant_size_blocks() {
        let scratch = Scratch::new();
        let size = PART_BYTES + 37;
        let mut sink = FileSink::new(&scratch.0, size).await.unwrap();
        let block = [42; RELAY_BLOCK];
        let mut expected = Sha256::new();
        for offset in (0..size).step_by(RELAY_BLOCK) {
            let bytes = &block[..(size - offset).min(RELAY_BLOCK as u64) as usize];
            let encoded = STANDARD.encode(bytes);
            sink.append(offset, &decode_block(&encoded, RELAY_BLOCK).unwrap())
                .await
                .unwrap();
            expected.update(bytes);
        }
        let expected = expected.finalize().into();
        let target = file_path(&scratch.0, 7, &random_id(), false);
        assert!(tokio::fs::metadata(&target).await.is_err());
        sink.finish(Some(expected))
            .await
            .unwrap()
            .publish(&target)
            .await
            .unwrap();
        assert_eq!(tokio::fs::metadata(&target).await.unwrap().len(), size);

        let mut file = File::open(target).await.unwrap();
        let mut buffer = [0; DIRECT_BLOCK];
        let mut actual = Sha256::new();
        loop {
            let count = file.read(&mut buffer).await.unwrap();
            if count == 0 {
                break;
            }
            actual.update(&buffer[..count]);
        }
        let actual: [u8; 32] = actual.finalize().into();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn wrong_offset_size_and_checksum_do_not_publish_a_file() {
        let scratch = Scratch::new();
        let mut sink = FileSink::new(&scratch.0, 4).await.unwrap();
        assert!(sink.append(1, b"x").await.is_err());
        assert!(sink.append(0, b"extra").await.is_err());
        sink.append(0, b"file").await.unwrap();
        assert!(sink.finish(Some([0; 32])).await.is_err());
        assert!(tokio::fs::read_dir(&scratch.0)
            .await
            .unwrap()
            .next_entry()
            .await
            .unwrap()
            .is_none());
    }
}
