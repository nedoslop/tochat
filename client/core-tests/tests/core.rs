//! Compiles the client's Tauri-independent modules directly so their
//! in-file `#[cfg(test)]` modules run as part of this test crate.
#![allow(dead_code, unused_imports)]

#[path = "../../src-tauri/src/crypto.rs"]
mod crypto;
#[path = "../../src-tauri/src/db.rs"]
mod db;
#[path = "../../src-tauri/src/p2p.rs"]
mod p2p;
#[path = "../../src-tauri/src/protocol.rs"]
mod protocol;
#[path = "../../src-tauri/src/util.rs"]
mod util;

#[path = "../../src-tauri/src/stream_file.rs"]
mod stream_file;
