# ToChat

Self-hosted chat with direct encrypted connections and a WebSocket relay.
The server handles accounts, contacts, and connection setup. Chat history is
kept on clients.

## Install a server

The installer supports Ubuntu 24.04 on a VPS with a public IPv4 address. A
domain is not required. Run from a Mac or Linux machine with `curl` and `ssh`:

```sh
curl -fsSL https://raw.githubusercontent.com/nedoslop/tochat/feature/p2p/scripts/install-vps.sh | ssh root@YOUR_VPS_IPV4 'cat > /root/tochat-install-vps.sh' && ssh root@YOUR_VPS_IPV4 'chmod 700 /root/tochat-install-vps.sh && systemd-run --no-block --collect --unit=tochat-install /root/tochat-install-vps.sh YOUR_VPS_IPV4 YOUR_EMAIL feature/p2p'
```

Replace `YOUR_VPS_IPV4` and `YOUR_EMAIL`. The installer sets up ToChat,
coturn, Nginx, and an automatically renewed IP certificate. It can be rerun;
it preserves the database and TURN secret. Follow installation with
`ssh root@YOUR_VPS_IPV4 'journalctl -fu tochat-install'`.

Allow these ports in the provider firewall:

- TCP 80 and 443 for certificate validation and HTTPS/WSS.
- UDP 3479 for STUN/TURN and UDP 49300–49331 for TURN relay.

The client Server URL is `https://YOUR_VPS_IPV4`. Check services with
`systemctl is-active tochat nginx tochat-turn`; inspect logs with
`journalctl -fu tochat` or `journalctl -fu tochat-turn`.

## Configure clients

Download available packages from [GitHub Releases](https://github.com/nedoslop/tochat/releases). The current release workflow builds Windows x64 and Android clients plus Linux and Windows server binaries; it does not build a macOS app.

Enter the Server URL, username, and password. Add a contact and accept the
request on the other account. The client remembers the last successfully
used Server URL locally, but does not save the password.

To enable end-to-end encryption, set the same **Pre-shared key** or shared
password in both clients. Share the key securely. Without chat encryption,
the server can read messages relayed through it.

## Delivery and storage

ToChat prefers LAN, then direct Internet, then TURN, then WebSocket relay.
The chat must be open on both clients while a connection is established. LAN
discovery uses UDP 39091. TURN uses UDP 3479 and 49300–49331.

The updated server queues encrypted text for offline recipients in its SQLite
database (`/var/lib/tochat/chat.db` on the standard VPS install). The recipient
client saves each message locally and acknowledges it; the server deletes it
after the acknowledgement. Items expire after 30 days. Limits are 1,000 items
and 16 MiB per sender and recipient, 64 KiB per item, and 256 MiB total. Files
and unencrypted messages are not queued. The server cannot validate the
message's encryption tag because it does not have the chat key.

File transfers stream in bounded blocks and require both clients to be online.
Large files are limited by available disk space. Quick-send limits are 8 MiB
for images and 16 MiB for audio. The recipient checks the file checksum.

The server database contains password hashes, profile data, contacts, blocks,
and pending encrypted queue entries; it does not keep chat history. Back up
the database before manual changes. The installer creates a verified backup
when updating an existing database to a different source revision. Rerun the
installer command to update an installer-managed VPS; update clients as well
for new protocol features.

## Build from source

From the repository root, build the server:

```sh
cargo build --locked --release --manifest-path server/Cargo.toml -j 1
```

Build a desktop client with the native toolchain, Rust, and Tauri CLI 2. Run
from `client/`:

```sh
cargo tauri build
```
