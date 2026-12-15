# ToChat

ToChat is a self-hostable chat app. Clients use the server for accounts,
contact requests, and connection setup. Chat messages and attachments are
stored in each user's local history; direct transfers use encrypted peer
connections when available and otherwise fall back to the server relay.

## Install a server

The supported one-command installer targets Ubuntu 24.04 with a public IPv4
address assigned to the VPS. A domain name is not required. Run this from a
Mac or Linux machine with `curl` and `ssh`; SSH will use your key or prompt for
a password:

```sh
curl -fsSL https://raw.githubusercontent.com/nedoslop/tochat/feature/p2p/scripts/install-vps.sh | ssh root@YOUR_VPS_IPV4 'cat > /root/tochat-install-vps.sh' && ssh root@YOUR_VPS_IPV4 'chmod 700 /root/tochat-install-vps.sh && systemd-run --no-block --collect --unit=tochat-install /root/tochat-install-vps.sh YOUR_VPS_IPV4 YOUR_EMAIL feature/p2p'
```

Replace `YOUR_VPS_IPV4` and `YOUR_EMAIL`. The installer installs or resumes
ToChat, coturn, Nginx, and an automatically renewed IP certificate. It keeps
the existing ToChat database and TURN secret when rerun. Installation logs
are in `/var/log/tochat-install.log`; follow progress with:

```sh
ssh root@YOUR_VPS_IPV4 'journalctl -fu tochat-install'
```

Allow these ports in the VPS provider firewall:

| Port | Purpose |
| --- | --- |
| TCP 80 | Certificate validation |
| TCP 443 | HTTPS and WebSocket Secure (WSS) |
| UDP 3479 | STUN and TURN |
| UDP 49300–49331 | TURN relay traffic |

The installer adds corresponding UFW rules only if UFW is already enabled.
The ToChat backend listens on loopback TCP 18080 and is not exposed directly.

The client Server URL is `https://YOUR_VPS_IPV4`. Check the installation with:

```sh
ssh root@YOUR_VPS_IPV4 'systemctl is-enabled tochat nginx tochat-turn && systemctl is-active tochat nginx tochat-turn && ss -lntup'
```

To inspect server logs, use `journalctl -fu tochat` or
`journalctl -fu tochat-turn` on the VPS.

## Install and configure clients

Download the Windows x64 app or Android APK from [GitHub Releases](https://github.com/nedoslop/tochat/releases) when a release is published. The current release workflow also packages Linux and Windows server binaries. It does not currently publish a macOS app; build that app from source on a Mac.

On the sign-in screen, enter the Server URL, username, and password. To chat,
add a contact by username and accept the request on the other account. The
client remembers the last successfully used Server URL locally; it does not
save the account password.

For end-to-end encryption, open the chat's encryption settings and configure
the same **Pre-shared key** or shared password on both clients. Share the key
through a separate trusted channel. Without chat encryption, the server can
read messages relayed through it.

## Connections and delivery

ToChat prefers a ready LAN connection, then a direct Internet connection,
then TURN relay, and finally the WebSocket server. Keep the chat open on both
clients while a connection is being established. LAN discovery uses UDP 39091
on the local network. Internet and TURN connections require the server's
configured STUN/TURN ports to be reachable from both devices.

Each delivered message shows its route. A server-relayed message is marked
**Server**; direct routes show **Direct LAN**, **Direct Internet**, or
**TURN relay**. If direct routes are unavailable, the WebSocket relay remains
available while the server connection is up.

### Offline text messages

The updated server can hold encrypted text for an offline recipient in its
SQLite database, normally `/var/lib/tochat/chat.db`. Both clients must support
the queue and have matching chat encryption configured. On the recipient's
next sign-in, the client saves each message to local history and acknowledges
it; the server deletes it after that acknowledgement. Unacknowledged items are
retried with the same message ID. The queue expires items after 30 days and is
limited to 1,000 messages / 16 MiB per sender and recipient, 64 KiB per item,
and 256 MiB total. Files and unencrypted messages are not queued offline.

The server stores account and relationship data, but does not keep chat
history. Offline queue entries contain the client's encrypted wire payload;
the server does not have the chat key and cannot validate the encryption tag.

### Files and media

Use the attachment button for files. Transfers are streamed in bounded blocks;
direct UDP and TURN transfer parts are up to 16 MiB, and the WebSocket relay
streams smaller blocks. Large files are limited by the storage available on
the sending and receiving devices. Image and audio quick-send buttons have
smaller limits; attach larger media as a file. Both clients must be online for
a file transfer to complete. The quick-send limits are 8 MiB for images and
16 MiB for audio. The recipient verifies the file checksum before saving it.

## Server data and updates

The server database is `/var/lib/tochat/chat.db` on the installer-managed VPS.
It contains account password hashes, profile data, contacts, blocks, and any
pending encrypted text queue entries. Back up the database before manual
server changes. The installer creates a verified SQLite backup when it
updates an existing installation to a different source revision.

To update an installer-managed VPS, rerun the installation command above.
It fetches the selected branch, rebuilds when the revision changes, and
restarts services when needed. After an update, confirm the ToChat service is
active and check its journal. Update clients as well to use new protocol
features such as offline message delivery.

## Build from source

Build the server from the repository root:

```sh
cargo build --locked --release --manifest-path server/Cargo.toml -j 1
```

Build a desktop client with the native toolchain for that platform. On macOS
or Windows, install Rust, Tauri CLI 2, and the platform's Tauri prerequisites,
then run from `client/`:

```sh
cargo tauri build
```
