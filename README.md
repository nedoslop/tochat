# ToChat

ToChat uses a WebSocket server for accounts, chat requests, and peer
discovery. Clients with the same **Pre-shared key** can exchange text and
attachments through an encrypted peer connection after the server stops,
while that connection stays live.

## One-command VPS installation

On Ubuntu 24.04, run this from your Mac or another machine with `curl` and
`ssh`. The script is copied to the VPS and started as a transient systemd job,
so the installation and release build continue if the SSH session closes. You
can rerun the same command after an interrupted installation; it resumes from
existing source and build artifacts, keeps the database path and TURN secret,
and skips a build when the installed revision is already current:

```sh
curl -fsSL https://raw.githubusercontent.com/nedoslop/tochat/feature/p2p/scripts/install-vps.sh | ssh root@YOUR_VPS_IPV4 'cat > /root/tochat-install-vps.sh' && ssh root@YOUR_VPS_IPV4 'chmod 700 /root/tochat-install-vps.sh && systemd-run --no-block --collect --unit=tochat-install /root/tochat-install-vps.sh YOUR_VPS_IPV4 YOUR_EMAIL feature/p2p'
```

Replace `YOUR_VPS_IPV4` and `YOUR_EMAIL`. The installer clones or updates the
selected branch, builds ToChat with one Cargo job only when needed, preserves
the existing SQLite database and TURN secret, configures ToChat and coturn
services, Nginx, an IP certificate, and certificate renewal. Coturn serves
STUN and TURN on UDP 3479 with relay ports UDP 49300–49331. It adds these rules
to UFW only when UFW is already enabled; also allow inbound TCP 80/443 and UDP
3479/49300–49331 in the VPS provider firewall. Check the log at
`/var/log/tochat-install.log` or `journalctl -u tochat-install` if an
invocation stops, then rerun the command.
The installer leaves unrelated Nginx sites and coturn configs untouched and
stops with an explanation if a conflicting service owns a required port.

## Test server
```sh
cargo run --locked --manifest-path server/Cargo.toml -- --host 127.0.0.1 --port 8080 --db tochat-test.db
```
## Test desktop client
First install `tauri-cli`:
```sh
cargo install tauri-cli --version "^2.0.0" --locked
```
Then run (set `__NV_DISABLE_EXPLICIT_SYNC`=`1` when using Linux + Wayland + NVIDIA):
```sh
cd client
cargo tauri dev
```
## Test Android client
Install Android Studio, Android NDK, JDK 17. Then add targets:
```sh
rustup target add aarch64-linux-android armv7-linux-androideabi i686-linux-android x86_64-linux-android
```
Then run:
```sh
cd client
cargo tauri android dev
```

# Test P2P

Build the server and both desktop clients from the same revision. Start each
client from the `client` directory with `cargo tauri dev`. On Windows, use the
**x64 Native Tools Command Prompt for VS** if your Rust toolchain uses MSVC.

With the server running, sign in on both clients with different test
accounts. Send a first message and accept the pending chat on the other
device. Set the same **Pre-shared key** and open the chat on both devices for
automatic discovery. For a development probe, open the chat menu (**⋮**) and
run the same manual check on both devices within 15 seconds.

## Local network

Connect both devices to the same IPv4 network. Start ToChat on one of them
from the repository root:

```sh
cargo run --locked --manifest-path server/Cargo.toml -- --host 0.0.0.0 --port 8080 --db tochat-lan-test.db
```

Set **Server URL** on both clients to the server's LAN address, for example
`http://192.168.1.10:8080`. Use that address on the server computer too.

| Check | Setup | Expected result |
| --- | --- | --- |
| **Check LAN connection** | Both clients are on the same LAN. | `Direct LAN connection confirmed.` |
| **Check encrypted LAN connection** | Set the same **Pre-shared key** in the chat's encryption settings on both devices. | `Encrypted LAN connection confirmed.` |
| **Check encrypted LAN connection** | Set different **Pre-shared keys** on the two devices. | `No authenticated LAN reply.` after the timeout. |

## Automatic direct connections on the LAN

Sign in on two updated clients on the same local network. Set the same
**Pre-shared key** for the chat and open it on both devices. Wait for
**Direct LAN** in the chat header and send text in both directions. Each
sender should see **Delivered via Direct LAN.**

Discovery uses UDP port 39091 on active private IPv4 networks. Keep the two
clients on a network that permits peer traffic and allow inbound UDP 39091
on the private network if the client firewall blocks discovery. Discovery
backs off while the peer is away and stops broadcasting after connection.

To test LAN discovery after a server shutdown, save the chat key and sign
in on both devices. Leave both clients in Notes and stop the test server.
Open the keyed chat on both devices, exchange new messages, and verify
**Direct LAN** next to each delivered message.

## Route priority

For new chat text up to 8 KiB and supported attachments, the client tries a
ready LAN session, a ready direct Internet session, a ready TURN session, and
then the ToChat WebSocket relay. Each attempt
uses the same message ID. The chat history shows **Direct LAN**,
**Direct Internet**, or **TURN relay** when the peer confirms delivery. Incoming messages retain the
route on which the client first received them. **Server · Queued** means
the sender queued the message for relay. Read receipts are shown separately.
The first recorded direct receipt can replace a queued relay label. The
recorded route survives edits and restarts. Old history without recorded
route information has no route label.

A higher-priority route that is still setting up its text channel leaves
lower-priority discovery available. If the LAN becomes ready later, new
messages use it again.

To test switching routes, open the same keyed chat on both updated clients
on different networks. Wait for **Direct Internet** and send text. Move
one device onto the other device's LAN and leave both chats open. Once
**Direct LAN** appears, send another message and check **Delivered via
Direct LAN.** Move back to separate networks and check that chat text can
use the Internet route again. The chat continues using the server relay
while neither direct route is ready.

## Different networks with STUN

Run a STUN service reachable from both devices over UDP, for example
[coturn in STUN-only mode](https://github.com/coturn/coturn/blob/master/docker/coturn/turnserver.conf).
Run ToChat on a host both clients can reach. The same VPS can host both
services. Allow inbound **TCP 8080** for ToChat and **UDP 3478** for STUN if you
use the example ports.

From the repository root, start ToChat with the STUN endpoint. Replace
`203.0.113.10` with the public IPv4 address of your STUN host.

```sh
cargo run --locked --manifest-path server/Cargo.toml -- --host 0.0.0.0 --port 8080 --stun-server 203.0.113.10:3478
```

Set **Server URL** on both clients to the address of **ToChat**, for example
`http://203.0.113.10:8080` if both services are on that VPS. Connect the
devices from different networks, such as home Wi-Fi and a mobile hotspot.
Set the same **Pre-shared key** and open the chat on both updated clients
to start negotiation. For manual diagnostics, run **Check P2P over Internet**
on both devices within 15 seconds and look for the authenticated reply.
Wait for `text=ready route=internet` on both clients before sending chat
text. Send and verify a reply in the normal composer while the server is
running. For the offline test, stop the test server while the existing
chat is open. It should show **Direct Internet · server disconnected**,
and both devices should still be able to send text and receive
**Delivered via Direct LAN.** or **Delivered via Direct Internet.**

During a development check, compare `stun_mapping` and `remote_candidate`
on both devices. A `peer_reflexive_candidate` records a different UDP
source port learned from an authenticated probe at the same public IP.
If either side reports `no_udp_from_candidate` despite valid STUN replies
and signal exchange, no peer datagram reached that side from the advertised
IP. Try the check from the intended client networks before changing routes.

## Development connection logs

These logs and manual checks belong to the development client. Use the
delivery label beside each message when checking the release candidate.

Run both clients with `cargo tauri dev` and compare the `[p2p ...]` lines in
their terminals. For the Internet check, `stun=public_mapping_received`
confirms a usable STUN reply. `stun=failed` distinguishes a silent server,
an invalid reply, and a reply without a usable public IPv4 mapping.

`signal=offer_queued` records a locally queued offer.
`signal=peer_signal_received` confirms this check received a peer signal.
`udp=first_datagram_sent` records a successful local UDP send.
`udp=authenticated_ack` confirms a matching encrypted reply. The plain LAN
check logs `udp=probe_ack` instead.

| Timeout result | What the client observed |
| --- | --- |
| `no_peer_signal` | No peer signal reached this check. |
| `no_usable_candidates` | Peer signals arrived without adding a usable route. |
| `udp_send_failed` | UDP send attempts all failed locally. |
| `no_udp_from_candidate` | No datagram arrived from a candidate endpoint or its advertised Internet IP. Compare `udp_sent` and `udp_received` on both devices. |
| `no_valid_probe` | UDP reached the client from a candidate, but every frame failed validation. For an encrypted check, verify the chat key on both devices. |
| `no_matching_ack` | A valid frame arrived, but no acknowledgment matched this check's challenge. |


## Direct session lifetime

A successful encrypted check hands its UDP socket to a per-peer session.
Run both clients from this revision and look for `session=established` in
both terminals after the check. The session sends an encrypted heartbeat
every 3 seconds. A new session has 12 seconds to confirm the encrypted text
channel. Once ready, the session closes after 12 seconds without an
authenticated heartbeat reply or when its text channel fails.

Repeat the encrypted check on both devices to replace the session.
Signing out, leaving the chat, blocking the peer, or changing the chat key
closes the local session. Watch for `session=closed` in the logs.

## Send chat text directly

Keep the server running for this check. On Mac and Windows, open the same
chat with the same **Pre-shared key**, run **Check encrypted LAN connection**
on both devices within 15 seconds, and wait for `text=ready` in both terminals.

Type a short message in the normal composer and press **Send**.
The sender should see **Delivered via Direct LAN.** or **Delivered via Direct Internet.** after the receiver stores
the message in local history. Send a reply from the other device and reopen
the chat on both devices to verify that each message appears once.

In `cargo tauri dev`, look for `[p2p direct] message=queued` and
`message=delivered` on the sender, and `message=received` on the recipient.
Each line shows `transport=udp`, the sender and recipient IP addresses and
ports, and a shared SHA-256 fingerprint of the message ID, timestamp and text.
`queued` means KCP accepted the message. `delivered` means the sender received
confirmation from the other client. These lines appear for direct chat text.

Text above 8 KiB, edits, and deletions use WebSocket. If a
message was queued on a direct route and none of the routes confirms
delivery, it stays in local history for retry.

## Send files and media

Use the file attachment button for files of any size that fit on the
sender's and recipient's disks. The client reads and writes bounded blocks.
On direct UDP and TURN, it groups these blocks into parts of up to 16 MiB.
The WebSocket relay forwards blocks of up to 64 KiB and waits for the
recipient's acknowledgments. It requires an updated server and two active,
compatible clients in an accepted chat.

The recipient checks the whole-file SHA-256 before adding the file to local
history. **Direct LAN**, **Direct Internet**, **TURN relay**, or **Server**
beside the message records the delivery route. The sender and recipient
keep local copies. Devices that sync chat history get the metadata for these
files and need their own local copy to download them.

If the transfer loses its route, the client tries another ready route with
the same message ID. It waits up to 20 seconds for a route while offline.
A retry starts from the beginning. Use **Cancel** to interrupt preparation
or transfer and **Retry delivery** to retry from local history.

A small file up to 16 MiB can fall back to the original WebSocket format
for older clients or servers. The dedicated image and audio buttons retain
their limits of 8 MiB and 16 MiB respectively. Larger images and audio can
be attached as files. Large attachments in Notes are stored on the current
device.

For a two-device test, send a file larger than 16 MiB. Compare SHA-256
checksums after downloading it. Repeat over LAN, direct Internet, TURN,
and WebSocket relay. Test cancellation and retry during a file transfer.

## Direct test text on LAN

Start both clients with `cargo tauri dev` and use the encrypted LAN check
with the same chat key. Wait for `[p2p direct] ... text=ready` in both terminals.
Open the chat menu and choose **Send direct test text…**. Enter a short
message (up to 512 UTF-8 bytes). The sender reports that the text was queued.
The recipient sees **Direct test text** with the text in the open chat.

This development check uses KCP over the authenticated LAN socket. The data
and KCP acknowledgments are encrypted with keys derived from the chat key.
Test text appears in a toast and is omitted from chat history.

## Keep chatting when the test server stops

Keep the chat open on both devices. Send a message in each direction and
confirm **Direct LAN**, **Direct Internet**, or **TURN relay** next to it.
Stop only the separate test ToChat server and leave coturn running for the
TURN test. The clients should still show the open chat when the server
disconnects. Exchange new text and attachments and verify their delivery
labels and a single entry per message in history.

On a shared network you can also open a previously keyed chat after the test
server stops. Sign in first, leave both devices in Notes, stop the test server,
then open that chat. Check **Direct LAN** on the first newly delivered message.

## Reconnect and retry

For the reconnect test, keep both clients signed in and restart the local
server with its original database. The clients retry in the background,
with delays increasing from 1 to 8 seconds. Wait for **Server reconnected.**
and confirm the open chat and its history are still visible. A live direct
session remains the preferred route for new text. Older clients and
connections without a ready direct session use WebSocket for new messages.
Confirmed direct messages remain in local history and are skipped for retry.

After an unconfirmed text send, ToChat tries each remaining ready route in
priority order, then uses WebSocket if connected. Attachments can retry on a
replacement session, including another session of the same route. Each send
keeps the original message ID and timestamp across attempts.

Choose **Retry delivery** (↻) on an unconfirmed message to try again. A direct
receipt confirms that the peer stored the message. A WebSocket queue entry
remains unconfirmed. Updated receivers keep a single history row and preserve
later edits when receiving a duplicate.

To test a network change, leave a draft in the open chat, disconnect Wi-Fi,
and reconnect through a mobile hotspot. The client checks the outgoing route
and WebSocket heartbeat to detect a stale connection. It should show
**Server reconnected.** and keep the draft. Search for a new contact during
the network switch and verify it resolves after the new connection opens.
The settings menu also has a **Reconnect** action for the current account.

The server sends the pending chat list to every connected device when a
request is created or accepted. Signing in again fetches the current list.
Clients also check every 15 seconds for compatibility with older servers.
To test the live update, leave the recipient in another chat and send a first
message from a new contact. Check that the **Pending** count updates without
opening the list, then accept the request on either device and check both.
To check blocking, block the peer while connected to the server. The local
direct session closes and WebSocket traffic is subject to the server's block
rules. Unblocking allows a fresh direct connection check.

## Client transport tests

Run the tests for the client database, encryption, and UDP transport from
the repository root:

```sh
cargo test --locked --manifest-path client/core-tests/Cargo.toml
```

This standalone suite runs the same Rust modules as the desktop client.
CI runs it on macOS and Windows. It covers authenticated UDP
discovery, promotion from Internet P2P to LAN, fallback when the LAN session
closes, delivery receipts, and message-route history. Use the two-device
scenarios above to verify physical network changes and the desktop app.

## Test encrypted chat over TURN

The standalone test opens two TURN allocations, checks that invalid credentials
are rejected, and sends encrypted text and delivery receipts through coturn.
It exchanges the allocated addresses within the test process and records
**TURN relay** as the delivery route. Use the desktop setup below to check
route selection with a separate ToChat server.

### Configure a separate coturn test listener

On a Linux host with coturn installed, reserve UDP **3479** for client requests
and **49300–49331** for relay endpoints. Use a public IPv4 address on the host
or configure coturn's external address for a host behind NAT. The existing
UDP 3478 STUN listener and ToChat service can run alongside this instance.
If the host or provider filters ingress, permit UDP 3479 from the test
clients and permit the relay port range from the test peers.

As root, create a protected configuration and edit it:

```sh
install -d -o root -g turnserver -m 0710 /run/tochat-turn-test
install -o root -g turnserver -m 0640 /dev/null /run/tochat-turn-test/turnserver.conf
editor /run/tochat-turn-test/turnserver.conf
```

Replace both occurrences of `203.0.113.10` with the host's public IPv4.

```ini
listening-ip=203.0.113.10
relay-ip=203.0.113.10
listening-port=3479
min-port=49300
max-port=49331
realm=tochat-turn-test
use-auth-secret
no-tcp
no-tls
no-dtls
no-tcp-relay
no-cli
no-multicast-peers
denied-peer-ip=10.0.0.0-10.255.255.255
denied-peer-ip=172.16.0.0-172.31.255.255
denied-peer-ip=192.168.0.0-192.168.255.255
denied-peer-ip=169.254.0.0-169.254.255.255
user-quota=4
total-quota=8
max-bps=65536
log-file=stdout
```

On initial setup, append a random signing secret and start the listener for
two hours:

```sh
{ printf '%s' 'static-auth-secret='; openssl rand -hex 32; } >> /run/tochat-turn-test/turnserver.conf
systemd-run --collect --unit=tochat-turn-test \
  --property=Type=notify --property=RuntimeMaxSec=2h \
  --property=User=turnserver --property=Group=turnserver \
  /usr/bin/turnserver -c /run/tochat-turn-test/turnserver.conf --pidfile=
systemctl is-active tochat-turn-test
```

### Run the test from a client machine

Generate a one-hour test credential on the server and store it in a temporary
file on the client. Replace the SSH host with your test VPS.

```sh
turn_creds=$(mktemp)
ssh root@203.0.113.10 'python3 -' > "$turn_creds" <<'PY'
import base64
import hmac
from pathlib import Path
import time

config = Path("/run/tochat-turn-test/turnserver.conf")
options = dict(line.split("=", 1) for line in config.read_text().splitlines() if "=" in line)
username = f"{int(time.time()) + 3600}:tochat-smoke"
password = base64.b64encode(
    hmac.digest(options["static-auth-secret"].encode(), username.encode(), "sha1")
).decode()
print(f"{options['listening-ip']}:{options['listening-port']}", username, password, sep="\n")
PY

TOCHAT_TEST_TURN_CREDENTIALS="$turn_creds" \
  cargo test --locked --manifest-path client/core-tests/Cargo.toml \
  encrypted_chat_over_coturn -- --ignored --nocapture
```

The test checks text and file delivery with receipts in both directions.
Development builds log `text=ready route=turn` and
`message=delivered transport=udp` for text. Inspect the listener with
`journalctl -u tochat-turn-test` on the VPS. Stop it early with
`systemctl stop tochat-turn-test` when the test window is over.

### Enable TURN in a test chat

Run a ToChat server with a separate database. Use the same public IPv4
and relay range as the test coturn listener. This command binds only on
loopback and advertises TURN. Add the normal `--stun-server` option to
include Internet P2P in the test.

```sh
cargo run --locked --manifest-path server/Cargo.toml -- \
  --host 127.0.0.1 --port 36038 --db tochat-turn-test.db \
  --turn-server 203.0.113.10:3479 --turn-relay-min 49300 --turn-relay-max 49331
```

If ToChat runs on a VPS, open the SSH tunnel on each test device and use
`http://127.0.0.1:18089` as **Server URL**. TURN uses the public UDP endpoint.

```sh
ssh -N -L 18089:127.0.0.1:36038 root@203.0.113.10
```

Start the updated client from the `client` directory with the path to its
one-hour credentials file from the previous section. The file stays local
to the client. The signaling server advertises the endpoint and relay range.

```sh
TOCHAT_TURN_CREDENTIALS="$turn_creds" cargo tauri dev
```

On Windows PowerShell, set the path before launching the client:

```powershell
$env:TOCHAT_TURN_CREDENTIALS = (Resolve-Path .\turn-creds.txt).Path
cargo tauri dev
```

Use test accounts and establish a chat while both clients are connected.
Set the same **Pre-shared key** for that chat and open it on both devices.
Test from different LANs with the TURN listener reachable and no usable
direct UDP path. Once **TURN relay** appears in the chat header, exchange
messages in both directions. Stop the test ToChat and send two new messages
while coturn remains active. Check for **TURN relay · server disconnected**,
delivery confirmations, and a single history entry for each message.

## HTTPS and WSS

For remote sign-in, serve ToChat behind a TLS reverse proxy with a publicly
trusted certificate. Enter the final HTTPS address as **Server URL**, for
example `https://chat.example.com`. The client validates the certificate and
uses WSS for `/login`. Registration sends the password to the configured
`/register` URL and does not follow redirects.

ToChat stores accounts and relationships on the VPS. Each client stores its
history and chat keys in a local database scoped to the Server URL. Switching
from an HTTP address to HTTPS opens a separate local database for that URL.

### One-command ToChat VPS installation

Use the command at the top of this README for a fresh or interrupted install.
It is safe to rerun: package installation, Certbot, and systemd enablement are
idempotent; the installer reuses the checkout, Cargo cache, database path, and
TURN secret. When updating a database to a different source revision, it first
creates and verifies a SQLite backup in `/var/backups/tochat/`. A failed Snap
operation is retried after restarting snapd. The installer writes its progress
to `/var/log/tochat-install.log`.

The server URL is `https://YOUR_VPS_IPV4`. ToChat listens only on
`127.0.0.1:18080`; Nginx serves HTTPS/WSS on TCP 443. Coturn serves both STUN
and TURN on UDP 3479, with relay allocations on UDP 49300–49331. The client
receives TURN credentials from ToChat over WSS. The same protected shared
secret configures coturn and the ToChat credential issuer.

### Deploy ToChat and TURN on a VPS

This example runs Nginx, ToChat, and coturn on one Linux VPS. Replace
`203.0.113.10` with its public IPv4 address. Configure coturn with the same
listener, relay addresses, and port range that ToChat advertises. Keep coturn
allocation quotas and restrict relay peers to the addresses in your deployment.

| Port | Service |
| --- | --- |
| TCP 443 | Nginx HTTPS and WSS |
| TCP 80 | ACME HTTP challenge, when using an HTTP-validated certificate |
| TCP 8080 | Optional legacy HTTP and WebSocket on Nginx |
| TCP 18080 | ToChat backend bound to `127.0.0.1` |
| UDP 3479 | Coturn STUN and TURN listener |
| UDP 49300–49331 | TURN relay sockets |

Build the release from the intended revision, then install it on the VPS.
When updating an existing deployment, back up SQLite and keep the service's
existing database path.

```sh
cargo build --locked --release --manifest-path server/Cargo.toml -j 1
sudo install -m 0755 server/target/release/chat-server /usr/local/bin/tochat-server
```

Save the same single-line secret as coturn's `static-auth-secret` in
`/etc/tochat/turn-secret` with root ownership and mode `0600`. Save the unit
example as `/etc/systemd/system/tochat.service` on a fresh install. The unit
passes the secret to the dynamic service user. On an existing installation,
use the deployed unit and its database path.

```ini
[Unit]
Description=ToChat WebSocket server
After=network.target

[Service]
Type=exec
DynamicUser=yes
StateDirectory=tochat
LoadCredential=turn-secret:/etc/tochat/turn-secret
ExecStart=/usr/local/bin/tochat-server --host 127.0.0.1 --port 18080 --db /var/lib/tochat/chat.db --stun-server 203.0.113.10:3479 --turn-server 203.0.113.10:3479 --turn-relay-min 49300 --turn-relay-max 49331 --turn-secret-file %d/turn-secret
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

### Configure the TLS reverse proxy

Place these locations in `/etc/nginx/snippets/tochat-proxy.conf`. Nginx must
overwrite `X-Forwarded-Proto` with the scheme of its own client connection.
Only trusted programs on the VPS should be able to reach the ToChat backend.
See [Nginx WebSocket proxying](https://nginx.org/en/docs/http/websocket.html).

```nginx
location = /register {
    proxy_pass http://127.0.0.1:18080;
}
location = /login {
    proxy_pass http://127.0.0.1:18080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_read_timeout 90s;
    proxy_send_timeout 90s;
}
location / { return 404; }
```

Include the snippet in the TLS virtual host after obtaining a certificate.
If old clients need the HTTP URL, include the same snippet in a separate
Nginx virtual host on port 8080. The backend remains on loopback.

```nginx
server {
    listen 443 ssl;
    server_name chat.example.com;
    ssl_certificate /etc/letsencrypt/live/tochat-vps/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/tochat-vps/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    include /etc/nginx/snippets/tochat-proxy.conf;
}
```

For an IP certificate, use the VPS public IPv4 in `server_name`. Let’s Encrypt
IP certificates have a lifetime of about six days, so automated renewal and a
web-server reload hook are required. Certbot 5.4 or later supports IP issuance
with the webroot authenticator. The Nginx installer plugin does not issue IP
certificates. Serve `/.well-known/acme-challenge/` from
`/var/www/tochat-acme` on port 80, then request the certificate with
`certbot certonly --preferred-profile shortlived --webroot --webroot-path
/var/www/tochat-acme --ip-address 203.0.113.10`. Configure a Certbot deploy
hook to run `nginx -t -q` and `systemctl reload nginx`. See the
[Let's Encrypt IP certificate instructions](https://letsencrypt.org/2026/03/11/shorter-certs-certbot).

```nginx
server {
    listen 80;
    server_name 203.0.113.10;
    location ^~ /.well-known/acme-challenge/ {
        root /var/www/tochat-acme;
        try_files $uri =404;
    }
    location / { return 404; }
}
```

```sh
sudo certbot certonly --preferred-profile shortlived --webroot \
  --webroot-path /var/www/tochat-acme --ip-address 203.0.113.10 \
  --cert-name tochat-vps
sudo certbot renew --cert-name tochat-vps --dry-run --run-deploy-hooks \
  --no-random-sleep-on-renew
```

Validate and reload Nginx, then start `tochat.service` or restart the existing
service to apply an update. Check the service and its journal.

```sh
sudo nginx -t
sudo systemctl reload nginx
sudo systemctl daemon-reload
sudo systemctl enable tochat
sudo systemctl restart tochat
systemctl is-enabled tochat
systemctl is-active tochat nginx
sudo journalctl -u tochat -u nginx -n 50
```

An external GET to HTTPS `/login` returns HTTP 400 without a WebSocket
upgrade. From another machine, verify the certificate and then sign in with
a test account to verify the authenticated WebSocket path.

```sh
curl -sS -o /dev/null -w '%{http_code}\n' https://chat.example.com/login
```

### Update an existing VPS deployment

Build the new binary from the chosen Git commit in a separate directory while
the service runs. From that checkout on the VPS, record the commit and check
the binary before installing it.

```sh
git rev-parse HEAD
cargo build --locked --release --manifest-path server/Cargo.toml -j 1
file server/target/release/chat-server
server/target/release/chat-server --version
```

Use the database path from the existing service. SQLite's `.backup` command
takes a consistent copy of a live database, including committed WAL changes.
Keep the backup directory restricted because it contains account data.

```sh
backup="/var/backups/tochat/$(date -u +%Y%m%dT%H%M%SZ)"
sudo install -d -m 0700 /var/backups/tochat "$backup"
sudo sqlite3 /var/lib/tochat/chat.db ".backup '$backup/chat.db'"
sudo sqlite3 -readonly "$backup/chat.db" 'PRAGMA quick_check;'
sudo cp -p /usr/local/bin/tochat-server "$backup/tochat-server"
```

When the backup check returns `ok`, replace the binary on the same filesystem
and restart the existing ToChat unit against its configured database.

```sh
sudo install -m 0755 server/target/release/chat-server /usr/local/bin/tochat-server.new
sudo mv -fT /usr/local/bin/tochat-server.new /usr/local/bin/tochat-server
sudo systemctl restart tochat
systemctl is-enabled tochat
systemctl is-active tochat
sudo journalctl -u tochat -n 25 --no-pager
```

Repeat the external HTTPS check and sign in. To verify the file relay, use
two updated clients with an established test chat and WebSocket as the
available route. Send a test file larger than 16 MiB and compare the SHA-256
of the sent and received copies. If the upgrade fails and the database
schema is compatible with the previous binary, install the backed-up
binary with the same atomic replacement and restart.

### Automatic TURN credentials

Use the same trusted HTTPS Server URL on both updated clients. The server
issues one-hour TURN credentials after WSS authentication, then sends an
update every 45 minutes on that connection. The client keeps the credentials
in memory for new allocations. Existing TURN routes continue using their
current allocations. The three-line credential file still works for separate
manual tests and clients using the previous negotiation.

For a two-device test, leave `TOCHAT_TURN_CREDENTIALS` unset and sign in with
different test accounts on Mac and Windows. Set the same **Pre-shared key**
and open one chat on both devices. Use different networks with access to
coturn and no usable direct route. Wait for **TURN relay**, send messages in
both directions, and check delivery confirmations. Stop only the test ToChat
while coturn stays online. Repeat the exchange and check that each new message
appears once in history.

## Release preparation

Use the pre-release client for the final desktop checks. It shows the delivery
route beside messages. This development branch also has manual probes, test
text, and detailed P2P logs for investigating failures.

Build both desktop packages from the same commit, using each platform's
native toolchain. On macOS, run from the repository root:

```sh
cd client
cargo tauri build --bundles app -- --locked
```

On Windows, run from the repository root in an x64 Visual Studio developer
prompt with the MSVC Rust toolchain:

```bat
cd client
build_release.bat --bundles nsis -- --locked
```

The macOS app and Windows installer are placed under
`client/src-tauri/target/release/bundle/`. If the macOS test bundle fails
signature verification, sign the local copy ad hoc from the repository root:

```sh
codesign --force --sign - --timestamp=none client/src-tauri/target/release/bundle/macos/chat.app
codesign --verify --deep --strict client/src-tauri/target/release/bundle/macos/chat.app
```

Use an isolated test server with its own database for shutdown checks. The
[GitHub release workflow](.github/workflows/release.yml) uploads the Windows
portable executable, Android APK, and server archives. Attach the macOS
package and Windows installer separately if releasing those artifacts.

Before publishing, verify:

- Text and attachments in both directions on Mac and Windows after stopping
  the test server, first on LAN, then through direct Internet and TURN.
  Compare attachment checksums and verify one history entry per message.
- Automatic reconnect over Wi-Fi → hotspot → Wi-Fi, LAN preference after
  returning to Wi-Fi, live Pending updates, sign-out, and blocking.
- Attachment cancellation and retry after losing a route, plus WebSocket
  delivery to an older client. Send a file larger than 16 MiB through
  each available route.
- Delivery labels next to messages and absence of P2P debug output in the
  packaged apps.
