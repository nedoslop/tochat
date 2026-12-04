# Test server
```sh
cd server
cargo run
```
# Test client
First install `tauri-cli`:
```sh
cargo install tauri-cli --version "^2.0.0" --locked
```
Then run (set `__NV_DISABLE_EXPLICIT_SYNC`=`1` when using Linux + Wayland + NVIDIA):
```sh
cd client
cargo tauri dev
```
# Test android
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
accounts. Send a message from one account and accept the
pending chat on the other. Open the chat menu (**⋮**) and
start the same check on both devices within 15 seconds.

## Local network

Connect both devices to the same IPv4 network. Start ToChat on one of them
from the repository root:

```sh
cargo run --locked --manifest-path server/Cargo.toml -- --host 0.0.0.0 --port 8080
```

Set **Server URL** on both clients to the server's LAN address, for example
`http://192.168.1.10:8080`. Use that address on the server computer too.

| Check | Setup | Expected result |
| --- | --- | --- |
| **Check LAN connection** | Both clients are on the same LAN. | `Direct LAN connection confirmed.` |
| **Check encrypted LAN connection** | Set the same **Pre-shared key** in the chat's encryption settings on both devices. | `Encrypted LAN connection confirmed.` |
| **Check encrypted LAN connection** | Set different **Pre-shared keys** on the two devices. | `No authenticated LAN reply.` after the timeout. |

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
Set the same **Pre-shared key** and run **Check P2P over Internet** on both
devices. A successful check shows `Direct P2P over Internet confirmed.`

If the client shows `STUN did not respond over UDP`, check the configured
STUN address and inbound UDP access. If STUN responds but the direct check
times out, the NAT or firewall on either network may block the direct route.

These checks exchange UDP probe packets. Chat messages still travel over
WebSocket.
