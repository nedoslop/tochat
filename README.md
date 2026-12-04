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

# Test direct P2P over the Internet

Run a STUN service reachable from both devices over UDP, for example coturn
configured with `stun-only`. On the ToChat server, pass its public IPv4 address
and UDP port. Replace the sample address with the STUN host's address.

```sh
cd server
cargo run --locked -- --stun-server 203.0.113.10:3478
```

Connect two updated clients from separate networks. On both devices, set the
same pre-shared key in an established chat, then select **Check P2P over
Internet** from the chat menu within 15 seconds of one another. The check
uses the public endpoints learned from STUN. A direct route depends on the
NAT and firewall settings on both networks.
