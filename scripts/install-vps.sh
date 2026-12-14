#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: sudo bash install-vps.sh PUBLIC_IP EMAIL [GIT_REF]

Installs the ToChat server on a fresh Ubuntu 24.04 VPS, configures Nginx,
requests a Let's Encrypt certificate, and enables the systemd service.
PUBLIC_IP must be this VPS public IPv4. TCP 80/443 must
be reachable from the Internet. Default GIT_REF is feature/p2p.

Example:
  sudo bash install-vps.sh 78.17.209.195 admin@example.com feature/p2p
USAGE
}

if [[ ${1:-} == "-h" || ${1:-} == "--help" ]]; then usage; exit 0; fi
if [[ $# -lt 2 || $# -gt 3 ]]; then usage >&2; exit 2; fi
if [[ $EUID -ne 0 ]]; then echo "Run this script as root (sudo)." >&2; exit 1; fi

PUBLIC_IP=$1
EMAIL=$2
GIT_REF=${3:-feature/p2p}
REPO_URL=https://github.com/nedoslop/tochat.git
INSTALL_ROOT=/opt/tochat
CHECKOUT="$INSTALL_ROOT/src"
DB_PATH=/var/lib/tochat/chat.db

if ! python3 -c 'import ipaddress,sys; ipaddress.IPv4Address(sys.argv[1])' "$PUBLIC_IP" 2>/dev/null; then
  echo "PUBLIC_IP must be the VPS public IPv4 address." >&2
  exit 2
fi
if [[ ! $EMAIL =~ ^[^[:space:]@]+@[^[:space:]@]+\.[^[:space:]@]+$ ]]; then
  echo "EMAIL does not look valid." >&2
  exit 2
fi

source /etc/os-release
if [[ ${ID:-} != ubuntu || ${VERSION_ID:-} != 24.04 ]]; then
  echo "This installer currently supports Ubuntu 24.04. Detected ${PRETTY_NAME:-unknown}." >&2
  exit 1
fi
if [[ -e $INSTALL_ROOT || -e /etc/systemd/system/tochat.service || -e /etc/nginx/sites-enabled/tochat ]]; then
  echo "A ToChat installation already exists. This script is for a fresh VPS." >&2
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends build-essential ca-certificates curl git nginx pkg-config python3 sqlite3 snapd

systemctl enable --now snapd.socket
snap install core
snap refresh core
snap install --classic certbot
ln -sf /snap/bin/certbot /usr/local/bin/certbot

if ! command -v cargo >/dev/null 2>&1; then
  install -d -m 0755 /root/.cargo
  curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
fi
export PATH="/root/.cargo/bin:$PATH"

install -d -m 0755 "$INSTALL_ROOT"
git clone --depth 1 --branch "$GIT_REF" "$REPO_URL" "$CHECKOUT"
REVISION=$(git -C "$CHECKOUT" rev-parse HEAD)
cargo build --locked --release --manifest-path "$CHECKOUT/server/Cargo.toml" -j 1
install -m 0755 "$CHECKOUT/server/target/release/chat-server" /usr/local/bin/tochat-server
install -d -m 0755 /usr/local/share/tochat
printf '%s\n' "$REVISION" > /usr/local/share/tochat/revision

cat > /etc/systemd/system/tochat.service <<'UNIT'
[Unit]
Description=ToChat WebSocket server
After=network.target

[Service]
Type=exec
DynamicUser=yes
StateDirectory=tochat
ExecStart=/usr/local/bin/tochat-server --host 127.0.0.1 --port 18080 --db /var/lib/tochat/chat.db
Restart=always
RestartSec=5s
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes

[Install]
WantedBy=multi-user.target
UNIT

ACME_ROOT=/var/www/tochat-acme
install -d -m 0755 "$ACME_ROOT/.well-known/acme-challenge"
cat > /etc/nginx/sites-available/tochat <<NGINX
server {
    listen 80;
    server_name $PUBLIC_IP;

    location ^~ /.well-known/acme-challenge/ {
        root $ACME_ROOT;
        default_type text/plain;
        try_files \$uri =404;
    }
    location / { return 404; }
}
NGINX
ln -s /etc/nginx/sites-available/tochat /etc/nginx/sites-enabled/tochat
rm -f /etc/nginx/sites-enabled/default
nginx -t
systemctl daemon-reload
systemctl enable --now tochat
systemctl reload nginx

for attempt in $(seq 1 30); do
  if curl -fsS -o /dev/null http://127.0.0.1:18080/register; then break; fi
  sleep 1
done

certbot certonly --non-interactive --agree-tos --email "$EMAIL" \
  --preferred-profile shortlived --webroot --webroot-path "$ACME_ROOT" \
  --ip-address "$PUBLIC_IP" --cert-name tochat-vps

cat > /etc/nginx/sites-available/tochat <<NGINX
server {
    listen 80;
    server_name $PUBLIC_IP;
    location ^~ /.well-known/acme-challenge/ {
        root $ACME_ROOT;
        default_type text/plain;
        try_files \$uri =404;
    }
    location / { return 404; }
}
server {
    listen 443 ssl;
    server_name $PUBLIC_IP;
    ssl_certificate /etc/letsencrypt/live/tochat-vps/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/tochat-vps/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;

    location = /register { proxy_pass http://127.0.0.1:18080; }
    location = /login {
        proxy_pass http://127.0.0.1:18080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 90s;
        proxy_send_timeout 90s;
    }
    location / { return 404; }
}
NGINX

install -d -m 0755 /etc/letsencrypt/renewal-hooks/deploy
cat > /etc/letsencrypt/renewal-hooks/deploy/tochat-nginx <<'HOOK'
#!/bin/sh
set -eu
nginx -t -q
systemctl reload nginx
HOOK
chmod 0755 /etc/letsencrypt/renewal-hooks/deploy/tochat-nginx
systemctl enable --now snap.certbot.renew.timer
nginx -t
systemctl reload nginx

HTTP_CODE=$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' "https://$PUBLIC_IP/login")
if [[ $HTTP_CODE != 400 ]]; then
  echo "HTTPS check expected HTTP 400 from /login, received $HTTP_CODE." >&2
  exit 1
fi

systemctl is-active --quiet tochat nginx
printf 'ToChat installed from %s\n' "$REVISION"
printf 'Server URL: https://%s\n' "$PUBLIC_IP"
printf 'HTTPS /login check: HTTP %s (expected without WebSocket upgrade)\n' "$HTTP_CODE"
printf 'IP certificate lifetime is about 6 days. Certbot renewal timer and Nginx reload hook are enabled.\n'
printf 'Open inbound TCP 80 and 443 in the VPS firewall/provider panel.\n'
printf 'TURN/STUN are not configured by this installer. See the TURN section in README.md.\n'
