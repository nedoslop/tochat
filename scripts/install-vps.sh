#!/usr/bin/env bash
set -Eeuo pipefail
umask 022

usage() {
  cat <<'USAGE'
Usage: sudo bash install-vps.sh PUBLIC_IP EMAIL [GIT_REF]

Idempotently installs or resumes ToChat on Ubuntu 24.04. It configures
systemd, Nginx, a short-lived Let's Encrypt IP certificate, coturn STUN/TURN,
and UFW rules when UFW is already enabled. Existing ToChat database and TURN
secret are preserved. Default GIT_REF is feature/p2p.

Open inbound TCP 80/443 and UDP 3479/49300-49331 in the provider firewall.
The coturn listener on UDP 3479 handles both STUN and TURN.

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
BIN=/usr/local/bin/tochat-server
REVISION_FILE=/usr/local/share/tochat/revision
DB_PATH=/var/lib/tochat/chat.db
TURN_PORT=3479
TURN_RELAY_MIN=49300
TURN_RELAY_MAX=49331
ACME_ROOT=/var/www/tochat-acme
NGINX_SITE=/etc/nginx/sites-available/tochat
NGINX_LINK=/etc/nginx/sites-enabled/tochat
TURN_SECRET_FILE=/etc/tochat/turn-secret
TURN_CONFIG=/etc/tochat/turnserver.conf
TURN_UNIT=/etc/systemd/system/tochat-turn.service
TOCHAT_UNIT=/etc/systemd/system/tochat.service
INSTALL_LOG=/var/log/tochat-install.log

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
  echo "This installer supports Ubuntu 24.04. Detected ${PRETTY_NAME:-unknown}." >&2
  exit 1
fi

install -d -m 0755 /var/log
exec > >(tee -a "$INSTALL_LOG") 2>&1
exec 9>/run/lock/tochat-installer.lock
if ! flock -n 9; then
  echo "Another ToChat installation is already running." >&2
  exit 1
fi
trap 'rc=$?; echo "Installer stopped at line ${LINENO} (exit ${rc}). Rerun the same command to continue; the database and TURN secret are retained." >&2' ERR

echo "ToChat installer: $(date -Is)"
echo "Target: $PUBLIC_IP; source ref: $GIT_REF"

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
  build-essential ca-certificates curl git nginx pkg-config python3 sqlite3 \
  snapd coturn openssl

ensure_snap_ready() {
  systemctl enable --now snapd.socket
  for attempt in 1 2 3 4 5; do
    if snap version >/dev/null 2>&1; then return 0; fi
    echo "Waiting for snapd (attempt $attempt/5)..."
    systemctl restart snapd.socket snapd.service || true
    sleep 3
  done
  echo "snapd did not become ready; inspect systemctl status snapd and journalctl -u snapd." >&2
  return 1
}

snap_retry() {
  local attempt
  for attempt in 1 2 3; do
    if "$@"; then return 0; fi
    if (( attempt < 3 )); then
      echo "Snap operation failed (attempt $attempt/3); restarting snapd and retrying..." >&2
      systemctl restart snapd.socket snapd.service || true
      ensure_snap_ready
      sleep 3
    fi
  done
  echo "Snap operation failed after three attempts: $*" >&2
  return 1
}

ensure_snap_ready
if ! snap list core >/dev/null 2>&1; then snap_retry snap install core; fi
if ! snap list certbot >/dev/null 2>&1; then snap_retry snap install --classic certbot; fi
ln -sfn /snap/bin/certbot /usr/local/bin/certbot
CERTBOT_HELP=$(certbot certonly --help all 2>&1 || true)
if [[ $CERTBOT_HELP != *--ip-address* ]]; then
  echo "Installed Certbot lacks --ip-address support; refusing an incompatible certificate request." >&2
  exit 1
fi

if [[ -x /root/.cargo/bin/cargo ]]; then
  export PATH="/root/.cargo/bin:$PATH"
elif ! command -v cargo >/dev/null 2>&1; then
  install -d -m 0755 /root/.cargo
  curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
fi
export PATH="/root/.cargo/bin:$PATH"

# Preserve the database path from an existing ToChat unit.
if [[ -f $TOCHAT_UNIT ]]; then
  if ! grep -Eq '^Description=ToChat WebSocket server$|/usr/local/bin/tochat-server' "$TOCHAT_UNIT"; then
    echo "Refusing to replace an unrelated unit at $TOCHAT_UNIT." >&2
    exit 1
  fi
  EXISTING_DB=$(awk '/^ExecStart=/{for (i=1;i<NF;i++) if ($i=="--db") {print $(i+1); exit}}' "$TOCHAT_UNIT")
  if [[ -n $EXISTING_DB ]]; then DB_PATH=$EXISTING_DB; fi
fi

install -d -m 0755 "$INSTALL_ROOT"
if [[ -d "$CHECKOUT/.git" ]]; then
  if [[ $(git -C "$CHECKOUT" remote get-url origin 2>/dev/null || true) != "$REPO_URL" ]]; then
    echo "Existing checkout at $CHECKOUT has a different origin; leaving it untouched." >&2
    exit 1
  fi
  if [[ -n $(git -C "$CHECKOUT" status --porcelain) ]]; then
    echo "Existing checkout at $CHECKOUT has local changes; leaving them untouched." >&2
    exit 1
  fi
  git -C "$CHECKOUT" fetch --depth 1 origin "$GIT_REF"
  git -C "$CHECKOUT" checkout --detach FETCH_HEAD
elif [[ -d $CHECKOUT ]] && [[ -n $(find "$CHECKOUT" -mindepth 1 -maxdepth 1 -print -quit) ]]; then
  echo "Non-empty source directory at $CHECKOUT is not a Git checkout; leaving it untouched." >&2
  exit 1
else
  rmdir "$CHECKOUT" 2>/dev/null || true
  git clone --depth 1 --branch "$GIT_REF" "$REPO_URL" "$CHECKOUT"
fi

REVISION=$(git -C "$CHECKOUT" rev-parse HEAD)
INSTALLED_REVISION=$(cat "$REVISION_FILE" 2>/dev/null || true)
BUILD_OUTPUT="$CHECKOUT/server/target/release/chat-server"
BINARY_CHANGED=0
if [[ -f $DB_PATH && $INSTALLED_REVISION != "$REVISION" ]]; then
  BACKUP_DIR=/var/backups/tochat
  BACKUP_FILE="$BACKUP_DIR/pre-${REVISION}.sqlite3"
  if [[ ! -s $BACKUP_FILE ]]; then
    install -d -o root -g root -m 0700 "$BACKUP_DIR"
    python3 - "$DB_PATH" "$BACKUP_FILE" <<'PY'
import sqlite3
import sys

source = sqlite3.connect(sys.argv[1])
destination = sqlite3.connect(sys.argv[2])
try:
    source.backup(destination)
    result = destination.execute("PRAGMA quick_check").fetchone()[0]
    if result != "ok":
        raise RuntimeError(f"SQLite backup check failed: {result}")
finally:
    destination.close()
    source.close()
PY
    chmod 0600 "$BACKUP_FILE"
    echo "Backed up the existing database to $BACKUP_FILE."
  fi
fi
if [[ ! -x $BIN || $INSTALLED_REVISION != "$REVISION" ]]; then
  echo "Building ToChat revision $REVISION with one Cargo job..."
  cargo build --locked --release --manifest-path "$CHECKOUT/server/Cargo.toml" -j 1
  install -m 0755 "$BUILD_OUTPUT" "$BIN.new"
  mv -f "$BIN.new" "$BIN"
  BINARY_CHANGED=1
  install -d -m 0755 "$(dirname "$REVISION_FILE")"
  printf '%s\n' "$REVISION" > "$REVISION_FILE.new"
  chmod 0644 "$REVISION_FILE.new"
  mv -f "$REVISION_FILE.new" "$REVISION_FILE"
else
  echo "ToChat binary already matches revision $REVISION; skipping Cargo build."
fi

if [[ $(ip -o -4 addr show | awk '{sub(/\/.*/, "", $4); print $4}' | grep -Fx "$PUBLIC_IP" || true) != "$PUBLIC_IP" ]]; then
  echo "$PUBLIC_IP is not assigned to a local interface. Configure coturn NAT/external-ip manually before continuing." >&2
  exit 1
fi

# Preserve the secret on every run. Only first installation creates one.
install -d -o root -g turnserver -m 0750 /etc/tochat
if [[ ! -s $TURN_SECRET_FILE ]]; then
  TURN_SECRET_TMP=$(mktemp /etc/tochat/turn-secret.XXXXXX)
  openssl rand -hex 32 > "$TURN_SECRET_TMP"
  chown root:root "$TURN_SECRET_TMP"
  chmod 0600 "$TURN_SECRET_TMP"
  mv -f "$TURN_SECRET_TMP" "$TURN_SECRET_FILE"
  echo "Created a protected TURN shared secret."
fi
TURN_SECRET=$(tr -d '\r\n' < "$TURN_SECRET_FILE")
if [[ -z $TURN_SECRET || $TURN_SECRET =~ [[:space:]] ]]; then
  echo "TURN secret must contain one non-empty line: $TURN_SECRET_FILE" >&2
  exit 1
fi

if [[ -e $TURN_CONFIG ]] && ! grep -q '^# Managed by ToChat VPS installer\.$' "$TURN_CONFIG"; then
  echo "Refusing to overwrite an existing unmanaged coturn config at $TURN_CONFIG." >&2
  exit 1
fi
if [[ -e $TURN_UNIT ]] && ! grep -q '^# Managed by ToChat VPS installer\.$' "$TURN_UNIT"; then
  echo "Refusing to overwrite an existing unmanaged unit at $TURN_UNIT." >&2
  exit 1
fi
if ! systemctl is-active --quiet tochat-turn && ss -H -lunp 2>/dev/null | grep -Eq '(:|\])3479\b'; then
  echo "UDP 3479 is already occupied by another service; stop or reconfigure it before continuing." >&2
  ss -H -lunp 2>/dev/null | grep -E '(:|\])3479\b' >&2 || true
  exit 1
fi

install_if_changed() {
  local source_file=$1 destination=$2 owner=$3 group=$4 mode=$5
  if [[ -f $destination ]] && cmp -s "$source_file" "$destination"; then
    rm -f "$source_file"
    return 1
  fi
  install -o "$owner" -g "$group" -m "$mode" "$source_file" "$destination"
  rm -f "$source_file"
  return 0
}

TURN_CONFIG_CHANGED=0
TURN_UNIT_CHANGED=0
TOCHAT_UNIT_CHANGED=0
NGINX_CONFIG_CHANGED=0

TURN_CONFIG_TMP=$(mktemp /etc/tochat/turnserver.conf.XXXXXX)
cat > "$TURN_CONFIG_TMP" <<TURN
# Managed by ToChat VPS installer.
listening-ip=$PUBLIC_IP
relay-ip=$PUBLIC_IP
listening-port=$TURN_PORT
min-port=$TURN_RELAY_MIN
max-port=$TURN_RELAY_MAX
realm=tochat
fingerprint
use-auth-secret
static-auth-secret=$TURN_SECRET
no-tcp
no-tls
no-dtls
no-tcp-relay
no-cli
no-loopback-peers
no-multicast-peers
denied-peer-ip=10.0.0.0-10.255.255.255
denied-peer-ip=172.16.0.0-172.31.255.255
denied-peer-ip=192.168.0.0-192.168.255.255
denied-peer-ip=169.254.0.0-169.254.255.255
user-quota=8
total-quota=128
log-file=stdout
TURN
if install_if_changed "$TURN_CONFIG_TMP" "$TURN_CONFIG" root turnserver 0640; then TURN_CONFIG_CHANGED=1; fi
unset TURN_SECRET

TURN_UNIT_TMP=$(mktemp /etc/systemd/system/tochat-turn.service.XXXXXX)
cat > "$TURN_UNIT_TMP" <<'UNIT'
# Managed by ToChat VPS installer.
[Unit]
Description=ToChat coturn STUN/TURN listener
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=turnserver
Group=turnserver
ExecStart=/usr/bin/turnserver -c /etc/tochat/turnserver.conf --pidfile=
Restart=on-failure
RestartSec=5s
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_UNIX

[Install]
WantedBy=multi-user.target
UNIT
if install_if_changed "$TURN_UNIT_TMP" "$TURN_UNIT" root root 0644; then TURN_UNIT_CHANGED=1; fi

if [[ -e $TOCHAT_UNIT ]] && ! grep -q '^# Managed by ToChat VPS installer\.$' "$TOCHAT_UNIT" && ! grep -Eq '^Description=ToChat WebSocket server$|/usr/local/bin/tochat-server' "$TOCHAT_UNIT"; then
  echo "Refusing to overwrite an unrelated ToChat unit at $TOCHAT_UNIT." >&2
  exit 1
fi
TOCHAT_UNIT_TMP=$(mktemp /etc/systemd/system/tochat.service.XXXXXX)
cat > "$TOCHAT_UNIT_TMP" <<UNIT
# Managed by ToChat VPS installer.
[Unit]
Description=ToChat WebSocket server
After=network-online.target tochat-turn.service
Wants=network-online.target

[Service]
Type=exec
DynamicUser=yes
StateDirectory=tochat
LoadCredential=turn-secret:$TURN_SECRET_FILE
ExecStart=$BIN --host 127.0.0.1 --port 18080 --db $DB_PATH --stun-server $PUBLIC_IP:$TURN_PORT --turn-server $PUBLIC_IP:$TURN_PORT --turn-relay-min $TURN_RELAY_MIN --turn-relay-max $TURN_RELAY_MAX --turn-secret-file %d/turn-secret
Restart=always
RestartSec=5s
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes

[Install]
WantedBy=multi-user.target
UNIT
if install_if_changed "$TOCHAT_UNIT_TMP" "$TOCHAT_UNIT" root root 0644; then TOCHAT_UNIT_CHANGED=1; fi
install -d -m 0755 "$(dirname "$DB_PATH")"

if [[ -e $NGINX_SITE ]] && ! grep -q '^# Managed by ToChat VPS installer\.$' "$NGINX_SITE"; then
  if ! grep -Fq "server_name $PUBLIC_IP;" "$NGINX_SITE" || ! grep -Fq '127.0.0.1:18080' "$NGINX_SITE"; then
    echo "Refusing to overwrite an unrelated Nginx site at $NGINX_SITE." >&2
    exit 1
  fi
fi
if [[ -e $NGINX_LINK && ! -L $NGINX_LINK ]]; then
  echo "Refusing to replace non-symlink Nginx site $NGINX_LINK." >&2
  exit 1
fi
if [[ -L $NGINX_LINK && $(readlink -f "$NGINX_LINK") != "$NGINX_SITE" ]]; then
  echo "Nginx site link $NGINX_LINK points elsewhere; leaving it untouched." >&2
  exit 1
fi

install -d -m 0755 "$ACME_ROOT/.well-known/acme-challenge"
install -d -m 0755 /etc/letsencrypt/renewal-hooks/deploy
cat > /etc/letsencrypt/renewal-hooks/deploy/tochat-nginx <<'HOOK'
#!/bin/sh
set -eu
nginx -t -q
systemctl reload nginx
HOOK
chmod 0755 /etc/letsencrypt/renewal-hooks/deploy/tochat-nginx

write_nginx_http() {
  local nginx_tmp
  nginx_tmp=$(mktemp /etc/nginx/sites-available/tochat.XXXXXX)
  cat > "$nginx_tmp" <<NGINX
# Managed by ToChat VPS installer.
server {
    listen 80;
    listen [::]:80;
    server_name $PUBLIC_IP;
    location ^~ /.well-known/acme-challenge/ {
        root $ACME_ROOT;
        default_type text/plain;
        try_files \$uri =404;
    }
    location / { return 404; }
}
NGINX
  if install_if_changed "$nginx_tmp" "$NGINX_SITE" root root 0644; then NGINX_CONFIG_CHANGED=1; fi
}

write_nginx_https() {
  local nginx_tmp
  nginx_tmp=$(mktemp /etc/nginx/sites-available/tochat.XXXXXX)
  cat > "$nginx_tmp" <<NGINX
# Managed by ToChat VPS installer.
server {
    listen 80;
    listen [::]:80;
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
    listen [::]:443 ssl;
    server_name $PUBLIC_IP;
    ssl_certificate /etc/letsencrypt/live/tochat-vps/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/tochat-vps/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;

    location = /register {
        proxy_pass http://127.0.0.1:18080;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_set_header X-ToChat-Turn-Credentials \$http_x_tochat_turn_credentials;
        proxy_set_header X-ToChat-Turn \$http_x_tochat_turn;
    }
    location = /login {
        proxy_pass http://127.0.0.1:18080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_set_header X-ToChat-Turn-Credentials \$http_x_tochat_turn_credentials;
        proxy_set_header X-ToChat-Turn \$http_x_tochat_turn;
        proxy_read_timeout 90s;
        proxy_send_timeout 90s;
    }
    location / { return 404; }
}
NGINX
  if install_if_changed "$nginx_tmp" "$NGINX_SITE" root root 0644; then NGINX_CONFIG_CHANGED=1; fi
}

ln -sfn "$NGINX_SITE" "$NGINX_LINK"
rm -f /etc/nginx/sites-enabled/default

# Add rules without enabling/resetting UFW, so the existing SSH policy stays.
if command -v ufw >/dev/null 2>&1 && ufw status 2>/dev/null | grep -q '^Status: active'; then
  ufw allow 80/tcp
  ufw allow 443/tcp
  ufw allow "$TURN_PORT/udp"
  ufw allow "$TURN_RELAY_MIN:$TURN_RELAY_MAX/udp"
fi

if ss -H -ltnp 'sport = :443' 2>/dev/null | grep -v nginx | grep -q .; then
  echo "TCP 443 is held by a non-Nginx process. Stop/reconfigure that service, then rerun this installer." >&2
  ss -H -ltnp 'sport = :443' >&2 || true
  exit 1
fi

systemctl daemon-reload
if [[ ! -s /etc/letsencrypt/live/tochat-vps/fullchain.pem || ! -s /etc/letsencrypt/live/tochat-vps/privkey.pem ]]; then
  write_nginx_http
else
  write_nginx_https
fi
SERVICE_STATE_FILE=/usr/local/share/tochat/config.sha256
SERVICE_STATE=$(sha256sum "$BIN" "$REVISION_FILE" "$TOCHAT_UNIT" "$TURN_UNIT" "$TURN_CONFIG" | sha256sum | awk '{print $1}')
PREVIOUS_SERVICE_STATE=$(cat "$SERVICE_STATE_FILE" 2>/dev/null || true)
SERVICE_CONFIG_CHANGED=0
if [[ $SERVICE_STATE != "$PREVIOUS_SERVICE_STATE" ]]; then SERVICE_CONFIG_CHANGED=1; fi
nginx -t
systemctl enable nginx
if systemctl is-active --quiet nginx; then
  systemctl reload nginx
else
  systemctl start nginx
fi

systemctl enable tochat-turn.service
if systemctl is-active --quiet tochat-turn.service; then
  if (( SERVICE_CONFIG_CHANGED || TURN_CONFIG_CHANGED || TURN_UNIT_CHANGED )); then systemctl restart tochat-turn.service; fi
else
  systemctl start tochat-turn.service
fi
if ! systemctl is-active --quiet tochat-turn.service; then
  journalctl -u tochat-turn.service -n 60 --no-pager >&2 || true
  echo "coturn STUN/TURN service did not start." >&2
  exit 1
fi
systemctl enable tochat.service
if systemctl is-active --quiet tochat.service; then
  if (( SERVICE_CONFIG_CHANGED || BINARY_CHANGED || TOCHAT_UNIT_CHANGED )); then systemctl restart tochat.service; fi
else
  systemctl start tochat.service
fi

for attempt in $(seq 1 30); do
  LOCAL_CODE=$(curl --silent --output /dev/null --write-out '%{http_code}' --max-time 3 http://127.0.0.1:18080/login || true)
  if [[ $LOCAL_CODE == 400 || $LOCAL_CODE == 426 ]]; then break; fi
  sleep 1
done
if [[ $LOCAL_CODE != 400 && $LOCAL_CODE != 426 ]]; then
  journalctl -u tochat.service -n 60 --no-pager >&2 || true
  echo "ToChat local /login check expected HTTP 400 or 426; got ${LOCAL_CODE:-no response}." >&2
  exit 1
fi

certbot certonly --non-interactive --agree-tos --email "$EMAIL" \
  --preferred-profile shortlived --webroot --webroot-path "$ACME_ROOT" \
  --ip-address "$PUBLIC_IP" --cert-name tochat-vps --keep-until-expiring

write_nginx_https
nginx -t
systemctl reload nginx
systemctl enable --now snap.certbot.renew.timer

HTTP_CODE=$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' \
  --max-time 15 "https://$PUBLIC_IP/login")
if [[ $HTTP_CODE != 400 && $HTTP_CODE != 426 ]]; then
  echo "HTTPS /login check expected HTTP 400/426 without WebSocket upgrade; received $HTTP_CODE." >&2
  exit 1
fi
if ! ss -H -lunp 2>/dev/null | grep -Eq '(:|\])3479\b'; then
  echo "No UDP listener found on STUN/TURN port $TURN_PORT." >&2
  exit 1
fi
systemctl is-active --quiet tochat
systemctl is-active --quiet nginx
systemctl is-active --quiet tochat-turn

install -d -m 0755 "$(dirname "$SERVICE_STATE_FILE")"
printf '%s\n' "$SERVICE_STATE" > "$SERVICE_STATE_FILE.new"
chmod 0644 "$SERVICE_STATE_FILE.new"
mv -f "$SERVICE_STATE_FILE.new" "$SERVICE_STATE_FILE"

printf '\nToChat installer completed.\n'
printf 'Server URL: https://%s\n' "$PUBLIC_IP"
printf 'ToChat revision: %s\n' "$REVISION"
printf 'ToChat backend: 127.0.0.1:18080\n'
printf 'STUN/TURN: %s:%s/udp; relay range %s-%s/udp\n' "$PUBLIC_IP" "$TURN_PORT" "$TURN_RELAY_MIN" "$TURN_RELAY_MAX"
printf 'HTTPS /login check: HTTP %s (expected without WebSocket upgrade).\n' "$HTTP_CODE"
printf 'Open inbound TCP 80/443 and UDP %s, %s-%s in the provider firewall.\n' "$TURN_PORT" "$TURN_RELAY_MIN" "$TURN_RELAY_MAX"
printf 'Installer log: %s\n' "$INSTALL_LOG"
