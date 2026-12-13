#!/usr/bin/env bash
# setup_local_sftp.sh - stand up a throwaway, locked-down SFTP server on
# 127.0.0.1:2222 so the demo can do a REAL SFTP push on one Linux machine.
#
# It mirrors how you'd set up the real LIMS-side server:
#   * a dedicated account (labdrop) that can ONLY do SFTP - no shell, no tunnels
#   * jailed (chroot) into /srv/sftp/labdrop, can only write to incoming/
#   * SSH key login only - passwords are switched off
#   * its own sshd on port 2222, so the machine's normal SSH is untouched
#
# Needs root (sudo) and OpenSSH server installed (apt install openssh-server).
# Run from the repo root:   sudo bash tools/setup_local_sftp.sh
set -euo pipefail

REPO="$(pwd)"
RUN="$REPO/demo_run"
SSHD_DIR="$RUN/sshd"
KEYS="$RUN/keys"
USER_NAME=labdrop
JAIL=/srv/sftp/$USER_NAME
AUTH_DIR=/etc/plate2lims/authorized_keys

mkdir -p "$SSHD_DIR" "$KEYS" /run/sshd

# 1. The SFTP-only account. No home dir login, no shell.
if ! id "$USER_NAME" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin "$USER_NAME"
fi
usermod -p '*' "$USER_NAME"   # no password at all, but not "locked" (keys still work)

# 2. The jail. sshd insists the jail root is owned by root and not writable
#    by anyone else; the account gets ONE writable folder inside it.
mkdir -p "$JAIL/incoming"
chown root:root /srv/sftp "$JAIL"; chmod 755 /srv/sftp "$JAIL"
chown "$USER_NAME:$USER_NAME" "$JAIL/incoming"; chmod 750 "$JAIL/incoming"

# 3. Keys. The instrument's key pair (private half stays on the instrument PC)
#    and this server's own host key (so the instrument can recognise us).
[ -f "$KEYS/instrument_ed25519" ] || \
  ssh-keygen -q -t ed25519 -N "" -C "READER-01 instrument push" -f "$KEYS/instrument_ed25519"
[ -f "$SSHD_DIR/ssh_host_ed25519_key" ] || \
  ssh-keygen -q -t ed25519 -N "" -f "$SSHD_DIR/ssh_host_ed25519_key"

# Only the PUBLIC key goes on the server.
mkdir -p "$AUTH_DIR"
cp "$KEYS/instrument_ed25519.pub" "$AUTH_DIR/$USER_NAME"
chmod 755 /etc/plate2lims "$AUTH_DIR"; chmod 644 "$AUTH_DIR/$USER_NAME"

# known_hosts for the instrument, written from the host key we just made
# (not fetched over the network, so there is nothing to spoof).
echo "[127.0.0.1]:2222 $(cut -d' ' -f1,2 "$SSHD_DIR/ssh_host_ed25519_key.pub")" > "$KEYS/known_hosts"

# 4. sshd config: key-only, SFTP-only, jailed.
cat > "$SSHD_DIR/sshd_config" <<CONF
Port 2222
ListenAddress 127.0.0.1
HostKey $SSHD_DIR/ssh_host_ed25519_key
PidFile $SSHD_DIR/sshd.pid
AuthorizedKeysFile $AUTH_DIR/%u
AllowUsers $USER_NAME
PasswordAuthentication no
KbdInteractiveAuthentication no
PubkeyAuthentication yes
PermitRootLogin no
UsePAM no
LogLevel VERBOSE
Subsystem sftp internal-sftp

Match User $USER_NAME
    ChrootDirectory $JAIL
    ForceCommand internal-sftp -l INFO
    AllowTcpForwarding no
    AllowAgentForwarding no
    X11Forwarding no
    PermitTTY no
CONF

# 5. (Re)start the demo sshd. -E sends its log to a file you can read.
if [ -f "$SSHD_DIR/sshd.pid" ] && kill -0 "$(cat "$SSHD_DIR/sshd.pid")" 2>/dev/null; then
  kill "$(cat "$SSHD_DIR/sshd.pid")"; sleep 1
fi
/usr/sbin/sshd -t -f "$SSHD_DIR/sshd_config"            # syntax check first
/usr/sbin/sshd -f "$SSHD_DIR/sshd_config" -E "$SSHD_DIR/sshd.log"
echo "SFTP server up on 127.0.0.1:2222 (account: $USER_NAME, jail: $JAIL)"
