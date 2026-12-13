#!/usr/bin/env bash
# security_checks.sh - prove the SFTP account can do its one job and nothing else.
# Run after `sudo bash tools/run_demo.sh sftp` (the demo sshd must be running).
# Every check below is EXPECTED to be refused; "PASS" means it was.
cd "$(dirname "$0")/.."
KEY=demo_run/keys/instrument_ed25519
KH=demo_run/keys/known_hosts
SSH_OPTS=(-p 2222 -o UserKnownHostsFile=$KH -o StrictHostKeyChecking=yes -o BatchMode=yes -o ConnectTimeout=5)
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; }

# 1. Passwords are switched off entirely
out=$(ssh "${SSH_OPTS[@]}" -o PubkeyAuthentication=no -o PreferredAuthentications=password labdrop@127.0.0.1 true 2>&1)
[[ $out == *"Permission denied"* ]] && pass "password login refused" || fail "password login: $out"

# 2. The key works for SFTP but gives no shell / can't run commands
out=$(ssh "${SSH_OPTS[@]}" -i $KEY labdrop@127.0.0.1 'cat /etc/passwd' 2>&1)
[[ $out != *"root:"* ]] && pass "no shell commands (got: ${out:-nothing})" || fail "ran a command!"

# 3. Jailed: can't see the rest of the server, can't write outside incoming/
SFTP=(sftp -b - -P 2222 -i $KEY -o UserKnownHostsFile=$KH labdrop@127.0.0.1)
out=$(echo 'ls /etc' | "${SFTP[@]}" 2>&1)
[[ $out == *"not found"* ]] && pass "jailed: server's /etc is invisible" || fail "jail ls: $out"
out=$(echo 'put config/server.sftp.toml /evil.toml' | "${SFTP[@]}" 2>&1)
[[ $out == *"denied"* ]] && pass "jailed: can't write outside incoming/" || fail "jail put: $out"

# 4. No tunnelling (can't use the account as a doorway into the network)
out=$(timeout 8 ssh "${SSH_OPTS[@]}" -i $KEY -W 127.0.0.1:22 labdrop@127.0.0.1 </dev/null 2>&1; true)
[[ $out == *"prohibited"* ]] && pass "port forwarding refused" || fail "forwarding: $out"

# 5. Instrument refuses to talk to a server whose host key it doesn't know
out=$(ssh -p 2222 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=yes -o BatchMode=yes -i $KEY labdrop@127.0.0.1 true 2>&1)
[[ $out == *"verification failed"* ]] && pass "unknown host key refused" || fail "host key: $out"
