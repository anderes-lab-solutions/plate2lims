#!/usr/bin/env bash
# run_demo.sh - the whole pipeline end to end, start to finish.
#
#   bash tools/run_demo.sh local    # simulated transfer, works anywhere (Mac/Windows Git Bash/Linux)
#   sudo bash tools/run_demo.sh sftp   # real SFTP via a local locked-down sshd (Linux)
set -euo pipefail
MODE="${1:-local}"
PY="${PYTHON:-python3}"
cd "$(dirname "$0")/.."

step() { printf '\n\033[1m=== %s ===\033[0m\n' "$*"; }

step "0. Clean slate"
chmod -R u+w demo_run 2>/dev/null || true   # archived files are read-only
rm -rf demo_run/instrument demo_run/server demo_run/platemaps
[ "$MODE" = sftp ] && rm -f /srv/sftp/labdrop/incoming/* 2>/dev/null || true

if [ "$MODE" = sftp ]; then
  step "1. Start the locked-down SFTP server"
  bash tools/setup_local_sftp.sh
fi

step "2. Instrument 'finishes' some plate reads (fake exports, incl. 4 bad ones)"
$PY tools/make_fake_exports.py --out demo_run
ls -1 demo_run/instrument/outbox

step "3. LIMS: create tables and register the plate maps"
$PY server/loader.py --config config/server.$MODE.toml register-platemap demo_run/platemaps/*.csv

sleep 1.5   # let the files "settle" (see settle_seconds)

step "4. Instrument PC: watcher pushes finished files ($MODE)"
$PY instrument/watcher.py --config config/instrument.$MODE.toml --once

step "5. LIMS server: loader validates, loads, archives, rejects"
$PY server/loader.py --config config/server.$MODE.toml run --once

step "6. What ended up where"
echo "--- instrument transfer log ---"
cut -d, -f1,3,6 demo_run/instrument/transfer_log.csv
echo; echo "--- server folders ---"
find demo_run/server/archive demo_run/server/errors -type f | sort

step "7. What's in the LIMS"
$PY server/loader.py --config config/server.$MODE.toml summary
