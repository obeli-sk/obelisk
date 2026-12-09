#!/usr/bin/env bash
set -euo pipefail

# Smoke-test a released obelisk in the current (empty) directory: generate the minimal JS starter,
# verify it, run the server and call its webhook, which runs a JS webhook, workflow and activity.
#
# Usage: release-verify.sh <obelisk command...>
#   e.g. release-verify.sh ./obelisk
#        release-verify.sh nix run github:obeli-sk/obelisk/v1.0.0#default --
#        release-verify.sh docker run --rm --init --network host -v "$PWD:$PWD" -w "$PWD" IMAGE
# Requires `curl` on PATH.

if [ $# -lt 1 ]; then
  echo "Usage: $0 <obelisk command...>" >&2
  exit 1
fi
OBELISK=("$@")

"${OBELISK[@]}" generate new --template minimal
"${OBELISK[@]}" server verify --app-config app.toml --deployment deployment.toml

"${OBELISK[@]}" server run --app-config app.toml --deployment deployment.toml &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 120); do
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    wait "$SERVER_PID" && status=0 || status=$?
    echo "obelisk server exited with status $status" >&2
    exit 1
  fi
  # Exit code 7: the server is not listening yet.
  body=$(curl -sS --max-time 60 -w '\n%{http_code}' http://127.0.0.1:9090/run) && rc=0 || rc=$?
  if [ "$rc" -ne 7 ]; then
    echo "$body"
    [ "$rc" -eq 0 ] && [ "$(tail -n1 <<<"$body")" = 200 ] && grep -q "returned HTTP 200" <<<"$body"
    exit
  fi
  sleep 1
done
echo "obelisk server did not start listening in time" >&2
exit 1
