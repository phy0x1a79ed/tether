#!/usr/bin/env bash
# Check that the rollback relay reads the room state this relay writes, and
# that this relay reads it back afterwards.
#
#   ./rollback-read.sh                      build this tree's relay and check it
#   ./rollback-read.sh <relay binary>       check that binary, e.g. dist/tether-relay-linux-x86_64
#   TETHER_ROLLBACK_TAG=v0.6.1 ./rollback-read.sh
#
# The rollback relay is the one a node goes back to when a release fails, so
# it is fetched from its GitHub release and checked against that release's
# SHA256SUMS. Linux x86_64 only, because that is the one relay build.
#
# The scenario is the kraken room's own path: the old relay opens a persistent
# room and takes a file by id, this relay restores it and writes a backlog,
# named files, folders and an unfinished upload, the old relay runs on that
# state, and this relay runs once more. Run it before every release while the
# rollback tag stays the same.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
TAG="${TETHER_ROLLBACK_TAG:-v0.6.1}"
ASSET=tether-relay-linux-x86_64
CACHE="${TETHER_BUILD_CACHE:-$HOME/.cache/tether}/rollback/$TAG"

if [ $# -ge 1 ]; then
    NEW="$1"
else
    (cd "$HERE" && cargo build --release -q -p tether-relay)
    NEW="$(cd "$HERE" && cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release/tether-relay"
fi
[ -x "$NEW" ] || { echo "no relay binary at $NEW" >&2; exit 1; }

OLD="$CACHE/$ASSET"
if [ ! -x "$OLD" ]; then
    mkdir -p "$CACHE"
    base="https://github.com/phy0x1a79ed/tether/releases/download/$TAG"
    curl -fsSL -o "$CACHE/SHA256SUMS" "$base/SHA256SUMS"
    curl -fsSL -o "$OLD.download" "$base/$ASSET"
    want="$(awk -v n="$ASSET" '$2 == n { print $1 }' "$CACHE/SHA256SUMS")"
    got="$(sha256sum "$OLD.download" | cut -d' ' -f1)"
    [ -n "$want" ] && [ "$want" = "$got" ] || { echo "$ASSET of $TAG does not match its SHA256SUMS" >&2; exit 1; }
    chmod 755 "$OLD.download"
    mv "$OLD.download" "$OLD"
fi

S="$(mktemp -d)"
LOG="$S.log"
PORT=$((20000 + RANDOM % 20000))
export AWM_TETHER_ISSUE_TOKEN=rollback-read AWM_TETHER_PORT=$PORT AWM_TETHER_ROOM_STATE="$S"
B="http://127.0.0.1:$PORT"
pid=
cleanup() {
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
    rm -rf "${S:?}" "${S:?}.before" "${S:?}.after" "${LOG:?}"
}
trap cleanup EXIT
up() {
    "$1" >>"$LOG" 2>&1 &
    pid=$!
    for _ in $(seq 100); do curl -sf "$B/health" >/dev/null && return; sleep 0.1; done
    echo "the relay $1 did not start" >&2; cat "$LOG" >&2; exit 1
}
down() { kill "$pid"; wait "$pid" 2>/dev/null || true; pid=; }
field() { python3 -c 'import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*" >&2; exit 1; }
files() { (cd "$S" && find . -type f ! -name '*.json' | sort); }
G=(-H "cf-connecting-ip: 198.51.100.7")

echo "== $TAG opens a persistent room and takes a file by id"
up "$OLD"
R="$(curl -s -X POST -H "Authorization: Bearer rollback-read" -d '{"kind":"persistent"}' "$B/room")"
NAME="$(echo "$R" | field 'd["name"]')"
H=(-H "Authorization: Bearer $(echo "$R" | field 'd["host"]')")
ID="$(curl -s "${G[@]}" -X POST --data-binary legacy "$B/room/$NAME/file" | field 'd["id"]')"
curl -s "${G[@]}" -X POST -d '{"from":"g","text":"old"}' "$B/room/$NAME/send" >/dev/null
down

echo "== this relay restores it and writes its own state"
up "$NEW"
[ "$(curl -s "${G[@]}" "$B/room/$NAME/file/$ID")" = legacy ] && ok "the $TAG file resolves under its id" || fail "the $TAG file"
curl -s "${G[@]}" -X POST --data-binary one "$B/room/$NAME/file/docs/a.txt" >/dev/null
curl -s "${H[@]}" -X POST --data-binary two "$B/room/$NAME/file/b.txt" >/dev/null
curl -s "${G[@]}" -X POST --data-binary half "$B/room/$NAME/file/big.bin?more=1" >/dev/null
for i in 1 2 3; do
    curl -s "${H[@]}" -X POST -d "{\"from\":\"h\",\"text\":\"new $i\"}" "$B/room/$NAME/send" >/dev/null
done
BEFORE="$(curl -s "${G[@]}" "$B/room/$NAME/recv?after=0" | field 'len(d["messages"])')"
down
files > "$S.before"

echo "== $TAG on that state"
up "$OLD"
[ "$(curl -s -H "Authorization: Bearer rollback-read" "$B/status" | field 'd["rooms"]')" = 1 ] && ok "$TAG keeps the room" || fail "$TAG lost the room"
[ "$(curl -s -o /dev/null -w '%{http_code}' "${G[@]}" "$B/room/$NAME")" = 200 ] && ok "its how-to answers" || fail "the how-to"
[ "$(curl -s "${G[@]}" "$B/room/$NAME/file/$ID")" = legacy ] && ok "the id file still resolves" || fail "the id file under $TAG"
NEXT="$(curl -s "${H[@]}" "$B/room/$NAME/recv?after=0" | field 'd["next"]')"
SEQ="$(curl -s "${H[@]}" -X POST -d '{"from":"h","text":"rolled back"}' "$B/room/$NAME/send" | field 'd["seq"]')"
[ "$SEQ" -gt "$NEXT" ] && ok "numbering stays above every number given out" || fail "seq $SEQ after $NEXT"
down
files > "$S.after"
diff "$S.before" "$S.after" >/dev/null && ok "$TAG deletes no backlog, index, named file, folder or part" || fail "$TAG changed the state: $(diff "$S.before" "$S.after")"

echo "== this relay once more"
up "$NEW"
[ "$(curl -s "${G[@]}" "$B/room/$NAME/file/docs/a.txt")" = one ] && ok "a named file in a folder is back" || fail "docs/a.txt"
AFTER="$(curl -s "${G[@]}" "$B/room/$NAME/recv?after=0" | field 'len(d["messages"])')"
[ "$AFTER" = "$BEFORE" ] && ok "the backlog is back, without the message sent under $TAG" || fail "backlog of $AFTER, was $BEFORE"
CODE="$(curl -s -o /dev/null -w '%{http_code}' "${H[@]}" -X POST --data-binary x "$B/room/$NAME/file/docs/a.txt?mode=replace")"
[ "$CODE" = 409 ] && ok "the uploading side survives both restarts" || fail "the other side replaced a file: $CODE"
CODE="$(curl -s -o /dev/null -w '%{http_code}' "${G[@]}" -X POST --data-binary f "$B/room/$NAME/file/big.bin?offset=4")"
[ "$CODE" = 200 ] && ok "an unfinished upload resumes" || fail "resume: $CODE"
down
echo "rollback to $TAG reads this relay's state"
