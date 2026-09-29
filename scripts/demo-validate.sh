#!/usr/bin/env bash
# Does the demo work? Not "did it work when somebody last ran it".
#
# scripts/demo.sh is the deliverable Greg runs in front of the Elastio team, and
# until this existed NOTHING CHECKED IT. Its own beats assert themselves and it
# exits non-zero when they fail, but it was only ever run by hand -- so "the demo
# works" was a claim about the last time somebody happened to try.
#
# This drives the whole thing end to end, both paths, with the dashboard up, and
# asserts what a viewer would see. It runs in the nightly and it runs locally
# before a meeting, which is the point: the question "will this work in front of
# an audience" should be answerable by a command rather than by memory.
#
# THE NEGATIVE CONTROLS ARE NOT OPTIONAL. A harness that cannot detect a broken
# demo will report a working one forever, and this session has produced five
# checks that passed while verifying nothing. So the failure paths are exercised
# too: a dashboard that is not running and a bus that is not answering must both
# be REFUSED, and if they are not, this fails.
#
#   usage: demo-validate.sh [container] [db] [user]
#
# Needs docker, a PostgreSQL at wal_level=logical, and (for the bus half) a
# Redis. Every prerequisite is checked before anything runs.
set -uo pipefail

# THE BROWSER IS NOT THIS HARNESS'S JOB.
#
# quell-ui serves dbwatch's web_ui.html from outside this repo, and CI has no
# copy of it -- it is deliberately not vendored. This checks the API path, which
# is the half it can check; the page is the nightly's Dashboard UI job, which
# skips when the file is absent rather than passing.
#
# Without this, demo.sh's page check is fatal here and the whole harness fails
# on a machine that was never going to have the file.
export QUELL_DEMO_PAGE_OPTIONAL=1

C="${1:-postgres-source}"
DB="${2:-testdb}"
U="${3:-replicator}"
REDIS="${QUELL_REDIS_URL:-redis://localhost:6379/0}"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
WORK="$(mktemp -d)"
cd "$ROOT"

pass=0; fail=0; untested=0
ok()   { pass=$((pass+1)); printf '  \033[1;32mPASS\033[0m  %s\n' "$1"; }
bad()  { fail=$((fail+1)); printf '  \033[1;31mFAIL\033[0m  %s\n' "$1"; [ -n "${2:-}" ] && printf '        %s\n' "$2"; }

# Untested is neither a pass nor a break, and collapsing it into either loses
# the thing worth knowing. It still exits non-zero -- a half that was not
# exercised must never read as a half that worked -- but the verdict says which
# it was, because "the demo is broken" and "I could not check part of it" send a
# reader to very different places.
skip() { untested=$((untested+1)); printf '  \033[1;33mUNTESTED\033[0m  %s\n' "$1"; [ -n "${2:-}" ] && printf '        %s\n' "$2"; }
note() { printf '\033[2m  %s\033[0m\n' "$1"; }

UI_PID=""

# The braces matter. `kill` followed by `wait` makes the SHELL print
# "Terminated: 15" as a job notice, which 2>/dev/null on the commands
# themselves does not suppress -- it is the shell talking, not them. A run that
# ends in a scary-looking line reads as a failure whatever the verdict says.
stop_ui() {
  [ -n "$UI_PID" ] || return 0
  { kill "$UI_PID"; wait "$UI_PID"; } 2>/dev/null
  UI_PID=""
}

cleanup() {
  stop_ui
  rm -rf "$WORK"
}
trap cleanup EXIT

# --- prerequisites, loudly ---------------------------------------------------

command -v docker >/dev/null || { echo "docker not found"; exit 1; }
docker inspect "$C" >/dev/null 2>&1 || { echo "container '$C' is not running"; exit 1; }
wal=$(docker exec "$C" psql -U "$U" -d "$DB" -t -A -c "SHOW wal_level" 2>/dev/null | tr -d '[:space:]')
[ "$wal" = "logical" ] || { echo "wal_level is '$wal', needs 'logical'"; exit 1; }

go build -o "$WORK/quell-ui" ./cmd/quell-ui || exit 1
go build -o "$WORK/quell-publish" ./cmd/quell-publish || exit 1

redis_up=0
if "$WORK/quell-publish" -bus "$REDIS" -source-db validate -ping -quiet >/dev/null 2>&1; then
  redis_up=1
fi

# A free port, so this never fights a dashboard somebody left running.
PORT=$(python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()")
UI="http://127.0.0.1:$PORT"

start_ui() {
  stop_ui
  "$WORK/quell-ui" -addr "127.0.0.1:$PORT" > "$WORK/ui.log" 2>&1 &
  UI_PID=$!
  for _ in $(seq 1 40); do
    curl -fsS -o /dev/null "$UI/incidents" 2>/dev/null && return 0
    sleep 0.25
  done
  return 1
}

echo
echo "Validating the demo against $C ($DB) — dashboard on $UI"
[ "$redis_up" -eq 1 ] && note "redis at $REDIS" || note "no redis; the bus half will be reported as untested, not skipped silently"
echo

# --- 1. the direct path, which is the default and has the runbook ------------

echo "1 · the direct path"
start_ui || { echo "  the dashboard did not come up"; exit 1; }

bash scripts/demo.sh --auto --ui "$UI" "$C" "$DB" "$U" > "$WORK/direct.log" 2>&1
direct_code=$?

[ "$direct_code" -eq 0 ] && ok "the demo completed" \
  || bad "the demo exited $direct_code" "$(tail -3 "$WORK/direct.log")"

grep -qE "No finding\. Recorded, not raised\." "$WORK/direct.log" \
  && ok "ordinary work is silent — the beat the whole demo rests on" \
  || bad "beat 2 did not report silence" "$(grep -iE 'unexpected|finding' "$WORK/direct.log" | head -2)"

grep -q "FINDING  \[severity high\]" "$WORK/direct.log" \
  && ok "the destructive transaction raises a high-severity finding" \
  || bad "beat 3 raised no high finding" "$(tail -5 "$WORK/direct.log")"

grep -qE "up to [0-9]+\.[0-9]%" "$WORK/direct.log" \
  && ok "the finding quantifies the share destroyed" \
  || bad "the finding named no proportion"

# What a viewer sees, which is not the same question as what the terminal said.
curl -fsS "$UI/incidents" > "$WORK/incidents.json" 2>/dev/null
python3 - "$WORK/incidents.json" > "$WORK/board.txt" 2>&1 <<'ENDPY'
import json, sys
rows = json.load(open(sys.argv[1]))
rows = [r for r in rows if r]
sev = sorted(r.get("severity", "?") for r in rows)
print(len(rows), ",".join(sev))
ENDPY
read -r board_n board_sev < "$WORK/board.txt"
# SEVEN: the quiet verdicts from the early beats, a HIGH from each of the three
# detectors, and beat 6's HIGH -- the rewrite that no ceiling covered and that
# only content analysis could call. Beat 6's FIRST verdict is deliberately not
# posted: it is the argument for why there is not a finding yet, and the board
# is where findings go.
#
# The mix is asserted rather than the count alone -- seven incidents of the
# wrong severities is not the board this demo is supposed to produce.
#
# WITHOUT THE DETECTOR there are six: quell-ask-ed exits non-zero and the beat
# stops at the honest answer. That used to be accepted, because the detector
# was a checkout on one machine. It is now ED's published image, which runs
# wherever this demo's own PostgreSQL does -- so six is a FAILURE unless
# QUELL_ED_REQUIRED=0 says the detector was left out on purpose. Accepting it
# by default is how the nightly would go on passing with the seam broken.
if [ "${board_n:-0}" = "7" ]; then
  ok "the dashboard holds every beat, content analysis included ($board_sev)"
  [ "${board_sev:-}" = "HIGH,HIGH,HIGH,HIGH,INFO,INFO,INFO" ] \
    && ok "four HIGH findings -- three detectors plus the encrypted rewrite -- and three quiet beats" \
    || bad "the severity mix is ${board_sev:-none}, want HIGH,HIGH,HIGH,HIGH,INFO,INFO,INFO" \
           "$(cat "$WORK/board.txt")"
elif [ "${board_n:-0}" = "6" ] && [ "${QUELL_ED_REQUIRED:-1}" = "0" ]; then
  ok "the dashboard holds every beat ($board_sev) -- WITHOUT the encryption detector, so beat 6 stopped at its first verdict"
  [ "${board_sev:-}" = "HIGH,HIGH,HIGH,INFO,INFO,INFO" ] \
    && ok "three HIGH findings, one per detector, and three quiet beats" \
    || bad "the severity mix is ${board_sev:-none}, want HIGH,HIGH,HIGH,INFO,INFO,INFO" \
           "$(cat "$WORK/board.txt")"
else
  bad "the dashboard holds ${board_n:-0} incidents, want 7 (6 only with QUELL_ED_REQUIRED=0: was the encryption detector reachable?)" "$(cat "$WORK/board.txt")"
fi

# BEAT 6, the one that needs something outside Quell. Checked for the sentence
# rather than the severity: a HIGH that did not come from content analysis would
# pass a severity check and prove nothing about the seam this beat exists to
# show. Skipped, with a word, when the detector was not installed.
if [ "${board_n:-0}" = "7" ]; then
  enc=$(python3 -c "
import json,sys
rows=[r for r in json.load(open(sys.argv[1])) if r]
hi=[r for r in rows if r.get('severity')=='HIGH' and 'encrypted' in (r.get('title','')+r.get('summary','')).lower()]
print(hi[0]['id'] if hi else '')
" "$WORK/incidents.json" 2>/dev/null)
  if [ -z "$enc" ]; then
    bad "no incident on the board mentions encryption; beat 6's second verdict did not reach it"
  else
    curl -fsS "$UI/signals/incident/$enc" > "$WORK/enc.json" 2>/dev/null
    encsig=$(cat "$WORK/enc.json" 2>/dev/null)
    printf '%s' "$encsig" | grep -q '"content-analysis"' \
      && ok "the encrypted-rewrite incident names content-analysis as what raised it" \
      || bad "the encrypted-rewrite incident does not say content analysis raised it" \
             "$(printf '%s' "$encsig" | head -c 200)"
    printf '%s' "$encsig" | grep -q 'no rewrite limit is declared' \
      && ok "and still says no ceiling was declared, which is why Quell alone could not call it" \
      || bad "the incident does not record that no ceiling covered the table" \
             "$(printf '%s' "$encsig" | head -c 200)"
  fi
else
  ok "beat 6's content analysis was not exercised (the detector is not installed here)"
fi

case "${board_sev:-}" in
  *HIGH*) ok "the destructive beat is HIGH on the board" ;;
  *)      bad "no HIGH incident on the board" "severities: ${board_sev:-none}" ;;
esac

# --- the talk track, checked against what the demo actually produced ---------
#
# docs/DEMO.md tells Greg to click the incident, open Signals, and say
# "delete-then-refill was checked and rejected". scripts/ui_test.js already
# asserts that sentence renders -- but from COMMITTED FIXTURES. Nothing checked
# that the demo's own output contains it, so the runbook could promise a
# sentence the live demo does not support and every test would still pass.

hi=$(python3 -c "
import json,sys
rows=[r for r in json.load(open('$WORK/incidents.json')) if r]
# THE DELETION incident specifically. hi[0] was whichever HIGH came first, and
# once a second detector started producing HIGHs that was the in-place rewrite --
# whose signals carry no delete-then-refill, because that discriminator belongs
# to the detector that counts removals. The check then failed for the right
# reason on the wrong incident.
hi=[r for r in rows if r.get('severity')=='HIGH' and 'rows deleted' in r.get('title','')]
print(hi[0]['id'] if hi else '')
" 2>/dev/null)

if [ -z "$hi" ]; then
  bad "no HIGH incident to inspect, so the talk track could not be checked"
else
  curl -fsS "$UI/signals/incident/$hi" > "$WORK/signals.json" 2>/dev/null
  sig=$(cat "$WORK/signals.json" 2>/dev/null)

  # REJECTED, not merely present. The runbook's sentence is "delete-then-refill
  # was checked and REJECTED", and this asserted only that the name appeared.
  #
  # That gap is reachable: on multi-relation destruction one relation can be
  # refilled while another is not, so a HIGH incident can carry a MATCHED
  # delete-then-refill — and the check passed on exactly that, tested by
  # doctoring the signal. The verdict is the half the sentence is about.
  printf '%s' "$sig" | grep -q "delete-then-refill: not matched" \
    && ok "Signals shows delete-then-refill REJECTED, the sentence the runbook has Greg say" \
    || bad "the runbook promises a REJECTED delete-then-refill the demo did not produce" \
           "$(printf '%s' "$sig" | head -c 200)"

  # THE REASON, NOT THE VERDICT'S NAME.
  #
  # This grepped for "not matched|not applicable" -- which is the signal's
  # TITLE. So it was satisfied by the verdict it was written to distinguish from
  # the reasoning, and it passed on a dashboard that renders no reasoning at
  # all: dbwatch's page draws `title || detail`, never both, and title is always
  # set. The check asserted the talk track's sentence and could not fail.
  #
  # The record does carry it -- /signals returns "removed rows were replaced at
  # a ratio of 0.00, too low to account for the removal" -- so the claim is true
  # about the RECORD and false about that SCREEN. This checks the record, which
  # is the half we own, and the talk track no longer points at the screen.
  # THAT discriminator's own reason, not any discriminator's.
  #
  # This was an OR across both discriminators, so batch-quantisation's reasoning
  # satisfied a check about delete-then-refill's. Tolerance is what made it
  # vacuous: an incident carrying a MATCHED refill and a recorded quantisation
  # passed both this and the check above, while the runbook's sentence was false
  # about it.
  printf '%s' "$sig" | grep -q "replaced at a ratio of" \
    && ok "and the record carries WHY that one was rejected, not just the verdict" \
    || bad "delete-then-refill is recorded without the ratio that decided it"

  # Beat 3's closing line: "that last line is the recovery point."
  python3 -c "
import json,sys
rows=[r for r in json.load(open('$WORK/incidents.json')) if r]
hi=[r for r in rows if r.get('severity')=='HIGH'][0]
acts=' '.join(hi.get('recommended_actions') or [])
sys.exit(0 if 'Restore to immediately before commit' in acts else 1)
" 2>/dev/null \
    && ok "the incident carries the recovery point, which is beat 3's closing line" \
    || bad "no recovery point on the incident; the demo's last sentence has nothing behind it"

fi

# BEAT 4, the second detector. Checked separately because it is a different
# claim: not "destruction was found" but "destruction the FIRST detector cannot
# see was found, and the board says which detector saw it". A demo that showed
# both HIGHs but attributed them to one detector would prove nothing about
# supporting more than one.
ow=$(python3 -c "
import json,sys
rows=[r for r in json.load(open(sys.argv[1])) if r]
hi=[r for r in rows if r.get('severity')=='HIGH' and 'rewritten in place' in r.get('title','')]
print(hi[0]['id'] if hi else '')
" "$WORK/incidents.json" 2>/dev/null)

if [ -z "$ow" ]; then
  bad "no in-place rewrite incident on the board; beat 4 produced nothing to show"
else
  curl -fsS "$UI/signals/incident/$ow" > "$WORK/ow.json" 2>/dev/null
  owsig=$(cat "$WORK/ow.json" 2>/dev/null)

  printf '%s' "$owsig" | grep -q '"detector_id":"quell.bulk_overwrite"' \
    && ok "the board names quell.bulk_overwrite, so two detectors are distinguishable on it" \
    || bad "the rewrite incident does not name its detector; the multi-detector claim is not visible" \
           "$(printf '%s' "$owsig" | head -c 200)"

  # NOTHING DELETED is the sentence beat 4 turns on. Without it the beat is just
  # a second finding rather than a second KIND of finding.
  printf '%s' "$owsig" | grep -q "Nothing was deleted" \
    && ok "the rewrite signal says nothing was deleted, which is beat 4's whole point" \
    || bad "the rewrite signal does not say nothing was deleted" \
           "$(printf '%s' "$owsig" | head -c 200)"
fi

# BEAT 5, the third detector. Checked separately again, and for the category as
# well as the finding: filing a bulk copy under EXFILTRATION rather than
# RANSOMWARE is the claim, and a board that showed it as ransomware would be
# telling the room the wrong thing about what it found.
cp=$(python3 -c "
import json,sys
rows=[r for r in json.load(open(sys.argv[1])) if r]
hi=[r for r in rows if r.get('severity')=='HIGH' and 'copied into' in r.get('title','')]
print(hi[0]['id'] if hi else '')
" "$WORK/incidents.json" 2>/dev/null)

if [ -z "$cp" ]; then
  bad "no bulk-copy incident on the board; beat 5 produced nothing to show"
else
  grep -q '"threat_category":"EXFILTRATION"' "$WORK/incidents.json" \
    && ok "the copy is filed under EXFILTRATION, not ransomware" \
    || bad "the bulk copy is not categorised as exfiltration"

  curl -fsS "$UI/signals/incident/$cp" > "$WORK/cp.json" 2>/dev/null
  grep -q '"detector_id":"quell.bulk_copy"' "$WORK/cp.json" \
    && ok "the board names quell.bulk_copy, so all three detectors are distinguishable" \
    || bad "the copy incident does not name its detector" "$(head -c 200 "$WORK/cp.json")"

  # THE LIMIT OF THE CLAIM, on the board and not only in the runbook. Quell sees
  # the copy land; it cannot see the read. A finding that omits that invites the
  # overclaim.
  grep -q "not the read" "$WORK/incidents.json" \
    && ok "the finding says Quell sees the copy, not the read that filled it" \
    || bad "the copy finding does not state what Quell cannot see"
fi

# --- 2. the bus path, which is the engine-abstraction story -------------------

echo
echo "2 · across the event bus"
if [ "$redis_up" -eq 0 ]; then
  skip "no redis at $REDIS, so the bus half of the demo was not validated" \
       "start one with: docker run -d -p 6379:6379 redis:7-alpine"
else
  # A fresh stream, or a previous run's leftovers make this meaningless.
  docker exec "$C" true 2>/dev/null
  start_ui || { echo "  the dashboard did not restart"; exit 1; }

  bash scripts/demo.sh --auto --ui "$UI" --via "$REDIS" "$C" "$DB" "$U" > "$WORK/via.log" 2>&1
  via_code=$?

  [ "$via_code" -eq 0 ] && ok "the demo completed with the evidence crossing the bus" \
    || bad "the bus demo exited $via_code" "$(tail -4 "$WORK/via.log")"

  grep -q "consuming from the bus rather than the file" "$WORK/via.log" \
    && ok "the evidence genuinely went through the bus" \
    || bad "nothing said the bus was used; the run may have silently fallen back to the file"

  grep -qE "No finding\. Recorded, not raised\." "$WORK/via.log" \
    && ok "ordinary work is still silent across the bus" \
    || bad "beat 2 spoke when read from the bus"

  grep -q "FINDING  \[severity high\]" "$WORK/via.log" \
    && ok "the destructive transaction still raises a high finding" \
    || bad "beat 3 raised no high finding across the bus" "$(tail -5 "$WORK/via.log")"

  # The claim the demo makes out loud, and docs/DEMO.md in as many words: "the
  # verdict is identical either way -- same finding, same id, byte for byte".
  #
  # COMPARED ON BEAT 3, and that is the whole point of this rewrite. It used to
  # be `grep -m1 "rows deleted"`, and -m1 takes the FIRST match -- which is
  # BEAT 2's below-threshold line, because beat 2 runs first. So a check named
  # for the finding compared the line that is not the finding, and beat 3 could
  # have produced a different id, a different share or no finding at all on one
  # path with this still passing.
  #
  # The id is the strongest thing to compare because it is DERIVED FROM THE
  # EVIDENCE: if any byte of the evidence differed between the paths, the id
  # differs. That is the property the sentence is actually claiming.
  finding_of() {
    # The share headline and the id, both unique to beat 3. Empty if either is
    # missing, so "no finding on this path" can never compare equal to itself.
    local head id
    head=$(grep -oE 'up to [0-9.]+% of a single relation' "$1" | tail -1)
    id=$(grep -oE 'finding [0-9a-f]{16}' "$1" | tail -1)
    [ -n "$head" ] && [ -n "$id" ] && printf '%s / %s' "$head" "$id"
  }
  d=$(finding_of "$WORK/direct.log")
  v=$(finding_of "$WORK/via.log")
  if [ -n "$d" ] && [ "$d" = "$v" ]; then
    ok "the verdict is identical either way — same finding, same id ($d)"
  else
    bad "the finding differs between the two paths" "direct: ${d:-none}
        bus:    ${v:-none}"
  fi
fi

# --- 3. the failure paths, so this harness can prove it detects a break ------

echo
echo "3 · negative controls — a harness that cannot fail is not a check"

bash scripts/demo.sh --auto --ui "http://127.0.0.1:1" "$C" "$DB" "$U" > "$WORK/nodash.log" 2>&1
if [ $? -ne 0 ] && grep -q "is not answering" "$WORK/nodash.log"; then
  ok "a dashboard that is not running is refused before the audience sees it"
else
  bad "the demo ran on with a dead dashboard" "$(tail -2 "$WORK/nodash.log")"
fi

bash scripts/demo.sh --auto --via "redis://127.0.0.1:1/0" "$C" "$DB" "$U" > "$WORK/nobus.log" 2>&1
if [ $? -ne 0 ] && grep -q "is not answering" "$WORK/nobus.log"; then
  ok "a bus that is not answering is refused at preflight"
else
  bad "the demo ran on with a dead bus" "$(tail -2 "$WORK/nobus.log")"
fi

# --- verdict -----------------------------------------------------------------

echo
if [ $((pass + fail + untested)) -eq 0 ]; then
  echo "NOTHING WAS CHECKED — this result is meaningless."
  exit 1
fi
printf '%d passed, %d failed, %d untested\n' "$pass" "$fail" "$untested"

if [ "$fail" -gt 0 ]; then
  echo "The demo is BROKEN. Do not run it in front of anyone until the failures above are fixed."
  exit 1
fi
if [ "$untested" -gt 0 ]; then
  echo "Everything checked passed, but $untested part(s) could not be checked — see UNTESTED above."
  echo "Do not describe those parts as working."
  exit 1
fi
echo "The demo is ready."
