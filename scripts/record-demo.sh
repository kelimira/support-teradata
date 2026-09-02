#!/usr/bin/env bash
# Record the demo: the terminal and the dashboard, side by side, in one file.
#
# docs/DEMO.md says to have a recorded backup and says to record both surfaces --
# "the terminal carries the evidence and the browser carries the story". This
# does that unattended, so the backup exists rather than being a task nobody got
# to before the meeting.
#
#   bash scripts/record-demo.sh [out-dir] [container] [db] [user]
#
# Produces, in out-dir:
#   demo.mp4         terminal | dashboard, composed
#   dashboard.webm   the browser alone
#   terminal.cast    the asciinema recording, replayable with `asciinema play`
#
# Needs: docker, node with playwright, asciinema, agg, ffmpeg.
set -uo pipefail

OUT="${1:-recordings}"
C="${2:-postgres-source}"
DB="${3:-testdb}"
U="${4:-replicator}"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
cd "$ROOT"

# A PORT OF ITS OWN, and a server of its own.
#
# The first version reused whatever quell-ui was already running, which was
# still holding the previous run's incidents -- so frame one of the recording
# showed the finished board, and the beat that is supposed to arrive had already
# arrived. A recording that opens on the answer cannot tell the story.
PORT="${QUELL_RECORD_PORT:-8123}"
UI="http://localhost:$PORT"

need() { command -v "$1" >/dev/null 2>&1 || { echo "  $1 is required and not on PATH"; exit 1; }; }
need docker; need node; need asciinema; need agg; need ffmpeg

mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
rm -f "$OUT"/dashboard.webm "$OUT"/terminal.cast "$OUT"/terminal.gif "$OUT"/demo.mp4

UIPID=""
cleanup() {
  [ -n "$UIPID" ] && kill "$UIPID" 2>/dev/null
  return 0
}
trap cleanup EXIT

echo "recording the demo"
echo

# --- a dashboard nobody has posted to yet ------------------------------------
#
# THE PORT MUST BE FREE FIRST, and that is not fussiness.
#
# A quell-ui left listening on this port from an earlier run makes the one
# started below die instantly on `bind: address already in use` -- and the OLD
# one keeps answering. The readiness loop then succeeds, against a server
# holding the previous run's incidents, and the recording opens on the finished
# board. That is precisely the failure the empty-board check exists to prevent,
# arriving through the check itself.
if curl -fsS -o /dev/null --max-time 2 "$UI/incidents" 2>/dev/null; then
  echo "  something is already answering on $PORT."
  echo "  this script starts its own dashboard and cannot tell yours from one it left behind,"
  echo "  so it will not record against it. Stop it, or set QUELL_RECORD_PORT."
  exit 1
fi

go build -o "$OUT/.quell-ui" ./cmd/quell-ui || exit 1
"$OUT/.quell-ui" -addr ":$PORT" > "$OUT/ui.log" 2>&1 &
UIPID=$!

for _ in $(seq 1 40); do
  if curl -fsS -o /dev/null "$UI/incidents" 2>/dev/null; then break; fi
  sleep 0.25
done
if ! curl -fsS -o /dev/null "$UI/incidents" 2>/dev/null; then
  echo "  the dashboard never came up on $PORT"; sed 's/^/    /' "$OUT/ui.log"; exit 1
fi

# And it must be OURS. If the process we started is gone, whatever is answering
# is not the server whose board we just checked.
if ! kill -0 "$UIPID" 2>/dev/null; then
  echo "  the dashboard we started is not running, but something answered on $PORT:"
  sed 's/^/    /' "$OUT/ui.log"
  exit 1
fi

# It must be EMPTY. Counted on the key /incidents ACTUALLY RETURNS.
#
# This counted `"finding_id"`, which is the INGEST shape -- what you POST to
# /ingest. The response carries `"id"` (cmd/quell-ui/main.go). So the count was
# always zero and the guard could not fire, on a board holding anything at all.
n=$(curl -fsS "$UI/incidents" | tr ',' '\n' | grep -c '"id"' || true)
if [ "${n:-0}" -ne 0 ]; then
  echo "  the dashboard already holds $n incident(s); the recording would open on the answer"
  exit 1
fi
echo "  dashboard up at $UI, board empty"

# --- both halves at once ------------------------------------------------------
# THE BROWSER STARTS FIRST, AND THE COMPOSITION HAS TO KNOW BY HOW MUCH.
#
# It needs a moment to launch and load the page before the demo starts posting,
# or the first beat lands before anything is watching. That head start is also a
# two-second offset between the two recordings, and composing them from a shared
# zero puts the terminal two seconds AHEAD of the board -- the left pane
# announcing a finding the right pane has not received yet, which is exactly the
# impression a demo recording must not give. One constant, used twice.
LEAD=2
# FIVE, since the demo grew a fourth beat and a second detector. It was 2, so
# the recorder stopped watching two beats in and the video ended before the
# in-place rewrite -- a recording that cuts before the new half of the story.
node scripts/record-dashboard.js "$UI" "$OUT" "${WANT_INCIDENTS:-7}" > "$OUT/browser.log" 2>&1 &
NODEPID=$!
sleep "$LEAD"

echo "  running the demo"
# --window-size, because the recording defaults to 80x24 whatever terminal
# started it, and the demo prints lines well past eighty columns -- the
# retention sentence alone is 150. At the default they wrap mid-word and the
# recording is a worse artifact than the live run it stands in for.
asciinema rec "$OUT/terminal.cast" --overwrite --window-size 128x36 \
  -c "bash scripts/demo.sh --auto --ui $UI $C $DB $U" > "$OUT/asciinema.log" 2>&1
demo=$?

wait "$NODEPID"; browser=$?
sed 's/^/    /' "$OUT/browser.log"

if [ "$demo" -ne 0 ]; then
  echo "  the demo exited $demo — not composing a recording of a broken demo"
  exit "$demo"
fi
if [ "$browser" -ne 0 ]; then
  echo "  the dashboard recording failed — the terminal cast is still in $OUT"
  exit "$browser"
fi

# --- compose ------------------------------------------------------------------
echo "  composing"

# The terminal is rendered at the cast's own size; agg picks a font size that
# keeps it readable rather than scaling a small render up later.
#
# 18 -> 32. In the composed side-by-side each pane is roughly half of 2560, and
# a review of the output said the terminal text was too small to read -- which
# is the whole left half of a video whose point is what the text says. Rendering
# larger and letting the scale filter fit it beats rendering small and scaling
# up, which only enlarges the blur.
agg --font-size 32 --theme asciinema "$OUT/terminal.cast" "$OUT/terminal.gif" \
  > "$OUT/agg.log" 2>&1 || { echo "  agg failed"; sed 's/^/    /' "$OUT/agg.log"; exit 1; }

# PAD EACH PANE TO THE MEASURED DIFFERENCE, not by a fixed amount.
#
# The first version padded both by 600s and relied on -shortest to trim, which
# does not do that: -shortest cuts at the shortest input AFTER filtering, and
# both inputs were now 600s longer. The result was a ten-minute video of two
# frozen frames. Measure, subtract, pad the shorter one only.
durof() { ffprobe -v error -show_entries format=duration -of default=nw=1:nk=1 "$1" 2>/dev/null; }
dt=$(python3 -c "print(float('$(durof "$OUT/terminal.gif")') + $LEAD)")
dd=$(durof "$OUT/dashboard.webm")
longest=$(python3 -c "print(max(float('${dt:-0}'), float('${dd:-0}')))")
# padt is the tail pad only; the head pad is LEAD and is already in dt.
padt=$(python3 -c "print(max(0.0, $longest - float('${dt:-0}')))")
padd=$(python3 -c "print(max(0.0, $longest - float('${dd:-0}')))")
echo "    terminal ${dt}s · dashboard ${dd}s · composing to ${longest}s"

# ONE SCREEN, DASHBOARD DOMINANT, TERMINAL AS A STRIP.
#
# It was a 50/50 hstack, and at 2560 wide that left each pane too small to read:
# a wall of terminal prose nobody can follow beside a dashboard nobody can see.
# The audience for this recording is management, and the message is on the BOARD.
#
# So the dashboard gets the full width and 930 of 1080 rows, and the terminal
# keeps a 150px strip cropped to its LAST few lines -- dimmed and desaturated so
# the eye goes to the board. It is there to show something is running, which is
# all a viewer needs from it. Nobody should have to read it to follow the story.
# DASHBOARD ONLY.
#
# The terminal came out entirely. Side by side it was unreadable; as a strip it
# showed arbitrary mid-paragraph prose and earned nothing. The audience is
# management and the story is on the board -- and the board now opens each
# incident as it arrives rather than sitting empty until the end.
#
# terminal.cast is still written for anyone technical who wants it, replayable
# with asciinema. It is just not in the film.
ffmpeg -v error -y -i "$OUT/dashboard.webm" \
  -vf "scale=1920:-2,crop=1920:1080:0:0,setsar=1,fps=12" \
  -c:v libx264 -pix_fmt yuv420p -crf 23 -preset medium \
  "$OUT/demo.mp4" || { echo "  ffmpeg failed"; exit 1; }

# A file that exists is not a recording. Ask what is in it.
dur=$(ffprobe -v error -show_entries format=duration -of default=nw=1:nk=1 "$OUT/demo.mp4" 2>/dev/null)
dim=$(ffprobe -v error -select_streams v:0 -show_entries stream=width,height -of csv=s=x:p=0 "$OUT/demo.mp4" 2>/dev/null)
if [ -z "$dur" ] || [ "${dur%.*}" -lt 20 ] 2>/dev/null; then
  echo "  the composed video is ${dur:-0}s, which is too short to be the demo"
  exit 1
fi

echo
printf '  %s  %s  %.0fs\n' "$OUT/demo.mp4" "$dim" "$dur"
echo "  $OUT/dashboard.webm   the browser alone"
echo "  $OUT/terminal.cast    replay with: asciinema play $OUT/terminal.cast"
rm -f "$OUT/.quell-ui"
