#!/usr/bin/env bash
# Record scripts/demo-ed.sh as a video.
#
#   bash scripts/record-ed.sh [out-dir] [container] [db] [user]
#
# Terminal only, and no narration. The point of this film is the mechanism --
# the verdict changing once the values have been read -- and that is text.
# The dashboard shows the outcome, which is the other film.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE/.."
OUT="${1:-recordings}"; C="${2:-postgres-source}"; DB="${3:-testdb}"; U="${4:-replicator}"
mkdir -p "$OUT"

need() { command -v "$1" >/dev/null 2>&1 || { echo "  $1 is required and not on PATH"; exit 1; }; }
need asciinema; need agg; need ffmpeg

echo "recording the encryption detector"
# 132 columns because the finding's explanation names every encrypted column and
# runs past a hundred; at eighty it wraps mid-word and the film is a worse
# artifact than the terminal it stands in for.
asciinema rec "$OUT/ed.cast" --overwrite --window-size 132x40 \
  -c "bash scripts/demo-ed.sh $C $DB $U" > "$OUT/ed-asciinema.log" 2>&1
rc=$?
if [ "$rc" -ne 0 ]; then
  echo "  the demo exited $rc — not composing a recording of a broken run"
  sed 's/^/    /' "$OUT/ed-asciinema.log"; exit "$rc"
fi

agg --font-size 28 --theme asciinema "$OUT/ed.cast" "$OUT/ed.gif" \
  > "$OUT/ed-agg.log" 2>&1 || { echo "  agg failed"; sed 's/^/    /' "$OUT/ed-agg.log"; exit 1; }

# Even dimensions, because H.264 requires them and a terminal render lands on
# whatever the font produced.
ffmpeg -y -hide_banner -loglevel error -i "$OUT/ed.gif" \
  -vf "scale=trunc(iw/2)*2:trunc(ih/2)*2,fps=12" \
  -c:v libx264 -pix_fmt yuv420p -crf 23 -preset medium "$OUT/ed-in-action.mp4" \
  || { echo "  ffmpeg failed"; exit 1; }

dur=$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$OUT/ed-in-action.mp4")
size=$(ffprobe -v error -select_streams v -show_entries stream=width,height -of csv=p=0:s=x "$OUT/ed-in-action.mp4")
printf '\n  %s  %s  %ss\n' "$(cd "$OUT" && pwd)/ed-in-action.mp4" "$size" "${dur%.*}"
