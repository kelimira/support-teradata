#!/usr/bin/env bash
# Add narration to the demo recording.
#
#   bash scripts/narrate.sh [recordings-dir] [voice]
#
# Writes demo-narrated.mp4 beside demo.mp4. The source file is never touched, so
# a bad take costs nothing and the silent version stays available.
#
# macOS `say` is deliberately good enough rather than good. This is a draft
# track for an internal demo -- if it needs to be better, the script below is
# what a real voice reads, and the timings are the same either way.
#
# THE CUES ARE THE CONTRACT. Each line has a start and a window, and a line that
# runs past its window is REFUSED rather than mixed: overlapping speech on a
# 46-second film is worse than no speech, and it is the failure a script like
# this produces silently if nobody checks.
set -uo pipefail

OUT="${1:-recordings}"
VOICE="${2:-Samantha}"
SRC="$OUT/demo.mp4"
DEST="$OUT/demo-narrated.mp4"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

command -v say >/dev/null     || { echo "no 'say' on this machine"; exit 1; }
command -v ffmpeg >/dev/null  || { echo "no ffmpeg"; exit 1; }
[ -f "$SRC" ]                 || { echo "$SRC not found — run 'make record-demo' first"; exit 1; }

# start | window | line.  Windows come from recordings/browser.log, which logs
# when each incident was opened, so they describe the film that exists rather
# than one that was imagined.
LINES=(
  "0|8|Quell is watching one PostgreSQL database through its replication stream. Nothing is installed on it."
  "9|6|First, ordinary work. A purge, a reload, a backfill. Nothing raised."
  "15|8|Then one transaction deletes ninety-five percent of a table. Quell names the table, the transaction, and the recovery point."
  "23|8|Next, nothing is deleted at all. But three thousand six hundred invoice rows are changed in place, past a limit the customer set."
  "31|15|Finally, nothing is destroyed. Sixteen thousand rows are copied into a staging table in one transaction. Quell sees the copy land, not the read that filled it. Three detectors, three different questions, one stream of evidence."
)

dur=$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$SRC")
echo "  $SRC is ${dur%.*}s, voice $VOICE"

overrun=0
inputs=(-i "$SRC")
delays=()
n=0
for spec in "${LINES[@]}"; do
  start="${spec%%|*}"; rest="${spec#*|}"
  window="${rest%%|*}"; text="${rest#*|}"

  say -v "$VOICE" -o "$WORK/$n.aiff" "$text" 2>/dev/null \
    || { echo "  say failed on line $((n+1))"; exit 1; }
  ffmpeg -v error -y -i "$WORK/$n.aiff" -ar 44100 -ac 2 "$WORK/$n.wav" || exit 1

  spoken=$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$WORK/$n.wav")
  printf '  %2ss  %4.1fs spoken / %ss window  ' "$start" "$spoken" "$window"
  if awk "BEGIN{exit !($spoken > $window)}"; then
    printf 'OVERRUNS\n'
    overrun=1
  else
    printf 'ok\n'
  fi

  inputs+=(-i "$WORK/$n.wav")
  delays+=("[$((n+1)):a]adelay=$((start*1000))|$((start*1000))[a$n]")
  n=$((n+1))
done

if [ "$overrun" -ne 0 ]; then
  echo
  echo "  A line runs past its window, so the next one would speak over it."
  echo "  Shorten the line or move the cue in scripts/narrate.sh; do not mix this."
  exit 1
fi

mix=""
for i in $(seq 0 $((n-1))); do mix="$mix[a$i]"; done
ffmpeg -v error -y "${inputs[@]}" \
  -filter_complex "$(IFS=';'; echo "${delays[*]}");${mix}amix=inputs=$n:normalize=0,volume=1.6,apad[a]" \
  -map 0:v -map "[a]" -c:v copy -c:a aac -b:a 128k -shortest "$DEST" || exit 1

echo
printf '  %s  %ss\n' "$DEST" "$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$DEST" | cut -d. -f1)"
echo "  $SRC is untouched"
