#!/usr/bin/env bash
set -u
if [ $# -lt 1 ]; then
	echo "usage: run.sh ENV_FILE [NP=4] [USE_CASE=YSB-ext-delay]" >&2
	exit 1
fi
ENV=$(realpath "$1")
HERE=$(realpath "$(dirname "$0")")
NP=${2:-4}
UC=${3:-YSB-ext-delay}
BUILD=$(realpath "$(dirname "$0")/../../build")
cd "$BUILD"
OUT=$(sed -n 's/^OUT_DIR=//p' "$ENV" | tail -1)
OUT=${OUT:-Data}
mkdir -p "$OUT"

mpirun -np "$NP" ./AIR "$UC" "$ENV" > "$OUT/run.log" 2>&1 &
MPI=$!

PIDS=""
for _ in $(seq 300); do
	PIDS=$(pgrep -u "$USER" -d, -x AIR)
	[ -n "$PIDS" ] && [ "$(echo "$PIDS" | tr ',' '\n' | wc -l)" -ge "$NP" ] && break
	kill -0 "$MPI" 2>/dev/null || break
	sleep 0.1
done
if [ -z "$PIDS" ]; then
	echo "AIR did not start, see $BUILD/$OUT/run.log" >&2
	wait "$MPI"
	exit 1
fi

LC_ALL=C pidstat -u -r -h -p "$PIDS" 1 > "$OUT/pidstat.txt" &
PS=$!
wait "$MPI"
kill "$PS" 2>/dev/null
wait "$PS" 2>/dev/null

grep "AVG LATENCY" "$OUT/run.log"
python3 "$HERE/summary.py" "$OUT"
