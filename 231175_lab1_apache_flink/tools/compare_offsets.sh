#!/usr/bin/env bash
# Runs the earliest/latest experiment end to end and compares the results.
#
#   1. latest:   the Flink job is started first, then the producer sends the data
#   2. earliest: a new job reads the same data that is now already in the topic
#   3. earliest --bounded: the same, but the source stops at the end of the data
#
# Each run writes to its own output topics (--run-name), dumps them to runs/*.jsonl and the
# runs are compared with tools/compare_runs.py. WARNING: deletes all binance-* topics first.
#
#   tools/compare_offsets.sh [producer args...]   (default: --start 12:00 --minutes 120 --speedup 60)
set -uo pipefail
cd "$(dirname "$0")/.."

PRODUCER_ARGS=("$@")
[ ${#PRODUCER_ARGS[@]} -eq 0 ] && PRODUCER_ARGS=(--start 12:00 --minutes 120 --speedup 60)
JAR=flink-app/target/binance-flink-1.0.jar
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
KAFKA=(docker exec kafka /opt/kafka/bin)
mkdir -p runs

offsets_sum() { # total number of messages in a topic
  "${KAFKA[@]}/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null \
    | awk -F: '{s+=$3} END {print s+0}'
}

wait_until_quiet() { # wait until the output topics of a run stop growing for 10 s
  local run=$1 prev=-1 same=0 now
  while [ $same -lt 5 ]; do
    sleep 2
    now="$(offsets_sum binance-candles-$run):$(offsets_sum binance-alerts-$run)"
    echo "  [$run] candles:alerts = $now"
    if [ "$now" = "$prev" ]; then same=$((same + 1)); else same=0; fi
    prev=$now
  done
}

dump() {
  for t in candles alerts late; do
    uv run --quiet tools/dump_topic.py "binance-$t-$1" "runs/$t-$1.jsonl" --idle 3
  done
}

echo "== resetting binance-* topics"
for t in $("${KAFKA[@]}/kafka-topics.sh" --bootstrap-server localhost:9092 --list | grep '^binance-'); do
  "${KAFKA[@]}/kafka-topics.sh" --bootstrap-server localhost:9092 --delete --topic "$t"
done
sleep 3

echo "== run 1: latest (job first, then producer)"
"$JAVA" -jar "$JAR" --offset latest --run-name latest > runs/flink-latest.log 2>&1 &
JOB=$!
sleep 12
t0=$(date +%s)
uv run --quiet producer/producer.py "${PRODUCER_ARGS[@]}" | tee runs/producer.log | grep -E 'first|done'
echo "  producer finished after $(( $(date +%s) - t0 )) s"
wait_until_quiet latest
kill $JOB; wait $JOB 2>/dev/null
dump latest

echo "== run 2: earliest (data already in the topic)"
t0=$(date +%s)
"$JAVA" -jar "$JAR" --offset earliest --run-name earliest > runs/flink-earliest.log 2>&1 &
JOB=$!
wait_until_quiet earliest
echo "  outputs stable after $(( $(date +%s) - t0 - 10 )) s (incl. JVM/job start-up)"
kill $JOB; wait $JOB 2>/dev/null
dump earliest

echo "== run 3: earliest --bounded (job ends at the end of the data)"
t0=$(date +%s)
"$JAVA" -jar "$JAR" --offset earliest --bounded --run-name bounded > runs/flink-bounded.log 2>&1
echo "  job finished after $(( $(date +%s) - t0 )) s"
dump bounded

for t in candles alerts; do
  echo "== $t: latest vs earliest"
  uv run --quiet tools/compare_runs.py "runs/$t-latest.jsonl" "runs/$t-earliest.jsonl"
  echo "== $t: earliest vs earliest --bounded"
  uv run --quiet tools/compare_runs.py "runs/$t-earliest.jsonl" "runs/$t-bounded.jsonl"
done
