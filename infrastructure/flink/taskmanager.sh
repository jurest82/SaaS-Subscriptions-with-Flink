#!/bin/bash
set -u

JOBMANAGER=${JOBMANAGER_REST:-http://flink-jobmanager:8081}
CHECK_SECONDS=10
ABSENT_LIMIT_SECONDS=${ABSENT_LIMIT_SECONDS:-60}
STARTUP_SECONDS=${STARTUP_SECONDS:-180}

/docker-entrypoint.sh taskmanager &
TASKMANAGER=$!
trap 'kill -TERM "$TASKMANAGER" 2>/dev/null; wait "$TASKMANAGER"; exit $?' TERM INT

registered_count() {
    local answer
    answer=$(curl -sf --max-time 5 "$JOBMANAGER/taskmanagers") || return 1
    grep -o '"slotsNumber"' <<< "$answer" | wc -l
}

started=$SECONDS
seen=0
absent=0
while kill -0 "$TASKMANAGER" 2>/dev/null; do
    sleep "$CHECK_SECONDS"
    count=$(registered_count) || continue
    if [ "$count" -gt 0 ]; then
        seen=1
        absent=0
        continue
    fi
    if [ "$seen" -eq 1 ] || [ $((SECONDS - started)) -gt "$STARTUP_SECONDS" ]; then
        absent=$((absent + CHECK_SECONDS))
    fi
    if [ "$absent" -ge "$ABSENT_LIMIT_SECONDS" ]; then
        echo "The JobManager has had no TaskManager for ${absent} seconds: the JVM is stuck, killing it" >&2
        kill -9 "$TASKMANAGER"
        break
    fi
done
wait "$TASKMANAGER"
exit 1
