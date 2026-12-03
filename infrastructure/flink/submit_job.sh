#!/bin/sh
set -e

REST=http://flink-jobmanager:8081
CHECKPOINTS=/opt/flink/checkpoints
MAX_CHECKPOINT_AGE_MINUTES=10

until curl -fsS "$REST/overview" > /dev/null; do
    sleep 2
done

while [ -e "$CHECKPOINTS/.reset" ]; do
    sleep 1
done

job_state() {
    curl -fsS "$REST/jobs/overview" | python3 -c "
import json, sys
jobs = [j for j in json.load(sys.stdin)['jobs'] if j['name'] == 'membership']
live = [j for j in jobs if j['state'] not in ('CANCELED', 'FAILED', 'FINISHED')]
print(live[0]['jid'] + ' ' + live[0]['state'] if live else '')
"
}

CURRENT=$(job_state)
if [ -n "$CURRENT" ]; then
    JOB_ID=${CURRENT% *}
    echo "The membership job is already running as $JOB_ID"
else
    LAST=$(ls -td "$CHECKPOINTS"/*/chk-* 2> /dev/null | head -n 1 || true)
    RESUME=""
    if [ -n "$LAST" ] && [ -n "$(find "$LAST" -maxdepth 0 -mmin -"$MAX_CHECKPOINT_AGE_MINUTES")" ]; then
        RESUME="-s file://$LAST"
        echo "Resuming from $LAST"
    else
        echo "Starting without state"
    fi
    OUTPUT=$(flink run -m flink-jobmanager:8081 -d $RESUME -pyfs /opt/job/src -pym flink_job.job)
    echo "$OUTPUT"
    JOB_ID=$(echo "$OUTPUT" | sed -n 's/.*JobID \([0-9a-f]*\).*/\1/p')
fi

while true; do
    STATE=$(curl -fsS "$REST/jobs/$JOB_ID" | python3 -c "import json, sys; print(json.load(sys.stdin)['state'])")
    case "$STATE" in
        CREATED | INITIALIZING | RUNNING | RESTARTING | FAILING | CANCELLING | RECONCILING) sleep 2 ;;
        *)
            echo "The membership job is $STATE"
            exit 1
            ;;
    esac
done
