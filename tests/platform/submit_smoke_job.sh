#!/bin/sh
set -e

REST=http://flink-jobmanager:8081

until curl -fsS "$REST/overview" > /dev/null; do
    sleep 2
done

if curl -fsS "$REST/jobs/overview" | python3 -c "
import json, sys
jobs = json.load(sys.stdin)['jobs']
sys.exit(0 if any(j['name'] == 'smoke' and j['state'] == 'RUNNING' for j in jobs) else 1)
"; then
    echo "The smoke job is already running"
else
    flink run -m flink-jobmanager:8081 -d -py /opt/smoke/flink_smoke_job.py
fi
