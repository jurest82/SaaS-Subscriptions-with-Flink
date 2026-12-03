#!/bin/bash

LAG=$(docker exec SaasKafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flink-job 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {sum += $6} END {print sum + 0}')
JOBS=$(curl -s localhost:8082/jobs/overview | grep -o '"state":"RUNNING"' | wc -l | tr -d ' ')
GENERATOR=$(bash "$(dirname "$0")/generator_api.sh" status 2>/dev/null | python3 -c "import sys, json; print(json.load(sys.stdin)['state'])" 2>/dev/null || echo unreachable)

echo "lag=$LAG jobs_running=$JOBS generator=$GENERATOR"
free -m | awk 'NR == 2 {print "memory used: " $3 " of " $2 " MiB"}'
uptime | sed 's/.*load average/load average/'
docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} memory={{.MemUsage}}' | sort
