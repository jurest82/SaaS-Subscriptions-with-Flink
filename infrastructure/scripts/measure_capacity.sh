#!/bin/bash
set -euo pipefail

STACK=${DEPLOY_APP}-platform
RATE=${LOAD_RATE:-3000}
DURATION=${LOAD_DURATION:-300}
INTERVAL=${SAMPLE_INTERVAL:-30}
REMOTE_DIR=/opt/platform
SAMPLE="bash $REMOTE_DIR/infrastructure/scripts/sample_capacity.sh"

INSTANCE_ID=$(aws ssm get-parameter --name "/$STACK/InstanceId" --query Parameter.Value --output text)

remote() {
    local parameters command_id status
    parameters=$(jq -n --arg command "$1" '{commands: [$command]}')
    command_id=$(aws ssm send-command \
        --instance-ids "$INSTANCE_ID" \
        --document-name AWS-RunShellScript \
        --parameters "$parameters" \
        --query Command.CommandId --output text)
    while true; do
        status=$(aws ssm get-command-invocation --command-id "$command_id" --instance-id "$INSTANCE_ID" --query Status --output text 2>/dev/null || echo Pending)
        case "$status" in
            Pending | InProgress | Delayed) sleep 2 ;;
            *) break ;;
        esac
    done
    if [ "$status" != "Success" ]; then
        echo "ERROR: the command ended with status $status." >&2
        aws ssm get-command-invocation --command-id "$command_id" --instance-id "$INSTANCE_ID" --query StandardErrorContent --output text >&2
        return 1
    fi
    aws ssm get-command-invocation --command-id "$command_id" --instance-id "$INSTANCE_ID" --query StandardOutputContent --output text
}

field() {
    echo "$1" | head -n 1 | sed -n "s/.*$2=\([0-9]*\).*/\1/p"
}

echo "Checking the platform on $INSTANCE_ID."
OUTPUT=$(remote "$SAMPLE")
if [ "$(field "$OUTPUT" jobs_running)" -lt 1 ]; then
    echo "ERROR: the smoke job is not running on the instance." >&2
    exit 1
fi

echo "Starting the load: $RATE events per second for $DURATION seconds."
remote "cd $REMOTE_DIR && (docker rm -f SaasLoadProducer || true) && LOAD_RATE=$RATE LOAD_DURATION=$DURATION docker compose -f infrastructure/compose/docker-compose.yml --profile load up -d load-producer > /tmp/load-compose.log 2>&1 || { tail -n 40 /tmp/load-compose.log >&2; exit 1; }" > /dev/null

START=$(date +%s)
MAX_LAG=0
while true; do
    sleep "$INTERVAL"
    OUTPUT=$(remote "$SAMPLE")
    LAG=$(field "$OUTPUT" lag)
    echo "--- $(($(date +%s) - START)) s: $(echo "$OUTPUT" | head -n 1)"
    echo "$OUTPUT" | tail -n +2
    if [ "$LAG" -gt "$MAX_LAG" ]; then
        MAX_LAG=$LAG
    fi
    if [ "$(field "$OUTPUT" producer_running)" -eq 0 ]; then
        break
    fi
done

sleep 15
AFTER=$(field "$(remote "$SAMPLE")" lag)

echo "=== Result"
remote "docker logs SaasLoadProducer 2>&1 | tail -n 1"
echo "Maximum lag: $MAX_LAG events ($(awk -v lag="$MAX_LAG" -v rate="$RATE" 'BEGIN {printf "%.1f", lag / rate}') seconds of load)"
echo "Lag at the end of the load: $LAG events"
echo "Lag 15 seconds after the load: $AFTER events"
