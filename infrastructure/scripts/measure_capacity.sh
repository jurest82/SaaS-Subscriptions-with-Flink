#!/bin/bash
set -euo pipefail

STACK=${DEPLOY_APP}-platform
RATE=${LOAD_RATE:-3000}
DURATION=${LOAD_DURATION:-300}
INTERVAL=${SAMPLE_INTERVAL:-30}
SCRIPTS=/opt/platform/infrastructure/scripts
SAMPLE="bash $SCRIPTS/sample_capacity.sh"
GENERATOR="bash $SCRIPTS/generator_api.sh"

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

counter() {
    echo "$1" | jq ".counters.$2"
}

pause_generator() {
    remote "$GENERATOR pause" > /dev/null 2>&1 || true
}
trap pause_generator EXIT

echo "Checking the platform on $INSTANCE_ID."
OUTPUT=$(remote "$SAMPLE")
if [ "$(field "$OUTPUT" jobs_running)" -lt 1 ]; then
    echo "ERROR: the membership job is not running on the instance." >&2
    exit 1
fi
remote "$GENERATOR status" > /dev/null

echo "Starting the generator: $RATE events per second for $DURATION seconds."
remote "$GENERATOR pause" > /dev/null
remote "$GENERATOR rate $RATE" > /dev/null
BEFORE=$(remote "$GENERATOR start")

START=$(date +%s)
MAX_LAG=0
LAG=0
while [ $(($(date +%s) - START)) -lt "$DURATION" ]; do
    sleep "$INTERVAL"
    OUTPUT=$(remote "$SAMPLE")
    LAG=$(field "$OUTPUT" lag)
    echo "--- $(($(date +%s) - START)) s: $(echo "$OUTPUT" | head -n 1)"
    echo "$OUTPUT" | tail -n +2
    if [ "$LAG" -gt "$MAX_LAG" ]; then
        MAX_LAG=$LAG
    fi
done

AFTER=$(remote "$GENERATOR pause")
ELAPSED=$(($(date +%s) - START))

sleep 15
AFTER_LAG=$(field "$(remote "$SAMPLE")" lag)

EMITTED=$(($(counter "$AFTER" emitted) - $(counter "$BEFORE" emitted)))
echo "=== Result"
echo "Generated $EMITTED events in ${ELAPSED}s: $((EMITTED / ELAPSED))/s, with $(($(counter "$AFTER" duplicates) - $(counter "$BEFORE" duplicates))) duplicates and $(($(counter "$AFTER" late) - $(counter "$BEFORE" late))) late events"
echo "Maximum lag: $MAX_LAG events ($(awk -v lag="$MAX_LAG" -v rate="$RATE" 'BEGIN {printf "%.1f", lag / rate}') seconds of load)"
echo "Lag at the end of the load: $LAG events"
echo "Lag 15 seconds after the load: $AFTER_LAG events"
