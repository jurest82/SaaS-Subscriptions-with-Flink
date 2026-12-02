#!/bin/bash
set -euo pipefail

STACK=${DEPLOY_APP}-platform
PATHS=(
    infrastructure/backend
    infrastructure/compose
    infrastructure/flink
    infrastructure/python
    infrastructure/scripts
    src
)
PACKAGE=/tmp/platform.tar.gz
REMOTE_DIR=/opt/platform

cd "$(git rev-parse --show-toplevel)"

if [ -n "$(git status --porcelain -- "${PATHS[@]}")" ]; then
    echo "ERROR: commit your changes first, the package is built from HEAD." >&2
    exit 1
fi

BUCKET=$(aws ssm get-parameter --name "/$STACK/CodeBucketName" --query Parameter.Value --output text)
INSTANCE_ID=$(aws ssm get-parameter --name "/$STACK/InstanceId" --query Parameter.Value --output text)

echo "1/3: Packaging the code from HEAD."
git archive --format=tar.gz -o "$PACKAGE" HEAD "${PATHS[@]}"

echo "2/3: Uploading the package to s3://$BUCKET."
aws s3 cp "$PACKAGE" "s3://$BUCKET/platform.tar.gz"

CREDENTIALS=$(cat <<'EOS'
mkdir -p .envs
aws ssm get-parameters-by-path --path "/$STACK/app" --with-decryption --query 'Parameters[].[Name,Value]' --output text | awk -F'\t' '{n = split($1, p, "/"); print p[n] "=" $2}' > .envs/app.env
chmod 600 .envs/app.env
grep -q '^APP_PASSWORD=.' .envs/app.env || { echo "ERROR: the credentials are not in SSM, run infrastructure/scripts/app_credentials.sh first."; exit 1; }
EOS
)

echo "3/3: Starting the platform on $INSTANCE_ID."
PARAMETERS=$(jq -n \
    --arg dir "$REMOTE_DIR" \
    --arg bucket "$BUCKET" \
    --arg region "$AWS_DEFAULT_REGION" \
    --arg stack "$STACK" \
    --arg credentials "$CREDENTIALS" \
    '{commands: [
        "set -e",
        "export AWS_DEFAULT_REGION=\($region)",
        "export STACK=\($stack)",
        "mkdir -p \($dir)",
        "cd \($dir)",
        "aws s3 cp s3://\($bucket)/platform.tar.gz .",
        "tar xzf platform.tar.gz",
        $credentials,
        "docker compose -f infrastructure/compose/docker-compose.yml up -d --build > /tmp/platform-compose.log 2>&1 || { tail -n 40 /tmp/platform-compose.log; exit 1; }",
        "docker restart SaasBackend SaasVerifier",
        "docker ps"
    ]}')
COMMAND_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name AWS-RunShellScript \
    --timeout-seconds 3600 \
    --parameters "$PARAMETERS" \
    --query Command.CommandId --output text)

while true; do
    STATUS=$(aws ssm get-command-invocation --command-id "$COMMAND_ID" --instance-id "$INSTANCE_ID" --query Status --output text 2>/dev/null || echo Pending)
    case "$STATUS" in
        Pending | InProgress | Delayed) printf '.'; sleep 10 ;;
        *) break ;;
    esac
done
echo

aws ssm get-command-invocation --command-id "$COMMAND_ID" --instance-id "$INSTANCE_ID" --query StandardOutputContent --output text | tail -n 20
if [ "$STATUS" != "Success" ]; then
    echo "ERROR: the command ended with status $STATUS." >&2
    aws ssm get-command-invocation --command-id "$COMMAND_ID" --instance-id "$INSTANCE_ID" --query StandardErrorContent --output text | tail -n 30 >&2
    exit 1
fi
