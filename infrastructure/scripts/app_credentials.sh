#!/bin/bash
set -euo pipefail

STACK=${DEPLOY_APP}-platform

cd "$(git rev-parse --show-toplevel)"
FILE=${1:-.envs/app.env}

if [ ! -f "$FILE" ]; then
    echo "ERROR: $FILE does not exist. Copy .envs/app.env.example and set the values." >&2
    exit 1
fi

value() {
    grep -E "^$1=" "$FILE" | tail -n 1 | cut -d= -f2-
}

for NAME in APP_USER APP_PASSWORD APP_SECRET; do
    if [ -z "$(value "$NAME")" ]; then
        echo "ERROR: $NAME is empty in $FILE." >&2
        exit 1
    fi
done

if [ "$(value APP_USER)" = demo ] && [ "$(value APP_PASSWORD)" = demo ]; then
    echo "ERROR: the demo credentials cannot go to a public URL." >&2
    exit 1
fi

for NAME in APP_USER APP_PASSWORD APP_SECRET; do
    aws ssm put-parameter --name "/$STACK/app/$NAME" --type SecureString --value "$(value "$NAME")" --overwrite > /dev/null
    echo "Stored /$STACK/app/$NAME"
done

aws ssm put-parameter --name "/$STACK/app/COOKIE_SECURE" --type SecureString --value 1 --overwrite > /dev/null
echo "Stored /$STACK/app/COOKIE_SECURE"
