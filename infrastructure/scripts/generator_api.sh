#!/bin/bash
set -euo pipefail

call() {
    docker exec SaasGenerator python -c "
import sys, urllib.request
body = sys.argv[3].encode() if len(sys.argv) > 3 else None
request = urllib.request.Request('http://localhost:8090' + sys.argv[2], data=body, method=sys.argv[1])
print(urllib.request.urlopen(request, timeout=60).read().decode())
" "$@"
}

case "${1:-}" in
    status) call GET /status ;;
    start) call POST /start ;;
    pause) call POST /pause ;;
    rate) call POST /rate "{\"rate\": $2}" ;;
    *)
        echo "usage: generator_api.sh status | start | pause | rate <events per second>" >&2
        exit 1
        ;;
esac
