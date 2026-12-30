#!/usr/bin/env bash
set -euo pipefail
umask 077
tests=services/gateway/tests
export COMPOSE_PROJECT_NAME="grask-e2e-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"
export COMPOSE_FILE="docker-compose.yml:$tests/compose.yml" COMPOSE_PROFILES=services
export PYTHONPATH=. PYTHONUNBUFFERED=1
unset PYTHONOPTIMIZE GATEWAY_KEYS AWS_PROFILE AWS_SESSION_TOKEN
logs=${E2E_LOG_DIR:-$(mktemp -d)}
mkdir -p "$logs"
echo "E2E logs: $logs"
exec > >(tee "$logs/run.log") 2>&1
envdir=$(mktemp -d)
cleanup() {
    status=$?
    if (( status )); then
        docker compose logs --no-color > "$logs/compose.log" 2>&1 || true
    fi
    docker compose down -t 3 -v --remove-orphans --rmi local || status=1
    rm -rf "$envdir"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
python3 -m venv "$envdir"
source "$envdir/bin/activate"
python -m pip install -q -r "$tests/requirements.txt"
read -r AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY < <(python - <<'PY'
import json
from pathlib import Path
keys = json.loads(Path(".gateway.env").read_text().split("=", 1)[1].strip().strip("'"))
admin = next(key for key in keys if key["admin"])
print(admin["id"], admin["secret"])
PY
)
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
COMPOSE_PARALLEL_LIMIT=2 docker compose build
for first in deny allow; do
    echo "Cold start: $first"
    docker compose up -d --no-build
    GRASK_E2E_ENDPOINT="http://$(docker compose port gateway 8080)"
    GRASK_E2E_USERS=$(docker compose port users 50054)
    GRASK_E2E_AUTH=$(docker compose port auth 50050)
    METADATA_GRPC_ADDR=$(docker compose port metadata 50052)
    QUOTA_GRPC_ADDR=$(docker compose port quota 50055)
    export GRASK_E2E_ENDPOINT GRASK_E2E_USERS GRASK_E2E_AUTH METADATA_GRPC_ADDR QUOTA_GRPC_ADDR
    go run ./services/gateway/cmd/smoke -gateway "$GRASK_E2E_ENDPOINT" -metadata "$METADATA_GRPC_ADDR" | tee "$logs/smoke-$first.log"
    bucket=$(awk '/^Smoke bucket:/ {print $3}' "$logs/smoke-$first.log")
    if [[ $first == deny ]]; then
        python "$tests/s3.py" "$bucket"
        docker compose down -t 3 -v
    else
        python "$tests/s3.py" "$bucket" --allow-first
    fi
done
go test -count=1 -v ./services/gateway/tests/sdk
bash "$tests/cli.sh"
python "$tests/identity.py" "$bucket"
python "$tests/upload_quota.py"
docker compose stats --no-stream > "$logs/stats.txt"
python "$tests/failures.py"
python "$tests/quota_recovery.py"
