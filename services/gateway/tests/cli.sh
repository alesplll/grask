#!/usr/bin/env bash
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export AWS_CONFIG_FILE="$tmp/config" AWS_SHARED_CREDENTIALS_FILE="$tmp/credentials"
cat > "$AWS_CONFIG_FILE" <<'CONFIG'
[default]
region = us-east-1
max_attempts = 1
request_checksum_calculation = when_required
response_checksum_validation = when_required
s3 =
    signature_version = s3v4
    addressing_style = path
    payload_signing_enabled = true
CONFIG
bucket="grask-cli-$(python -c 'import uuid; print(uuid.uuid4())')"
s3api() {
    aws --endpoint-url "$GRASK_E2E_ENDPOINT" s3api "$@" --bucket "$bucket"
}
printf 'grask-cli\n' > "$tmp/input"
s3api create-bucket
s3api put-object --key file --body "$tmp/input"
s3api head-object --key file
s3api get-object --key file "$tmp/output"
cmp "$tmp/input" "$tmp/output"
[[ $(s3api list-objects-v2 --query 'Contents[0].Key' --output text) == file ]]
s3api delete-object --key file
s3api delete-bucket
echo 'PASS AWS CLI s3api'
