#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

AWS_PROFILE=""
AWS_REGION="eu-central-1"
RUN_ID=""

usage() {
  cat <<EOF
Usage: $(basename "$0") --profile <aws-profile> --run-id <run-id> [--region <region>]

Terminates all EC2 instances tagged spark-fd-bench-run=<run-id>.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) AWS_PROFILE="$2"; shift 2 ;;
    --region) AWS_REGION="$2"; shift 2 ;;
    --run-id) RUN_ID="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

require_aws_profile "$AWS_PROFILE"
require_arg "run-id" "$RUN_ID"

IDS="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 describe-instances \
  --filters "Name=tag:spark-fd-bench-run,Values=${RUN_ID}" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[*].Instances[*].InstanceId' --output text)"

if [[ -z "$IDS" ]]; then
  echo "No active instances found for run-id=$RUN_ID"
  exit 0
fi

echo "Terminating instances: $IDS"
# shellcheck disable=SC2086
aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 terminate-instances --instance-ids $IDS >/dev/null
echo "Done."
