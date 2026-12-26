#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

AWS_PROFILE=""
AWS_REGION="eu-central-1"
S3_BUCKET=""
S3_PREFIX="spark-fd-bench"
SCALE_FACTOR=1
DATASET="order-nulls"
EMR_RELEASE="emr-7.9.0"
MASTER_TYPE="m6i.xlarge"
CORE_TYPE="r6i.2xlarge"
CORE_COUNT=2
SUBNET_ID=""
EC2_KEY_NAME=""
SERVICE_ROLE="EMR_DefaultRole"
INSTANCE_PROFILE="EMR_EC2_DefaultRole"
WAIT="false"

usage() {
  cat <<EOF
Usage: $(basename "$0") --profile <aws-profile> --s3-bucket <bucket> --subnet-id <subnet> [options]

Launches a transient AWS EMR cluster to generate TPC-DS Parquet data and validate FDs.
Clones databricks/tpcds-kit at runtime (no TPC source code is stored in this repo).

Required:
  --profile <name>           AWS CLI profile (no default)
  --s3-bucket <bucket>       S3 bucket for scripts and output data
  --subnet-id <subnet>       VPC subnet ID for EMR nodes

Options:
  --region <region>          AWS region (default: $AWS_REGION)
  --s3-prefix <prefix>       S3 key prefix (default: $S3_PREFIX)
  --scale-factor <int>       TPC-DS scale factor in GB (default: $SCALE_FACTOR)
  --dataset <type>           'standard' or 'order-nulls' (default: $DATASET)
  --emr-release <label>      EMR release label (default: $EMR_RELEASE)
  --master-type <type>       EMR master instance type (default: $MASTER_TYPE)
  --core-type <type>         EMR core instance type (default: $CORE_TYPE)
  --core-count <int>         EMR core instance count (default: $CORE_COUNT)
  --service-role <role>      EMR service role (default: $SERVICE_ROLE)
  --instance-profile <name>  EMR EC2 instance profile (default: $INSTANCE_PROFILE)
  --key-name <name>          Optional EC2 SSH key pair name
  --wait                     Wait until the EMR cluster terminates
  -h, --help                 Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) AWS_PROFILE="$2"; shift 2 ;;
    --region) AWS_REGION="$2"; shift 2 ;;
    --s3-bucket) S3_BUCKET="$2"; shift 2 ;;
    --s3-prefix) S3_PREFIX="$2"; shift 2 ;;
    --scale-factor) SCALE_FACTOR="$2"; shift 2 ;;
    --dataset) DATASET="$2"; shift 2 ;;
    --emr-release) EMR_RELEASE="$2"; shift 2 ;;
    --master-type) MASTER_TYPE="$2"; shift 2 ;;
    --core-type) CORE_TYPE="$2"; shift 2 ;;
    --core-count) CORE_COUNT="$2"; shift 2 ;;
    --subnet-id) SUBNET_ID="$2"; shift 2 ;;
    --service-role) SERVICE_ROLE="$2"; shift 2 ;;
    --instance-profile) INSTANCE_PROFILE="$2"; shift 2 ;;
    --key-name) EC2_KEY_NAME="$2"; shift 2 ;;
    --wait) WAIT="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

require_aws_profile "$AWS_PROFILE"
require_arg "s3-bucket" "$S3_BUCKET"
require_arg "subnet-id" "$SUBNET_ID"

SLUG="$(dataset_slug "$SCALE_FACTOR" "$DATASET")"
ARTIFACTS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/artifacts"
DATA_URI="s3://${S3_BUCKET}/${S3_PREFIX}/data/${SLUG}"
FDS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/fds/${SLUG}.csv"
LOGS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/emr-logs/generate-${SLUG}/"

BOOTSTRAP_TMP="$(mktemp)"
trap 'rm -f "$BOOTSTRAP_TMP"' EXIT
cat >"$BOOTSTRAP_TMP" <<EOF
#!/usr/bin/env bash
set -euxo pipefail
sudo dnf install -y git gcc make flex bison patch || sudo yum install -y git gcc make flex bison patch
sudo rm -rf /opt/tpcds-kit
sudo git clone "$TPCDS_KIT_REPO" /opt/tpcds-kit
sudo git -C /opt/tpcds-kit checkout "$TPCDS_KIT_COMMIT"
if [[ "$DATASET" == "order-nulls" ]]; then
  aws s3 cp "$ARTIFACTS_URI/dsdgen-order-nulls.patch" /tmp/dsdgen-order-nulls.patch
  sudo git -C /opt/tpcds-kit apply /tmp/dsdgen-order-nulls.patch
fi
sudo make -C /opt/tpcds-kit/tools OS=LINUX YACC="bison -y"
EOF

echo "=== Uploading EMR bootstrap and Spark jobs to $ARTIFACTS_URI ==="
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$BOOTSTRAP_TMP" "$ARTIFACTS_URI/bootstrap-dsdgen-${DATASET}.sh"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/patches/dsdgen-order-nulls.patch" "$ARTIFACTS_URI/dsdgen-order-nulls.patch"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/spark-jobs/generate_tpcds_parquet.py" "$ARTIFACTS_URI/spark-jobs/generate_tpcds_parquet.py"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/spark-jobs/validate_fds.py" "$ARTIFACTS_URI/spark-jobs/validate_fds.py"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/fds/valid_fds.csv" "$ARTIFACTS_URI/valid_fds.csv"

EC2_ATTRS="SubnetId=${SUBNET_ID},InstanceProfile=${INSTANCE_PROFILE}"
[[ -n "$EC2_KEY_NAME" ]] && EC2_ATTRS="${EC2_ATTRS},KeyName=${EC2_KEY_NAME}"

echo "=== Launching EMR cluster to generate TPC-DS ${SLUG} at ${DATA_URI} ==="
CLUSTER_ID="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr create-cluster \
  --name "tpcds-generate-${SLUG}" \
  --release-label "$EMR_RELEASE" \
  --applications Name=Spark \
  --service-role "$SERVICE_ROLE" \
  --ec2-attributes "$EC2_ATTRS" \
  --instance-groups \
    "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=${MASTER_TYPE}" \
    "InstanceGroupType=CORE,InstanceCount=${CORE_COUNT},InstanceType=${CORE_TYPE}" \
  --bootstrap-actions "Path=${ARTIFACTS_URI}/bootstrap-dsdgen-${DATASET}.sh,Name=build-dsdgen" \
  --log-uri "$LOGS_URI" \
  --auto-terminate \
  --steps "[
    {
      \"Type\": \"Spark\",
      \"Name\": \"generate-tpcds-${SLUG}\",
      \"ActionOnFailure\": \"TERMINATE_CLUSTER\",
      \"Args\": [
        \"--deploy-mode\", \"cluster\",
        \"${ARTIFACTS_URI}/spark-jobs/generate_tpcds_parquet.py\",
        \"--scale\", \"${SCALE_FACTOR}\",
        \"--output\", \"${DATA_URI}\"
      ]
    },
    {
      \"Type\": \"Spark\",
      \"Name\": \"validate-fds-${SLUG}\",
      \"ActionOnFailure\": \"TERMINATE_CLUSTER\",
      \"Args\": [
        \"--deploy-mode\", \"cluster\",
        \"${ARTIFACTS_URI}/spark-jobs/validate_fds.py\",
        \"--data\", \"${DATA_URI}\",
        \"--fds-in\", \"${ARTIFACTS_URI}/valid_fds.csv\",
        \"--fds-out\", \"${FDS_URI}\"
      ]
    }
  ]" \
  --query 'ClusterId' --output text)"

echo "EMR Cluster ID: $CLUSTER_ID"
echo "Output S3 URI:  $DATA_URI"

if [[ "$WAIT" == "true" ]]; then
  echo "Waiting for cluster $CLUSTER_ID to finish..."
  aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr wait cluster-terminated --cluster-id "$CLUSTER_ID"
  STATE="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr describe-cluster --cluster-id "$CLUSTER_ID" --query 'Cluster.Status.StateChangeReason.Code' --output text)"
  echo "Cluster terminated with reason: $STATE"
  [[ "$STATE" == "ALL_STEPS_COMPLETED" ]] || die "EMR cluster $CLUSTER_ID failed. Logs: $LOGS_URI"
fi
