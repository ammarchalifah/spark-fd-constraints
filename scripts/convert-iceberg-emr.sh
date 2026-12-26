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
BUCKETS=256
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

Launches a transient AWS EMR cluster to convert TPC-DS Parquet tables in S3 into
Apache Iceberg tables partitioned by bucket(<buckets>, <customer_key>).

Required:
  --profile <name>           AWS CLI profile (no default)
  --s3-bucket <bucket>       S3 bucket containing Parquet data and target warehouse
  --subnet-id <subnet>       VPC subnet ID for EMR nodes

Options:
  --region <region>          AWS region (default: $AWS_REGION)
  --s3-prefix <prefix>       S3 key prefix (default: $S3_PREFIX)
  --scale-factor <int>       TPC-DS scale factor in GB (default: $SCALE_FACTOR)
  --dataset <type>           'standard' or 'order-nulls' (default: $DATASET)
  --buckets <int>            Iceberg bucket count (default: $BUCKETS)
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
    --buckets) BUCKETS="$2"; shift 2 ;;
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
WAREHOUSE_URI="s3://${S3_BUCKET}/${S3_PREFIX}/iceberg-${SLUG}-customer-${BUCKETS}"
LOGS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/emr-logs/convert-${SLUG}/"

echo "=== Uploading Iceberg conversion scripts to $ARTIFACTS_URI ==="
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/spark-jobs/convert_iceberg.py" "$ARTIFACTS_URI/spark-jobs/convert_iceberg.py"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/spark-jobs/run_iceberg.py" "$ARTIFACTS_URI/spark-jobs/run_iceberg.py"

EC2_ATTRS="SubnetId=${SUBNET_ID},InstanceProfile=${INSTANCE_PROFILE}"
[[ -n "$EC2_KEY_NAME" ]] && EC2_ATTRS="${EC2_ATTRS},KeyName=${EC2_KEY_NAME}"

echo "=== Launching EMR cluster to convert ${DATA_URI} -> ${WAREHOUSE_URI} ==="
CLUSTER_ID="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr create-cluster \
  --name "tpcds-iceberg-${SLUG}-b${BUCKETS}" \
  --release-label "$EMR_RELEASE" \
  --applications Name=Spark \
  --configurations '[{"Classification":"iceberg-defaults","Properties":{"iceberg.enabled":"true"}}]' \
  --service-role "$SERVICE_ROLE" \
  --ec2-attributes "$EC2_ATTRS" \
  --instance-groups \
    "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=${MASTER_TYPE}" \
    "InstanceGroupType=CORE,InstanceCount=${CORE_COUNT},InstanceType=${CORE_TYPE}" \
  --log-uri "$LOGS_URI" \
  --auto-terminate \
  --steps "[
    {
      \"Type\": \"Spark\",
      \"Name\": \"convert-iceberg-${SLUG}\",
      \"ActionOnFailure\": \"TERMINATE_CLUSTER\",
      \"Args\": [
        \"--deploy-mode\", \"cluster\",
        \"--py-files\", \"${ARTIFACTS_URI}/spark-jobs/run_iceberg.py\",
        \"--conf\", \"spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\",
        \"--conf\", \"spark.sql.catalog.ice=org.apache.iceberg.spark.SparkCatalog\",
        \"--conf\", \"spark.sql.catalog.ice.type=hadoop\",
        \"--conf\", \"spark.sql.catalog.ice.warehouse=${WAREHOUSE_URI}\",
        \"--conf\", \"spark.sql.shuffle.partitions=${BUCKETS}\",
        \"${ARTIFACTS_URI}/spark-jobs/convert_iceberg.py\",
        \"--source\", \"${DATA_URI}\",
        \"--buckets\", \"${BUCKETS}\"
      ]
    }
  ]" \
  --query 'ClusterId' --output text)"

echo "EMR Cluster ID:      $CLUSTER_ID"
echo "Iceberg Warehouse:   $WAREHOUSE_URI"

if [[ "$WAIT" == "true" ]]; then
  echo "Waiting for cluster $CLUSTER_ID to finish..."
  aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr wait cluster-terminated --cluster-id "$CLUSTER_ID"
  STATE="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" emr describe-cluster --cluster-id "$CLUSTER_ID" --query 'Cluster.Status.StateChangeReason.Code' --output text)"
  echo "Cluster terminated with reason: $STATE"
  [[ "$STATE" == "ALL_STEPS_COMPLETED" ]] || die "EMR cluster $CLUSTER_ID failed. Logs: $LOGS_URI"
fi
