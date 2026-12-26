#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

AWS_PROFILE=""
AWS_REGION="eu-central-1"
S3_BUCKET=""
S3_PREFIX="spark-fd-bench"
SCALE_FACTOR=1
DATASET="order-nulls"
FORMAT="both"          # parquet | iceberg | both
SUITES="both"          # tpcds | custom | both
BUCKETS=256
DRIVER_TYPE="r6i.2xlarge"
WORKER_TYPE="r6id.4xlarge"
WORKER_COUNT=4
DRIVER_MEM="44g"
EXEC_MEM="32g"
EXEC_CORES=5
SUBNET_ID=""
SECURITY_GROUP_ID=""
IAM_INSTANCE_PROFILE=""
AMI_ID=""
KEY_NAME=""
OUTPUT_DIR="./results"
ONLY_QUERIES=""
KEEP_CLUSTER="false"
MAX_HOURS=12
ROOT_VOLUME_GB=100

usage() {
  cat <<EOF
Usage: $(basename "$0") --profile <aws-profile> --s3-bucket <bucket> --subnet-id <subnet> \\
       --security-group-id <sg> --iam-instance-profile <profile> [options]

Launches a standalone Spark EC2 cluster (1 driver + N workers) using the custom Spark PR
build uploaded by build-spark.sh, runs TPC-DS and/or custom reporting queries, downloads
results locally, and terminates the cluster on exit.

Required:
  --profile <name>               AWS CLI profile (no default)
  --s3-bucket <bucket>           S3 bucket holding artifacts and datasets
  --subnet-id <subnet>           VPC subnet ID (single AZ recommended)
  --security-group-id <sg>       Security group allowing intra-SG traffic (ports 7077, 8080, ephemeral)
  --iam-instance-profile <name>  EC2 IAM instance profile with S3 read/write on --s3-bucket

Options:
  --region <region>              AWS region (default: $AWS_REGION)
  --s3-prefix <prefix>           S3 key prefix (default: $S3_PREFIX)
  --scale-factor <int>           TPC-DS scale factor (default: $SCALE_FACTOR)
  --dataset <type>               'standard' or 'order-nulls' (default: $DATASET)
  --format <fmt>                 'parquet', 'iceberg', or 'both' (default: $FORMAT)
  --suites <suite>               'tpcds', 'custom', or 'both' (default: $SUITES)
  --buckets <int>                Iceberg bucket count / shuffle partitions (default: $BUCKETS)
  --driver-type <type>           Driver EC2 instance type (default: $DRIVER_TYPE)
  --worker-type <type>           Worker EC2 instance type (default: $WORKER_TYPE)
  --worker-count <int>           Number of worker EC2 instances (default: $WORKER_COUNT)
  --driver-mem <size>            Spark driver memory (default: $DRIVER_MEM)
  --exec-mem <size>              Spark executor memory (default: $EXEC_MEM)
  --exec-cores <int>             Spark executor cores (default: $EXEC_CORES)
  --only-queries <csv>           Optional comma-separated query filter (e.g. q4,q74,d3,m2)
  --ami-id <ami>                 Ubuntu 24.04 AMI ID (default: latest via SSM)
  --key-name <name>              Optional EC2 SSH key pair name
  --output-dir <dir>             Local directory to download results (default: $OUTPUT_DIR)
  --max-hours <int>              Instances terminate themselves after this time (default: $MAX_HOURS)
  --root-volume-gb <int>         Root volume size (default: $ROOT_VOLUME_GB)
  --keep-cluster                 Do not terminate EC2 instances on exit
  -h, --help                     Show this help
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
    --format) FORMAT="$2"; shift 2 ;;
    --suites) SUITES="$2"; shift 2 ;;
    --buckets) BUCKETS="$2"; shift 2 ;;
    --driver-type) DRIVER_TYPE="$2"; shift 2 ;;
    --worker-type) WORKER_TYPE="$2"; shift 2 ;;
    --worker-count) WORKER_COUNT="$2"; shift 2 ;;
    --driver-mem) DRIVER_MEM="$2"; shift 2 ;;
    --exec-mem) EXEC_MEM="$2"; shift 2 ;;
    --exec-cores) EXEC_CORES="$2"; shift 2 ;;
    --only-queries) ONLY_QUERIES="$2"; shift 2 ;;
    --subnet-id) SUBNET_ID="$2"; shift 2 ;;
    --security-group-id) SECURITY_GROUP_ID="$2"; shift 2 ;;
    --iam-instance-profile) IAM_INSTANCE_PROFILE="$2"; shift 2 ;;
    --ami-id) AMI_ID="$2"; shift 2 ;;
    --key-name) KEY_NAME="$2"; shift 2 ;;
    --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
    --max-hours) MAX_HOURS="$2"; shift 2 ;;
    --root-volume-gb) ROOT_VOLUME_GB="$2"; shift 2 ;;
    --keep-cluster) KEEP_CLUSTER="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

require_aws_profile "$AWS_PROFILE"
require_arg "s3-bucket" "$S3_BUCKET"
require_arg "subnet-id" "$SUBNET_ID"
require_arg "security-group-id" "$SECURITY_GROUP_ID"
require_arg "iam-instance-profile" "$IAM_INSTANCE_PROFILE"

SLUG="$(dataset_slug "$SCALE_FACTOR" "$DATASET")"
RUN_ID="run-$(date -u +%Y%m%d-%H%M%S)"
ARTIFACTS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/artifacts"
DATA_URI="s3://${S3_BUCKET}/${S3_PREFIX}/data/${SLUG}"
WAREHOUSE_URI="s3://${S3_BUCKET}/${S3_PREFIX}/iceberg-${SLUG}-customer-${BUCKETS}"
FDS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/fds/${SLUG}.csv"
RESULTS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/results/${SLUG}/${RUN_ID}"

if [[ -z "$AMI_ID" ]]; then
  AMI_ID="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ssm get-parameter \
    --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
    --query 'Parameter.Value' --output text)"
fi

ALL_INSTANCE_IDS=()
cleanup() {
  if [[ "$KEEP_CLUSTER" == "true" || ${#ALL_INSTANCE_IDS[@]} -eq 0 ]]; then
    return
  fi
  echo "=== Terminating benchmark EC2 instances: ${ALL_INSTANCE_IDS[*]} ==="
  aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 terminate-instances --instance-ids "${ALL_INSTANCE_IDS[@]}" >/dev/null || true
}
trap cleanup EXIT

KEY_ARGS=()
[[ -n "$KEY_NAME" ]] && KEY_ARGS=(--key-name "$KEY_NAME")

DRIVER_UD="$(mktemp)"
WORKER_UD="$(mktemp)"
trap 'rm -f "$DRIVER_UD" "$WORKER_UD"; cleanup' EXIT

cat >"$DRIVER_UD" <<EOF
#!/usr/bin/env bash
shutdown -h +$((MAX_HOURS * 60))
set -euxo pipefail
exec > >(tee /var/log/spark-fd-driver.log) 2>&1
trap 'rc=\$?; aws s3 cp /var/log/spark-fd-driver.log "${RESULTS_URI}/driver.log" || true; [ \$rc -eq 0 ] || echo "rc=\$rc" | aws s3 cp - "${RESULTS_URI}/FAILED"' EXIT

apt-get update -y
apt-get install -y openjdk-21-jdk-headless python3 curl unzip
curl -sSf https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip -o /tmp/awscli.zip
unzip -q /tmp/awscli.zip -d /tmp && /tmp/aws/install

mkdir -p /opt/spark-fd /opt/tpcds-bench/queries
aws s3 cp "${ARTIFACTS_URI}/spark-fd.tgz" /tmp/spark-fd.tgz
tar -xzf /tmp/spark-fd.tgz -C /opt/spark-fd --strip-components=1
export SPARK_HOME=/opt/spark-fd
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PATH="\$SPARK_HOME/bin:\$PATH"

aws s3 cp "${ARTIFACTS_URI}/iceberg-spark-runtime.jar" /opt/tpcds-bench/iceberg-spark-runtime.jar
aws s3 cp "${ARTIFACTS_URI}/fd-parquet-catalog.jar" /opt/tpcds-bench/fd-parquet-catalog.jar
aws s3 cp "${ARTIFACTS_URI}/fd-iceberg-catalog.jar" /opt/tpcds-bench/fd-iceberg-catalog.jar
aws s3 cp "${FDS_URI}" /opt/tpcds-bench/valid_fds.csv
aws s3 sync "${ARTIFACTS_URI}/spark-jobs" /opt/tpcds-bench/spark-jobs

if [[ "${SUITES}" == "tpcds" || "${SUITES}" == "both" ]]; then
  aws s3 cp "${ARTIFACTS_URI}/tpcds-queries.tgz" /tmp/tpcds-queries.tgz
  tar -xzf /tmp/tpcds-queries.tgz -C /opt/tpcds-bench/queries
fi
if [[ "${SUITES}" == "custom" || "${SUITES}" == "both" ]]; then
  aws s3 sync "${ARTIFACTS_URI}/queries-custom" /opt/tpcds-bench/queries
fi

MASTER_IP="\$(hostname -I | awk '{print \$1}')"
"\$SPARK_HOME/sbin/start-master.sh" -h "\$MASTER_IP" -p 7077
MASTER_URL="spark://\${MASTER_IP}:7077"

COMMON_CONFS=(
  --master "\$MASTER_URL"
  --driver-memory "${DRIVER_MEM}"
  --executor-memory "${EXEC_MEM}"
  --executor-cores "${EXEC_CORES}"
  --conf spark.log.level=WARN
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
  --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
  --conf spark.hadoop.fs.s3a.fast.upload=true
  --conf spark.hadoop.fs.s3a.connection.maximum=500
  --conf spark.sql.shuffle.partitions="${BUCKETS}"
  --conf spark.sql.files.maxPartitionBytes=256m
  --conf spark.sql.broadcastTimeout=3600
  --conf spark.sql.debug.maxToStringFields=10000
  --conf spark.driver.maxResultSize=16g
  --conf spark.network.timeout=600s
  --conf spark.executor.heartbeatInterval=60s
  --conf spark.sql.catalog.tpcds=io.github.ammarchalifah.sparkfd.FdParquetCatalog
  --conf "spark.sql.catalog.tpcds.basePath=${DATA_URI}"
  --conf "spark.sql.catalog.tpcds.fdCsvPath=/opt/tpcds-bench/valid_fds.csv"
  --conf spark.sql.defaultCatalog=tpcds
  --conf spark.sql.sources.useV1SourceList=
)

ONLY_ARGS=()
[[ -n "${ONLY_QUERIES}" ]] && ONLY_ARGS=(--only-queries "${ONLY_QUERIES}")

if [[ "${FORMAT}" == "parquet" || "${FORMAT}" == "both" ]]; then
  "\$SPARK_HOME/bin/spark-submit" "\${COMMON_CONFS[@]}" \
    --jars /opt/tpcds-bench/fd-parquet-catalog.jar \
    /opt/tpcds-bench/spark-jobs/run_parquet.py \
    --queries-dir /opt/tpcds-bench/queries \
    --results-dir /opt/tpcds-bench/results-parquet \
    --s3-results "${RESULTS_URI}/parquet" \
    --min-executors "${WORKER_COUNT}" \
    "\${ONLY_ARGS[@]}"
fi

if [[ "${FORMAT}" == "iceberg" || "${FORMAT}" == "both" ]]; then
  "\$SPARK_HOME/bin/spark-submit" "\${COMMON_CONFS[@]}" \
    --jars /opt/tpcds-bench/fd-parquet-catalog.jar,/opt/tpcds-bench/iceberg-spark-runtime.jar,/opt/tpcds-bench/fd-iceberg-catalog.jar \
    --driver-class-path /opt/tpcds-bench/iceberg-spark-runtime.jar:/opt/tpcds-bench/fd-iceberg-catalog.jar \
    --conf spark.sql.catalog.ice=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.ice.type=hadoop \
    --conf "spark.sql.catalog.ice.warehouse=${WAREHOUSE_URI}" \
    --conf spark.sql.catalog.icefd=io.github.ammarchalifah.sparkfd.FdIcebergCatalog \
    --conf spark.sql.catalog.icefd.type=hadoop \
    --conf "spark.sql.catalog.icefd.warehouse=${WAREHOUSE_URI}" \
    --conf "spark.sql.catalog.icefd.fdCsvPath=/opt/tpcds-bench/valid_fds.csv" \
    /opt/tpcds-bench/spark-jobs/run_iceberg.py \
    --queries-dir /opt/tpcds-bench/queries \
    --results-dir /opt/tpcds-bench/results-iceberg \
    --s3-results "${RESULTS_URI}/iceberg" \
    --min-executors "${WORKER_COUNT}" \
    --parquet-source "${DATA_URI}" \
    --buckets "${BUCKETS}" \
    "\${ONLY_ARGS[@]}"
fi

echo ok | aws s3 cp - "${RESULTS_URI}/ALL_DONE"
EOF

echo "=== Launching Spark driver (${DRIVER_TYPE}) for run ${RUN_ID} ==="
DRIVER_ID="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 run-instances \
  --image-id "$AMI_ID" \
  --instance-type "$DRIVER_TYPE" \
  --subnet-id "$SUBNET_ID" \
  --security-group-ids "$SECURITY_GROUP_ID" \
  --iam-instance-profile "Name=${IAM_INSTANCE_PROFILE}" \
  --instance-initiated-shutdown-behavior terminate \
  --block-device-mappings "DeviceName=/dev/sda1,Ebs={VolumeSize=${ROOT_VOLUME_GB},VolumeType=gp3,DeleteOnTermination=true}" \
  --user-data "file://${DRIVER_UD}" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=spark-fd-driver-${RUN_ID}},{Key=spark-fd-bench-run,Value=${RUN_ID}}]" \
  ${KEY_ARGS[@]+"${KEY_ARGS[@]}"} \
  --query 'Instances[0].InstanceId' --output text)"
ALL_INSTANCE_IDS+=("$DRIVER_ID")

aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 wait instance-running --instance-ids "$DRIVER_ID"
DRIVER_IP="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 describe-instances \
  --instance-ids "$DRIVER_ID" \
  --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)"
echo "Driver running: $DRIVER_ID ($DRIVER_IP)"

cat >"$WORKER_UD" <<EOF
#!/usr/bin/env bash
shutdown -h +$((MAX_HOURS * 60))
set -euxo pipefail
apt-get update -y
apt-get install -y openjdk-21-jdk-headless python3 curl unzip
curl -sSf https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip -o /tmp/awscli.zip
unzip -q /tmp/awscli.zip -d /tmp && /tmp/aws/install
mkdir -p /opt/spark-fd
aws s3 cp "${ARTIFACTS_URI}/spark-fd.tgz" /tmp/spark-fd.tgz
tar -xzf /tmp/spark-fd.tgz -C /opt/spark-fd --strip-components=1
export SPARK_HOME=/opt/spark-fd
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
mkdir -p /opt/spark-local
NVME="\$(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print \$1; exit}')"
if [[ -n "\$NVME" ]]; then
  mkfs.ext4 -q "\$NVME"
  mount "\$NVME" /opt/spark-local
fi
export SPARK_LOCAL_DIRS=/opt/spark-local SPARK_WORKER_DIR=/opt/spark-local
"\$SPARK_HOME/sbin/start-worker.sh" "spark://${DRIVER_IP}:7077"
EOF

echo "=== Launching ${WORKER_COUNT} Spark worker(s) (${WORKER_TYPE}) ==="
WORKER_IDS_RAW="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 run-instances \
  --image-id "$AMI_ID" \
  --instance-type "$WORKER_TYPE" \
  --count "$WORKER_COUNT" \
  --subnet-id "$SUBNET_ID" \
  --security-group-ids "$SECURITY_GROUP_ID" \
  --iam-instance-profile "Name=${IAM_INSTANCE_PROFILE}" \
  --instance-initiated-shutdown-behavior terminate \
  --block-device-mappings "DeviceName=/dev/sda1,Ebs={VolumeSize=${ROOT_VOLUME_GB},VolumeType=gp3,DeleteOnTermination=true}" \
  --user-data "file://${WORKER_UD}" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=spark-fd-worker-${RUN_ID}},{Key=spark-fd-bench-run,Value=${RUN_ID}}]" \
  ${KEY_ARGS[@]+"${KEY_ARGS[@]}"} \
  --query 'Instances[*].InstanceId' --output text)"
read -r -a WORKER_IDS <<<"$WORKER_IDS_RAW"
ALL_INSTANCE_IDS+=("${WORKER_IDS[@]}")
echo "Workers launched: ${WORKER_IDS[*]}"
echo "Results S3 URI:   $RESULTS_URI"

echo "=== Polling S3 for ALL_DONE or FAILED ==="
while true; do
  if aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 ls "${RESULTS_URI}/ALL_DONE" >/dev/null 2>&1; then
    echo "Benchmark completed successfully."
    break
  fi
  if aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 ls "${RESULTS_URI}/FAILED" >/dev/null 2>&1; then
    die "Benchmark failed. See ${RESULTS_URI}/driver.log"
  fi
  DRIVER_STATE="$(aws_cmd "$AWS_PROFILE" "$AWS_REGION" ec2 describe-instances --instance-ids "$DRIVER_ID" \
    --query 'Reservations[0].Instances[0].State.Name' --output text 2>/dev/null || true)"
  case "$DRIVER_STATE" in
    shutting-down|terminated|stopping|stopped) die "Driver $DRIVER_ID is $DRIVER_STATE before the benchmark finished." ;;
  esac
  sleep 30
done

LOCAL_OUT="${OUTPUT_DIR}/${SLUG}/${RUN_ID}"
mkdir -p "$LOCAL_OUT"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 sync "$RESULTS_URI" "$LOCAL_OUT"
echo "Results downloaded to: $LOCAL_OUT"
