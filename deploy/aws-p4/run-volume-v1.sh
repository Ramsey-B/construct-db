#!/bin/bash
# Local controller for the disposable AWS full-volume count-summary gate.
set -euo pipefail

root_dir=$(cd "$(dirname "$0")/../.." && pwd)
tf_dir="$root_dir/deploy/aws-p4"
aws_cli=${AWS_CLI:-/opt/homebrew/bin/aws}
terraform_cli=${TERRAFORM_CLI:-terraform}
run_tmp=$(mktemp -d /tmp/json-storage-volume-v1.XXXXXX)
instance_id=$($terraform_cli -chdir="$tf_dir" output -raw instance_id)
bucket=$($terraform_cli -chdir="$tf_dir" output -raw bucket)
host_ip=$($terraform_cli -chdir="$tf_dir" output -raw instance_private_ip)
region=$($terraform_cli -chdir="$tf_dir" output -raw region)
schema_hosts=${VOLUME_V1_SCHEMA_HOSTS:-3}
field_value_extra_hosts=${VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS:-3}
service_cpus=${VOLUME_V1_SERVICE_CPUS:-2.5}
field_value_host_cpus=${VOLUME_V1_FIELD_VALUE_HOST_CPUS:-1.5}

cleanup() {
  status=$?
  trap - EXIT INT TERM
  "$aws_cli" ec2 stop-instances --region "$region" --instance-ids "$instance_id" >/dev/null 2>&1 || true
  rm -rf "$run_tmp"
  exit "$status"
}
trap cleanup EXIT INT TERM

"$aws_cli" ec2 start-instances --region "$region" --instance-ids "$instance_id" >/dev/null
"$aws_cli" ec2 wait instance-running --region "$region" --instance-ids "$instance_id"

artifact_key="qualification-artifacts/volume-v1-source-$(date -u +%Y%m%dT%H%M%SZ).tgz"
COPYFILE_DISABLE=1 tar --no-xattrs -C "$root_dir" -czf "$run_tmp/source.tgz" \
  go.mod go.sum cmd internal scripts \
  tests/lakecontract tests/schemafixture tests/architecture/integration_inventory.json
"$aws_cli" s3 cp "$run_tmp/source.tgz" "s3://${bucket}/${artifact_key}" --region "$region" --only-show-errors

for _ in $(seq 1 120); do
  ping=$($aws_cli ssm describe-instance-information --region "$region" \
    --filters "Key=InstanceIds,Values=${instance_id}" \
    --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null || true)
  [ "$ping" = Online ] && break
  sleep 5
done
test "$ping" = Online

remote="set -euo pipefail; test -f /opt/json-storage-p4/host-ready; /usr/bin/aws s3 cp s3://${bucket}/${artifact_key} /tmp/json-storage-volume-v1-source.tgz --region ${region} --only-show-errors; rm -rf /opt/json-storage-p4/source; mkdir -p /opt/json-storage-p4/source; tar -xzf /tmp/json-storage-volume-v1-source.tgz -C /opt/json-storage-p4/source; P4_BUCKET=${bucket} P4_REGION=${region} P4_HOST_IP=${host_ip} VOLUME_V1_SCHEMA_HOSTS=${schema_hosts} VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS=${field_value_extra_hosts} VOLUME_V1_SERVICE_CPUS=${service_cpus} VOLUME_V1_FIELD_VALUE_HOST_CPUS=${field_value_host_cpus} bash /opt/json-storage-p4/source/tests/lakecontract/run-aws-volume-v1-host.sh"
parameters=$(jq -cn --arg command "$remote" '{commands:[$command],executionTimeout:["50400"]}')
command_id=$($aws_cli ssm send-command --region "$region" --instance-ids "$instance_id" \
  --document-name AWS-RunShellScript --timeout-seconds 50400 --parameters "$parameters" \
  --query 'Command.CommandId' --output text)
echo "SSM_COMMAND_ID=$command_id"
while :; do
  status=$($aws_cli ssm get-command-invocation --region "$region" --command-id "$command_id" \
    --instance-id "$instance_id" --query Status --output text 2>/dev/null || true)
  case "$status" in Success|Cancelled|TimedOut|Failed|Cancelling) break ;; esac
  sleep 30
done
"$aws_cli" ssm get-command-invocation --region "$region" --command-id "$command_id" \
  --instance-id "$instance_id" --query '{Status:Status,Stdout:StandardOutputContent,Stderr:StandardErrorContent}' --output json
test "$status" = Success
