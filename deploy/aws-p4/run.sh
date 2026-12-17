#!/bin/bash
set -euo pipefail

root_dir=$(cd "$(dirname "$0")/../.." && pwd)
tf_dir="$root_dir/deploy/aws-p4"
aws_cli=${AWS_CLI:-/opt/homebrew/bin/aws}
terraform_cli=${TERRAFORM_CLI:-terraform}
run_tmp=$(mktemp -d /tmp/json-storage-p4.XXXXXX)
manage_terraform=${P4_MANAGE_TERRAFORM:-0}
cleanup() {
  status=$?
  trap - EXIT INT TERM
  rm -rf "$run_tmp"
  if [ "$manage_terraform" = "1" ]; then
    "$terraform_cli" -chdir="$tf_dir" destroy -input=false -auto-approve || status=$?
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

if [ "$manage_terraform" != "0" ] && [ "$manage_terraform" != "1" ]; then
  echo "P4_MANAGE_TERRAFORM must be 0 or 1" >&2
  exit 2
fi
if [ "$manage_terraform" = "1" ]; then
  "$terraform_cli" -chdir="$tf_dir" init -input=false
  "$terraform_cli" -chdir="$tf_dir" apply -input=false -auto-approve
fi

bucket=$("$terraform_cli" -chdir="$tf_dir" output -raw bucket)
instance_id=$("$terraform_cli" -chdir="$tf_dir" output -raw instance_id)
host_ip=$("$terraform_cli" -chdir="$tf_dir" output -raw instance_private_ip)
region=$("$terraform_cli" -chdir="$tf_dir" output -raw region)
retained_warehouse=${P4_RETAINED_WAREHOUSE:-}
matching_diagnostic=${P4_MATCHING_DIAGNOSTIC:-0}
artifact_reclaim_only=${P4_ARTIFACT_RECLAIM_ONLY:-0}
fieldvalue_fv1_only=${P4_FIELDVALUE_FV1_ONLY:-0}
fieldvalue_fv2_only=${P4_FIELDVALUE_FV2_ONLY:-0}
fieldvalue_fv2_capacity_only=${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}
fieldvalue_fv2_skew_only=${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}
fieldvalue_fv3_only=${P4_FIELDVALUE_FV3_ONLY:-0}
if [ -n "$retained_warehouse" ] && [[ ! "$retained_warehouse" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "P4_RETAINED_WAREHOUSE must contain only letters, digits, and underscores" >&2
  exit 2
fi
if [ "$matching_diagnostic" != "0" ] && [ "$matching_diagnostic" != "1" ]; then
  echo "P4_MATCHING_DIAGNOSTIC must be 0 or 1" >&2
  exit 2
fi
if [ "$artifact_reclaim_only" != "0" ] && [ "$artifact_reclaim_only" != "1" ]; then
  echo "P4_ARTIFACT_RECLAIM_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$fieldvalue_fv1_only" != "0" ] && [ "$fieldvalue_fv1_only" != "1" ]; then
  echo "P4_FIELDVALUE_FV1_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$fieldvalue_fv2_only" != "0" ] && [ "$fieldvalue_fv2_only" != "1" ]; then
  echo "P4_FIELDVALUE_FV2_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$fieldvalue_fv2_capacity_only" != "0" ] && [ "$fieldvalue_fv2_capacity_only" != "1" ]; then
  echo "P4_FIELDVALUE_FV2_CAPACITY_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$fieldvalue_fv2_skew_only" != "0" ] && [ "$fieldvalue_fv2_skew_only" != "1" ]; then
  echo "P4_FIELDVALUE_FV2_SKEW_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$fieldvalue_fv3_only" != "0" ] && [ "$fieldvalue_fv3_only" != "1" ]; then
  echo "P4_FIELDVALUE_FV3_ONLY must be 0 or 1" >&2
  exit 2
fi
if { [ "$artifact_reclaim_only" = "1" ] || [ "$fieldvalue_fv1_only" = "1" ] || [ "$fieldvalue_fv2_only" = "1" ] || [ "$fieldvalue_fv2_capacity_only" = "1" ] || [ "$fieldvalue_fv2_skew_only" = "1" ] || [ "$fieldvalue_fv3_only" = "1" ]; } && { [ -n "$retained_warehouse" ] || [ "$matching_diagnostic" = "1" ]; }; then
  echo "targeted modes cannot be combined with retained or diagnostic modes" >&2
  exit 2
fi
if [ $((artifact_reclaim_only + fieldvalue_fv1_only + fieldvalue_fv2_only + fieldvalue_fv2_capacity_only + fieldvalue_fv2_skew_only + fieldvalue_fv3_only)) -gt 1 ]; then
  echo "targeted modes are mutually exclusive" >&2
  exit 2
fi
artifact_key="qualification-artifacts/source-$(date -u +%Y%m%dT%H%M%SZ).tgz"

COPYFILE_DISABLE=1 tar --no-xattrs -C "$root_dir" -czf "$run_tmp/source.tgz" \
  go.mod go.sum \
  internal/lakemaintenance internal/lakerecords internal/backgroundwork \
  internal/fieldvalue internal/records \
  internal/jsonprofile internal/schemacatalog internal/schemapg internal/metanav \
  internal/metasemantic internal/embeddingwire internal/queryspec \
  internal/collectionapi internal/modelwire \
  tests/lakecontract tests/schemafixture tests/architecture/integration_inventory.json

"$aws_cli" s3 cp "$run_tmp/source.tgz" "s3://${bucket}/${artifact_key}" --region "$region" --only-show-errors

for _ in $(seq 1 60); do
  ping=$($aws_cli ssm describe-instance-information --region "$region" \
    --filters "Key=InstanceIds,Values=${instance_id}" \
    --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null || true)
  if [ "$ping" = "Online" ]; then
    break
  fi
  sleep 5
done

remote="set -euo pipefail; for attempt in \$(seq 1 60); do if test -f /opt/json-storage-p4/host-ready && docker info >/dev/null 2>&1; then break; fi; sleep 5; done; test -f /opt/json-storage-p4/host-ready; docker info >/dev/null; /usr/bin/aws s3 cp s3://${bucket}/${artifact_key} /tmp/json-storage-p4-source.tgz --region ${region} --only-show-errors; rm -rf /opt/json-storage-p4/source; mkdir -p /opt/json-storage-p4/source; tar -xzf /tmp/json-storage-p4-source.tgz -C /opt/json-storage-p4/source; P4_BUCKET=${bucket} P4_REGION=${region} P4_HOST_IP=${host_ip} P4_RETAINED_WAREHOUSE=${retained_warehouse} P4_MATCHING_DIAGNOSTIC=${matching_diagnostic} P4_ARTIFACT_RECLAIM_ONLY=${artifact_reclaim_only} P4_FIELDVALUE_FV1_ONLY=${fieldvalue_fv1_only} P4_FIELDVALUE_FV2_ONLY=${fieldvalue_fv2_only} P4_FIELDVALUE_FV2_CAPACITY_ONLY=${fieldvalue_fv2_capacity_only} P4_FIELDVALUE_FV2_SKEW_ONLY=${fieldvalue_fv2_skew_only} P4_FIELDVALUE_FV3_ONLY=${fieldvalue_fv3_only} bash /opt/json-storage-p4/source/tests/lakecontract/run-aws-p4-host.sh"
parameters=$(jq -cn --arg command "$remote" '{commands:[$command]}')
command_id=$($aws_cli ssm send-command --region "$region" \
  --instance-ids "$instance_id" \
  --document-name AWS-RunShellScript \
  --timeout-seconds 7200 \
  --parameters "$parameters" \
  --query 'Command.CommandId' --output text)

echo "SSM_COMMAND_ID=$command_id"
while true; do
  status=$($aws_cli ssm get-command-invocation --region "$region" \
    --command-id "$command_id" --instance-id "$instance_id" \
    --query Status --output text 2>/dev/null || true)
  case "$status" in
    Success|Cancelled|TimedOut|Failed|Cancelling) break ;;
  esac
  sleep 15
done

"$aws_cli" ssm get-command-invocation --region "$region" \
  --command-id "$command_id" --instance-id "$instance_id" \
  --query '{Status:Status,Stdout:StandardOutputContent,Stderr:StandardErrorContent}' --output json
result_key=$($aws_cli s3api list-objects-v2 --region "$region" --bucket "$bucket" \
  --prefix qualification-results/ --query 'sort_by(Contents,&LastModified)[-1].Key' --output text)
if [ "$result_key" != "None" ] && [ -n "$result_key" ]; then
  "$aws_cli" s3 cp "s3://${bucket}/${result_key}" "$run_tmp/result.log" --region "$region" --only-show-errors
  echo "P4_RESULT_LOG=${result_key}"
  if [ -n "${P4_RESULT_OUTPUT:-}" ]; then
    mkdir -p "$(dirname "$P4_RESULT_OUTPUT")"
    cp "$run_tmp/result.log" "$P4_RESULT_OUTPUT"
    echo "P4_RESULT_OUTPUT=${P4_RESULT_OUTPUT}"
  fi
  tail -200 "$run_tmp/result.log"
fi
test "$status" = "Success"
