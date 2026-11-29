#!/usr/bin/env bash
set -euo pipefail

stack=${1:?usage: bash deployment/deploy.sh STACK_NAME RELEASE [IMAGE_ID]}
release=${2:?release ID is required}
image_id=${3:-pad-lab3:test}
[[ "$release" =~ ^[0-9a-f]{40}-[0-9]+-[0-9]+$ ]]

outputs=$(aws cloudformation describe-stacks --stack-name "$stack" --query 'Stacks[0].Outputs' --output json)
output() {
    jq -er --arg key "$1" '.[] | select(.OutputKey == $key) | .OutputValue' <<<"$outputs"
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

deploy_vm() {
    local bucket instance document command
    bucket=$(output ReleaseBucket)
    instance=$(output InstanceId)
    document=$(output DeployDocument)
    tar -czf "$work/release.tar.gz" --exclude='__pycache__' --exclude='*.pyc' src deployment/requirements.txt
    aws s3 cp "$work/release.tar.gz" "s3://$bucket/releases/$release.tar.gz"
    command=$(aws ssm send-command --document-name "$document" --instance-ids "$instance" \
        --parameters "Release=$release" --query Command.CommandId --output text)

    for _ in {1..90}; do
        if aws ssm get-command-invocation --command-id "$command" --instance-id "$instance" \
            --output json > "$work/result.json" 2> "$work/ssm-error"; then
            case $(jq -r .Status "$work/result.json") in
                Pending|InProgress|Delayed|Cancelling) ;;
                Success) jq -r .StandardOutputContent "$work/result.json"; return 0 ;;
                *) jq -r '.Status, .StandardOutputContent, .StandardErrorContent' "$work/result.json" >&2; return 1 ;;
            esac
        elif ! grep -q InvocationDoesNotExist "$work/ssm-error"; then
            cat "$work/ssm-error" >&2
            return 1
        fi
        sleep 10
    done
    echo "SSM command $command timed out" >&2
    return 1
}

deploy_fargate() {
    local repo registry cluster service current digest task
    repo=$(output RepositoryUri)
    registry=${repo%%/*}
    cluster=$(output ClusterName)
    service=$(output ServiceName)
    aws ecr get-login-password | docker login --username AWS --password-stdin "$registry"
    docker tag "$image_id" "$repo:$release"
    docker push "$repo:$release"
    digest=$(aws ecr describe-images --repository-name "${repo#*/}" --image-ids "imageTag=$release" \
        --query 'imageDetails[0].imageDigest' --output text)
    [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]

    aws ecs describe-task-definition --task-definition "$(output TaskTemplateArn)" --query taskDefinition --output json \
        | jq --arg image "$repo@$digest" '{family, executionRoleArn, networkMode, containerDefinitions,
            requiresCompatibilities, cpu, memory, runtimePlatform}
            | with_entries(select(.value != null)) | .containerDefinitions[].image = $image' > "$work/task.json"
    task=$(aws ecs register-task-definition --cli-input-json "file://$work/task.json" \
        --query taskDefinition.taskDefinitionArn --output text)
    aws ecs update-service --cluster "$cluster" --service "$service" --task-definition "$task" \
        --desired-count 1 --query service.serviceName --output text
    aws ecs wait services-stable --cluster "$cluster" --services "$service"
    current=$(aws ecs describe-services --cluster "$cluster" --services "$service" \
        --query 'services[0].deployments[?status==`PRIMARY` && rolloutState==`COMPLETED`].taskDefinition | [0]' --output text)
    [[ "$current" == "$task" ]] || { echo "ECS did not complete release $task" >&2; return 1; }
}

case $(output Compute) in
    vm) deploy_vm ;;
    fargate) deploy_fargate ;;
    *) echo 'Unexpected stack compute mode' >&2; exit 1 ;;
esac
echo "Deployment passed its health checks at $(output Endpoint)/health"
