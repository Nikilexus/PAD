# PAD Lab 3 — AWS deployment

Lab 3 uses base option 2 and the four add-ons. Deploy the Lab 2 reverse proxy and its two warehouse nodes to EC2 first. Then provision the Fargate variant and run the same demo there. Both variants use Amazon RDS for PostgreSQL.

## Architecture

```mermaid
flowchart LR
    Client["Client on the allowed IPv4 CIDR"]
    CI["GitHub Actions<br/>Build, test, deploy"]
    S3["S3 release bundle"]
    ECR["Elastic Container Registry"]
    LB["Application Load Balancer"]
    subgraph EC2["Base option: EC2 stack"]
        VP["Lab 2 reverse proxy<br/>TCP 8080"]
        V1["dw1<br/>loopback 9001"]
        V2["dw2<br/>loopback 9002"]
        VDB[("RDS PostgreSQL<br/>private subnets")]
        VP --> V1 & V2
        V1 & V2 --> VDB
    end
    subgraph ECS["Container add-on: Fargate stack"]
        subgraph Task["One Fargate task"]
            FP["Lab 2 reverse proxy<br/>TCP 8080"]
            F1["dw1<br/>loopback 9001"]
            F2["dw2<br/>loopback 9002"]
        end
        FDB[("RDS PostgreSQL<br/>private subnets")]
        FP --> F1 & F2
        F1 & F2 --> FDB
    end
    Client --> VP
    Client --> LB --> FP
    CI --> S3 --> EC2
    CI --> ECR --> ECS
```

Each stack has its own database. The warehouse processes share a database within each stack. The reverse proxy still rotates between the two nodes, caches employee reads, and falls back to the other warehouse when a read encounters an unavailable node. Use synthetic data for this CIDR-restricted HTTP lab. The database connections verify the RDS server certificate and hostname.

## Prerequisites

- Complete Lab 2. The implementation is in `src/web_proxy`. [Lab 2 runbook](lab2.md)
- Review the GitHub Student Developer Pack and apply through your student account. [GitHub Student Developer Pack](https://education.github.com/pack)
- Push the project to a GitHub repository. Install AWS CLI v2 and sign in to an AWS account with permission to create the resources in the template. EC2, RDS, Fargate, public addresses, and the load balancer can incur charges. [AWS CLI authentication](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-authentication.html)

## 1. Provision the EC2 stack

Run from the repository root in Bash. Set the repository, its default branch, and the IPv4 CIDR from which you will run the demo. If your AWS account already has the GitHub Actions OIDC provider, set `create_oidc=false`.

Use `OWNER@OWNER_ID/REPOSITORY@REPOSITORY_ID` for repositories with immutable OIDC subject claims, including newly created repositories. For older repositories using legacy claims, use `OWNER/REPOSITORY`. To look up the IDs, run `gh api repos/OWNER/REPOSITORY --jq '[.owner.id, .id]'`. [GitHub OIDC subject formats](https://docs.github.com/en/actions/reference/security/oidc#immutable-subject-claims)

```bash
region=eu-central-1
stack=pad-lab3-vm
compute=vm
repository=YOUR_GITHUB_OWNER@OWNER_ID/YOUR_REPOSITORY@REPOSITORY_ID
branch=main
client_cidr=YOUR_PUBLIC_IPV4/32
create_oidc=true

aws sts get-caller-identity
aws cloudformation deploy --region "$region" --stack-name "$stack" \
  --template-file deployment/aws.yml --capabilities CAPABILITY_IAM \
  --parameter-overrides \
  "Compute=$compute" "ClientCidr=$client_cidr" "GitHubRepository=$repository" \
  "DeploymentBranch=$branch" "CreateGitHubProvider=$create_oidc"
aws cloudformation describe-stacks --region "$region" --stack-name "$stack" \
  --query 'Stacks[0].Outputs' --output table
```

CloudFormation creates the network, database, secrets, compute, and deployment roles. EC2 user data installs Python and sets up three systemd services. A Systems Manager command installs the tested release from a private S3 bucket and starts the services. Only the proxy port is open to the specified CIDR. The deployment checks that both warehouse nodes answer through the proxy and restores the previous release if the checks fail.

## 2. Run CI/CD

Set these GitHub repository variables under **Settings → Secrets and variables → Actions → Variables**.

| Variable | Value |
| --- | --- |
| `PAD_AWS_REGION` | The stack's region |
| `PAD_STACK_NAME` | The stack name, initially `pad-lab3-vm` |
| `PAD_AWS_ROLE_ARN` | The `DeploymentRoleArn` stack output |

Push to the default branch or run **PAD Lab 3** from the Actions tab with the default branch selected. GitHub Actions checks the CloudFormation template, compiles the Python code, runs the existing test suite, reruns the warehouse integration tests against PostgreSQL 16, and builds and exercises the Docker image. The deployment job runs only after these checks pass on the default branch. It obtains short-lived AWS credentials using OIDC. [Configuring GitHub Actions OIDC in AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

## 3. Verify the EC2 deployment

Copy the `Endpoint` stack output and run the following commands from the allowed network. Use a fresh synthetic employee ID if you repeat the demonstration.

```bash
endpoint='COPY_ENDPOINT_OUTPUT_HERE'

curl -fsSi "$endpoint/health"
curl -fsSi "$endpoint/health"
curl -fsSi -X PUT "$endpoint/employee/" \
  -H 'Content-Type: application/json' -H 'From: lab3-demo' \
  -d '{"id":301,"name":"Demo Employee","team":"Sales"}'
curl -fsSi "$endpoint/employee/?id=301"
curl -fsSi "$endpoint/employee/?id=301"
curl -fsSi -X POST "$endpoint/employee/?id=301" \
  -H 'Content-Type: application/xml' -d '<employee><team>Operations</team></employee>'
curl -fsSi "$endpoint/update/employees/?source=lab3-demo&after=0"
```

Check the two `X-Warehouse` values, the transition from `X-Cache: MISS` to `X-Cache: HIT`, and the updated employee in the revision feed. Record the stack outputs, successful workflow run, and responses for the lab demonstration.

## 4. Provision and verify Fargate

Repeat the provisioning command with `stack=pad-lab3-fargate`, `compute=fargate`, and `create_oidc=false`. Update all three GitHub variables with the new stack values, then dispatch the workflow again. Fargate starts with zero tasks. The first successful release uploads the tested image to ECR, registers its digest for all three containers, and starts one task. The workflow checks that the new ECS revision becomes healthy. Repeat the HTTP demo using this stack's endpoint. Switch the repository variables back to the EC2 values to deploy there again.

The first ECS release has no earlier healthy release to restore. Later releases use the ECS deployment circuit breaker and fail the workflow if ECS rolls back. CloudFormation defines the initial task and service, and the delivery script manages the active image and task count. Rerun the workflow after any stack change that updates those ECS service settings. If you rotate the RDS password while demonstrating the EC2 stack, dispatch the workflow again so the systemd services fetch the current secret. Fargate containers get the current secret when their task starts.

## 5. Tear down the lab

Save any evidence and database data you need before teardown. To delete the EC2 stack, first empty its release bucket using the `ReleaseBucket` output. You can then delete each stack with `aws cloudformation delete-stack --region "$region" --stack-name "$stack"`. CloudFormation retains the account-wide GitHub OIDC provider and takes a final RDS snapshot. Remove unused snapshots separately if you no longer need them.
