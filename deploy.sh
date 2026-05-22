#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# Automated deployment script for MSK + EKS POC
set -euo pipefail

REGION="${AWS_REGION:-us-east-2}"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
CLUSTER_NAME="${EKS_CLUSTER_NAME:-eks-poc-cluster-1}"

echo "=== Configuration ==="
echo "Region:       $REGION"
echo "Account ID:   $ACCOUNT_ID"
echo "EKS Cluster:  $CLUSTER_NAME"
echo ""

echo "=== Deploying MSK Infrastructure ==="
cd terraform
terraform init
terraform apply -auto-approve

MSK_BROKERS=$(terraform output -raw msk_bootstrap_brokers_iam)
ROLE_ARN=$(terraform output -raw service_account_role_arn)
VPC_CIDR=$(terraform output -raw vpc_cidr)
MSK_SUBNET_CIDRS_JSON=$(terraform output -json msk_subnet_cidrs)

echo "=== Creating ECR Repository ==="
aws ecr describe-repositories --repository-names msk-poc --region "$REGION" 2>/dev/null || \
  aws ecr create-repository --repository-name msk-poc --region "$REGION"

echo "=== Building and Pushing Images ==="
aws ecr get-login-password --region "$REGION" | \
  docker login --username AWS --password-stdin "$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com"

cd ../app/producer
docker build -t "$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com/msk-poc:producer" .
docker push "$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com/msk-poc:producer"

cd ../consumer
docker build -t "$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com/msk-poc:consumer" .
docker push "$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com/msk-poc:consumer"

echo "=== Deploying to EKS ==="
aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$REGION"

cd ../../k8s

# Render the MSK egress ipBlock list for NetworkPolicy from terraform output (one entry per subnet CIDR).
MSK_TO_BLOCK=$(echo "$MSK_SUBNET_CIDRS_JSON" | python3 -c '
import json, sys
cidrs = json.load(sys.stdin)
indent = "    "
print(("\n" + indent).join([f"- ipBlock:\n{indent}    cidr: {c}" for c in cidrs]))
')

# NetworkPolicy: substitute placeholders with rendered values.
python3 - "$VPC_CIDR" "$MSK_TO_BLOCK" <<'PY' > /tmp/networkpolicy.rendered.yaml
import sys
vpc_cidr, msk_to_block = sys.argv[1], sys.argv[2]
with open('networkpolicy.yaml') as f:
    content = f.read()
content = content.replace('VPC_CIDR_PLACEHOLDER', vpc_cidr)
content = content.replace('MSK_TO_BLOCK_PLACEHOLDER', msk_to_block)
sys.stdout.write(content)
PY

# Ensure namespace exists before applying namespace-scoped resources.
kubectl get namespace msk-app >/dev/null 2>&1 || kubectl create namespace msk-app

kubectl apply -f /tmp/networkpolicy.rendered.yaml
sed "s|ROLE_ARN_PLACEHOLDER|$ROLE_ARN|g" serviceaccount.yaml | kubectl apply -f -
sed "s|BOOTSTRAP_BROKERS_PLACEHOLDER|$MSK_BROKERS|g; s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" producer.yaml | kubectl apply -f -
sed "s|BOOTSTRAP_BROKERS_PLACEHOLDER|$MSK_BROKERS|g; s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" consumer.yaml | kubectl apply -f -

echo ""
echo "=== Deployment Complete ==="
echo "MSK Brokers: $MSK_BROKERS"
echo ""
echo "Check status:   kubectl get pods -n msk-app"
echo "Producer logs:  kubectl logs -f deployment/kafka-producer -n msk-app"
echo "Consumer logs:  kubectl logs -f deployment/kafka-consumer -n msk-app"
