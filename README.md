# Kiro for Apache Kafka: Generating Producer and Consumer Code

> **⚠️ This is sample code for educational purposes only.**
> This project accompanies a blog post and is intended to demonstrate Kafka producer-consumer patterns with Amazon MSK and Amazon EKS. It is **not** intended for production use. Use it as a learning reference and starting point for your own implementations.

A complete producer-consumer pipeline running on Amazon MSK and Amazon EKS, built with Kiro. This is the companion repository for the blog post *Kiro for Apache Kafka: Generating Producer and Consumer Code*.

## Architecture

```
User → React Dashboard → Nginx (reverse proxy) → Flask Producer API → Amazon MSK → Python Consumer
```

| Component | Description |
|-----------|-------------|
| **Web Dashboard** | React app with Cloudscape Design System, served by Nginx |
| **Producer** | Flask REST API that publishes JSON messages to a Kafka topic |
| **Consumer** | Long-running Python process that reads from the topic and logs messages |
| **Amazon MSK Cluster** | 2-broker Kafka 3.6.0 cluster with IAM auth and TLS encryption |
| **Amazon EKS Cluster** | Kubernetes cluster running all application pods with IRSA for auth |

## Prerequisites

- AWS Command Line Interface (AWS CLI) v2 configured with appropriate credentials
- Terraform >= 1.0
- Docker (with `buildx` for multi-platform builds)
- `kubectl` configured for your EKS cluster
- An existing Amazon EKS cluster in your AWS account. If you don't have one, follow the [Amazon EKS Getting Started guide](https://docs.aws.amazon.com/eks/latest/userguide/getting-started.html) to create one. You will provide the cluster name in step 1 below (it is set via the `cluster_name` variable in `terraform.tfvars` and consumed by `terraform/main.tf`). To list existing clusters in your region, run: `aws eks list-clusters --region us-east-2`.

## Quick Start

### 1. Copy the example variables file

```bash
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

### 2. Update the variables file

Update `terraform/terraform.tfvars` with your values:

```hcl
aws_region   = "us-east-2"
cluster_name = "your-eks-cluster-name"
```

### 3. Deploy MSK infrastructure

```bash
cd terraform && terraform init && terraform apply
```

Note the outputs:
- `msk_bootstrap_brokers_iam` — broker endpoints for your apps
- `service_account_role_arn` — IAM role ARN for IRSA

### 4. Install the AWS Load Balancer Controller

```bash
./install-alb-controller.sh
```

This script downloads the [official AWS Load Balancer Controller IAM policy](https://raw.githubusercontent.com/kubernetes-sigs/aws-load-balancer-controller/main/docs/install/iam_policy.json), creates the IAM role and service account, and installs the controller via Helm.

### 5. Set the AWS Region environment variable

```bash
export AWS_REGION="us-east-2"
```

### 6. Set the Account ID environment variable

```bash
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
```

### 7. Create the Amazon Elastic Container Registry (Amazon ECR) repository

```bash
aws ecr create-repository --repository-name msk-poc --region $AWS_REGION 2>/dev/null || true
```

### 8. Authenticate to Amazon ECR

```bash
aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com
```

### 9a. Build and push the producer image

```bash
docker buildx build --platform linux/amd64 \
  -t $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/msk-poc:producer \
  -f app/producer/Dockerfile app/producer --push
```

### 9b. Build and push the consumer image

```bash
docker buildx build --platform linux/amd64 \
  -t $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/msk-poc:consumer \
  -f app/consumer/Dockerfile app/consumer --push
```

### 9c. Build and push the web image

```bash
docker buildx build --platform linux/amd64 \
  -t $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/msk-poc:web \
  -f app/web/Dockerfile app/web --push
```

### 10. Retrieve the Terraform outputs

```bash
export ROLE_ARN=$(cd terraform && terraform output -raw service_account_role_arn)
```

### 11. Deploy the service account

```bash
cd k8s && sed "s|ROLE_ARN_PLACEHOLDER|$ROLE_ARN|g" serviceaccount.yaml | kubectl apply -f -
```

### 12a. Deploy the producer

```bash
sed "s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" producer.yaml | kubectl apply -f -
```

### 12b. Deploy the consumer

```bash
sed "s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" consumer.yaml | kubectl apply -f -
```

### 12c. Deploy the web application

```bash
sed "s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" web.yaml | kubectl apply -f -
```

### 13. Verify the deployment

```bash
kubectl get pods -n msk-app
```

### 14. Port-forward the producer service

```bash
kubectl port-forward service/kafka-producer 8080:8080 -n msk-app
```

### 15. Send a test message

```bash
curl -X POST http://localhost:8080/send \
  -H "Content-Type: application/json" \
  -d '{"message": "test from quick start"}'
```

### 16. Verify the consumer received the message

```bash
kubectl logs -f deployment/kafka-consumer -n msk-app
```

You should see output like: `Received: {"message": "test from quick start", "timestamp": 1234567890.123}`

## Project Structure

```
.
├── app/
│   ├── producer/          # Flask API + Kafka producer
│   │   ├── producer.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── consumer/          # Kafka consumer process
│   │   ├── consumer.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   └── web/               # React dashboard
│       ├── src/
│       ├── nginx.conf
│       ├── Dockerfile
│       └── package.json
├── install-alb-controller.sh  # ALB controller setup script
├── k8s/                   # Kubernetes manifests
│   ├── serviceaccount.yaml
│   ├── producer.yaml
│   ├── consumer.yaml
│   └── web.yaml
├── terraform/             # MSK + IAM infrastructure
│   ├── main.tf
│   ├── iam.tf
│   ├── variables.tf
│   └── alb-controller.tf
└── blog-post.md           # Companion blog post
```

## Key Kafka Concepts Demonstrated

- **Topics & Partitions** — Messages are published to `test-topic`; partitions enable parallel consumption
- **Consumer Groups** — The consumer uses `group_id='eks-consumer-group'` for coordinated consumption
- **Offset Management** — `auto_offset_reset='earliest'` ensures no messages are missed on first run
- **IAM Authentication** — SASL/OAUTHBEARER with MSK IAM token provider (no passwords to manage)
- **Serialization** — JSON encode/decode on both sides via `value_serializer` / `value_deserializer`

## Cleanup

> **⚠️ Warning**: The following commands will permanently delete all resources, including:
> - All Kafka topics and messages in the MSK cluster
> - Amazon CloudWatch logs
> - Container images in Amazon ECR
>
> Ensure you have backed up any data you need before proceeding.

Remember to clean up resources to avoid ongoing charges:

```bash
helm uninstall aws-load-balancer-controller -n kube-system
```

```bash
kubectl delete serviceaccount aws-load-balancer-controller -n kube-system
```

```bash
kubectl delete -f k8s/ -n msk-app
```

```bash
cd terraform && terraform destroy
```

```bash
aws ecr delete-repository --repository-name msk-poc --force --region $AWS_REGION
```

## Important

> **This is sample code, for non-production usage.** You should work with your security and legal teams to meet your organizational security, regulatory and compliance requirements before deployment.

This sample code is provided as-is for educational and demonstration purposes only. It is not intended for use in production environments. AWS charges will apply when deploying the infrastructure in this project — remember to run the cleanup steps when you're done.

## Security

See [CONTRIBUTING](CONTRIBUTING.md) for more information.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
