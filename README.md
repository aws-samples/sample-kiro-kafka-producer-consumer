# Kiro for Apache Kafka: Generating Producer and Consumer Code

> **⚠️ This is sample code for educational purposes only.**
> This project accompanies a blog post and is intended to demonstrate Kafka producer-consumer patterns with Amazon MSK and Amazon EKS. It is **not** intended for production use. Use it as a learning reference and starting point for your own implementations.

A complete producer-consumer pipeline running on Amazon MSK and Amazon EKS, built with [Kiro](https://kiro.dev). This is the companion repository for the blog post *Kiro for Apache Kafka: Generating Producer and Consumer Code*.

## Architecture

```
User → React Dashboard → Nginx (reverse proxy) → Flask Producer API → Amazon MSK → Python Consumer
```

| Component | Description |
|-----------|-------------|
| **Web Dashboard** | React app with Cloudscape Design System, served by Nginx |
| **Producer** | Flask REST API that publishes JSON messages to a Kafka topic |
| **Consumer** | Long-running Python process that reads from the topic and logs messages |
| **MSK Cluster** | 2-broker Kafka 3.6.0 cluster with IAM auth and TLS encryption |
| **EKS Cluster** | Kubernetes cluster running all application pods with IRSA for auth |

## Prerequisites

- AWS CLI v2 configured with appropriate credentials
- Terraform >= 1.0
- Docker (with `buildx` for multi-platform builds)
- `kubectl` configured for your EKS cluster
- An existing EKS cluster (update `terraform/main.tf` with your cluster name)

## Quick Start

### 1. Configure variables

Copy the example variables file and fill in your values:

```bash
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

Edit `terraform/terraform.tfvars`:

```hcl
aws_region   = "us-east-2"
cluster_name = "your-eks-cluster-name"
```

### 2. Deploy MSK infrastructure

```bash
cd terraform
terraform init
terraform apply
```

Note the outputs:
- `msk_bootstrap_brokers_iam` — broker endpoints for your apps
- `service_account_role_arn` — IAM role ARN for IRSA

### 3. Build and push Docker images

```bash
export AWS_REGION="us-east-2"
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# Create ECR repository
aws ecr create-repository --repository-name msk-poc --region $AWS_REGION 2>/dev/null || true

# Login to ECR
aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

# Build and push
for component in producer consumer; do
  docker buildx build --platform linux/amd64 \
    -t $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/msk-poc:$component \
    -f app/$component/Dockerfile app/$component --push
done

# Build and push web dashboard
docker buildx build --platform linux/amd64 \
  -t $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/msk-poc:web \
  -f app/web/Dockerfile app/web --push
```

### 4. Deploy to EKS

```bash
export MSK_BROKERS=$(cd terraform && terraform output -raw msk_bootstrap_brokers_iam)
export ROLE_ARN=$(cd terraform && terraform output -raw service_account_role_arn)

cd k8s

# Apply manifests with your values substituted
sed "s|ROLE_ARN_PLACEHOLDER|$ROLE_ARN|g" serviceaccount.yaml | kubectl apply -f -

for f in producer.yaml consumer.yaml web.yaml; do
  sed "s|BOOTSTRAP_BROKERS_PLACEHOLDER|$MSK_BROKERS|g; s|ACCOUNT_ID_PLACEHOLDER|$ACCOUNT_ID|g" $f | kubectl apply -f -
done
```

### 5. Verify

```bash
kubectl get pods -n msk-app
kubectl logs -f deployment/kafka-producer -n msk-app
kubectl logs -f deployment/kafka-consumer -n msk-app
```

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

Remember to clean up resources to avoid ongoing charges:

```bash
kubectl delete -f k8s/ -n msk-app
cd terraform && terraform destroy
aws ecr delete-repository --repository-name msk-poc --force --region $AWS_REGION
```

## Important

> **This is sample code, for non-production usage.** You should work with your security and legal teams to meet your organizational security, regulatory and compliance requirements before deployment.

This sample code is provided as-is for educational and demonstration purposes only. It is not intended for use in production environments. AWS charges will apply when deploying the infrastructure in this project — remember to run the cleanup steps when you're done.

## Security

See [CONTRIBUTING](CONTRIBUTING.md) for more information.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
