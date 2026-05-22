---
title: "Kiro for Apache Kafka: Generating Producer and Consumer Code"
meta_description: "Learn how to build a complete Kafka producer-consumer pipeline with Amazon MSK using Kiro. Step-by-step guide covering topics, consumer groups, and exactly-once semantics."
---

# Kiro for Apache Kafka: Generating Producer and Consumer Code

*How Kiro scaffolds a production-style Kafka pipeline — from zero to working producer-consumer pair in minutes.*

---

Apache Kafka offers powerful event streaming capabilities with concepts like topics, partitions, consumer groups, and offset management. And then there's the actual code: connecting to a cluster, serializing messages, handling failures gracefully.

This post demonstrates how to use Kiro, an AI-powered IDE, to build a complete Kafka producer-consumer pipeline backed by Amazon MSK. The result is a web dashboard that publishes events through a REST API, a Kafka producer that writes them to a topic, and a background consumer that processes them. The walkthrough covers the code Kiro generates, explains the Kafka concepts it wires up correctly, and shows how iterative prompting adds error handling and exactly-once semantics.

---

## Prerequisites

To follow along with this walkthrough, you need:

- An AWS account with permissions to create Amazon Managed Streaming for Apache Kafka (Amazon MSK) clusters and Amazon Elastic Kubernetes Service (Amazon EKS) resources
- AWS Command Line Interface (AWS CLI) v2 configured with appropriate credentials
- Kiro IDE installed and configured (see the Kiro documentation for installation instructions)
- Basic familiarity with Kafka concepts (topics, producers, consumers)
- Docker installed for building container images
- Terraform >= 1.0 for infrastructure deployment
- `kubectl` configured for your Amazon EKS cluster

No prior experience with Kiro is required.

## The Use Case

The scenario is straightforward and realistic: a React web application lets users submit messages. Those messages flow through a Flask-based producer service into an Amazon Managed Streaming for Apache Kafka (Amazon MSK) cluster, and a separate consumer process reads them off the topic in the background.

```
User → Web Dashboard → Producer API → MSK (Kafka) → Consumer
```

This is the bread-and-butter pattern behind event-driven architectures — decoupling the thing that creates events from the thing that processes them.

## Setting Up: One Prompt, One Producer

Create a new project in Kiro (File > New Project), or clone the companion repository and open it in Kiro.

Then describe what you need:

> "Create a Python Kafka producer that exposes a REST endpoint. When it receives a POST request with a JSON message, it should publish that message to a Kafka topic called `test-topic`. Use AWS Identity and Access Management (AWS IAM) authentication for Amazon MSK."

Kiro generated a clean Flask application with the Kafka producer wired in:

```python
# Note: MSKTokenProvider is defined separately — see the full source in the companion repository
import boto3
from kafka import KafkaProducer
from flask import Flask, request, jsonify
from flask_cors import CORS
import json
import time
import os

secrets_client = boto3.client('secretsmanager', region_name='us-east-2')
response = secrets_client.get_secret_value(SecretId='kafka-brokers')
bootstrap_servers = response['SecretString'].split(',')

producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    security_protocol='SASL_SSL',
    sasl_mechanism='OAUTHBEARER',
    sasl_oauth_token_provider=MSKTokenProvider(),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

app = Flask(__name__)
CORS(app)

@app.route('/send', methods=['POST'])
def send_message():
    data = request.json
    msg = {'message': data.get('message', ''), 'timestamp': time.time()}
    producer.send('test-topic', value=msg)
    return jsonify({'status': 'sent', 'message': msg})
```

A few things to notice here — these are Kafka fundamentals that Kiro handles without being told:


### Bootstrap Servers

The `bootstrap_servers` parameter is your entry point into the Kafka cluster. You don't need to list every broker — Kafka uses these initial addresses to discover the full cluster topology. Kiro retrieves the value from AWS Secrets Manager at runtime, which keeps sensitive configuration out of environment variables and process listings.

The secret is provisioned by Terraform and the application's IAM role (via IRSA) grants `secretsmanager:GetSecretValue` only on that specific secret ARN. Use AWS Secrets Manager or Parameter Store, a capability of AWS Systems Manager, for all environments, including local development, to maintain consistent security practices.

### Value Serializer

Kafka deals in bytes. The `value_serializer` lambda converts Python dictionaries to JSON-encoded byte strings before they hit the wire. This is a detail that trips up beginners — if you forget the serializer, you'll get a `TypeError` the moment you try to send a dict.

### Topic: `test-topic`

A **topic** is a named stream of records. Think of it as a category or feed name. Producers write to a topic; consumers read from it. Under the hood, each topic is split into **partitions** — ordered, immutable sequences of records. Partitions are what give Kafka its parallelism: multiple consumers can read from different partitions simultaneously.

In this example the code uses a single topic with default partitioning, which is appropriate for a proof of concept.

Test the producer by deploying it to your Amazon EKS cluster (see the companion repository for full deployment steps), then port-forward the producer service and send a test message:

```bash
kubectl port-forward service/kafka-producer 8080:8080 -n msk-app
```

```bash
curl -X POST http://localhost:8080/send \
  -H "Content-Type: application/json" \
  -d '{"message": "hello kafka"}'
```

Verify the response shows `"status": "sent"` with the message payload.

---

## The Consumer: Subscribe and Process

Next, ask Kiro for the consumer side:

> "Create a Python Kafka consumer that reads from `test-topic`, uses IAM authentication for MSK, and prints each message to stdout."

Here's what it produces:

```python
# Note: MSKTokenProvider is defined separately — see the full source in the companion repository
import boto3
from kafka import KafkaConsumer
import json
import os

secrets_client = boto3.client('secretsmanager', region_name='us-east-2')
response = secrets_client.get_secret_value(SecretId='kafka-brokers')
bootstrap_servers = response['SecretString'].split(',')

consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=bootstrap_servers,
    security_protocol='SASL_SSL',
    sasl_mechanism='OAUTHBEARER',
    sasl_oauth_token_provider=MSKTokenProvider(),
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='eks-consumer-group'
)

for message in consumer:
    print(f"Received: {message.value}", flush=True)
```

Verify the consumer is processing messages by running the following command to check its logs:

```bash
kubectl logs -f deployment/kafka-consumer -n msk-app
```

You should see output like: `Received: {"message": "test", "timestamp": 1234567890.123}`

This is where the core Kafka consumer concepts show up:

### Consumer Groups

The `group_id='eks-consumer-group'` parameter assigns this consumer to a **consumer group**. This is a key Kafka abstraction. When multiple consumers share the same group ID, Kafka distributes the topic's partitions among them — each partition is read by exactly one consumer in the group. Scale out by adding consumers; Kafka rebalances automatically.

If you spin up a second consumer with a *different* group ID, it gets its own independent copy of every message. Same topic, different groups, different views of the data.

### Offset Management

Every message in a partition has a sequential **offset** — a unique position number. Kafka tracks where each consumer group has read up to. The `auto_offset_reset='earliest'` setting tells the consumer: "If there's no committed offset for my group, start from the very beginning of the topic."

The alternative is `'latest'`, which skips all existing messages and only reads new ones. Kiro chooses `'earliest'`, which is the safer default for a new consumer group — you won't miss messages that were produced before the consumer started.

By default, `kafka-python` auto-commits offsets periodically. This means if your consumer crashes mid-batch, it might re-process a few messages on restart. This approach is suitable for use cases where occasional duplicate processing is acceptable, such as logging. For financial transactions, you'd want manual offset management — which brings us to the next section.

### Value Deserializer

The mirror image of the producer's serializer. Raw bytes come off the wire, and the deserializer converts them back into Python dicts. Kiro matches the serialization format (JSON) on both sides without being reminded.

---

## Iterating: Adding Error Handling

The initial code works, but it's optimistic. What happens if the Kafka cluster is temporarily unreachable? Ask Kiro:

> "Add error handling to the producer. Retry on transient failures, log errors, and return appropriate HTTP status codes."

Kiro updates the producer's send endpoint:

```python
from kafka.errors import KafkaError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@app.route('/send', methods=['POST'])
def send_message():
    data = request.json
    if not data or 'message' not in data:
        return jsonify({'status': 'error', 'detail': 'Missing message field'}), 400

    msg = {'message': data['message'], 'timestamp': time.time()}

    try:
        future = producer.send('test-topic', value=msg)
        record_metadata = future.get(timeout=10)  # Block until sent or timeout
        logger.info(
            f"Sent to partition {record_metadata.partition} "
            f"at offset {record_metadata.offset}"
        )
        return jsonify({
            'status': 'sent',
            'partition': record_metadata.partition,
            'offset': record_metadata.offset
        })
    except KafkaError as e:
        logger.error(f"Failed to send message: {e}")
        return jsonify({'status': 'error', 'detail': str(e)}), 503
```

The key improvement: `future.get(timeout=10)`. The `send()` method is asynchronous by default — it returns a `Future` immediately and buffers the message. Calling `.get()` blocks until the broker acknowledges the write (or the timeout expires). This turns a fire-and-forget call into a confirmed delivery, which is essential for any use case where you need to tell the caller "yes, your message was persisted."

Kiro also adds input validation and proper HTTP status codes (400 for bad input, 503 for Kafka failures) — small details that matter in production.

---

## Going Further: Exactly-Once Semantics

Kafka supports three delivery guarantees:

- **At-most-once**: Messages may be lost, never duplicated. (Fire and forget.)
- **At-least-once**: Messages are never lost, but may be duplicated. (Default with auto-commit.)
- **Exactly-once**: Messages are neither lost nor duplicated. (The strictest delivery guarantee.)

Ask Kiro to upgrade the producer for exactly-once delivery:

> "Configure the producer for idempotent writes and exactly-once semantics."

Kiro updates the `KafkaProducer` initialization:

```python
# Note: MSKTokenProvider is defined separately and bootstrap_servers is loaded from
# AWS Secrets Manager — see the full source in the companion repository
producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    security_protocol='SASL_SSL',
    sasl_mechanism='OAUTHBEARER',
    sasl_oauth_token_provider=MSKTokenProvider(),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',
    enable_idempotence=True,
    retries=5,
    max_in_flight_requests_per_connection=5
)
```

Here's what each setting does:

| Parameter | Value | Why |
|---|---|---|
| `acks='all'` | Wait for all in-sync replicas to acknowledge | Prevents data loss if the leader broker fails |
| `enable_idempotence=True` | Assign sequence numbers to messages | Kafka deduplicates retries automatically |
| `retries=5` | Retry failed sends up to 5 times | Handles transient network issues |
| `max_in_flight_requests_per_connection=5` | Allow up to 5 unacknowledged requests | Maintains throughput while idempotence ensures ordering |

With idempotence enabled, the producer assigns a sequence number to each message. If a network hiccup causes a retry, the broker recognizes the duplicate sequence number and discards it. You get exactly-once delivery from producer to broker without any application-level deduplication logic.

On the consumer side, Kiro suggests switching from auto-commit to manual offset management:

```python
# Note: MSKTokenProvider is defined separately and bootstrap_servers is loaded from
# AWS Secrets Manager — see the full source in the companion repository
consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=bootstrap_servers,
    security_protocol='SASL_SSL',
    sasl_mechanism='OAUTHBEARER',
    sasl_oauth_token_provider=MSKTokenProvider(),
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='eks-consumer-group',
    enable_auto_commit=False  # Manual offset control
)

for message in consumer:
    try:
        process(message.value)  # Replace with your processing logic
        consumer.commit()  # Commit only after successful processing
    except Exception as e:
        logger.error(f"Processing failed: {e}")
        # Don't commit — message will be redelivered
```

The pattern: process first, commit after. If processing fails, the offset isn't advanced, and the message will be redelivered on the next poll. This is the consumer-side half of exactly-once — combined with the idempotent producer, you get end-to-end exactly-once semantics for your pipeline.

---

## Deploying to Amazon EKS

The application code is one piece of the puzzle. To run it, you also need to deploy it. The full deployment steps are documented in the companion repository README, but here's a high-level summary:

1. Provision the Amazon MSK cluster, IAM roles, and AWS Secrets Manager secret with Terraform
2. Build the producer, consumer, and web container images and push them to Amazon Elastic Container Registry (Amazon ECR)
3. Apply the Kubernetes manifests to your Amazon EKS cluster (the apps use IRSA to authenticate to Amazon MSK and AWS Secrets Manager)
4. Verify all pods are running with `kubectl get pods -n msk-app`

The companion repository contains all of the manifests, Terraform code, and helper scripts you need.

---

## The Full Picture: Infrastructure as Code

Kiro generates both application code and the surrounding infrastructure. The Amazon MSK cluster is defined in Terraform:

```hcl
resource "aws_msk_cluster" "poc" {
  cluster_name           = "msk-eks-poc"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type = "kafka.t3.small"
    storage_info {
      ebs_storage_info {
        volume_size = 10
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }
}
```

IAM authentication means no passwords to rotate. TLS encryption in transit means data is protected on the wire. Kiro sets both up by default — the secure path is the default path.

The producer and consumer run as Kubernetes deployments on Amazon EKS, using IAM Roles for Service Accounts (IRSA) to authenticate to Amazon MSK without embedding credentials:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-producer
  namespace: msk-app
spec:
  replicas: 1
  template:
    spec:
      serviceAccountName: kafka-app  # IRSA — no hardcoded credentials
      containers:
      - name: producer
        # Replace ACCOUNT_ID with your AWS account ID
        image: ACCOUNT_ID.dkr.ecr.us-east-2.amazonaws.com/msk-poc:producer
        env:
        - name: AWS_REGION
          value: "us-east-2"
        - name: KAFKA_BROKERS_SECRET_ID
          value: "kafka-brokers"
```

The application retrieves the broker connection string from AWS Secrets Manager at startup using the IAM role attached to the service account. No sensitive configuration lives in the manifest itself.

---

## What You Learn

Working with Kiro on this project reinforces a few things:

1. **Kiro understands how services work together, not only the API.** It generates `KafkaProducer()` and wires up IAM authentication, SASL/OAUTHBEARER, TLS, and IRSA. These are the integration details that eat up hours when you're doing it manually.

2. **Iterative prompting works.** Starting with a basic producer, then layering on error handling, then exactly-once semantics — each prompt builds on the previous code. Kiro maintains context across iterations and makes targeted changes rather than rewriting everything.

3. **The generated code teaches Kafka concepts.** Reading through what Kiro produces — consumer groups, offset management, idempotent producers — is a practical way to learn how Kafka works. The code *is* the documentation.

4. **Defaults matter.** Kiro chooses `auto_offset_reset='earliest'`, JSON serialization, and environment-based configuration out of the box. These are the right defaults for most use cases, and they save you from a class of "why isn't my consumer receiving anything?" debugging sessions.

---

## Clean Up

> **⚠️ Warning**: The following commands will permanently delete all resources, including all Kafka topics and messages in the Amazon MSK cluster, Amazon CloudWatch logs, and container images in Amazon Elastic Container Registry (Amazon ECR). Ensure you have backed up any data you need before proceeding.

To avoid ongoing charges for the Amazon MSK cluster and Amazon EKS resources, delete the infrastructure when finished:

```bash
# Remove ALB controller
helm uninstall aws-load-balancer-controller -n kube-system
kubectl delete serviceaccount aws-load-balancer-controller -n kube-system

# Delete Kubernetes resources
kubectl delete -f k8s/ -n msk-app

# Destroy Terraform infrastructure
cd terraform
terraform destroy

# Delete ECR repository
aws ecr delete-repository --repository-name msk-poc --force --region $AWS_REGION
```

Confirm that all resources have been removed by checking the AWS Management Console for any remaining Amazon MSK clusters, Amazon EKS deployments, or Amazon ECR repositories.

---

## Try It Yourself

If you're getting started with Kafka or want to see how Kiro handles event streaming code:

1. Install Kiro
2. Open a new project in Kiro
3. Describe your producer-consumer use case
4. Iterate — ask for error handling, serialization changes, or delivery guarantees
5. Deploy to Amazon MSK, Confluent Cloud, or a local Kafka cluster

The full source code for this POC — including Terraform, Kubernetes manifests, and the React dashboard — is available in the companion repository.

---

## Conclusion

Building event-driven systems with Kafka involves mastering multiple concepts — topics, partitions, consumer groups, and delivery guarantees. Using Kiro to generate and iterate on producer-consumer code accelerates the development process while teaching Kafka fundamentals through working examples. Whether you're prototyping a new streaming pipeline or learning Kafka for the first time, AI-assisted development tools like Kiro help you move from concept to working code faster.

---

*Kiro is an AI-powered IDE that helps developers write, understand, and ship code faster.*
