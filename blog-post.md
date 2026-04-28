# Kiro for Apache Kafka: Generating Producer and Consumer Code

*How I used Kiro to scaffold a production-style Kafka pipeline — from zero to working producer-consumer pair in minutes.*

---

If you've ever stared at the Apache Kafka documentation wondering where to start, you're not alone. Topics, partitions, consumer groups, offset management — the concepts stack up fast. And then there's the actual code: connecting to a cluster, serializing messages, handling failures gracefully.

I recently used [Kiro](https://kiro.dev), an AI-powered IDE, to build a complete Kafka producer-consumer pipeline backed by Amazon MSK. The result is a web dashboard that publishes events through a REST API, a Kafka producer that writes them to a topic, and a background consumer that processes them. In this post I'll walk through the code Kiro generated, explain the Kafka concepts it wired up correctly, and show how I iterated with Kiro to add error handling and exactly-once semantics.

---

## The Use Case

The scenario is straightforward and realistic: a React web application lets users submit messages. Those messages flow through a Flask-based producer service into an MSK (Managed Streaming for Apache Kafka) cluster, and a separate consumer process reads them off the topic in the background.

```
User → Web Dashboard → Producer API → MSK (Kafka) → Consumer
```

This is the bread-and-butter pattern behind event-driven architectures — decoupling the thing that creates events from the thing that processes them.

## Setting Up: One Prompt, One Producer

I opened the project in Kiro and described what I needed:

> "Create a Python Kafka producer that exposes a REST endpoint. When it receives a POST request with a JSON message, it should publish that message to a Kafka topic called `test-topic`. Use IAM authentication for Amazon MSK."

Kiro generated a clean Flask application with the Kafka producer wired in:

```python
from kafka import KafkaProducer
from flask import Flask, request, jsonify
from flask_cors import CORS
import json
import time
import os

producer = KafkaProducer(
    bootstrap_servers=os.environ['KAFKA_BROKERS'].split(','),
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

A few things to notice here — these are Kafka fundamentals that Kiro handled without being told:


### Bootstrap Servers

The `bootstrap_servers` parameter is your entry point into the Kafka cluster. You don't need to list every broker — Kafka uses these initial addresses to discover the full cluster topology. Kiro pulled the value from an environment variable, which is exactly right for containerized deployments where broker addresses change between environments.

### Value Serializer

Kafka deals in bytes. The `value_serializer` lambda converts Python dictionaries to JSON-encoded byte strings before they hit the wire. This is a detail that trips up beginners — if you forget the serializer, you'll get a `TypeError` the moment you try to send a dict.

### Topic: `test-topic`

A **topic** is a named stream of records. Think of it as a category or feed name. Producers write to a topic; consumers read from it. Under the hood, each topic is split into **partitions** — ordered, immutable sequences of records. Partitions are what give Kafka its parallelism: multiple consumers can read from different partitions simultaneously.

In this example we're using a single topic with default partitioning. Kiro kept it simple, which is the right call for a POC.

---

## The Consumer: Subscribe and Process

Next I asked Kiro for the consumer side:

> "Create a Python Kafka consumer that reads from `test-topic`, uses IAM authentication for MSK, and prints each message to stdout."

Here's what it produced:

```python
from kafka import KafkaConsumer
import json
import os

consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=os.environ['KAFKA_BROKERS'].split(','),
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

This is where the core Kafka consumer concepts show up:

### Consumer Groups

The `group_id='eks-consumer-group'` parameter assigns this consumer to a **consumer group**. This is one of Kafka's most powerful abstractions. When multiple consumers share the same group ID, Kafka distributes the topic's partitions among them — each partition is read by exactly one consumer in the group. Scale out by adding consumers; Kafka rebalances automatically.

If you spin up a second consumer with a *different* group ID, it gets its own independent copy of every message. Same topic, different groups, different views of the data.

### Offset Management

Every message in a partition has a sequential **offset** — a unique position number. Kafka tracks where each consumer group has read up to. The `auto_offset_reset='earliest'` setting tells the consumer: "If there's no committed offset for my group, start from the very beginning of the topic."

The alternative is `'latest'`, which skips all existing messages and only reads new ones. Kiro chose `'earliest'`, which is the safer default for a new consumer group — you won't miss messages that were produced before the consumer started.

By default, `kafka-python` auto-commits offsets periodically. This means if your consumer crashes mid-batch, it might re-process a few messages on restart. That's fine for logging. For financial transactions, you'd want manual offset management — which brings us to the next section.

### Value Deserializer

The mirror image of the producer's serializer. Raw bytes come off the wire, and the deserializer converts them back into Python dicts. Kiro matched the serialization format (JSON) on both sides without being reminded.

---

## Iterating: Adding Error Handling

The initial code works, but it's optimistic. What happens if the Kafka cluster is temporarily unreachable? I asked Kiro:

> "Add error handling to the producer. Retry on transient failures, log errors, and return appropriate HTTP status codes."

Kiro updated the producer's send endpoint:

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

Kiro also added input validation and proper HTTP status codes (400 for bad input, 503 for Kafka failures) — small details that matter in production.

---

## Going Further: Exactly-Once Semantics

Kafka supports three delivery guarantees:

- **At-most-once**: Messages may be lost, never duplicated. (Fire and forget.)
- **At-least-once**: Messages are never lost, but may be duplicated. (Default with auto-commit.)
- **Exactly-once**: Messages are neither lost nor duplicated. (The gold standard.)

I asked Kiro to upgrade the producer for exactly-once delivery:

> "Configure the producer for idempotent writes and exactly-once semantics."

Kiro updated the `KafkaProducer` initialization:

```python
producer = KafkaProducer(
    bootstrap_servers=os.environ['KAFKA_BROKERS'].split(','),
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

On the consumer side, Kiro suggested switching from auto-commit to manual offset management:

```python
consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=os.environ['KAFKA_BROKERS'].split(','),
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
        process(message.value)
        consumer.commit()  # Commit only after successful processing
    except Exception as e:
        logger.error(f"Processing failed: {e}")
        # Don't commit — message will be redelivered
```

The pattern: process first, commit after. If processing fails, the offset isn't advanced, and the message will be redelivered on the next poll. This is the consumer-side half of exactly-once — combined with the idempotent producer, you get end-to-end exactly-once semantics for your pipeline.

---

## The Full Picture: Infrastructure as Code

Kiro didn't just generate application code. It also helped scaffold the surrounding infrastructure. The MSK cluster is defined in Terraform:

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

IAM authentication means no passwords to rotate. TLS encryption in transit means data is protected on the wire. Kiro set both up by default — the secure path was the default path.

The producer and consumer run as Kubernetes deployments on EKS, using IAM Roles for Service Accounts (IRSA) to authenticate to MSK without embedding credentials:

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
        image: <account>.dkr.ecr.us-east-2.amazonaws.com/msk-poc:producer
        env:
        - name: KAFKA_BROKERS
          value: "<broker-endpoints>"
```

---

## What I Learned

Working with Kiro on this project reinforced a few things:

1. **Kiro understands the ecosystem, not just the API.** It didn't just generate `KafkaProducer()` — it wired up IAM authentication, SASL/OAUTHBEARER, TLS, and IRSA. These are the integration details that eat up hours when you're doing it manually.

2. **Iterative prompting works.** Starting with a basic producer, then layering on error handling, then exactly-once semantics — each prompt built on the previous code. Kiro maintained context across iterations and made targeted changes rather than rewriting everything.

3. **The generated code teaches Kafka concepts.** Reading through what Kiro produced — consumer groups, offset management, idempotent producers — is a practical way to learn how Kafka works. The code *is* the documentation.

4. **Defaults matter.** Kiro chose `auto_offset_reset='earliest'`, JSON serialization, and environment-based configuration out of the box. These are the right defaults for most use cases, and they saved me from a class of "why isn't my consumer receiving anything?" debugging sessions.

---

## Try It Yourself

If you're getting started with Kafka or want to see how Kiro handles event streaming code:

1. Install [Kiro](https://kiro.dev)
2. Open a new project and describe your producer-consumer use case
3. Iterate — ask for error handling, serialization changes, or delivery guarantees
4. Deploy to MSK, Confluent Cloud, or a local Kafka cluster

The full source code for this POC — including Terraform, Kubernetes manifests, and the React dashboard — is available in the companion repository.

---

*Kiro is an AI-powered IDE that helps developers write, understand, and ship code faster. Learn more at [kiro.dev](https://kiro.dev).*
