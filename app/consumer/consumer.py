# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import boto3
from kafka import KafkaConsumer
from kafka.sasl.oauth import AbstractTokenProvider
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
import json
import os
import sys

sys.stdout = sys.stderr

AWS_REGION = os.environ.get('AWS_REGION', 'us-east-2')
KAFKA_BROKERS_SECRET_ID = os.environ.get('KAFKA_BROKERS_SECRET_ID', 'kafka-brokers')
HEARTBEAT_PATH = os.environ.get('HEARTBEAT_PATH', '/tmp/heartbeat')


def touch_heartbeat():
    """Update mtime on the heartbeat file used by the kubelet liveness probe."""
    with open(HEARTBEAT_PATH, 'w') as fh:
        fh.write('ok')


def get_bootstrap_servers():
    """Retrieve Kafka broker connection string from AWS Secrets Manager."""
    secrets_client = boto3.client('secretsmanager', region_name=AWS_REGION)
    response = secrets_client.get_secret_value(SecretId=KAFKA_BROKERS_SECRET_ID)
    return response['SecretString'].split(',')


class MSKTokenProvider(AbstractTokenProvider):
    def __init__(self):
        pass

    def token(self):
        token, _ = MSKAuthTokenProvider.generate_auth_token(AWS_REGION)
        return token


print("Starting consumer...")
consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=get_bootstrap_servers(),
    security_protocol='SASL_SSL',
    sasl_mechanism='OAUTHBEARER',
    sasl_oauth_token_provider=MSKTokenProvider(),
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='eks-consumer-group'
)

touch_heartbeat()
print("Waiting for messages...")
while True:
    # poll() returns even when no messages arrive, allowing the heartbeat to refresh
    # so the kubelet liveness probe stays healthy during quiet periods.
    batch = consumer.poll(timeout_ms=5000)
    touch_heartbeat()
    for _tp, messages in batch.items():
        for message in messages:
            print(f"Received: {message.value}", flush=True)
