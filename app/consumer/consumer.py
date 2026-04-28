# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from kafka import KafkaConsumer
from kafka.sasl.oauth import AbstractTokenProvider
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
import json
import os
import sys

sys.stdout = sys.stderr

class MSKTokenProvider(AbstractTokenProvider):
    def __init__(self):
        pass
    
    def token(self):
        token, _ = MSKAuthTokenProvider.generate_auth_token('us-east-2')
        return token

print("Starting consumer...")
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

print("Waiting for messages...")
for message in consumer:
    print(f"Received: {message.value}", flush=True)
