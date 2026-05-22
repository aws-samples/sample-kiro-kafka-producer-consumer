# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import boto3
from kafka import KafkaProducer
from kafka.sasl.oauth import AbstractTokenProvider
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from flask import Flask, request, jsonify
from flask_cors import CORS
import json
import time
import os


AWS_REGION = os.environ.get('AWS_REGION', 'us-east-2')
KAFKA_BROKERS_SECRET_ID = os.environ.get('KAFKA_BROKERS_SECRET_ID', 'kafka-brokers')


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


producer = KafkaProducer(
    bootstrap_servers=get_bootstrap_servers(),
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


@app.route('/health', methods=['GET'])
def health():
    return jsonify({'status': 'healthy'})


if __name__ == '__main__':
    # nosemgrep: python.flask.security.audit.app-run-param-config.avoid_app_run_with_bad_host
    # nosec B104
    app.run(host='0.0.0.0', port=8080)
