# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

data "aws_caller_identity" "current" {}

resource "aws_iam_policy" "msk_access" {
  name = "msk-eks-poc-access"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kafka-cluster:Connect",
          "kafka-cluster:AlterCluster",
          "kafka-cluster:DescribeCluster"
        ]
        Resource = aws_msk_cluster.poc.arn
      },
      {
        Effect = "Allow"
        Action = [
          "kafka-cluster:CreateTopic",
          "kafka-cluster:DescribeTopic",
          "kafka-cluster:WriteData",
          "kafka-cluster:ReadData"
        ]
        Resource = "arn:aws:kafka:${var.aws_region}:${data.aws_caller_identity.current.account_id}:topic/msk-eks-poc/*"
      },
      {
        Effect = "Allow"
        Action = [
          "kafka-cluster:AlterGroup",
          "kafka-cluster:DescribeGroup"
        ]
        Resource = "arn:aws:kafka:${var.aws_region}:${data.aws_caller_identity.current.account_id}:group/msk-eks-poc/*"
      }
    ]
  })
}

data "tls_certificate" "eks_oidc" {
  url = data.aws_eks_cluster.existing.identity[0].oidc[0].issuer
}

resource "aws_iam_openid_connect_provider" "eks" {
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [data.tls_certificate.eks_oidc.certificates[0].sha1_fingerprint]
  url             = data.aws_eks_cluster.existing.identity[0].oidc[0].issuer
}

resource "aws_iam_role" "kafka_app" {
  name = "msk-eks-poc-app-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Federated = aws_iam_openid_connect_provider.eks.arn
      }
      Action = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "${replace(data.aws_eks_cluster.existing.identity[0].oidc[0].issuer, "https://", "")}:sub" = "system:serviceaccount:msk-app:kafka-app"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "kafka_app" {
  role       = aws_iam_role.kafka_app.name
  policy_arn = aws_iam_policy.msk_access.arn
}

resource "aws_secretsmanager_secret" "kafka_brokers" {
  name        = "kafka-brokers"
  description = "Kafka bootstrap broker connection string for MSK cluster"
  kms_key_id  = aws_kms_key.msk.arn
}

resource "aws_secretsmanager_secret_version" "kafka_brokers" {
  secret_id     = aws_secretsmanager_secret.kafka_brokers.id
  secret_string = aws_msk_cluster.poc.bootstrap_brokers_sasl_iam
}

resource "aws_iam_policy" "secrets_access" {
  name = "msk-eks-poc-secrets-access"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = aws_secretsmanager_secret.kafka_brokers.arn
    }]
  })
}

resource "aws_iam_role_policy_attachment" "kafka_app_secrets" {
  role       = aws_iam_role.kafka_app.name
  policy_arn = aws_iam_policy.secrets_access.arn
}

output "service_account_role_arn" {
  value = aws_iam_role.kafka_app.arn
}
