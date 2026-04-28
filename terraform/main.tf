# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

data "aws_eks_cluster" "existing" {
  name = var.cluster_name
}

data "aws_subnets" "eks" {
  filter {
    name   = "vpc-id"
    values = [data.aws_eks_cluster.existing.vpc_config[0].vpc_id]
  }
}

resource "aws_security_group" "msk" {
  name        = "msk-poc-sg"
  description = "Security group for MSK cluster allowing EKS cluster access on IAM auth port"
  vpc_id      = data.aws_eks_cluster.existing.vpc_config[0].vpc_id

  ingress {
    description     = "Allow Kafka IAM auth from EKS cluster"
    from_port       = 9098
    to_port         = 9098
    protocol        = "tcp"
    security_groups = [data.aws_eks_cluster.existing.vpc_config[0].cluster_security_group_id]
  }

  egress {
    description     = "Allow outbound to EKS cluster security group"
    from_port       = 0
    to_port         = 0
    protocol        = "-1"
    security_groups = [data.aws_eks_cluster.existing.vpc_config[0].cluster_security_group_id]
  }
}

resource "aws_msk_cluster" "poc" {
  cluster_name           = "msk-eks-poc"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = data.aws_subnets.eks.ids
    security_groups = [aws_security_group.msk.id]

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
    encryption_at_rest_kms_key_arn = aws_kms_key.msk.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }
}

resource "aws_kms_key" "msk" {
  description = "KMS key for MSK cluster encryption at rest"
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/msk-eks-poc"
  retention_in_days = 7
}

output "msk_bootstrap_brokers_iam" {
  value = aws_msk_cluster.poc.bootstrap_brokers_sasl_iam
}

output "msk_arn" {
  value = aws_msk_cluster.poc.arn
}
