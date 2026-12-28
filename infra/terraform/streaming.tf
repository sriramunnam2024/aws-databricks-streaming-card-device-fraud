moved {
  from = aws_security_group.kafka
  to   = aws_security_group.stream
}

moved {
  from = aws_iam_role.kafka
  to   = aws_iam_role.stream
}

moved {
  from = aws_iam_role_policy.kafka
  to   = aws_iam_role_policy.stream
}

moved {
  from = aws_iam_role_policy_attachment.kafka_ssm
  to   = aws_iam_role_policy_attachment.stream_ssm
}

moved {
  from = aws_iam_instance_profile.kafka
  to   = aws_iam_instance_profile.stream
}

data "aws_vpc" "default" {
  count   = var.create_resources ? 1 : 0
  default = true
}

data "aws_subnets" "default" {
  count = var.create_resources ? 1 : 0

  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default[0].id]
  }
}

data "aws_ami" "al2023" {
  count       = var.create_resources ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-*-x86_64"]
  }
}

data "aws_subnet" "stream" {
  count = var.create_resources ? 1 : 0
  id    = data.aws_subnets.default[0].ids[0]
}

resource "random_password" "db" {
  count   = var.create_resources ? 1 : 0
  length  = 24
  special = false
}

resource "aws_secretsmanager_secret" "db" {
  count = var.create_resources ? 1 : 0
  name  = "card-device-fraud/${var.env}/aurora"
}

resource "aws_secretsmanager_secret_version" "db" {
  count     = var.create_resources ? 1 : 0
  secret_id = aws_secretsmanager_secret.db[0].id
  secret_string = jsonencode({
    username = var.db_username
    password = random_password.db[0].result
    dbname   = var.db_name
  })
}

resource "aws_security_group" "stream" {
  count       = var.create_resources ? 1 : 0
  name        = "card-device-fraud-${var.env}-kafka"
  description = "PostgreSQL, Kafka, and Debezium host for card and device fraud"
  vpc_id      = data.aws_vpc.default[0].id

  ingress {
    description = "Kafka from inside the VPC"
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.default[0].cidr_block]
  }

  ingress {
    description = "PostgreSQL from inside the VPC"
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.default[0].cidr_block]
  }

  dynamic "ingress" {
    for_each = var.loader_cidr == "" ? [] : [var.loader_cidr]
    content {
      description = "PostgreSQL from the loader CIDR"
      from_port   = 5432
      to_port     = 5432
      protocol    = "tcp"
      cidr_blocks = [ingress.value]
    }
  }

  dynamic "ingress" {
    for_each = var.loader_cidr == "" ? [] : [var.loader_cidr]
    content {
      description = "Kafka from the loader CIDR"
      from_port   = 9092
      to_port     = 9092
      protocol    = "tcp"
      cidr_blocks = [ingress.value]
    }
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_iam_role" "stream" {
  count = var.create_resources ? 1 : 0
  name  = "card-device-fraud-${var.env}-kafka"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "stream_ssm" {
  count      = var.create_resources ? 1 : 0
  role       = aws_iam_role.stream[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "stream" {
  count = var.create_resources ? 1 : 0
  name  = "card-device-fraud-${var.env}-kafka"
  role  = aws_iam_role.stream[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [aws_secretsmanager_secret.db[0].arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.lake[0].arn, "${aws_s3_bucket.lake[0].arn}/*"]
      }
    ]
  })
}

resource "aws_iam_instance_profile" "stream" {
  count = var.create_resources ? 1 : 0
  name  = "card-device-fraud-${var.env}-kafka"
  role  = aws_iam_role.stream[0].name
}

resource "aws_instance" "stream" {
  count                       = var.create_resources ? 1 : 0
  ami                         = data.aws_ami.al2023[0].id
  instance_type               = var.kafka_instance_type
  subnet_id                   = data.aws_subnet.stream[0].id
  vpc_security_group_ids      = [aws_security_group.stream[0].id]
  iam_instance_profile        = aws_iam_instance_profile.stream[0].name
  associate_public_ip_address = true

  user_data = <<-EOF
    #!/bin/bash
    set -eux
    dnf install -y docker jq
    systemctl enable --now docker
    mkdir -p /usr/local/lib/docker/cli-plugins /opt/fraud-host
    curl -fsSL https://github.com/docker/compose/releases/download/v2.32.4/docker-compose-linux-x86_64 -o /usr/local/lib/docker/cli-plugins/docker-compose
    chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
    SECRET=$(aws secretsmanager get-secret-value --region ${var.aws_region} --secret-id ${aws_secretsmanager_secret.db[0].name} --query SecretString --output text)
    DB_PASSWORD=$(echo "$SECRET" | jq -r .password)
    TOKEN=$(curl -sX PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
    PUBLIC_IP=$(curl -sH "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/public-ipv4)
    cat >/opt/fraud-host/docker-compose.yml <<COMPOSE
    services:
      postgres:
        image: postgres:16
        network_mode: host
        environment:
          POSTGRES_USER: ${var.db_username}
          POSTGRES_PASSWORD: $DB_PASSWORD
          POSTGRES_DB: ${var.db_name}
        command: ["postgres", "-c", "wal_level=logical", "-c", "max_wal_senders=4", "-c", "max_replication_slots=4"]
        restart: unless-stopped
      kafka:
        image: apache/kafka:3.8.0
        network_mode: host
        environment:
          KAFKA_NODE_ID: 1
          KAFKA_PROCESS_ROLES: broker,controller
          KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
          KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://$PUBLIC_IP:9092
          KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
          KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
          KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
          KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
        restart: unless-stopped
      connect:
        image: debezium/connect:2.7
        network_mode: host
        environment:
          BOOTSTRAP_SERVERS: localhost:9092
          GROUP_ID: fraud-connect
          CONFIG_STORAGE_TOPIC: fraud_connect_configs
          OFFSET_STORAGE_TOPIC: fraud_connect_offsets
          STATUS_STORAGE_TOPIC: fraud_connect_status
        depends_on:
          - kafka
          - postgres
        restart: unless-stopped
    COMPOSE
    docker compose -f /opt/fraud-host/docker-compose.yml up -d
  EOF

  tags = {
    Name        = "card-device-fraud-${var.env}-stream"
    Project     = "card-device-fraud"
    Environment = var.env
  }
}
