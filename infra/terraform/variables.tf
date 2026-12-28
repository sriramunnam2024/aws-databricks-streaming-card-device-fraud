variable "env" {
  description = "Environment name: dev, int, or prod."
  type        = string
}

variable "aws_region" {
  description = "AWS region for the lake bucket."
  type        = string
  default     = "eu-west-2"
}

variable "aws_account_id" {
  description = "AWS account ID. Use a generic placeholder for dummy environments."
  type        = string
}

variable "lake_bucket" {
  description = "S3 bucket name for source, bronze, silver, gold, and checkpoints."
  type        = string
}

variable "create_resources" {
  description = "Create real AWS resources. True for dev, false for dummy int and prod."
  type        = bool
}

variable "payment_stream_name" {
  description = "Kafka topic name for payment authorization changes."
  type        = string
}

variable "signal_stream_name" {
  description = "Kafka topic name for device signal changes."
  type        = string
}

variable "db_name" {
  description = "Aurora database name."
  type        = string
  default     = "fraud"
}

variable "db_username" {
  description = "Aurora master username."
  type        = string
  default     = "fraud_admin"
}

variable "loader_cidr" {
  description = "Optional public CIDR allowed to reach Aurora 5432 and Kafka 9092. Leave empty to keep those ports inside the VPC."
  type        = string
  default     = ""
}

variable "kafka_instance_type" {
  description = "EC2 instance type for the PostgreSQL, Kafka, and Debezium host."
  type        = string
  default     = "t3.medium"
}
