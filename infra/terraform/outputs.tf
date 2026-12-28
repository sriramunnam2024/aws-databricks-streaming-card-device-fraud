output "env" {
  value = var.env
}

output "create_resources" {
  value = var.create_resources
}

output "lake_bucket" {
  value = var.lake_bucket
}

output "source_prefix" {
  value = "s3://${var.lake_bucket}/${var.env}/source/"
}

output "payment_stream_name" {
  value = var.payment_stream_name
}

output "signal_stream_name" {
  value = var.signal_stream_name
}

output "db_secret_arn" {
  value = var.create_resources ? aws_secretsmanager_secret.db[0].arn : null
}

output "stream_instance_id" {
  value = var.create_resources ? aws_instance.stream[0].id : null
}

output "stream_public_ip" {
  value = var.create_resources ? aws_instance.stream[0].public_ip : null
}

output "kafka_bootstrap" {
  value = var.create_resources ? "${aws_instance.stream[0].public_ip}:9092" : null
}

output "postgres_endpoint" {
  value = var.create_resources ? "${aws_instance.stream[0].public_ip}:5432" : null
}
