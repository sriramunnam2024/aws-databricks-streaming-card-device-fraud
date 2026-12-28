locals {
  prefixes = [
    "${var.env}/source/",
    "${var.env}/bronze/",
    "${var.env}/silver/",
    "${var.env}/gold/",
    "${var.env}/checkpoints/",
  ]
}

resource "aws_s3_bucket" "lake" {
  count  = var.create_resources ? 1 : 0
  bucket = var.lake_bucket

  tags = {
    Project     = "card-device-fraud"
    Environment = var.env
    ManagedBy   = "terraform"
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  count  = var.create_resources ? 1 : 0
  bucket = aws_s3_bucket.lake[0].id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  count  = var.create_resources ? 1 : 0
  bucket = aws_s3_bucket.lake[0].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "prefixes" {
  for_each = var.create_resources ? toset(local.prefixes) : toset([])
  bucket   = aws_s3_bucket.lake[0].id
  key      = each.value
}
