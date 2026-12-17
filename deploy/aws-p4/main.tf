data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_vpc" "default" {
  default = true
}
data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}
data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  name = "json-storage-p4"
}

resource "aws_s3_bucket" "qualification" {
  bucket_prefix = "json-storage-p4-${data.aws_caller_identity.current.account_id}-"
  force_destroy = true
}

resource "aws_s3_bucket_versioning" "qualification" {
  bucket = aws_s3_bucket.qualification.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "qualification" {
  bucket = aws_s3_bucket.qualification.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "qualification" {
  bucket = aws_s3_bucket.qualification.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "qualification" {
  bucket     = aws_s3_bucket.qualification.id
  depends_on = [aws_s3_bucket_versioning.qualification]

  rule {
    id     = "expire-disposable-qualification-data"
    status = "Enabled"

    # Retained Iceberg metadata, data, checkpoints and evidence must not expire
    # independently of their catalog/source protections. Only explicitly opted-in
    # scratch objects may use age-based deletion.
    filter {
      prefix = "qualification-scratch/"
    }

    expiration {
      days = 2
    }

    noncurrent_version_expiration {
      noncurrent_days = 2
    }
  }

  rule {
    id     = "abort-incomplete-qualification-uploads"
    status = "Enabled"
    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_iam_role" "host" {
  name = "${local.name}-host"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.host.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "qualification_bucket" {
  name = "qualification-bucket"
  role = aws_iam_role.host.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "BucketMetadata"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:ListBucket", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.qualification.arn
      },
      {
        Sid    = "QualificationObjects"
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload",
          "s3:DeleteObject",
          "s3:DeleteObjectVersion",
          "s3:GetObject",
          "s3:GetObjectVersion",
          "s3:ListMultipartUploadParts",
          "s3:PutObject"
        ]
        Resource = "${aws_s3_bucket.qualification.arn}/*"
      }
    ]
  })
}

resource "aws_iam_instance_profile" "host" {
  name = "${local.name}-host"
  role = aws_iam_role.host.name
}

resource "aws_security_group" "host" {
  name_prefix = "${local.name}-"
  description = "No inbound access; qualification is operated through SSM"
  vpc_id      = data.aws_vpc.default.id

  egress {
    description = "Package, container, SSM and same-region S3 access"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "qualification" {
  ami                         = data.aws_ssm_parameter.al2023_arm64.value
  instance_type               = var.instance_type
  subnet_id                   = sort(data.aws_subnets.default.ids)[0]
  vpc_security_group_ids      = [aws_security_group.host.id]
  associate_public_ip_address = true
  iam_instance_profile        = aws_iam_instance_profile.host.name

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }

  root_block_device {
    encrypted   = true
    volume_type = "gp3"
    volume_size = var.root_volume_gib
  }

  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    automatic_stop_minutes = var.automatic_stop_minutes
  })

  tags = {
    Name = local.name
  }

  depends_on = [
    aws_iam_role_policy_attachment.ssm,
    aws_iam_role_policy.qualification_bucket,
    aws_s3_bucket_public_access_block.qualification,
    aws_s3_bucket_server_side_encryption_configuration.qualification,
    aws_s3_bucket_versioning.qualification
  ]
}
