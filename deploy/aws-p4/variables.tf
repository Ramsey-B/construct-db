variable "region" {
  description = "AWS region for the temporary qualification host and bucket."
  type        = string
  default     = "us-west-2"
}

variable "instance_type" {
  description = "Disposable Graviton qualification host; each runner remains independently CPU/memory capped."
  type        = string
  default     = "m7g.xlarge"
}

variable "root_volume_gib" {
  description = "Encrypted gp3 scratch/build volume. Durable test data stays in S3."
  type        = number
  default     = 32
}

variable "automatic_stop_minutes" {
  description = "Host-side cost fuse. The instance powers off even if the client disconnects."
  type        = number
  default     = 240
}
