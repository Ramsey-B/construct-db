output "instance_id" {
  value = aws_instance.qualification.id
}

output "instance_private_ip" {
  value = aws_instance.qualification.private_ip
}

output "bucket" {
  value = aws_s3_bucket.qualification.id
}

output "region" {
  value = data.aws_region.current.name
}

output "cost_guard" {
  value = "One ${var.instance_type} host; automatic shutdown after ${var.automatic_stop_minutes} minutes; ${var.root_volume_gib}-GiB gp3 root. Only qualification-scratch/ objects expire after two days; retained Iceberg data and evidence require explicit cleanup. Run terraform destroy only after retained data/evidence are no longer needed."
}
