variable "exec_role_arn" {
  description = "ARN of the shared IAM execution role (aws_iam_role.exec)"
  type        = string
}

variable "silver_bucket_name" {
  description = "Name of the silver S3 bucket"
  type        = string
}

variable "silver_bucket_arn" {
  description = "ARN of the silver S3 bucket"
  type        = string
}

variable "silver_bucket_id" {
  description = "ID (name) of the silver S3 bucket resource"
  type        = string
}

variable "glue_database_name" {
  description = "Name of the Glue catalog database"
  type        = string
}

variable "athena_workgroup_name" {
  description = "Name of the Athena workgroup"
  type        = string
}
