variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "Location for buckets and datasets"
  type        = string
  default     = "US"
}