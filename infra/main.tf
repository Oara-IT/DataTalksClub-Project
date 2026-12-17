terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.0"
    }
  }
}

# No key path here: Terraform reads GOOGLE_APPLICATION_CREDENTIALS from your environment
provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  layers = ["bronze", "silver", "gold"]
}

# One data lake bucket per layer: bronze-<project>, silver-<project>, gold-<project>
resource "google_storage_bucket" "lake" {
  for_each                    = toset(local.layers)
  name                        = "${each.key}-${var.project_id}"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
}

# BigQuery: silver = cleaned tables loaded by the pipeline, gold = dbt output
resource "google_bigquery_dataset" "silver" {
  dataset_id = "silver"
  location   = var.region
}

resource "google_bigquery_dataset" "gold" {
  dataset_id = "gold"
  location   = var.region
}