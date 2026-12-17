output "bucket_names" {
  value = [for b in google_storage_bucket.lake : b.name]
}

