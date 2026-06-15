# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "pubsub_topic" {
  description = "Pub/Sub topic name"
  value       = google_pubsub_topic.main.name
}

output "pubsub_subscription" {
  description = "Pub/Sub subscription name"
  value       = google_pubsub_subscription.main.name
}

output "bigquery_table" {
  description = "BigQuery sentiment results table (project:dataset.table)"
  value       = "${var.project_id}:${google_bigquery_dataset.main.dataset_id}.${google_bigquery_table.sentiment_results.table_id}"
}

output "dataflow_temp_bucket" {
  description = "GCS bucket for Dataflow temp/staging files"
  value       = google_storage_bucket.dataflow_temp.name
}

output "producer_service_account" {
  description = "Service account email for the producer script"
  value       = google_service_account.producer.email
}

output "dataflow_worker_service_account" {
  description = "Service account email for the Dataflow pipeline"
  value       = google_service_account.dataflow_worker.email
}
