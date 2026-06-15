# ---------------------------------------------------------------------------
# Real-Time Crypto Sentiment Analyzer — Terraform
# ---------------------------------------------------------------------------
# Provisions all required GCP resources:
#   - Pub/Sub topic + subscription
#   - BigQuery dataset + table
#   - Service Accounts with least-privilege IAM roles
#   - (Optional) Cloud Storage bucket for Dataflow temp/staging files
# ---------------------------------------------------------------------------

terraform {
  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.0, < 7.0"
    }
  }

  # -----------------------------------------------------------------------
  # Uncomment and configure to store state in a remote GCS bucket:
  # backend "gcs" {
  #   bucket = "my-terraform-state-bucket"
  #   prefix = "crypto-sentiment"
  # }
  # -----------------------------------------------------------------------
}

# ---------------------------------------------------------------------------
# Provider
# ---------------------------------------------------------------------------
provider "google" {
  project = var.project_id
  region  = var.region
}

# ---------------------------------------------------------------------------
# Local helpers
# ---------------------------------------------------------------------------
locals {
  name_prefix = "crypto-sentiment"
}

# ---------------------------------------------------------------------------
# Pub/Sub
# ---------------------------------------------------------------------------
resource "google_pubsub_topic" "main" {
  name                       = "${local.name_prefix}-topic"
  labels                     = var.labels
  message_retention_duration = "86400s" # 1 day
}

resource "google_pubsub_subscription" "main" {
  name                       = "${local.name_prefix}-sub"
  topic                      = google_pubsub_topic.main.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days

  # Prevent duplicate delivery of messages older than this
  retain_acked_messages = false

  expiration_policy {
    ttl = "" # never expire
  }
}

# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------
resource "google_bigquery_dataset" "main" {
  dataset_id                  = var.bq_dataset_id
  friendly_name               = "Crypto Sentiment Analysis"
  description                 = "Stores real-time crypto tweet sentiment analysis results."
  location                    = var.region
  labels                      = var.labels
  delete_contents_on_destroy  = false

  # Access defaults to the project-level IAM policy.
}

resource "google_bigquery_table" "sentiment_results" {
  dataset_id = google_bigquery_dataset.main.dataset_id
  table_id   = "sentiment_results"
  labels     = var.labels

  description = "Real-time sentiment analysis results for cryptocurrency tweets."

  # Partition by ingestion date for cost-effective queries
  time_partitioning {
    type  = "DAY"
    field = "processing_timestamp"
  }

  clustering = ["symbol", "sentiment_label"]

  schema = jsonencode([
    { "name": "id",                  "type": "STRING",  "mode": "REQUIRED" },
    { "name": "tweet_text",          "type": "STRING",  "mode": "NULLABLE" },
    { "name": "sentiment_text",      "type": "STRING",  "mode": "NULLABLE" },
    { "name": "processed_text",      "type": "STRING",  "mode": "NULLABLE" },
    { "name": "crypto_currency",     "type": "STRING",  "mode": "NULLABLE" },
    { "name": "symbol",              "type": "STRING",  "mode": "NULLABLE" },
    { "name": "sentiment_label",     "type": "STRING",  "mode": "REQUIRED" },
    { "name": "sentiment_compound",  "type": "FLOAT",   "mode": "NULLABLE" },
    { "name": "sentiment_pos",       "type": "FLOAT",   "mode": "NULLABLE" },
    { "name": "sentiment_neg",       "type": "FLOAT",   "mode": "NULLABLE" },
    { "name": "sentiment_neu",       "type": "FLOAT",   "mode": "NULLABLE" },
    { "name": "source",              "type": "STRING",  "mode": "NULLABLE" },
    { "name": "user_followers",      "type": "INTEGER", "mode": "NULLABLE" },
    { "name": "is_retweet",          "type": "BOOLEAN", "mode": "NULLABLE" },
    { "name": "ingestion_timestamp", "type": "TIMESTAMP","mode": "REQUIRED" },
    { "name": "processing_timestamp","type": "TIMESTAMP","mode": "REQUIRED" },
  ])
}

# ---------------------------------------------------------------------------
# Cloud Storage — Dataflow temp / staging
# ---------------------------------------------------------------------------
resource "google_storage_bucket" "dataflow_temp" {
  name                        = "${var.project_id}-${local.name_prefix}-dataflow"
  location                    = var.region
  uniform_bucket_level_access = true
  labels                      = var.labels
  force_destroy               = false

  lifecycle_rule {
    condition {
      age = 14
    }
    action {
      type = "Delete"
    }
  }
}

# ---------------------------------------------------------------------------
# Service Accounts & IAM  (Least Privilege)
# ---------------------------------------------------------------------------

# Producer SA — only needs pubsub.publisher
resource "google_service_account" "producer" {
  account_id   = "${local.name_prefix}-producer"
  display_name = "Crypto Sentiment Producer"
  description  = "Publishes simulated tweets to Pub/Sub."
}

resource "google_pubsub_topic_iam_member" "producer_publisher" {
  topic  = google_pubsub_topic.main.name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.producer.email}"
}

# Dataflow Worker SA — subscriber on Pub/Sub, writer on BigQuery + GCS
resource "google_service_account" "dataflow_worker" {
  account_id   = "${local.name_prefix}-dataflow-worker"
  display_name = "Crypto Sentiment Dataflow Worker"
  description  = "Reads from Pub/Sub, writes to BigQuery, accesses GCS temp files."
}

resource "google_pubsub_subscription_iam_member" "worker_subscriber" {
  subscription = google_pubsub_subscription.main.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

resource "google_bigquery_dataset_iam_member" "worker_bq_data_editor" {
  dataset_id = google_bigquery_dataset.main.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

resource "google_bigquery_dataset_iam_member" "worker_bq_user" {
  dataset_id = google_bigquery_dataset.main.dataset_id
  role       = "roles/bigquery.user"
  member     = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

resource "google_storage_bucket_iam_member" "worker_gcs_admin" {
  bucket = google_storage_bucket.dataflow_temp.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

resource "google_project_iam_member" "worker_dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

# ---------------------------------------------------------------------------
# Dataflow requires the Compute Engine default SA to impersonate the custom worker SA.
# Uses data source to resolve the numeric project number (required, project ID won't work).
data "google_project" "current" {}

resource "google_service_account_iam_member" "dataflow_worker_impersonation" {
  service_account_id = google_service_account.dataflow_worker.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${data.google_project.current.number}-compute@developer.gserviceaccount.com"
}
# ---------------------------------------------------------------------------

# (outputs moved to outputs.tf)
