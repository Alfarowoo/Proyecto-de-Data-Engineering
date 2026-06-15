# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "project_id" {
  description = "GCP project ID where resources will be created."
  type        = string

  validation {
    condition     = length(var.project_id) > 0
    error_message = "project_id must not be empty."
  }
}

variable "region" {
  description = "GCP region for resource deployment."
  type        = string
  default     = "us-central1"
}

variable "bq_dataset_id" {
  description = "BigQuery dataset ID (will be created if it doesn't exist)."
  type        = string
  default     = "crypto_sentiment"
}

variable "labels" {
  description = "Common labels applied to all billable resources."
  type        = map(string)
  default = {
    project     = "crypto-sentiment-analyzer"
    environment = "portfolio"
    managed_by  = "terraform"
  }
}
