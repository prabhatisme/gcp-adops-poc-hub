variable "project_id" {
  description = "Billing-enabled Google Cloud project ID."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Use a standard Google Cloud project ID."
  }
}

variable "region" {
  description = "Region for Cloud Run and Artifact Registry."
  type        = string
  default     = "us-central1"
}

variable "bq_location" {
  description = "BigQuery dataset location."
  type        = string
  default     = "US"
}

variable "dataset_id" {
  description = "BigQuery dataset ID."
  type        = string
  default     = "adops"
  validation {
    condition     = can(regex("^[A-Za-z_][A-Za-z0-9_]{0,1023}$", var.dataset_id))
    error_message = "Use a valid BigQuery dataset ID."
  }
}

variable "image" {
  description = "Full container image URI. Use a digest or a unique tag for deployment."
  type        = string
}

variable "max_query_bytes" {
  description = "BigQuery query byte ceiling."
  type        = number
  default     = 100000000
  validation {
    condition     = var.max_query_bytes > 0 && floor(var.max_query_bytes) == var.max_query_bytes
    error_message = "Use a positive integer byte ceiling."
  }
}

variable "operator_members" {
  description = "Optional IAM members allowed to invoke the private Cloud Run HTTP API."
  type        = set(string)
  default     = []
  validation {
    condition     = alltrue([for member in var.operator_members : !contains(["allUsers", "allAuthenticatedUsers"], member)])
    error_message = "Use named operators or groups for the private service."
  }
}

variable "webhook_secrets" {
  description = "Map of known webhook environment variable names to existing Secret Manager secret IDs and versions."
  type = map(object({
    secret_id = string
    version   = string
  }))
  default = {}
  validation {
    condition = alltrue([
      for key, value in var.webhook_secrets : contains([
        "WEBHOOK_SECRET", "CRM_WEBHOOK_URL", "SLACK_WEBHOOK_URL"
      ], key) && can(regex("^[0-9]+$", value.version))
    ])
    error_message = "Use the supported webhook variable names and numeric secret versions."
  }
}

variable "webhook_apply" {
  description = "Enable outbound delivery on sync requests."
  type        = bool
  default     = false
}
