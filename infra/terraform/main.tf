terraform {
  required_version = ">= 1.6, < 2.0"
  required_providers {
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 7.0"
    }
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}

locals {
  services = toset([
    "artifactregistry.googleapis.com", "bigquery.googleapis.com", "cloudbuild.googleapis.com",
    "iam.googleapis.com", "pubsub.googleapis.com", "run.googleapis.com", "secretmanager.googleapis.com",
  ])
  schema_sql = templatefile("${path.module}/../../sql/bigquery_schema.sql", {
    project = var.project_id
    dataset = var.dataset_id
  })
  runtime_env = {
    BACKEND         = "gcp"
    GCP_PROJECT     = var.project_id
    BQ_DATASET      = var.dataset_id
    BQ_LOCATION     = var.bq_location
    MAX_QUERY_BYTES = tostring(var.max_query_bytes)
    WEBHOOK_APPLY   = tostring(var.webhook_apply)
  }
}

resource "google_project_service" "api" {
  for_each           = local.services
  service            = each.key
  disable_on_destroy = false
}

resource "google_artifact_registry_repository" "adops" {
  location      = var.region
  repository_id = "adops"
  format        = "DOCKER"
  description   = "GCP AdOps service container images"
  depends_on    = [google_project_service.api["artifactregistry.googleapis.com"]]
}

resource "google_service_account" "identity" {
  for_each     = toset(["runtime", "push", "diagnostics"])
  account_id   = "adops-${each.key}"
  display_name = "AdOps ${each.key}"
  depends_on   = [google_project_service.api["iam.googleapis.com"]]
}

resource "google_project_service_identity" "pubsub" {
  provider   = google-beta
  service    = "pubsub.googleapis.com"
  depends_on = [google_project_service.api["pubsub.googleapis.com"]]
}

resource "google_service_account_iam_member" "push_token" {
  service_account_id = google_service_account.identity["push"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_project_service_identity.pubsub.email}"
}

resource "google_project_iam_member" "bq_jobs" {
  for_each = toset(["runtime", "diagnostics"])
  project  = var.project_id
  role     = "roles/bigquery.jobUser"
  member   = "serviceAccount:${google_service_account.identity[each.key].email}"
}

resource "google_bigquery_dataset" "adops" {
  dataset_id                 = var.dataset_id
  location                   = var.bq_location
  delete_contents_on_destroy = false
  depends_on                 = [google_project_service.api["bigquery.googleapis.com"]]
}

resource "google_bigquery_job" "schema" {
  job_id   = "adops_schema_${substr(sha256(local.schema_sql), 0, 24)}"
  location = google_bigquery_dataset.adops.location
  query {
    query              = local.schema_sql
    use_legacy_sql     = false
    create_disposition = ""
    write_disposition  = ""
  }
}

resource "google_bigquery_dataset_iam_member" "adops" {
  for_each = {
    runtime     = "roles/bigquery.dataEditor"
    diagnostics = "roles/bigquery.dataViewer"
  }
  dataset_id = google_bigquery_dataset.adops.dataset_id
  role       = each.value
  member     = "serviceAccount:${google_service_account.identity[each.key].email}"
}

resource "google_secret_manager_secret_iam_member" "webhook" {
  for_each   = toset([for value in var.webhook_secrets : value.secret_id])
  secret_id  = each.key
  role       = "roles/secretmanager.secretAccessor"
  member     = "serviceAccount:${google_service_account.identity["runtime"].email}"
  depends_on = [google_project_service.api["secretmanager.googleapis.com"]]
}

resource "google_cloud_run_v2_service" "adops" {
  name                = "adops-poc-hub"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = true

  template {
    service_account                  = google_service_account.identity["runtime"].email
    timeout                          = "240s"
    max_instance_request_concurrency = 4
    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }
    containers {
      image = var.image
      ports {
        container_port = 8080
      }
      resources {
        limits = { cpu = "1", memory = "512Mi" }
      }
      dynamic "env" {
        for_each = local.runtime_env
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = var.webhook_secrets
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = env.value.secret_id
              version = env.value.version
            }
          }
        }
      }
    }
  }

  lifecycle {
    precondition {
      condition = !var.webhook_apply || (
        contains(keys(var.webhook_secrets), "WEBHOOK_SECRET") &&
        (contains(keys(var.webhook_secrets), "CRM_WEBHOOK_URL") || contains(keys(var.webhook_secrets), "SLACK_WEBHOOK_URL"))
      )
      error_message = "Enable webhook delivery only with a signing secret and at least one destination."
    }
  }

  depends_on = [
    google_project_service.api["run.googleapis.com"], google_bigquery_job.schema,
    google_project_iam_member.bq_jobs, google_bigquery_dataset_iam_member.adops,
    google_secret_manager_secret_iam_member.webhook,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "push" {
  name     = google_cloud_run_v2_service.adops.name
  location = google_cloud_run_v2_service.adops.location
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.identity["push"].email}"
}

resource "google_cloud_run_v2_service_iam_member" "operator" {
  for_each = var.operator_members
  name     = google_cloud_run_v2_service.adops.name
  location = google_cloud_run_v2_service.adops.location
  role     = "roles/run.invoker"
  member   = each.key
}

resource "google_pubsub_topic" "adops" {
  for_each   = toset(["adops-telemetry", "adops-telemetry-dead-letter"])
  name       = each.key
  depends_on = [google_project_service.api["pubsub.googleapis.com"]]
}

resource "google_pubsub_topic_iam_member" "dead_letter_publish" {
  topic  = google_pubsub_topic.adops["adops-telemetry-dead-letter"].name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_project_service_identity.pubsub.email}"
}

resource "google_pubsub_subscription" "dead_letter" {
  name                       = "adops-telemetry-dead-letter-review"
  topic                      = google_pubsub_topic.adops["adops-telemetry-dead-letter"].id
  message_retention_duration = "604800s"
  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription" "push" {
  name                       = "adops-telemetry-push"
  topic                      = google_pubsub_topic.adops["adops-telemetry"].id
  ack_deadline_seconds       = 180
  message_retention_duration = "604800s"
  expiration_policy {
    ttl = ""
  }
  push_config {
    push_endpoint = "${google_cloud_run_v2_service.adops.uri}/ingest/pubsub"
    oidc_token {
      service_account_email = google_service_account.identity["push"].email
      audience              = google_cloud_run_v2_service.adops.uri
    }
  }
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "300s"
  }
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.adops["adops-telemetry-dead-letter"].id
    max_delivery_attempts = 5
  }
  depends_on = [
    google_cloud_run_v2_service_iam_member.push, google_service_account_iam_member.push_token,
    google_pubsub_topic_iam_member.dead_letter_publish, google_pubsub_subscription.dead_letter,
  ]
}

resource "google_pubsub_subscription_iam_member" "dead_letter_ack" {
  subscription = google_pubsub_subscription.push.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_project_service_identity.pubsub.email}"
}
