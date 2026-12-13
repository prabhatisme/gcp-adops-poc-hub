output "service_url" {
  value = google_cloud_run_v2_service.adops.uri
}

output "artifact_repository" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.adops.repository_id}"
}

output "telemetry_topic" {
  value = google_pubsub_topic.adops["adops-telemetry"].name
}

output "dead_letter_subscription" {
  value = google_pubsub_subscription.dead_letter.name
}

output "bigquery_dataset" {
  value = "${var.project_id}.${google_bigquery_dataset.adops.dataset_id}"
}

output "diagnostics_account" {
  value = google_service_account.identity["diagnostics"].email
}
