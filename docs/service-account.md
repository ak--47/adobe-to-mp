# Runtime service account

Cloud Function `adobe-transform` (gen2, `us-central1`, project `mixpanel-gtm-training`) runs as
`adobe-transform-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com`. Until 2026-12-08 it ran as the default
compute account (`1078767167468-compute@developer.gserviceaccount.com`). A token for that account was stolen on
2026-12-08 (incident: `mixpanel-power-tools/research/incident-2026-12-08-api-scan/`), and the account is now disabled.

`scripts/deploy.sh` passes `--service-account` on every deploy, so a redeploy keeps the account.

On 2026-12-08 the account was set with `gcloud run services update adobe-transform --service-account ...` on the
function's Cloud Run service, not a redeploy: the local checkout had uncommitted changes to `index.js`. The function
resource (`gcloud functions describe`) may still show the old account until the next `scripts/deploy.sh` run.

## What it calls with its runtime identity (ADC)
- Cloud Storage read of `cloud_path` and write to `dest_path`, both `gs://` URIs from the request body:
  `function.js:83`, `index.js:15,223-239,264-267,305-322,541-548`.
  Role: `roles/storage.objectUser` on bucket `adobe_to_mixpanel` (the only Adobe bucket in the project).
  Any other bucket a caller passes needs the same grant on that bucket.
- Logging: `@google-cloud/logging-bunyan` with `redirectToStdout: true` (`logger.js:26-30`), so it writes to stdout. No role.
- No BigQuery, Secret Manager, Vertex, Pub/Sub, or outbound ID tokens.

## Callers
- No known caller in `~/code` and no Cloud Scheduler job. No `run.invoker` bindings. Callers authenticate with
  their own identity (for example `gcloud auth print-identity-token` as a project owner).

## Local runs, no keys
AK holds `roles/iam.serviceAccountTokenCreator` on the runtime account. `.env` (gitignored) has:
```
GCP_SERVICE_ACCOUNT=adobe-transform-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com
# gcloud auth application-default login --impersonate-service-account=$GCP_SERVICE_ACCOUNT
```

## Follow-ups (not done in this pass)
- Plain env secrets to move into Secret Manager: none (deployed env is `NODE_ENV`, `LOG_EXECUTION_ID`).
- `.env.yaml` has a commented `GOOGLE_APPLICATION_CREDENTIALS` key-file entry. Keep it unused.
- Commit or drop the uncommitted `index.js` change, then redeploy with `scripts/deploy.sh` so the function config matches.
- `main` is behind `improvmenets`, which holds the deployed code and the deploy script.
