# Application logs and container metrics
Copy .env.example to .env, fill credentials, chmod 600 .env, then run docker compose config --quiet and docker compose up -d --build on a Linux Docker host. Grafana is bound to localhost:3000; use SSH tunneling or HTTPS reverse proxy.

## Application logs

Attach the app container to the monitoring Compose network. The default name is `loki_default` if the project directory is named `loki` and the Compose project name is not overridden. Configure the application logger to push to `http://loki:3100/loki/api/v1/push` (or `http://localhost:3100/loki/api/v1/push` when running the app directly on your local machine outside Docker) using HTTP Basic Auth (`LOKI_USER` and `LOKI_PASSWORD` from `.env`) and send the stream label `job=application`. Add `service=warehouse` or the actual service name. Query `{job="application", service="warehouse"}` in Grafana Explore (log in with `GRAFANA_USER` and `GRAFANA_PASSWORD`). No application log volume is needed.

For a remote app, use an authenticated HTTPS reverse proxy for the push endpoint and keep Loki's port private.

## Container metrics

Alloy sends container CPU usage and memory working set to Prometheus. Alloy has no log collector. Prometheus also scrapes monitoring service telemetry.

## Archive and retention

Daily archive at 00:30 Asia/Kolkata, retry every five minutes until the next day becomes due. Archives contain previous calendar day's collected application logs, not a Loki database backup. First archive may be partial or empty if installed recently. Late-arriving logs after export are not included. A failed backup is NOT a retention lock: Loki deletes expired data independently. Monitor backup health and logs, and investigate immediately. Docker health status alone does not send notifications. For strict no-loss requirements use durable S3 primary storage or continuous independent archival instead. S3 permissions: PutObject and GetObject on the archive prefix, plus multipart upload permissions as needed. Prefer temporary credentials or an IAM role. Bucket must block public access. Archive uses SSE-S3; configure lifecycle separately.

Loki retention is 8 days (192 hours), asynchronous. Prometheus retention is 15 days. API request metrics require instrumentation or suitable access logs. Alloy is privileged and has Docker socket access. Use only on a trusted host. Images use latest tags for initial testing; pin tested versions for production. No live Docker or AWS integration test has been performed.
