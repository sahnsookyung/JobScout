# Handling scraper and model outages

Use the [staging validation guide](staging-validation.md) to discover and test
NVIDIA replacements, sample a source, check Discord delivery, run the Docker
suite or verify two hosted accounts.

## Triage

| Symptom | What to check | Recovery |
| --- | --- | --- |
| A search returns zero jobs | Read the per-site results. JobSpy distinguishes `empty`, `partial_failure`, `failed`, `skipped` and `success`. | Keep successful imports. Check the parser if invalid records increased. Confirm the previous task ended before submitting again. |
| Hosted source reports `partial` | Review fetched, imported and skipped counts plus the bounded warnings. Compare with the previous successful fetch. | Fix the rejected fields or stale input. Avoid replaying successful sites. |
| Source or review reports a limit | Check `code`, `retryable`, `retry_after_seconds` and the HTTP `Retry-After` header when present. | Wait until the deadline. Check account usage for `llm.account_quota`. The daily scraper budget resets at midnight UTC. |
| Provider reports `unsupported_model` | Confirm the exact model and endpoint with the provider. [NVIDIA documents an example of model retirement with HTTP 410](https://docs.nvidia.com/nemo/retriever/latest/extraction/troubleshoot/). | Test a replacement before updating configuration. The chain skips a confirmed unavailable model for 15 minutes and can use an already configured fallback. |
| Provider reports `endpoint_not_found` or `invalid_auth` | Verify the base path and API version privately, then check the key, permissions and account. The status response displays only the origin. | Correct the configuration before retrying. An ambiguous 404 or 410 or a rejected credential stops the chain. |
| Queue unavailable | Check Redis connectivity, worker readiness, queue depth and failed jobs. | Restore service, check pending evaluations and run recovery only for eligible jobs. Alerts use the same queue infrastructure, so monitor it independently. |

## API behavior

- `POST /api/pipeline/source-fetch` returns counts and `status`. A valid empty response is successful. Mixed or skipped rows can produce `partial`. A rejected worker response cannot become a successful empty fetch. The source catalog at `GET /api/pipeline/sources?include_status=true` retains the last success across failures.
- Review creation at `POST /api/matches/{match_id}/llm-evaluations` and retry at `POST /api/matches/{match_id}/llm-evaluations/{evaluation_id}/retry` distinguish a provider cooldown from an account limit. For accepted work, inspect the resulting evaluation's status, error code and provider message. Queue acceptance alone does not establish that the model completed the review.
- For source and review failures, branch on the error code and retry flag. Display the public message. A delay is the earliest allowed retry. Only explicitly scheduled or deferred work promises an automatic attempt. Keep the existing job and evaluation IDs when checking status after an interrupted request.
- JobSpy submission retries only connection timeouts. A lost response can mean the server already started work. Polling retries share the task deadline. Each site uses a separate task and lock, so check capacity before enabling large multi-site configurations.

## Operator alerts

1. Create a dedicated Discord webhook in a restricted operations channel. Keep the URL out of Git, browser builds, shared environment files and user notification settings.
2. Set `JOBSCOUT_OPS_ALERTS_ENABLED=true` in the producer and notification worker environments. For `docker-compose.microservices.yml`, use `.env` for the flag and an untracked `.env.ops` for `JOBSCOUT_OPS_DISCORD_WEBHOOK_URL`. Only the notification worker needs the secret. Use the same `REDIS_URL` for producers and the worker.
3. Recreate the affected services. `NOTIFICATION_DRY_RUN=true` suppresses delivery. Keep the notification worker and RQ scheduler running. To disable the integration, turn the flag off on producers and workers.
4. In staging, use a synthetic failure and a test channel to verify delivery. Confirm that account notifications are unchanged. Check the failed-job registry if the webhook is missing or rejected.

Delivery is best effort. Identical component, provider and category combinations are suppressed installation-wide for 15 minutes. The event carries a bounded category, known provider label and optional wait. It omits account identifiers, source content, model names, prompts, raw responses and secrets. The sender disables [Discord mentions](https://docs.discord.com/developers/resources/webhook) and schedules at most two retries for transport failures, 429s or server errors. It uses [Discord retry hints](https://docs.discord.com/developers/topics/rate-limits) when available.

## Staging checks before rollout

1. Run the [database and tenant rollout checks](repository-audit.md#deployment-checklist) and Docker end-to-end tests. Use the restricted application roles. Try two accounts in separate workspaces against identical jobs and different resumes. Sign out during polling, sign in as the other account, reload and use browser Back. Verify isolation of results, errors, pending work and retry controls. Test hosted identity verification and membership revocation.
2. As a platform administrator, read `GET /api/pipeline-runs/llm-evaluations/providers`. Run `POST /api/pipeline-runs/llm-evaluations/providers/canary` with a small approved budget. This makes live structured-output calls for configured review providers. Test job extraction separately on a synthetic public job and check embedding dimensions before any model change.
3. Replay sanitized fixtures for each source, including empty results, schema drift, partial records, expired tasks and 200 responses with failure bodies. Confirm one small live fetch per enabled source where allowed.
4. Use test adapters for throttling, exhausted quota, revoked credentials, retired models and timeouts. Confirm fallback follows configuration. Restart workers during a cooldown and verify that recovery, manual retry and concurrent jobs respect it without double charging or duplicate imports.
5. Exercise a Redis interruption and a Discord 429 in staging. Verify that work fails safely where a quota is required, that delayed retries survive, and that external monitoring detects a stopped queue. Inspect logs and the test message for private data.
