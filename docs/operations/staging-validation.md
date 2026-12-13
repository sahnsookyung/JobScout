# Staging validation and NVIDIA model selection

Run from the repository root with dependencies installed. Run each check separately.
The runner never executes all live services by default. Append `--json` for a result
array. Exit 0 means the requested checks completed, possibly with catalog warnings.
Exit 1 indicates failure. Exit 2 indicates a blocked or skipped check, or invalid flags.

## Find replacement models

```sh
rtk proxy uv run --frozen python -m scripts.validate_staging --live catalog
```

This reads the [public NVIDIA model list](https://integrate.api.nvidia.com/v1/models)
without using an API key or making inference requests. The result compares the
configured review, résumé generation and extraction models with that list.
Disabled routes are identified so an operator can check them before activation.

Platform administrators can also open **Job Management → Job inventory → NVIDIA
model alternatives** or use `GET /api/pipeline-runs/llm-evaluations/providers/alternatives`.
For each candidate, expand the model name to get the test command for that task.

- **Higher version** compares numeric versions within a recognized family and tier.
  The catalog does not guarantee that a candidate is a supported replacement.
  A change in model size or a date-coded release alone does not qualify.
- **Same family** and **other candidate** indicate alternatives to evaluate. The
  ranking excludes recognized embedding, safety, reranking and preview models.
- **Unlisted** means an ID was absent from a successful catalog read.
  [NVIDIA describes how hosted model availability can change](https://docs.nvidia.com/aiq-blueprint/2.2.0/customization/swapping-models.html).
  Verify the model with a real request before removing it. If the catalog fails,
  the server can return a snapshot up to one day old with unknown availability.
- Each server process normally refreshes the public catalog hourly. While the
  panel is open, it checks for failure signals every two minutes and on new review
  failures. An explicit missing-model response from NVIDIA marks the model
  unavailable in Redis for 15 minutes, even when it remains listed. The panel
  excludes known unavailable candidates. Status data and recommendations are
  advisory and never change a running model or forward work to a new provider.

To receive change alerts while the dashboard is closed, enable
`JOBSCOUT_NVIDIA_CATALOG_MONITOR_ENABLED=true` on the evaluation worker and
[configure operator alerts](provider-outages.md#operator-alerts). The regular
unpaused recovery sweep checks the public list at most once every six hours
across workers using the same Redis database. Only enabled routes generate
change notices. An unchanged set of missing models and higher versions does not
trigger a second notice. Discord directs administrators to the panel and omits
configured model IDs.

## Verify a model before switching

These checks make real NVIDIA requests and may use paid quota. Use staging keys.
Each distinct configured model gets one synthetic request per task, capped at
512 output tokens, even when automatic routing is disabled. No fallback hides a
failed check. Use the candidate form to send just one request.

```sh
rtk proxy uv run --frozen python -m scripts.validate_staging --live nvidia
rtk proxy uv run --frozen python -m scripts.validate_staging --live nvidia --task extraction --candidate nvidia/nemotron-3.5-super-vl-120b-a12b
```

The example ID is a candidate. Refresh the catalog before use. Task values are
`review`, `extraction` and `resume`. The checks use the configured NVIDIA entry
or `NVIDIA_API_KEY`. Extraction prefers `NVIDIA_EXTRACTION_API_KEY`.
A successful small structured response does not establish quality, capacity,
latency or full schema compatibility. Before rollout, compare representative
synthetic samples, verify the context window and quota, and keep a tested rollback
model. The normal settings are `NVIDIA_MODEL`, `NVIDIA_EXTRACTION_MODEL`,
`NVIDIA_EXTRACTION_FALLBACK_MODELS`, and `RESUME_GENERATION_MODEL`. An explicitly
configured review model takes precedence over the default.

### Check a full NVIDIA résumé

The opt-in test below sends a synthetic application through the configured
NVIDIA résumé generator. It uses the full output schema and token limit,
so it consumes more quota than the small probe. Set `NVIDIA_API_KEY` and use
Docker or isolated `TEST_DATABASE_URL` and `TEST_REDIS_URL` services.

```sh
JOBSCOUT_LIVE_NVIDIA_RESUME=1 rtk proxy uv run --frozen python -m pytest -q -rs tests/integration/integration_test_nvidia_resume.py
```

Check for a pass. A skip means the live check did not run. The test requires
a fresh AI draft within 30 seconds, validates its evidence after reading it
back from PostgreSQL, and checks Markdown, HTML and Word exports. A fallback
draft fails this check. To evaluate another hosted model, set
`RESUME_GENERATION_MODEL` for the test process.

## Validate upstream services

| Check | Command and conditions |
| --- | --- |
| Scraping | `rtk proxy uv run --frozen python -m scripts.validate_staging --live scrapers --site tokyodev --site japandev` uses configured JobSpy settings and requires an API token. One task requests one job per selected site. The check validates the result without importing it. An empty sample requires checking filters and parser drift. |
| External seed | Use `--live scrapers --site seed:tokyodev` only where enabled. The signed worker check reserves a real source budget and cooldown. Hosted deployment policy can block this check. |
| Discord | `rtk proxy uv run --frozen python -m scripts.validate_staging --live discord` queues one labeled test. The runner and worker must both use `JOBSCOUT_ENV=staging` and the same staging `REDIS_URL`. Enable alerts, disable notification dry run and use a dedicated test webhook on the worker. Confirm receipt in the channel. A worker timeout leaves delivery unconfirmed. Inspect the queue before repeating. |
| Docker | `rtk proxy uv run --frozen python -m scripts.validate_staging --live docker` checks the daemon and merged Compose configuration, then builds and runs the six microservice tests from committed HEAD. It uses temporary test settings and an isolated project with dedicated cleanup. It can pull large images and the reranker model. All six named tests must run and pass. |

## Verify two hosted sign-ins

Use a staging instance with Google authentication, Turnstile and two disposable
accounts permitted by signup policy. Install the frontend dependencies and
Playwright Chromium. A developer must complete the interactive challenges.

```sh
JOBSCOUT_LIVE_AUTH=staging JOBSCOUT_STAGING_URL=https://staging.example.org/ \
  rtk proxy uv run --frozen python -m scripts.validate_staging --live auth
```

Use the HTTPS application root. The runner requires a staging hostname label
or an `X-JobScout-Environment: staging` response header. Use an unused account A,
a different account B, then A again. Follow the prompts, including waits for
the auth rate window. Checks cover the exchange, client-side Turnstile
completion, workspace identity, session restoration, logout, browser Back,
and cleanup of synthetic local data. The exchange does not report whether an
account was newly provisioned. Confirm that separately in staging. The test
does not start a paid AI job or verify server-side challenge enforcement for it.

The offline browser rehearsal uses intercepted responses and needs no accounts.

```sh
rtk proxy node --test web/frontend/validation/hosted-auth.offline.mjs
```
