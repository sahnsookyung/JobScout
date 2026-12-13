# JobScout audit and rollout

The review started at `bae65d02`. The priorities below reflect the potential
effect on users. Commit IDs identify the fixes and their regression tests.

## Highest priority

| Finding | Fix | Commits |
| --- | --- | --- |
| A tenant header, stale browser state or an active task marker could select the wrong workspace. | Require verified tenant context outside local development. Refresh session expiry and memberships together. Claim and release Redis markers atomically and verify task scope for status, events and cancellation. | `17fde389`, `4e1b770f` |
| A signed database context could be used with row security disabled or a privileged runtime role. | Check forced row security and role privileges at transaction start. Supply policies for 28 tables, with separate read and write rules for shared jobs and their children. | `9bca1ff8`, `d4a1f5c0` |
| Some reads and writes trusted a fingerprint or record ID alone. | Check the account on resume writes and vector replacement. Scope matches, variants, dashboard totals, selections, cached results and evaluation retries to their owner and permitted workspace. | `3ab38487`, `ae114056`, `c9652003`, `36a3010d` |
| Endpoint overrides, configuration dumps, redirects and failure reports could disclose credentials or private content. | Limit automatic vendor credentials to the intended service, support explicit proxy credentials, omit sensitive fields from diagnostics, refuse delivery redirects and require TLS for SMTP login. | `75d7bb91`, `4d9ad9af`, `c3872c17`, `b746968b`, `bf2131b2` |
| Notification history retained verification links. Legacy adoption could record migrations without applying them. | Run pending migrations, preserve checksums, remove old verification message bodies and prevent new copies in history. Scope delivery and deduplication, limit queue retention and report failed sends. | `7f6b9b97`, `6a21161a` |

## Reliability, performance and deployment

| Finding | Fix | Commits |
| --- | --- | --- |
| Imported work lost its scope. A shared backfill lock could block unrelated tenants. | Keep identity on durable runs and Redis state. Pass tenant scope to worker batches, split scheduled repairs by workspace and enforce the same filter on targeted jobs. | `7ae2b35f`, `f7538170` |
| Manual retries could leave an unfinished run or start a global batch without platform privileges. | Authorize the action, commit the run before enqueueing and record publication failures and worker completion. | `761922d1` |
| Incomplete embedding responses could pair a vector with the wrong job. Cancellation could strand claims. | Validate response counts, release unfinished claims and count successful writes. | `2a713b28` |
| Status calls waited behind unrelated requests. Matching issued four progress queries and embedding collection lazily loaded each job’s related rows. | Share the HTTP connection pool without a request-wide lock, aggregate progress in one query and load requirements and benefits in batches. | `2f00a8e2`, `c9652003`, `f7538170` |
| Local Compose exposed services on all interfaces. Bootstrap containers received unrelated secrets and the scorer lacked its model libraries. | Bind published ports to loopback, narrow bootstrap credentials, install CPU scoring dependencies and correct local startup. Isolate configuration tests from the integration DSN. | `5643f271`, `954b5e18` |
| Registry checks flagged five locked Python packages and 13 frontend dependency entries. | Raise affected Python dependency floors and update the frontend lockfile within the existing manifest ranges. | `6a211d97`, `273ab0a1` |

## Verification

The backend run passed 3,744 tests and 21 subtests with disposable PostgreSQL
16, pgvector, pgcrypto and Redis. Four schema checks used separate local databases
in place of Testcontainers. Six Docker end-to-end tests were excluded because
the daemon did not respond. Compose configuration checks passed, including a
check that five Mailpit clients received no SMTP credentials.

The frontend passed 636 tests, type checking and linting. Ruff passed on changed
Python files. Gitleaks found no matches in the history scanned. The Grype database
refresh ran out of local disk space, so dependency verification used the
version-specific PyPI advisory lists for 152 packages and npm audit for both
lockfiles. Those checks reported no remaining entries. Container images and
live providers were outside these checks.

## Deployment checklist

1. Back up the database. Test the migration on a staging copy using the migration role.
   Run `uv run --frozen python -m database.bootstrap` and then repeat with `--check`.
   Migration 106 clears the body of historical email verification messages.
   Rolling back application code cannot restore that content.
2. For hosted deployments, verify all 28 tables and restricted runtime roles
   **before** rolling out workers and web servers with signed contexts.
   Follow the [RLS instructions](../../database/rls/README.md). An existing hosted
   activation migration must remain authoritative. Standalone policies require
   separately provisioned keys, roles, membership checks and privileged maintenance.
3. Update web and worker processes together. Drain older queues before switching
   where possible. An old message without a tenant can only target global job data.
   Protect Redis as sensitive storage. Pending delivery jobs still contain the
   recipient and message needed for delivery.
4. Verify two accounts in two workspaces, including shared job reads, denied
   cross-workspace writes, cancellation and retries. Use a disposable database
   for the tests in `tests/integration/database/`.
5. Run the Docker end-to-end suite on a host with a responsive daemon. Verify
   the scorer image, model bootstrap, upload volume permissions and notification
   delivery through Mailpit. The local Compose files assume a single trusted host.
   Keep the orchestrator and queue private in hosted deployments.
