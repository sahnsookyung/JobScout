# Hosted row security

Use `owner_policies.sql` only on a bootstrapped, dedicated PostgreSQL database
without an existing activation migration. It assumes the public schema, UUID
identities, and pgcrypto installed in public. The private cloud distribution
supplies its own activation and privileged functions. Keep that deployment's
policies in place. The standalone SQL does not implement login, membership
verification, administrative repair discovery, or retention.

Before enabling signed contexts or deploying an updated runtime to a hosted
database, confirm its activation migration enables **and forces** row security
on all 28 tables in `database.database.RLS_TABLES`. This includes `tenant`,
`job_post`, `job_post_source`, `job_requirement_unit`,
`job_requirement_unit_embedding`, `job_offerings_profile`, and `job_benefit`.
The first transaction will fail if any required table is missing or unprotected.

1. Test in staging. Use separate migration, provisioning and restricted runtime
   roles. Revoke public schema creation from untrusted roles. Runtime roles must
   have no ownership, role administration, superuser, BYPASSRLS, TRUNCATE, or
   access to the signing key. Grant only the table operations needed by each
   service. Grant web and matching workers read-only catalog access. Restrict
   catalog writes to the ingestion service. Keep settings administration separate.
2. In one migration transaction, run the SQL as a trusted administrator. Use a
   parameterized insert into `jobscout_rls.context_key(secret)` with the UTF-8
   bytes of the same high-entropy value provided to the application through
   `JOBSCOUT_DB_CONTEXT_SECRET`. Keep bound parameters out of logs. Grant
   `USAGE ON SCHEMA public`, `USAGE ON SCHEMA jobscout_rls` and
   `EXECUTE ON FUNCTION jobscout_rls.identity()` to each runtime role. Commit
   only after grants and key setup succeed. No application role needs access to
   the key table. Rotate the database and application values together.
3. Verify authenticated membership in trusted middleware before installing the
   owner and tenant with `database_context`. Create a new session per identity.
   Use `JOBSCOUT_CLOUD_ACTIVATE_RLS=true` for all request and worker processes
   together. Ownerless contexts cannot see private rows. Account provisioning,
   ownerless maintenance, and cross-account scheduling need their own narrow
   privileged interfaces. Never point a request session at an administrator DSN.
4. Verify application reads and writes under two accounts in two workspaces
   before sending traffic. The transaction guard checks enforcement flags and
   role privileges. It cannot validate arbitrary custom policy expressions.
   Run `uv run python -m pytest tests/integration/database/test_owner_policies.py`
   against a disposable pgvector database as the test administrator to exercise
   the supplied policies. The test rolls back its roles, schema and fixtures.

The reference policies mirror the application split. Resumes and preferences
belong to the account. A private match requires the account and the selected
workspace. A global match is readable for its owner only on a global job.
Child rows require visible parents. Global catalog records can be read in
tenant sessions, including sources whose tenant matches their parent job.
Ingestion may change catalog rows and their children only in the job's exact
scope. Use a signed global context to modify shared catalog data.
Selection runs and evaluations use the exact tenant including
the global scope. Application roles should never receive grants on new tables
before their policies are reviewed.

See [PostgreSQL row security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html)
and [safe definer functions](https://www.postgresql.org/docs/current/sql-createfunction.html).
