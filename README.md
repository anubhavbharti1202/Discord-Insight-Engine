# Discord Insight Engine 2.0

A single-server Discord membership and availability pipeline. The HTTP function collects a complete roster, validates it and writes one PostgreSQL transaction. Supabase handles availability, hourly forecasting and period rollups. All time boundaries use UTC.

## Deployment

- Use the Engine-2.0 branch and the Source directory. The entry point is run_discord_pull on Python 3.12. Historical scripts and schemas in archive are for reference only. Do not deploy them.
- Run `python -m unittest discover -s tests -v` from the repository root. The suite uses test doubles and requires no secrets. Cloud Build runs it before deployment.
- This pipeline updates an existing authenticated Gen2 function. The preflight checks required settings privately and stops before deploying if they are missing. It needs permission to describe that function. Cloud Build and the runtime must be in the same project. Use a private, separately configured project for staging.
- For initial provisioning, configure DB_HOST, DB_USER, DB_NAME, DISCORD_GUILD_ID and GOOGLE_CLOUD_PROJECT on the function privately. The database uses TLS and the transaction pooler. Keep the bot token and DB password in Secret Manager. Runtime secret names are discord-token and db-password. Never commit actual environment files. Enable member and presence intents. Keep HTTP invocation authenticated.
- Use a single writer per database. The deployment retains existing environment variables and updates the project setting only. Keep the deployment service account and the runtime identity separate. Validate the new Cloud Run revision and check the next scheduled pull before retiring any previous revision.
- SQL migrations in db/migrations are incremental changes for an existing DIE 2.0 schema, not a bootstrap. They have already been applied on the original instance. Check the Supabase migration ledger before applying to another instance.

## Operations

Run db/health.sql as the database owner. It does not modify data. Inspect the latest collection time, due hours and rollups, job results and resource counters. Do not assume a successful cron invocation implies fresh Discord data.

| Component | Schedule | Interpretation |
| --- | --- | --- |
| Sync | Every 15 minutes | A committed roster update records a bounded heartbeat even with zero changed members. The previous writer has no collection timestamp. |
| Availability | Minutes 03, 18, 33, 48 | Missing or late heartbeats need investigation. Monitoring does not suppress snapshots. |
| EWMA | Minute 55 | Check for any missing eligible hour even if the job succeeded. |
| Daily rollups | 23:50 | Only one record per source day and processing type is expected. |
| Year to date | Last day, 23:55 | Verify closed periods against the monthly source. |
| Recovery | 00:07 and 12:07 | Retry missing logs in the last seven complete days. During days 1–7 also check the previous month close. |
| Cleanup | 00:10 | Keep today plus seven days for recovery. Preserve partial periods until reviewed. |

A missing log is the signal for recovery. Do not delete a processing log manually. Additive daily processing assumes target writes and log inserts are atomic. Inspect missing raw dates, partial periods and any warnings before manual corrections. Never fabricate missing observations. A normal month-end run takes precedence over recovery.

When Discord reports a later join time for a current member, die_ops.join_review stores the two timestamps once for review. No historical event is rewritten. Keep reviews private. After validating a membership period independently, reconcile it in a separate audited transaction. An active boost closes at the detected departure time in the same transaction as the roster deletion.

For a regression, route traffic to the last verified function revision. When reverting source, preserve the updated build configuration and private runtime settings. Disable only die_rollup_recovery if necessary. Check the six original jobs and preserve the processing log. The new monitoring tables and functions live in a private schema, with no client policies.
