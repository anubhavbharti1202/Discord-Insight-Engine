"""DIE member sync. Python 3.12, discord.py 2.x, psycopg2-binary, functions-framework.

HTTP entry point: run_discord_pull. Existing tables and triggers in public.
Set DISCORD_GUILD_ID (numeric server ID), DB_HOST (Supabase transaction pooler),
DB_USER and optionally DB_NAME (postgres). Use the same injected DISCORD_BOT_TOKEN
and DB_PASSWORD or GOOGLE_CLOUD_PROJECT with google-cloud-secret-manager.
Keep Server Members and Presence intents enabled. Optional diagnostics use the private die_ops schema.

MAX_DEPARTURES optionally sets a per-run safety cap. Default: 5% rounded up,
at least five. A blocked run changes nothing. Verify genuine mass departures
before temporarily increasing the cap. Never point this at a different guild
using the same single-server database. Keep the scheduler authenticated.
"""
import asyncio
import logging
import os
import time
from contextlib import closing
from datetime import datetime, timezone
from itertools import islice

import discord
import functions_framework
import psycopg2
from psycopg2.extras import execute_values

try:
    from dotenv import load_dotenv
except ImportError:
    pass
else:
    load_dotenv(override=False)

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("die.sync")
log.setLevel(logging.INFO)
BATCH_SIZE = 500
LOCK_ID = 72615001  # All writers of this single-guild snapshot must use this key.
_secret_client = None


class SyncError(Exception):
    """Only use messages safe to write to operational logs."""


def required(name):
    value = os.getenv(name)
    if not value:
        raise SyncError(f"Missing environment variable {name}")
    return value


def secret(name, secret_id):
    value = os.getenv(name)
    if value:
        return value
    global _secret_client
    project = required("GOOGLE_CLOUD_PROJECT")
    if _secret_client is None:
        from google.cloud import secretmanager
        _secret_client = secretmanager.SecretManagerServiceClient()
    path = f"projects/{project}/secrets/{secret_id}/versions/latest"
    result = _secret_client.access_secret_version(
        request={"name": path}, timeout=10, retry=None
    )
    return result.payload.data.decode("utf-8")


def connect_to_db():
    return psycopg2.connect(
        host=required("DB_HOST"), port=6543, dbname=os.getenv("DB_NAME", "postgres"),
        user=required("DB_USER"), password=secret("DB_PASSWORD", "db-password"),
        sslmode="require", connect_timeout=10, application_name="die_member_sync",
    )


def batches(items):
    iterator = iter(items)
    while batch := list(islice(iterator, BATCH_SIZE)):
        yield batch


def utc(dt):
    # Discord supplies UTC-aware timestamps.
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


# Row order shared by the insert and update. Use strings for time values in
# VALUES so PostgreSQL can resolve them against the actual column types.
FIELDS = (
    "discord_id", "username", "display_name", "top_role", "current_status",
    "roles", "num_roles", "boosting_since", "permissions", "screening_pending",
    "member_since", "joined_discord",
)



async def snapshot(guild):
    if guild is None or guild.unavailable:
        raise SyncError("Configured guild missing or unavailable")
    if not guild.chunked:
        await guild.chunk(cache=True)
    # The cache also retains online presences from the initial guild event.
    members = guild.members
    expected = guild.member_count
    if (not expected or len(members) != expected or guild.unavailable
            or guild.me is None):
        raise SyncError(f"Unverified snapshot: expected={expected} got={len(members)}")
    rows = {}
    comma_roles = set()
    for m in members:
        if m.joined_at is None or m.id in rows or m.guild.id != guild.id:
            raise SyncError("Missing join time, duplicate member or wrong guild")
        roles = m.roles
        names = [r.name for r in roles]
        # Existing SQL views split on commas. Do not silently rename roles.
        comma_roles.update(r.id for r in roles if "," in r.name)
        rows[m.id] = (
            m.id, m.name, m.display_name, roles[-1].name if roles else None,
            str(m.status), ",".join(names), len(names),
            m.premium_since.isoformat() if m.premium_since else None,
            str(m.guild_permissions), m.pending, utc(m.joined_at), m.created_at.isoformat(),
        )
    if guild.me.id not in rows:
        raise SyncError("Sync bot missing from snapshot")
    if comma_roles:
        log.warning("Comma-delimited roles ambiguous; check role IDs %s", sorted(comma_roles))
    return rows


async def collect(guild_id, token):
    intents = discord.Intents.none()
    intents.guilds = intents.members = intents.presences = True
    # A new client per request. Only this coroutine takes a snapshot, even
    # when the gateway dispatches more than one ready event.
    async with discord.Client(intents=intents, chunk_guilds_at_startup=False) as client:
        gateway = asyncio.create_task(client.start(token, reconnect=False))
        ready = asyncio.create_task(client.wait_until_ready())
        try:
            async with asyncio.timeout(90):
                await asyncio.wait((gateway, ready), return_when=asyncio.FIRST_COMPLETED)
                if gateway.done():
                    gateway.result()
                    raise SyncError("Gateway closed before snapshot")
                await ready
                rows = await snapshot(client.get_guild(guild_id))
                if gateway.done() or not client.is_ready():
                    raise SyncError("Gateway disconnected during snapshot")
                return rows
        finally:
            ready.cancel()
            gateway.cancel()
            await asyncio.gather(ready, gateway, return_exceptions=True)


# Only constant column names enter this SQL. The extra typed NULL row is
# excluded by the primary-key join. It types even an all-NULL boost column.
def columns(names, prefix=""):
    return ", ".join(prefix + name for name in names)


def update_sql(fields):
    mutable = fields[1:]
    return f"""
UPDATE public.member_current AS s
SET {', '.join(f'{name} = v.{name}' for name in mutable)}
FROM (VALUES
    ({columns(fields, '(NULL::public.member_current).')}),
    %s
) AS v({columns(fields)})
WHERE s.discord_id = v.discord_id
  AND ROW({columns(mutable, 's.')})
      IS DISTINCT FROM ROW({columns(mutable, 'v.')})
"""
# Keep the join timestamp off the wire on ordinary updates.
UPDATE_SQL = update_sql(FIELDS[:-2])

INSERT_SQL = f"""
INSERT INTO public.member_current ({columns(FIELDS)}) VALUES %s
"""
EVENT_SQL = """
INSERT INTO public.member_events (discord_id, event_type, event_datetime)
VALUES %s
"""
ARCHIVE_SQL = """
INSERT INTO public.member_former (
    discord_id, username, display_name, top_role, joined_at, roles, num_roles,
    boosting_since, joined_discord, permissions, screening_pending, left_before
)
SELECT discord_id, username, display_name, top_role, member_since, roles,
       num_roles, boosting_since, joined_discord, permissions, screening_pending,
       NOW() AT TIME ZONE 'UTC'
FROM public.member_current WHERE discord_id = ANY(%s)
ON CONFLICT (discord_id) DO UPDATE SET left_before = EXCLUDED.left_before
"""


def record_join_drift(cur, rows, prior, existing):
    """Keep Discord evidence for review without inventing a leave timestamp."""
    drift = []
    for key in existing:
        before = prior[key]
        if before is None:
            continue
        old = utc(before).replace(tzinfo=None)
        new = utc(rows[key][-2]).replace(tzinfo=None)
        if new > old:
            drift.append((key, old, new))
    if not drift:
        return
    # Optional diagnostics must also tolerate a database rollback to pre-die_ops.
    cur.execute("SAVEPOINT join_review")
    try:
        execute_values(cur, """
            INSERT INTO die_ops.join_review(discord_id,stored_join,observed_join)
            VALUES %s ON CONFLICT (discord_id,observed_join) DO NOTHING
        """, drift, page_size=BATCH_SIZE)
    except psycopg2.Error as exc:
        cur.execute("ROLLBACK TO SAVEPOINT join_review")
        log.warning("Join review unavailable sqlstate=%s", exc.pgcode)
    finally:
        cur.execute("RELEASE SAVEPOINT join_review")
    log.warning("Possible same-interval rejoins=%d; review membership periods", len(drift))


def apply_snapshot(cur, rows, collected_at=None):
    if not rows:
        raise SyncError("Refusing empty snapshot")
    # Transaction pooler: settings and lock end with this transaction.
    # One round trip for session-local settings, lock and membership read.
    cur.execute("""
        SET LOCAL TIME ZONE 'UTC';
        SET LOCAL die.collected_at = %s;
        SET LOCAL lock_timeout = '3s';
        SET LOCAL statement_timeout = '20s';
        WITH guard AS MATERIALIZED (SELECT pg_try_advisory_xact_lock(%s) AS ok)
        SELECT g.ok, s.discord_id, s.member_since
        FROM guard g LEFT JOIN public.member_current s ON g.ok
    """, (utc(collected_at).isoformat() if collected_at else "", LOCK_ID))
    records = cur.fetchall()
    if not records[0][0]:
        raise SyncError("Another sync holds the database lock; retry later")
    prior = {key: joined for _, key, joined in records if key is not None}
    known = prior.keys()
    del records
    left = known - rows.keys()
    cap = int(os.getenv("MAX_DEPARTURES", str(max(5, (len(known) + 19) // 20))))
    if cap < 0:
        raise SyncError("MAX_DEPARTURES must be nonnegative")
    if len(left) > cap or (known and len(left) == len(known)):
        raise SyncError(f"Departure guard: {len(left)} of {len(known)} missing, cap={cap}")

    new = rows.keys() - known
    existing = rows.keys() & known
    # Match the existing tenure/event contract. Only a confirmed new or
    # returning member gets a join timestamp. Never move the start date of
    # a continuing membership without a corresponding history transition.
    returned = 0
    for ids in batches(sorted(new)):
        # Only former IDs are deleted. rowcount replaces a separate lookup.
        cur.execute("DELETE FROM public.member_former WHERE discord_id = ANY(%s)", (ids,))
        returned += cur.rowcount
        values = [rows[k][:-2] + (rows[k][-2].isoformat(), rows[k][-1]) for k in ids]
        # Unexpected conflicting inserts abort the transaction before events.
        execute_values(cur, INSERT_SQL, values, page_size=BATCH_SIZE)
        execute_values(cur, EVENT_SQL, [(k, rows[k][-2].isoformat()) for k in ids],
                       template="(%s, 1, %s)", page_size=BATCH_SIZE)

    record_join_drift(cur, rows, prior, existing)
    changed = 0
    for ids in batches(sorted(existing)):
        execute_values(cur, UPDATE_SQL, [rows[k][:-2] for k in ids], page_size=BATCH_SIZE)
        changed += cur.rowcount

    for ids in batches(sorted(left)):
        cur.execute(ARCHIVE_SQL, (ids,))
        if cur.rowcount != len(ids):
            raise SyncError("Departure archive mismatch")
        cur.execute("DELETE FROM public.member_current WHERE discord_id = ANY(%s)", (ids,))
        if cur.rowcount != len(ids):
            raise SyncError("Departure delete mismatch")
        execute_values(cur, EVENT_SQL, [(k,) for k in ids],
                       template="(%s, -1, NOW() AT TIME ZONE 'UTC')", page_size=BATCH_SIZE)

    cur.execute("SELECT count(*) FROM public.member_current")
    total = cur.fetchone()[0]
    if total != len(rows):
        raise SyncError(f"Final count mismatch: expected {len(rows)}, found {total}")
    return dict(new=len(new) - returned, left=len(left), rejoined=returned,
                total_members=total, changed=changed)


def persist(rows, collected_at=None):
    # Close the Discord client first. No event loop is running during psycopg2 I/O.
    with closing(connect_to_db()) as conn:
        with conn, conn.cursor() as cur:
            return apply_snapshot(cur, rows, collected_at)  # context commits or rolls back once


@functions_framework.http
def run_discord_pull(request):
    start = time.perf_counter()
    phase = "configuration"
    try:
        guild_id = int(required("DISCORD_GUILD_ID"))
        if guild_id <= 0:
            raise SyncError("Invalid DISCORD_GUILD_ID")
        token = secret("DISCORD_BOT_TOKEN", "discord-token")
        phase = "discord"
        rows = asyncio.run(collect(guild_id, token))
        collected_at = datetime.now(timezone.utc)
        db_start = time.perf_counter()
        phase = "database"
        result = persist(rows, collected_at)
        end = time.perf_counter()
        summary = ", ".join(f"{key}={result[key]}" for key in
                            ("new", "left", "rejoined", "total_members"))
        log.info("Sync OK %s changed=%d pre_db=%.3fs db=%.3fs total=%.3fs",
                 summary, result["changed"], db_start - start, end - db_start, end - start)
        return f"Discord data pull completed: {summary}", 200
    except Exception as exc:
        # Database exceptions can include a complete member row or query.
        reason = str(exc) if isinstance(exc, SyncError) else type(exc).__name__
        log.error("Sync failed phase=%s reason=%s sqlstate=%s elapsed=%.3fs",
                  phase, reason, getattr(exc, "pgcode", None), time.perf_counter() - start)
        return "Discord data pull failed. Check function logs.", 500


if __name__ == "__main__":
    message, code = run_discord_pull(None)
    print(message)
    raise SystemExit(0 if code == 200 else 1)

