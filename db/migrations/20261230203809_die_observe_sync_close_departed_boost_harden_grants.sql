SET LOCAL lock_timeout='1200ms';
SET LOCAL statement_timeout='6s';
CREATE SCHEMA die_ops;
REVOKE ALL ON SCHEMA die_ops FROM PUBLIC, anon, authenticated;
CREATE TABLE die_ops.sync_slots (
 bucket smallint PRIMARY KEY CHECK (bucket BETWEEN 0 AND 767),
 slot timestamptz NOT NULL,
 seen_at timestamptz NOT NULL,
 collected_at timestamptz,
 writer_xid xid8 NOT NULL
);
REVOKE ALL ON die_ops.sync_slots FROM PUBLIC,anon,authenticated;
ALTER TABLE die_ops.sync_slots ENABLE ROW LEVEL SECURITY;

-- The existing sync runs an UPDATE even when all rows compare equal.
-- Require its transaction lock. A rollback removes the heartbeat too.
CREATE FUNCTION die_ops.observe_sync() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog AS $f$
DECLARE
 t timestamptz := statement_timestamp();
 collected timestamptz;
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_locks
  WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted
    AND classid=0 AND objid=72615001 AND objsubid=1 AND mode='ExclusiveLock') THEN
  RETURN NULL;
 END IF;
 collected := nullif(current_setting('die.collected_at',true),'')::timestamptz;
 -- Use observation time if supplied. The previous writer only exposes transaction time.
 t:=coalesce(collected,transaction_timestamp());
 INSERT INTO die_ops.sync_slots AS s(bucket,slot,seen_at,collected_at,writer_xid)
 VALUES (mod(floor(extract(epoch FROM t)/900),768)::smallint,
  date_bin(interval '15 minutes',t,timestamptz '2000-01-01 00:00:00+00'),
  statement_timestamp(),collected,pg_current_xact_id())
 ON CONFLICT (bucket) DO UPDATE SET slot=excluded.slot,seen_at=excluded.seen_at,
  collected_at=excluded.collected_at,writer_xid=excluded.writer_xid
 WHERE s.writer_xid<>excluded.writer_xid AND s.slot<=excluded.slot;
 RETURN NULL;
EXCEPTION WHEN OTHERS THEN
 RAISE WARNING 'DIE sync observation skipped, SQLSTATE %',SQLSTATE;
 RETURN NULL;
END $f$;
REVOKE ALL ON FUNCTION die_ops.observe_sync() FROM PUBLIC,anon,authenticated;
CREATE TRIGGER die_observe_member_sync AFTER UPDATE OF current_status ON public.member_current
 FOR EACH STATEMENT EXECUTE FUNCTION die_ops.observe_sync();

CREATE FUNCTION die_ops.close_departed_boost() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path=pg_catalog AS $f$
BEGIN
 UPDATE public.member_boost_history
 SET boost_end=greatest(boost_start,timezone('UTC',statement_timestamp()))
 WHERE booster_id=OLD.discord_id AND boost_end IS NULL;
 RETURN OLD;
END $f$;
REVOKE ALL ON FUNCTION die_ops.close_departed_boost() FROM PUBLIC,anon,authenticated;
CREATE TRIGGER die_close_departed_boost AFTER DELETE ON public.member_current
 FOR EACH ROW EXECUTE FUNCTION die_ops.close_departed_boost();

REVOKE EXECUTE ON FUNCTION public.trg_fn_member_capture_initial_boost(),
 public.trg_fn_member_track_boost_history() FROM PUBLIC,anon,authenticated;
REVOKE TRUNCATE ON TABLE public.member_current,public.member_former,public.member_events,
 public.member_boost_history,public.availability_daily,public.availability_weekly,
 public.availability_monthly,public.availability_yearly,public.availability_processing_log
 FROM anon,authenticated;
CREATE VIEW die_ops.sync_health WITH (security_invoker=true) AS
WITH c AS (SELECT date_bin(interval '15 minutes',now(),timestamptz '2000-01-01 00:00:00+00') AS slot)
SELECT c.slot AS expected_slot, s.slot AS latest_slot, s.seen_at, s.collected_at,
 CASE WHEN s.slot=c.slot THEN CASE WHEN s.seen_at>c.slot+interval '3 minutes' THEN 'late' ELSE 'observed' END
 WHEN now()<c.slot+interval '3 minutes' THEN 'waiting'
 WHEN s.slot IS NULL THEN 'uninitialized' ELSE 'missing' END AS status
FROM c LEFT JOIN LATERAL (SELECT * FROM die_ops.sync_slots ORDER BY slot DESC LIMIT 1) s ON true;
REVOKE ALL ON die_ops.sync_health FROM PUBLIC,anon,authenticated;