SET LOCAL lock_timeout='1200ms';
SET LOCAL statement_timeout='8s';
CREATE TABLE die_ops.join_review (
 discord_id bigint NOT NULL, stored_join timestamp NOT NULL, observed_join timestamp NOT NULL,
 detected_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(discord_id,observed_join)
);
ALTER TABLE die_ops.join_review ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON die_ops.join_review FROM PUBLIC,anon,authenticated;

-- Only close a fully logged period. Never include a partially collected next month.
CREATE FUNCTION die_ops.repair_closed_year_to_date(cutoff date) RETURNS text
 LANGUAGE plpgsql SET search_path=pg_catalog AS $f$
DECLARE
 y int:=extract(year from cutoff);
 first_day date:=make_date(y,1,1);
 covered_from date:=greatest(first_day,date '2026-12-11');
 latest timestamptz;
 n int;
BEGIN
 IF cutoff IS NULL OR cutoff<>(date_trunc('month',timezone('UTC',now()))::date-1)
   OR cutoff<covered_from THEN RAISE EXCEPTION 'Expected last closed month'; END IF;
 PERFORM pg_advisory_xact_lock(2026120703::bigint);
 PERFORM pg_advisory_xact_lock(2026120704::bigint);
 SELECT count(*),max(processed_at) INTO n,latest FROM public.availability_processing_log
 WHERE processing_type='DAILY_TO_MONTHLY' AND period_start BETWEEN covered_from AND cutoff AND rows_processed>0;
 IF n<>cutoff-covered_from+1 THEN RETURN 'incomplete_log'; END IF;
 IF EXISTS (SELECT FROM public.availability_processing_log WHERE processing_type='MONTHLY_TO_YEARLY'
   AND period_start=first_day AND processed_at>=latest AND rows_processed>0)
   AND EXISTS(SELECT FROM public.availability_yearly WHERE year=y) THEN RETURN 'current'; END IF;
 IF (SELECT count(DISTINCT month_start) FROM public.availability_monthly
   WHERE month_start BETWEEN first_day AND cutoff)<>extract(month from cutoff)-extract(month from covered_from)+1
 THEN RETURN 'missing_month'; END IF;
 IF EXISTS(SELECT FROM public.availability_yearly a WHERE a.year=y AND NOT EXISTS
    (SELECT FROM public.availability_monthly m WHERE m.month_start BETWEEN first_day AND cutoff AND m.discord_id=a.discord_id))
 THEN RETURN 'review_extra_members'; END IF;
 INSERT INTO public.availability_yearly(year,discord_id,available_00,observed_00,available_02,observed_02,available_04,observed_04,available_06,observed_06,available_08,observed_08,available_10,observed_10,available_12,observed_12,available_14,observed_14,available_16,observed_16,available_18,observed_18,available_20,observed_20,available_22,observed_22)
 SELECT y,discord_id,sum(available_00)::smallint,
 sum(observed_00)::smallint,
 sum(available_02)::smallint,
 sum(observed_02)::smallint,
 sum(available_04)::smallint,
 sum(observed_04)::smallint,
 sum(available_06)::smallint,
 sum(observed_06)::smallint,
 sum(available_08)::smallint,
 sum(observed_08)::smallint,
 sum(available_10)::smallint,
 sum(observed_10)::smallint,
 sum(available_12)::smallint,
 sum(observed_12)::smallint,
 sum(available_14)::smallint,
 sum(observed_14)::smallint,
 sum(available_16)::smallint,
 sum(observed_16)::smallint,
 sum(available_18)::smallint,
 sum(observed_18)::smallint,
 sum(available_20)::smallint,
 sum(observed_20)::smallint,
 sum(available_22)::smallint,
 sum(observed_22)::smallint
 FROM public.availability_monthly WHERE month_start BETWEEN first_day AND cutoff GROUP BY discord_id
 ON CONFLICT(year,discord_id) DO UPDATE SET
 available_00=excluded.available_00,
 observed_00=excluded.observed_00,
 available_02=excluded.available_02,
 observed_02=excluded.observed_02,
 available_04=excluded.available_04,
 observed_04=excluded.observed_04,
 available_06=excluded.available_06,
 observed_06=excluded.observed_06,
 available_08=excluded.available_08,
 observed_08=excluded.observed_08,
 available_10=excluded.available_10,
 observed_10=excluded.observed_10,
 available_12=excluded.available_12,
 observed_12=excluded.observed_12,
 available_14=excluded.available_14,
 observed_14=excluded.observed_14,
 available_16=excluded.available_16,
 observed_16=excluded.observed_16,
 available_18=excluded.available_18,
 observed_18=excluded.observed_18,
 available_20=excluded.available_20,
 observed_20=excluded.observed_20,
 available_22=excluded.available_22,
 observed_22=excluded.observed_22;
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n=0 THEN RAISE EXCEPTION 'No yearly source'; END IF;
 INSERT INTO public.availability_processing_log(processing_type,period_start,period_end,rows_processed)
 VALUES('MONTHLY_TO_YEARLY',first_day,make_date(y,12,31),n)
 ON CONFLICT(processing_type,period_start) DO UPDATE SET period_end=excluded.period_end,processed_at=now(),rows_processed=excluded.rows_processed;
 RETURN 'repaired';
END $f$;
REVOKE ALL ON FUNCTION die_ops.repair_closed_year_to_date(date) FROM PUBLIC,anon,authenticated;

CREATE FUNCTION die_ops.recover_rollups() RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog AS $f$
DECLARE
 today date:=timezone('UTC',now())::date;
 d date; kind text; r jsonb; stage text:='not_due'; fixed int:=0; pending int:=0;
BEGIN
 IF NOT pg_try_advisory_xact_lock(72615002::bigint) THEN RETURN jsonb_build_object('status','busy'); END IF;
 FOR d IN SELECT today-i FROM generate_series(7,1,-1) i LOOP
  FOREACH kind IN ARRAY ARRAY['DAILY_TO_WEEKLY','DAILY_TO_MONTHLY'] LOOP
   CONTINUE WHEN EXISTS (SELECT FROM public.availability_processing_log WHERE processing_type=kind AND period_start=d);
   BEGIN
    IF NOT EXISTS(SELECT FROM public.availability_daily WHERE availability_date=d) THEN
     pending:=pending+1;
     RAISE WARNING 'DIE missing raw day % for %',d,kind;
     CONTINUE;
    END IF;
    IF kind='DAILY_TO_WEEKLY' THEN r:=public.fn_availability_aggregate_daily_to_weekly(d);
    ELSE r:=public.fn_availability_aggregate_daily_to_monthly(d); END IF;
    IF r->>'status'='success' THEN fixed:=fixed+1;
    ELSIF (r->>'status') IS DISTINCT FROM 'already_processed' THEN RAISE EXCEPTION 'Unexpected result'; END IF;
   EXCEPTION WHEN OTHERS THEN
    pending:=pending+1;
    RAISE WARNING 'DIE recovery failed % % %',d,kind,SQLSTATE;
   END;
  END LOOP;
 END LOOP;
 IF extract(day FROM today)<=7 THEN
  BEGIN
   stage:=die_ops.repair_closed_year_to_date(date_trunc('month',today)::date-1);
  EXCEPTION WHEN OTHERS THEN stage:='failed_'||SQLSTATE; END;
  IF stage NOT IN ('repaired','current') THEN
   pending:=pending+1; RAISE WARNING 'DIE year recovery %',stage;
  END IF;
 END IF;
 RETURN jsonb_build_object('daily_repairs',fixed,'pending',pending,'year',stage);
END $f$;
REVOKE ALL ON FUNCTION die_ops.recover_rollups() FROM PUBLIC,anon,authenticated;
SELECT cron.schedule('die_rollup_recovery','7 0,12 * * *',
 $c$SET LOCAL lock_timeout='2s'; SET LOCAL statement_timeout='20s'; SELECT die_ops.recover_rollups();$c$);