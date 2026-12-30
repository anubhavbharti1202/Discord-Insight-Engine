-- Owner-only. UTC data, no secrets or individual member details.
BEGIN READ ONLY;
SET LOCAL statement_timeout='4s';
SET LOCAL lock_timeout='500ms';
SELECT * FROM die_ops.sync_health;
WITH base AS (SELECT timezone('UTC',now())::date AS today)
SELECT d AS missing_day,kind AS missing_rollup
FROM base CROSS JOIN generate_series(1,7) i
CROSS JOIN LATERAL (SELECT today-i AS d) days
CROSS JOIN (VALUES ('DAILY_TO_MONTHLY'),('DAILY_TO_WEEKLY')) k(kind)
WHERE NOT EXISTS (SELECT FROM public.availability_processing_log WHERE period_start=d AND processing_type=kind);
WITH periods AS (
 SELECT generate_series(date_trunc('hour',timezone('UTC',now()))-interval '24 hours',
 date_trunc('hour',timezone('UTC',now())-interval '57 minutes'),interval '1 hour') AS hr
)
SELECT hr AS missing_ewma_hour FROM periods
LEFT JOIN public.availability_daily_forecast_performance p ON p.availability_date=hr::date
WHERE coalesce(get_bit(p.processed_hours,extract(hour from hr)::integer),0)=0;
SELECT count(*) AS pending_join_reviews FROM die_ops.join_review;
SELECT count(*) AS unmatched_open_boosts FROM public.member_boost_history h
WHERE h.boost_end IS NULL AND NOT EXISTS (
 SELECT FROM public.member_current m WHERE m.discord_id=h.booster_id AND m.boosting_since=h.boost_start);
SELECT j.jobname,j.active,j.schedule,r.status,r.start_time,r.end_time
FROM cron.job j LEFT JOIN LATERAL (
 SELECT status,start_time,end_time FROM cron.job_run_details d
 WHERE d.jobid=j.jobid ORDER BY start_time DESC LIMIT 1
) r ON true ORDER BY j.jobname;
-- Compare consecutive samples across a known window. Never reset shared counters.
SELECT now() AS captured_at,stats_reset,temp_bytes,temp_files,deadlocks,blks_read,blks_hit
FROM pg_stat_database WHERE datname=current_database();
COMMIT;