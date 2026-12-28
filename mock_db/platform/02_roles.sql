-- Least-privilege role the service connects as (mock password; the real one comes from the platform team).
-- public_status_history is append-only in production ("common_api has SELECT, INSERT only"), so no UPDATE/DELETE here.
CREATE ROLE platform_ingest LOGIN PASSWORD 'platform_ingest_pw';
GRANT CONNECT ON DATABASE platform TO platform_ingest;
GRANT USAGE ON SCHEMA rice_insurance TO platform_ingest;
GRANT USAGE ON SCHEMA public TO platform_ingest;

-- rnr is never deleted by the service (the RNR pipeline upserts only): no DELETE there.
GRANT SELECT, INSERT, UPDATE ON rice_insurance.rnr TO platform_ingest;
GRANT SELECT, INSERT, UPDATE, DELETE ON
  rice_insurance.agriculturist_registration, rice_insurance.farmer_info,
  rice_insurance.flood_observations, rice_insurance.flood_events, rice_insurance.flood_summary,
  rice_insurance.drought_plots, rice_insurance.drought_summary, rice_insurance.drought_feature
TO platform_ingest;
GRANT SELECT, INSERT ON rice_insurance.public_status_history TO platform_ingest;

-- partitions inherit nothing automatically in older PG; grant on each child too
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'rice_insurance' AND c.relkind = 'r' AND c.relispartition LOOP
    IF r.relname LIKE 'public_status_history_y%' THEN
      EXECUTE format('GRANT SELECT, INSERT ON rice_insurance.%I TO platform_ingest', r.relname);
    ELSE
      EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON rice_insurance.%I TO platform_ingest', r.relname);
    END IF;
  END LOOP;
END $$;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA rice_insurance TO platform_ingest;
