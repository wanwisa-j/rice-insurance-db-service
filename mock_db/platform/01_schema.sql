-- MOCK of the platform DB (credentials not available yet). Same table names/columns as the rice side
-- so the service contract (app/pipeline/tables.py) can be pointed at the real platform later by changing
-- PLATFORM_DSN (and PLATFORM_SCHEMA if the real one differs).
--
-- Unlike the source mock this side is STRICT, like a real platform would be:
--   * CHECK constraints, FKs (drought_feature/summary -> drought_plots; flood_observations/events/summary -> agriculturist_registration, as in common-db-prod)
--   * list-partitioned by year_ad (2020..2026) with NO default partition: a row for year 2027 is refused by the
--     database itself. The service rejects it earlier; this is the last line of defence.
--   * a restricted role `platform_ingest` (see 02_roles.sql): INSERT/UPDATE/SELECT/DELETE only on these tables,
--     no DDL, and no DELETE on public_status_history (append-only).
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS rice_insurance;

CREATE TABLE rice_insurance.agriculturist_registration (
  activity_id text NOT NULL,
  plant_moo text, plant_tambon_code text, plant_amphur_code text, plant_province_code text, plant_region_id text,
  water_control text, type_code text, detail_code text, breed_code text,
  plantation_date date, produce_date date,
  year text, produce text, public_status text, update_act_date date,
  cc text, tt text, aa text, plant_ccaatt text,
  province_name text NOT NULL, amphur_name text, tambon_name text, breed_name text,
  min_age text, max_age text, sensitive text,
  year_ad text NOT NULL,
  area_lat text, area_lng text,
  update_date timestamp without time zone,
  geometry_type text,
  geom geometry(MultiPolygon,4326),
  parcel_update_date timestamp without time zone,
  process_status text, crop_cycle_end_date date, crop_cycle_end_reason text, next_activity_id text,
  CONSTRAINT pk_agri_reg PRIMARY KEY (year_ad, province_name, activity_id),
  CONSTRAINT chk_agri_reg_dates CHECK (plantation_date IS NULL OR produce_date IS NULL OR produce_date >= plantation_date),
  CONSTRAINT chk_agri_reg_geom_type CHECK (geometry_type IS NULL OR geometry_type IN ('parcel','buffer'))
) PARTITION BY LIST (year_ad);
CREATE INDEX idx_agri_reg_geom_gist ON rice_insurance.agriculturist_registration USING gist (geom);
CREATE INDEX idx_agri_reg_activity ON rice_insurance.agriculturist_registration (activity_id);

CREATE TABLE rice_insurance.farmer_info (
  year_ad text NOT NULL, activity_id text NOT NULL,
  profile_idcard text, profile_center_id text, profile_area_id text, profile_prefix text, profile_name text, profile_surname text,
  profile_housenumber1 text, profile_moo1 text, profile_tambon1 text, profile_amphur1 text, profile_province1 text,
  doc_type_id text, doc_no text, doc_rai text, doc_ngan text, doc_wa text,
  act_rai_ori text, act_ngan_ori text, act_wa_ori text, area_type text,
  disaster_rai text, disaster_ngan text, disaster_wa text, act_rai text, act_ngan text, act_wa text,
  create_act_date text, from_sys text, ref_farmbook text,
  source_file text NOT NULL, source_run_date date NOT NULL,
  first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
  updated_date timestamp with time zone DEFAULT now() NOT NULL,
  CONSTRAINT pk_farmer_info PRIMARY KEY (year_ad, activity_id)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.public_status_history (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  year_ad text NOT NULL, activity_id text NOT NULL, province_name text NOT NULL,
  public_status text, target_date date NOT NULL, update_act_date date, run_date date NOT NULL,
  mode text NOT NULL, created_at timestamp with time zone DEFAULT now() NOT NULL, reason text,
  CONSTRAINT pk_public_status_history PRIMARY KEY (year_ad, fid),
  CONSTRAINT ux_public_status_history_change UNIQUE (year_ad, activity_id, target_date)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.rnr (
  activity_id text NOT NULL, project_year integer NOT NULL,
  predicted_rice_area double precision, predicted_nonrice_area double precision,
  probability_rice double precision, probability_nonrice double precision,
  geometry_rice geometry(Geometry,4326), geometry_nonrice geometry(Geometry,4326),
  CONSTRAINT pk_rnr PRIMARY KEY (project_year, activity_id),
  CONSTRAINT chk_rnr_prob CHECK ((probability_rice IS NULL OR probability_rice BETWEEN 0 AND 1)
                             AND (probability_nonrice IS NULL OR probability_nonrice BETWEEN 0 AND 1)),
  CONSTRAINT chk_rnr_area CHECK ((predicted_rice_area IS NULL OR predicted_rice_area >= 0)
                             AND (predicted_nonrice_area IS NULL OR predicted_nonrice_area >= 0))
);
CREATE INDEX idx_rnr_activity_id ON rice_insurance.rnr (activity_id);
CREATE INDEX idx_rnr_geometry_rice_gist ON rice_insurance.rnr USING gist (geometry_rice);

CREATE TABLE rice_insurance.flood_observations (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  activity_id text NOT NULL, flood_date date NOT NULL,
  flood_percent numeric(6,3) NOT NULL, flood_area numeric(14,4), rice_area numeric(14,4),
  event_id text, update_date timestamp without time zone DEFAULT now() NOT NULL,
  province_name text NOT NULL, year_ad text NOT NULL,
  CONSTRAINT pk_flood_observations PRIMARY KEY (year_ad, fid),
  CONSTRAINT fk_flood_observations_registration FOREIGN KEY (year_ad, province_name, activity_id)
    REFERENCES rice_insurance.agriculturist_registration (year_ad, province_name, activity_id),
  CONSTRAINT ux_flood_observations_raw UNIQUE (year_ad, province_name, activity_id, flood_date),
  CONSTRAINT chk_flood_observations_percent CHECK (flood_percent >= 0 AND flood_percent <= 100),
  CONSTRAINT chk_flood_observations_area CHECK (flood_area IS NULL OR flood_area >= 0),
  CONSTRAINT chk_flood_observations_rice_area CHECK (rice_area IS NULL OR rice_area >= 0)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.flood_events (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  event_id text NOT NULL, activity_id text NOT NULL,
  first_flood_date date NOT NULL, last_flood_date date NOT NULL,
  max_flood_percent numeric(6,3), max_flood_date date, max_satellite_gap_days integer,
  total_flood_days integer NOT NULL, rice_age_at_flood integer,
  update_date timestamp without time zone DEFAULT now() NOT NULL,
  year_ad text NOT NULL, province_name text NOT NULL,
  geometry_flood geometry(MultiPolygon,4326),
  CONSTRAINT pk_flood_events PRIMARY KEY (year_ad, fid),
  CONSTRAINT fk_flood_events_registration FOREIGN KEY (year_ad, province_name, activity_id)
    REFERENCES rice_insurance.agriculturist_registration (year_ad, province_name, activity_id),
  CONSTRAINT ux_flood_events_current UNIQUE (year_ad, province_name, activity_id, event_id),
  CONSTRAINT chk_flood_events_date_range CHECK (last_flood_date >= first_flood_date),
  CONSTRAINT chk_flood_events_max_date_range CHECK (max_flood_date IS NULL OR (max_flood_date >= first_flood_date AND max_flood_date <= last_flood_date)),
  CONSTRAINT chk_flood_events_percent CHECK (max_flood_percent IS NULL OR (max_flood_percent >= 0 AND max_flood_percent <= 100)),
  CONSTRAINT chk_flood_events_total_days CHECK (total_flood_days >= 0)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.flood_summary (
  activity_id text NOT NULL, year_ad text NOT NULL, province_name text NOT NULL,
  flood_status text NOT NULL,
  total_predicted_area numeric(14,4), predicted_nonflood_area numeric(14,4), predicted_flood_area numeric(14,4),
  plantation_date date, produce_date date, geometry_type text, window_start date, window_end date,
  geometry_flood geometry(MultiPolygon,4326), geometry_nonflood geometry(MultiPolygon,4326),
  update_date timestamp without time zone DEFAULT now() NOT NULL,
  CONSTRAINT pk_flood_summary PRIMARY KEY (year_ad, province_name, activity_id),
  CONSTRAINT fk_flood_summary_registration FOREIGN KEY (year_ad, province_name, activity_id)
    REFERENCES rice_insurance.agriculturist_registration (year_ad, province_name, activity_id),
  CONSTRAINT chk_flood_summary_status CHECK (flood_status IN ('damaged','flooded','no_observation','unknown')),
  CONSTRAINT chk_flood_summary_area_nonnegative CHECK (
    (total_predicted_area IS NULL OR total_predicted_area >= 0) AND
    (predicted_nonflood_area IS NULL OR predicted_nonflood_area >= 0) AND
    (predicted_flood_area IS NULL OR predicted_flood_area >= 0)),
  CONSTRAINT chk_flood_summary_area_balance CHECK (total_predicted_area IS NULL OR predicted_nonflood_area IS NULL OR predicted_flood_area IS NULL
    OR abs(total_predicted_area - (predicted_nonflood_area + predicted_flood_area)) <= 0.01),
  CONSTRAINT chk_flood_summary_window CHECK (window_start IS NULL OR window_end IS NULL OR window_end >= window_start)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.drought_plots (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  amphur_name text, tambon_name text,
  plantation_date date NOT NULL, produce_date date NOT NULL,
  plantation_harvest_group varchar(16), geom_hash varchar(16),
  geometry_type varchar(10) CHECK (geometry_type IN ('parcel','buffer')),
  source_table varchar(40) NOT NULL,
  flood_exit boolean NOT NULL DEFAULT false, registration_exit boolean NOT NULL DEFAULT false,
  created_at date NOT NULL DEFAULT CURRENT_DATE, updated_at date NOT NULL DEFAULT CURRENT_DATE,
  PRIMARY KEY (year_ad, province_name, activity_id),
  CHECK (produce_date > plantation_date)
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.drought_summary (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  drought_status varchar(15) NOT NULL DEFAULT 'monitoring'
    CHECK (drought_status IN ('monitoring','drought','non_drought','need_to_confirm')),
  confidence real CHECK (confidence IS NULL OR (confidence >= 0 AND confidence <= 1)),
  updated_status_at date,
  PRIMARY KEY (year_ad, province_name, activity_id),
  FOREIGN KEY (year_ad, province_name, activity_id) REFERENCES rice_insurance.drought_plots ON DELETE CASCADE
) PARTITION BY LIST (year_ad);

CREATE TABLE rice_insurance.drought_feature (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  last_vi_date date, last_sm_date date, last_era5_date date,
  max_cutoff_done smallint CHECK (max_cutoff_done IS NULL OR max_cutoff_done IN (20,30,60,90,120,150,180)),
  prob_p20 real, prob_p30 real, prob_p60 real, prob_p90 real, prob_p120 real, prob_p150 real, prob_p180 real,
  last_predict_date date, skip_future boolean NOT NULL DEFAULT false, model_group varchar(16),
  confirmed_at date, updated_at date NOT NULL DEFAULT CURRENT_DATE,
  PRIMARY KEY (year_ad, province_name, activity_id),
  FOREIGN KEY (year_ad, province_name, activity_id) REFERENCES rice_insurance.drought_plots ON DELETE CASCADE
) PARTITION BY LIST (year_ad);

-- partitions 2020..2026 for every partitioned table (no DEFAULT partition on purpose)
DO $$
DECLARE y int; t text;
BEGIN
  FOR y IN 2020..2026 LOOP
    FOREACH t IN ARRAY ARRAY['agriculturist_registration','farmer_info','public_status_history','flood_observations',
                             'flood_events','flood_summary','drought_plots','drought_summary','drought_feature'] LOOP
      EXECUTE format('CREATE TABLE rice_insurance.%I PARTITION OF rice_insurance.%I FOR VALUES IN (%L)', t || '_y' || y, t, y::text);
    END LOOP;
  END LOOP;
END $$;
