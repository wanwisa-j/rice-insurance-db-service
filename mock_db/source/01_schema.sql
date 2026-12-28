-- MOCK of the rice-insurance side ("our" DB: common_services.rice_insurance).
-- Columns follow the real tables (common-db-service tests/fixtures/pipeline_data_schema.sql and
-- drought-insurance docs/drought_pipeline_db.sql). Differences from production, on purpose:
--   * not partitioned, no generated columns, no FK between drought tables
--   * NO CHECK constraints: the real source is imperfect, and the mock must be able to hold dirty rows
--     so the service's validation has something to reject (see mock_db/seed.py --dirty-ratio).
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
  PRIMARY KEY (year_ad, province_name, activity_id)
);
CREATE INDEX idx_agri_reg_geom_gist ON rice_insurance.agriculturist_registration USING gist (geom);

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
  PRIMARY KEY (year_ad, activity_id)
);

CREATE TABLE rice_insurance.public_status_history (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  year_ad text NOT NULL, activity_id text NOT NULL, province_name text NOT NULL,
  public_status text, target_date date NOT NULL, update_act_date date, run_date date NOT NULL,
  mode text NOT NULL, created_at timestamp with time zone DEFAULT now() NOT NULL, reason text,
  PRIMARY KEY (year_ad, fid),
  UNIQUE (year_ad, activity_id, target_date)
);

CREATE TABLE rice_insurance.rnr (
  activity_id text NOT NULL, project_year integer NOT NULL,
  predicted_rice_area double precision, predicted_nonrice_area double precision,
  probability_rice double precision, probability_nonrice double precision,
  geometry_rice geometry(Geometry,4326), geometry_nonrice geometry(Geometry,4326),
  PRIMARY KEY (project_year, activity_id)
);

CREATE TABLE rice_insurance.flood_observations (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  activity_id text NOT NULL, flood_date date NOT NULL,
  flood_percent numeric(6,3) NOT NULL, flood_area numeric(14,4), rice_area numeric(14,4),
  event_id text, update_date timestamp without time zone DEFAULT now() NOT NULL,
  province_name text NOT NULL, year_ad text NOT NULL,
  PRIMARY KEY (year_ad, fid),
  UNIQUE (year_ad, province_name, activity_id, flood_date)
);

CREATE TABLE rice_insurance.flood_events (
  fid bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
  event_id text NOT NULL, activity_id text NOT NULL,
  first_flood_date date NOT NULL, last_flood_date date NOT NULL,
  max_flood_percent numeric(6,3), max_flood_date date, max_satellite_gap_days integer,
  total_flood_days integer NOT NULL, rice_age_at_flood integer,
  update_date timestamp without time zone DEFAULT now() NOT NULL,
  year_ad text NOT NULL, province_name text NOT NULL,
  geometry_flood geometry(MultiPolygon,4326),
  PRIMARY KEY (year_ad, fid),
  UNIQUE (year_ad, province_name, activity_id, event_id)
);

CREATE TABLE rice_insurance.flood_summary (
  activity_id text NOT NULL, year_ad text NOT NULL, province_name text NOT NULL,
  flood_status text NOT NULL,
  total_predicted_area numeric(14,4), predicted_nonflood_area numeric(14,4), predicted_flood_area numeric(14,4),
  plantation_date date, produce_date date, geometry_type text, window_start date, window_end date,
  geometry_flood geometry(MultiPolygon,4326), geometry_nonflood geometry(MultiPolygon,4326),
  update_date timestamp without time zone DEFAULT now() NOT NULL,
  PRIMARY KEY (year_ad, province_name, activity_id)
);

CREATE TABLE rice_insurance.drought_plots (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  amphur_name text, tambon_name text,
  plantation_date date NOT NULL, produce_date date NOT NULL,
  plantation_harvest_group varchar(16), geom_hash varchar(16), geometry_type varchar(10),
  source_table varchar(40) NOT NULL,
  flood_exit boolean NOT NULL DEFAULT false, registration_exit boolean NOT NULL DEFAULT false,
  created_at date NOT NULL DEFAULT CURRENT_DATE, updated_at date NOT NULL DEFAULT CURRENT_DATE,
  PRIMARY KEY (year_ad, province_name, activity_id)
);

CREATE TABLE rice_insurance.drought_summary (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  drought_status varchar(15) NOT NULL DEFAULT 'monitoring',
  confidence real, updated_status_at date,
  PRIMARY KEY (year_ad, province_name, activity_id)
);

CREATE TABLE rice_insurance.drought_feature (
  year_ad text NOT NULL, province_name text NOT NULL, activity_id text NOT NULL,
  last_vi_date date, last_sm_date date, last_era5_date date, max_cutoff_done smallint,
  prob_p20 real, prob_p30 real, prob_p60 real, prob_p90 real, prob_p120 real, prob_p150 real, prob_p180 real,
  last_predict_date date, skip_future boolean NOT NULL DEFAULT false, model_group varchar(16),
  confirmed_at date, updated_at date NOT NULL DEFAULT CURRENT_DATE,
  PRIMARY KEY (year_ad, province_name, activity_id)
);
