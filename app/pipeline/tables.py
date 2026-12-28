"""The tables this service moves, in dependency order (parents before children).

Not moved, deliberately: ``master_rice_age`` (reference data, no key), ``*_grid_ref`` and ``flood_gistda`` (spatial
index tables owned by common-db-prod), ``doae_ingest_checkpoint`` / ``flood_assessment_processing_state`` /
``drought_run`` (pipeline bookkeeping of the rice side).
"""
from __future__ import annotations

import re

from app.pipeline.spec import Col, TableSpec

ID = re.compile(r"[0-9]{1,20}")                         # activity_id is numeric in every table we have seen
YEAR = re.compile(r"[0-9]{4}")
CODE = re.compile(r"[0-9A-Za-z_\-]{1,40}")           # short codes (type_code, grid codes ...)
EVENT_ID = re.compile(r"[0-9A-Za-z_\-:.]{1,80}")

PARCEL_BUFFER = frozenset({"parcel", "buffer"})
MULTIPOLYGON = frozenset({"MultiPolygon"})


def T(name: str, **kw) -> Col:          # plain optional text
    return Col(name, "text", **kw)


ACTIVITY = Col("activity_id", "text", required=True, max_len=20, pattern=ID)
YEAR_AD = Col("year_ad", "text", required=True, max_len=4, pattern=YEAR)
PROVINCE = Col("province_name", "text", required=True, max_len=100)


def _ordered(a: str, b: str, label: str):
    def check(row: dict) -> str | None:
        x, y = row.get(a), row.get(b)
        if x is not None and y is not None and y < x:
            return f"{label}: {b} is before {a}"
        return None
    return check


def _year_matches_dates(col: str):
    """Crop year and the year of ``col`` may differ by at most 1 (a season straddles New Year)."""
    def check(row: dict) -> str | None:
        d, y = row.get(col), row.get("year_ad")
        if d is not None and y is not None and abs(d.year - int(y)) > 1:
            return f"{col} {d.isoformat()} is more than a year away from year_ad {y}"
        return None
    return check


def _area_balance(row: dict) -> str | None:
    t, a, b = row.get("total_predicted_area"), row.get("predicted_nonflood_area"), row.get("predicted_flood_area")
    if t is not None and a is not None and b is not None and abs(t - (a + b)) > 0.01:
        return "total_predicted_area != nonflood + flood (tolerance 0.01)"
    return None


def _drought_cutoffs(row: dict) -> str | None:
    m = row.get("max_cutoff_done")
    if m is None:
        return None
    if m not in (20, 30, 60, 90, 120, 150, 180):
        return f"max_cutoff_done {m} is not one of 20/30/60/90/120/150/180"
    # a stored probability must exist for every cutoff up to max_cutoff_done that is ... allowed to be NULL (given up),
    # but never beyond it
    for c in (20, 30, 60, 90, 120, 150, 180):
        if c > m and row.get(f"prob_p{c}") is not None:
            return f"prob_p{c} is set but max_cutoff_done is {m}"
    return None


def _prob(name: str) -> Col:
    return Col(name, "float", minimum=0.0, maximum=1.0)


AGRI_REG = TableSpec(
    name="agriculturist_registration",
    description="DOAE registered plots, 1 row = 1 plot per crop year (parent of every other table)",
    key=("year_ad", "province_name", "activity_id"),
    year_col="year_ad",
    columns=(
        ACTIVITY, YEAR_AD, PROVINCE,
        T("plant_moo", max_len=20), T("plant_tambon_code", max_len=20), T("plant_amphur_code", max_len=20),
        T("plant_province_code", max_len=20), T("plant_region_id", max_len=20), T("water_control", max_len=20),
        T("type_code", max_len=40), T("detail_code", max_len=40), T("breed_code", max_len=40),
        Col("plantation_date", "date"), Col("produce_date", "date", future_ok=True),
        T("year", max_len=8), T("produce", max_len=40), T("public_status", max_len=40),
        Col("update_act_date", "date"),
        T("cc", max_len=8), T("tt", max_len=8), T("aa", max_len=8), T("plant_ccaatt", max_len=12),
        T("amphur_name", max_len=100), T("tambon_name", max_len=100), T("breed_name", max_len=200),
        T("min_age", max_len=10), T("max_age", max_len=10), T("sensitive", max_len=10),
        T("area_lat", max_len=24), T("area_lng", max_len=24),
        Col("update_date", "timestamp"),
        Col("geometry_type", "text", max_len=10, choices=PARCEL_BUFFER),
        Col("geom", "geom", geom_types=MULTIPOLYGON),
        Col("parcel_update_date", "timestamp"),
        T("process_status", max_len=40), Col("crop_cycle_end_date", "date", future_ok=True),
        T("crop_cycle_end_reason", max_len=200), Col("next_activity_id", "text", max_len=20, pattern=ID),
    ),
    row_checks=(_ordered("plantation_date", "produce_date", "season"), _year_matches_dates("plantation_date")),
)

FARMER_INFO = TableSpec(
    name="farmer_info",
    description="Farmer / landholding attributes, 1 row = 1 plot. CONTAINS PERSONAL DATA (national id, name, address)",
    key=("year_ad", "activity_id"),
    year_col="year_ad",
    province_col=None,
    columns=(
        YEAR_AD, ACTIVITY,
        Col("profile_idcard", "text", max_len=13, pattern=re.compile(r"[0-9]{13}"), pii=True),
        T("profile_center_id", max_len=20), T("profile_area_id", max_len=20),
        Col("profile_prefix", "text", max_len=40, pii=True), Col("profile_name", "text", max_len=120, pii=True),
        Col("profile_surname", "text", max_len=120, pii=True),
        Col("profile_housenumber1", "text", max_len=60, pii=True), T("profile_moo1", max_len=20),
        T("profile_tambon1", max_len=100), T("profile_amphur1", max_len=100), T("profile_province1", max_len=100),
        T("doc_type_id", max_len=20), T("doc_no", max_len=60), T("doc_rai", max_len=12), T("doc_ngan", max_len=12), T("doc_wa", max_len=12),
        T("act_rai_ori", max_len=12), T("act_ngan_ori", max_len=12), T("act_wa_ori", max_len=12), T("area_type", max_len=20),
        T("disaster_rai", max_len=12), T("disaster_ngan", max_len=12), T("disaster_wa", max_len=12),
        T("act_rai", max_len=12), T("act_ngan", max_len=12), T("act_wa", max_len=12),
        T("create_act_date", max_len=30), T("from_sys", max_len=40), T("ref_farmbook", max_len=60),
        Col("source_file", "text", required=True, max_len=300), Col("source_run_date", "date", required=True),
        Col("first_seen_at", "timestamptz"), Col("updated_date", "timestamptz"),
    ),
)

PUBLIC_STATUS_HISTORY = TableSpec(
    name="public_status_history",
    description="Append-only log of public_status changes. The platform role has SELECT + INSERT only.",
    key=("year_ad", "activity_id", "target_date"),
    year_col="year_ad",
    append_only=True,
    deletable=False,
    columns=(
        YEAR_AD, ACTIVITY, PROVINCE,
        T("public_status", max_len=40), Col("target_date", "date", required=True),
        Col("update_act_date", "date"), Col("run_date", "date", required=True),
        Col("mode", "text", required=True, max_len=30), Col("created_at", "timestamptz"), T("reason", max_len=500),
    ),
)

RNR = TableSpec(
    name="rnr",
    description="Rice / non-rice split per plot (area in rai, probability = area share). Key has no province.",
    key=("project_year", "activity_id"),
    year_col="project_year",
    province_col=None,
    deletable=False,           # the RNR pipeline upserts delta ids only and never deletes
    columns=(
        ACTIVITY, Col("project_year", "int", required=True, minimum=2000, maximum=2100),
        Col("predicted_rice_area", "float", minimum=0), Col("predicted_nonrice_area", "float", minimum=0),
        _prob("probability_rice"), _prob("probability_nonrice"),
        Col("geometry_rice", "geom"), Col("geometry_nonrice", "geom"),
    ),
)

FLOOD_OBSERVATIONS = TableSpec(
    name="flood_observations",
    description="1 row = 1 plot x 1 flood date",
    key=("year_ad", "province_name", "activity_id", "flood_date"),
    year_col="year_ad",
    columns=(
        ACTIVITY, Col("flood_date", "date", required=True),
        Col("flood_percent", "numeric", required=True, minimum=0, maximum=100),
        Col("flood_area", "numeric", minimum=0), Col("rice_area", "numeric", minimum=0),
        Col("event_id", "text", max_len=80, pattern=EVENT_ID), Col("update_date", "timestamp"), PROVINCE, YEAR_AD,
    ),
)

FLOOD_EVENTS = TableSpec(
    name="flood_events",
    description="1 row = 1 flood round that meets the criteria",
    key=("year_ad", "province_name", "activity_id", "event_id"),
    year_col="year_ad",
    columns=(
        Col("event_id", "text", required=True, max_len=80, pattern=EVENT_ID), ACTIVITY,
        Col("first_flood_date", "date", required=True), Col("last_flood_date", "date", required=True),
        Col("max_flood_percent", "numeric", minimum=0, maximum=100), Col("max_flood_date", "date"),
        Col("max_satellite_gap_days", "int", minimum=0, maximum=3650),
        Col("total_flood_days", "int", required=True, minimum=0, maximum=3650),
        Col("rice_age_at_flood", "int", minimum=0, maximum=400),
        Col("update_date", "timestamp"), YEAR_AD, PROVINCE,
        Col("geometry_flood", "geom", geom_types=MULTIPOLYGON),
    ),
    row_checks=(
        _ordered("first_flood_date", "last_flood_date", "flood event"),
        lambda r: ("max_flood_date outside the event range"
                   if r.get("max_flood_date") and not (r["first_flood_date"] <= r["max_flood_date"] <= r["last_flood_date"]) else None),
    ),
)

FLOOD_SUMMARY = TableSpec(
    name="flood_summary",
    description="1 row = 1 plot: damaged / flooded / no_observation",
    key=("year_ad", "province_name", "activity_id"),
    year_col="year_ad",
    columns=(
        ACTIVITY, YEAR_AD, PROVINCE,
        Col("flood_status", "text", required=True, max_len=20,
            choices=frozenset({"damaged", "flooded", "no_observation", "unknown"})),
        Col("total_predicted_area", "numeric", minimum=0), Col("predicted_nonflood_area", "numeric", minimum=0),
        Col("predicted_flood_area", "numeric", minimum=0),
        Col("plantation_date", "date"), Col("produce_date", "date", future_ok=True),
        Col("geometry_type", "text", max_len=10, choices=PARCEL_BUFFER),
        Col("window_start", "date"), Col("window_end", "date", future_ok=True),
        Col("geometry_flood", "geom", geom_types=MULTIPOLYGON), Col("geometry_nonflood", "geom", geom_types=MULTIPOLYGON),
        Col("update_date", "timestamp"),
    ),
    row_checks=(_area_balance, _ordered("window_start", "window_end", "flood window")),
)

DROUGHT_PLOTS = TableSpec(
    name="drought_plots",
    description="Plots analysed for drought (parent of drought_summary and drought_feature)",
    key=("year_ad", "province_name", "activity_id"),
    year_col="year_ad",
    columns=(
        YEAR_AD, PROVINCE, ACTIVITY, T("amphur_name", max_len=100), T("tambon_name", max_len=100),
        Col("plantation_date", "date", required=True), Col("produce_date", "date", required=True, future_ok=True),
        Col("plantation_harvest_group", "text", max_len=16, pattern=re.compile(r"[A-Z][a-z]{2}_to_[A-Z][a-z]{2}")),
        Col("geom_hash", "text", max_len=16, pattern=re.compile(r"[0-9a-f]{16}")),
        Col("geometry_type", "text", max_len=10, choices=PARCEL_BUFFER),
        Col("source_table", "text", required=True, max_len=40),
        Col("flood_exit", "bool", required=True), Col("registration_exit", "bool", required=True),
        Col("created_at", "date"), Col("updated_at", "date"),
    ),
    row_checks=(lambda r: ("produce_date must be after plantation_date"
                           if r["produce_date"] <= r["plantation_date"] else None),),
)

DROUGHT_SUMMARY = TableSpec(
    name="drought_summary",
    description="Latest drought status per plot",
    key=("year_ad", "province_name", "activity_id"),
    year_col="year_ad",
    columns=(
        YEAR_AD, PROVINCE, ACTIVITY,
        Col("drought_status", "text", required=True, max_len=15,
            choices=frozenset({"monitoring", "drought", "non_drought", "need_to_confirm"})),
        Col("confidence", "float", minimum=0.0, maximum=1.0), Col("updated_status_at", "date"),
    ),
)

DROUGHT_FEATURE = TableSpec(
    name="drought_feature",
    description="Per-plot drought probability at each plant age cutoff (20/30/60/90/120/150/180 days)",
    key=("year_ad", "province_name", "activity_id"),
    year_col="year_ad",
    columns=(
        YEAR_AD, PROVINCE, ACTIVITY,
        Col("last_vi_date", "date", future_ok=True), Col("last_sm_date", "date", future_ok=True),
        Col("last_era5_date", "date", future_ok=True),
        Col("max_cutoff_done", "int", minimum=20, maximum=180),
        _prob("prob_p20"), _prob("prob_p30"), _prob("prob_p60"), _prob("prob_p90"),
        _prob("prob_p120"), _prob("prob_p150"), _prob("prob_p180"),
        Col("last_predict_date", "date"), Col("skip_future", "bool", required=True),
        Col("model_group", "text", max_len=16, pattern=re.compile(r"[A-Z][a-z]{2}_to_[A-Z][a-z]{2}")),
        Col("confirmed_at", "date"), Col("updated_at", "date"),
    ),
    row_checks=(_drought_cutoffs,),
)

# parents first: a child row on the platform needs its drought_plots row (FK)
ALL: tuple[TableSpec, ...] = (
    AGRI_REG, FARMER_INFO, PUBLIC_STATUS_HISTORY, RNR,
    FLOOD_OBSERVATIONS, FLOOD_EVENTS, FLOOD_SUMMARY,
    DROUGHT_PLOTS, DROUGHT_SUMMARY, DROUGHT_FEATURE,
)
REGISTRY: dict[str, TableSpec] = {t.name: t for t in ALL}
for _t in ALL:
    _t.validate()
