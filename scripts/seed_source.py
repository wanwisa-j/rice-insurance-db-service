"""Fill the MOCK rice DB with realistic data for every table the service moves.

    .venv/bin/python scripts/seed_source.py --truncate --plots 1500 --dirty-ratio 0.01

Realistic = real column formats (numeric text activity ids, Thai names, Buddhist-era year, WGS84 MultiPolygons of
plot size near real provinces, seasons, flood events consistent with their observations, drought cut-offs consistent
with plant age) and a controlled share of DIRTY rows (the real source is imperfect; the service must reject them).
Everything is fabricated: names / national ids are random and carry the prefix 99 so they can never be real.
Deterministic for a given --seed.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import math
import random
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shapely import wkt as swkt                                    # noqa: E402
from shapely.affinity import scale                                 # noqa: E402
from shapely.geometry import MultiPolygon, Point, Polygon          # noqa: E402
from sqlalchemy import text                                        # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine             # noqa: E402

from app.pipeline.platform_writer import build_insert, build_params, chunk_size   # noqa: E402
from app.pipeline.tables import ALL, REGISTRY                      # noqa: E402

PROVINCES = [  # name, code, centre lon/lat, spread in degrees
    ("อ่างทอง", "15", (100.45, 14.59), 0.10),
    ("อุบลราชธานี", "34", (104.85, 15.24), 0.30),
    ("สุพรรณบุรี", "72", (100.12, 14.47), 0.20),
]
BREEDS = [("1001", "ข้าวหอมมะลิ 105"), ("1002", "กข6"), ("1003", "ปทุมธานี 1"), ("1004", "กข15"), ("1005", "สุพรรณบุรี 1")]
FIRST = ["สมชาย", "สมหญิง", "วิชัย", "มาลี", "ประยุทธ์", "สุนีย์", "บุญช่วย", "ทองดี", "นภา", "อนันต์"]
LAST = ["ใจดี", "รักนา", "แสงทอง", "มั่นคง", "สุขสบาย", "พงษ์ไทย", "ศรีสุข", "เพชรดี"]
TODAY = date(2026, 12, 28)      # the mock "today"; keep flood dates / updates before it


def rai(area_deg2: float, lat: float) -> float:
    """Area of a small WGS84 polygon in rai (1600 m2), equirectangular approximation."""
    m2 = area_deg2 * (111_320 ** 2) * math.cos(math.radians(lat))
    return m2 / 1600.0


def make_plot(rng: random.Random, centre: tuple[float, float], spread: float, buffer: bool) -> MultiPolygon:
    lon, lat = centre[0] + rng.uniform(-spread, spread), centre[1] + rng.uniform(-spread, spread)
    if buffer:
        return MultiPolygon([Point(lon, lat).buffer(rng.uniform(0.0003, 0.0009), 6)])
    w, h = rng.uniform(0.0004, 0.0022), rng.uniform(0.0004, 0.0022)       # roughly 2-40 rai
    jx, jy = w * 0.15, h * 0.15
    pts = [(lon, lat), (lon + w + rng.uniform(-jx, jx), lat + rng.uniform(-jy, jy)),
           (lon + w + rng.uniform(-jx, jx), lat + h + rng.uniform(-jy, jy)), (lon + rng.uniform(-jx, jx), lat + h + rng.uniform(-jy, jy))]
    return MultiPolygon([Polygon(pts)])


def wkt(g) -> str | None:
    return None if g is None or g.is_empty else swkt.dumps(g, rounding_precision=7)


def as_multi(g):
    if g is None or g.is_empty:
        return None
    return g if g.geom_type == "MultiPolygon" else MultiPolygon([g]) if g.geom_type == "Polygon" else MultiPolygon(
        [p for p in g.geoms if p.geom_type == "Polygon"]) or None


def build(years: list[int], plots: int, dirty_ratio: float, seed: int) -> dict[str, list[dict]]:
    rng = random.Random(seed)
    out: dict[str, list[dict]] = {t.name: [] for t in ALL}
    stats = {"dirty": 0}

    def dirty() -> bool:
        hit = rng.random() < dirty_ratio
        stats["dirty"] += hit
        return hit

    for year in years:
        for pi, (pname, pcode, centre, spread) in enumerate(PROVINCES):
            for i in range(1, plots + 1):
                aid = f"{year % 100}{pi:02d}{i:06d}"
                is_buffer = rng.random() < 0.2
                geom = make_plot(rng, centre, spread, is_buffer)
                lon, lat = geom.centroid.x, geom.centroid.y
                area = rai(geom.area, lat)
                plant = date(year, 5, 1) + timedelta(days=rng.randint(0, 120))
                produce = plant + timedelta(days=rng.randint(100, 130))
                amphur, tambon = f"{rng.randint(1, 9):02d}", f"{rng.randint(1, 9):02d}"
                breed_code, breed_name = rng.choice(BREEDS)
                last_obs = min(produce, TODAY)
                upd = plant + timedelta(days=rng.randint(0, max(0, (last_obs - plant).days)))
                reg = {
                    "activity_id": aid, "plant_moo": str(rng.randint(1, 12)), "plant_tambon_code": pcode + amphur + tambon,
                    "plant_amphur_code": pcode + amphur, "plant_province_code": pcode, "plant_region_id": "3",
                    "water_control": rng.choice(["1", "2"]), "type_code": "1", "detail_code": "11", "breed_code": breed_code,
                    "plantation_date": plant, "produce_date": produce, "year": str(year + 543), "produce": "1",
                    "public_status": rng.choice(["1", "1", "1", "2", "3"]), "update_act_date": upd,
                    "cc": pcode, "tt": tambon, "aa": amphur, "plant_ccaatt": pcode + amphur + tambon,
                    "province_name": pname, "amphur_name": f"อำเภอ{amphur}", "tambon_name": f"ตำบล{tambon}", "breed_name": breed_name,
                    "min_age": "100", "max_age": "130", "sensitive": "1", "year_ad": str(year),
                    "area_lat": f"{lat:.6f}", "area_lng": f"{lon:.6f}", "update_date": datetime.combine(upd, datetime.min.time()),
                    "geometry_type": "buffer" if is_buffer else "parcel", "geom": wkt(geom),
                    "parcel_update_date": datetime.combine(upd, datetime.min.time()), "process_status": "active",
                    "crop_cycle_end_date": None, "crop_cycle_end_reason": None, "next_activity_id": None,
                }
                if dirty():
                    kind = rng.choice(["dates", "id", "swap", "bowtie", "control"])
                    if kind == "dates":
                        reg["produce_date"] = plant - timedelta(days=5)
                    elif kind == "id":
                        reg["activity_id"] = "ABC-" + aid
                    elif kind == "swap":      # lat/lon swapped: a classic CRS / axis-order bug
                        reg["geom"] = swkt.dumps(MultiPolygon([Polygon([(y, x) for x, y in geom.geoms[0].exterior.coords])]), rounding_precision=7)
                    elif kind == "bowtie":
                        x, y = lon, lat
                        reg["geom"] = f"MULTIPOLYGON((({x} {y},{x + .001} {y + .001},{x + .001} {y},{x} {y + .001},{x} {y})))"
                    elif kind == "control":
                        reg["amphur_name"] = "อำเภอ\x07bad"
                    else:      # geometry of the wrong type cannot exist: the source column is typed MultiPolygon
                        reg["amphur_name"] = "อำเภอ\x07bad"
                out["agriculturist_registration"].append(reg)

                fi = {
                    "year_ad": str(year), "activity_id": reg["activity_id"],
                    "profile_idcard": "99" + "".join(str(rng.randint(0, 9)) for _ in range(11)),
                    "profile_center_id": pcode, "profile_area_id": amphur, "profile_prefix": rng.choice(["นาย", "นาง", "นางสาว"]),
                    "profile_name": rng.choice(FIRST), "profile_surname": rng.choice(LAST),
                    "profile_housenumber1": str(rng.randint(1, 300)), "profile_moo1": str(rng.randint(1, 12)),
                    "profile_tambon1": reg["tambon_name"], "profile_amphur1": reg["amphur_name"], "profile_province1": pname,
                    "doc_type_id": "1", "doc_no": str(rng.randint(10000, 99999)),
                    "doc_rai": str(int(area)), "doc_ngan": "0", "doc_wa": "0",
                    "act_rai_ori": str(int(area)), "act_ngan_ori": str(int((area % 1) * 4)), "act_wa_ori": "0", "area_type": "1",
                    "disaster_rai": "0", "disaster_ngan": "0", "disaster_wa": "0",
                    "act_rai": str(int(area)), "act_ngan": str(int((area % 1) * 4)), "act_wa": "0",
                    "create_act_date": plant.isoformat(), "from_sys": "DOAE", "ref_farmbook": None,
                    "source_file": f"doae_{year}{plant.month:02d}01.txt", "source_run_date": upd,
                    "first_seen_at": datetime.combine(plant, datetime.min.time()).astimezone(), "updated_date": datetime.combine(upd, datetime.min.time()).astimezone(),
                }
                if dirty():
                    fi["profile_idcard"] = "12345"
                out["farmer_info"].append(fi)

                hist = [("1", plant)]
                if rng.random() < 0.3 and upd > plant:
                    hist.append((reg["public_status"], upd))
                for status, td in hist:
                    out["public_status_history"].append({
                        "year_ad": str(year), "activity_id": reg["activity_id"], "province_name": pname, "public_status": status,
                        "target_date": td, "update_act_date": td, "run_date": td, "mode": "daily",
                        "created_at": datetime.combine(td, datetime.min.time()).astimezone(), "reason": None})

                # RNR: rice = most of the parcel, non-rice = the rest
                rice_g = scale(geom, 0.93, 0.93, origin="centroid") if rng.random() > 0.05 else None
                non_g = geom.difference(rice_g) if rice_g is not None else geom
                a_rice = rai(rice_g.area, lat) if rice_g is not None else 0.0
                a_non = rai(non_g.area, lat) if non_g is not None and not non_g.is_empty else 0.0
                tot = a_rice + a_non
                rnr = {"activity_id": reg["activity_id"], "project_year": year, "predicted_rice_area": round(a_rice, 4),
                       "predicted_nonrice_area": round(a_non, 4),
                       "probability_rice": round(a_rice / tot, 4) if tot else 0.0, "probability_nonrice": round(a_non / tot, 4) if tot else 0.0,
                       "geometry_rice": wkt(rice_g), "geometry_nonrice": wkt(non_g)}
                if dirty():
                    rnr.update(rng.choice([{"probability_rice": 1.7}, {"probability_rice": float("nan")}, {"predicted_rice_area": -3.0}]))
                out["rnr"].append(rnr)

                # flood
                r = rng.random()
                status = "no_observation" if r < 0.70 else "flooded" if r < 0.90 else "damaged"
                flood_area = 0.0
                w0, w1 = plant + timedelta(days=15), last_obs
                if status != "no_observation" and w1 > w0 + timedelta(days=10):
                    n = rng.randint(1, 4)
                    d0 = w0 + timedelta(days=rng.randint(0, max(0, (w1 - w0).days - 12)))
                    dates = sorted({d0 + timedelta(days=6 * k) for k in range(n)})
                    pct = [Decimal(str(round(rng.uniform(5, 95), 3))) for _ in dates]
                    eid = f"{reg['activity_id']}-E1"
                    for d, p in zip(dates, pct):
                        out["flood_observations"].append({
                            "activity_id": reg["activity_id"], "flood_date": d, "flood_percent": p,
                            "flood_area": (Decimal(str(round(area, 4))) * p / 100).quantize(Decimal("0.0001")),
                            "rice_area": Decimal(str(round(area, 4))), "event_id": eid,
                            "update_date": datetime.combine(d, datetime.min.time()), "province_name": pname, "year_ad": str(year)})
                    mx = max(range(len(dates)), key=lambda k: pct[k])
                    fgeom = scale(geom, 0.6, 0.6, origin="centroid")
                    flood_area = rai(fgeom.area, lat)
                    out["flood_events"].append({
                        "event_id": eid, "activity_id": reg["activity_id"], "first_flood_date": dates[0], "last_flood_date": dates[-1],
                        "max_flood_percent": pct[mx], "max_flood_date": dates[mx], "max_satellite_gap_days": rng.randint(1, 12),
                        "total_flood_days": (dates[-1] - dates[0]).days + 1, "rice_age_at_flood": (dates[mx] - plant).days,
                        "update_date": datetime.combine(dates[-1], datetime.min.time()), "year_ad": str(year), "province_name": pname,
                        "geometry_flood": wkt(as_multi(fgeom))})
                else:
                    status = "no_observation"
                tot_d = Decimal(str(round(area, 4)))
                fl_d = Decimal(str(round(min(flood_area, area), 4)))
                fs = {"activity_id": reg["activity_id"], "year_ad": str(year), "province_name": pname, "flood_status": status,
                      "total_predicted_area": tot_d, "predicted_nonflood_area": tot_d - fl_d, "predicted_flood_area": fl_d,
                      "plantation_date": plant, "produce_date": produce, "geometry_type": reg["geometry_type"],
                      "window_start": w0, "window_end": w1 if w1 >= w0 else w0,
                      "geometry_flood": wkt(as_multi(scale(geom, 0.6, 0.6, origin="centroid"))) if status != "no_observation" else None,
                      "geometry_nonflood": wkt(geom), "update_date": datetime.combine(last_obs, datetime.min.time())}
                if dirty():
                    fs.update(rng.choice([{"flood_status": "FLOODED"}, {"predicted_nonflood_area": tot_d + 50}]))
                out["flood_summary"].append(fs)

                # drought: every plot that is not "damaged"
                if status != "damaged":
                    age = (last_obs - plant).days
                    cut = [c for c in (20, 30, 60, 90, 120, 150, 180) if c <= age]
                    ds = rng.choices(["monitoring", "non_drought", "drought", "need_to_confirm"], [60, 25, 10, 5])[0]
                    out["drought_plots"].append({
                        "year_ad": str(year), "province_name": pname, "activity_id": reg["activity_id"],
                        "amphur_name": reg["amphur_name"], "tambon_name": reg["tambon_name"], "plantation_date": plant, "produce_date": produce,
                        "plantation_harvest_group": f"{plant.strftime('%b')}_to_{produce.strftime('%b')}",
                        "geom_hash": hashlib.md5(wkt(geom).encode()).hexdigest()[:16], "geometry_type": reg["geometry_type"],
                        "source_table": "agriculturist_registration", "flood_exit": False, "registration_exit": False,
                        "created_at": plant, "updated_at": last_obs})
                    out["drought_summary"].append({
                        "year_ad": str(year), "province_name": pname, "activity_id": reg["activity_id"], "drought_status": ds,
                        "confidence": round(rng.random(), 4) if len(cut) >= 3 else None, "updated_status_at": last_obs if ds != "monitoring" else None})
                    feat = {"year_ad": str(year), "province_name": pname, "activity_id": reg["activity_id"],
                            "last_vi_date": last_obs, "last_sm_date": last_obs, "last_era5_date": last_obs,
                            "max_cutoff_done": cut[-1] if cut else None, "last_predict_date": last_obs,
                            "skip_future": ds in ("drought", "non_drought"), "model_group": f"{plant.strftime('%b')}_to_{produce.strftime('%b')}",
                            "confirmed_at": None, "updated_at": last_obs}
                    for c in (20, 30, 60, 90, 120, 150, 180):
                        feat[f"prob_p{c}"] = round(rng.random(), 4) if c in cut else None
                    if dirty():
                        feat.update(rng.choice([{"prob_p20": 1.5}, {"max_cutoff_done": 45}]))
                    out["drought_feature"].append(feat)
    print(f"dirty rows injected: {stats['dirty']}")
    return out


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default="postgresql+asyncpg://rice_admin:rice_admin_pw@localhost:55432/rice")
    ap.add_argument("--plots", type=int, default=1500, help="plots per province per year")
    ap.add_argument("--years", default="2025,2026")
    ap.add_argument("--dirty-ratio", type=float, default=0.01)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--truncate", action="store_true", help="empty the mock tables first (refused unless the DSN is the mock rice_admin)")
    a = ap.parse_args()
    if "rice_admin" not in a.dsn:
        sys.exit("refusing: this script only writes to the mock rice DB (rice_admin)")
    data = build([int(y) for y in a.years.split(",")], a.plots, a.dirty_ratio, a.seed)
    eng = create_async_engine(a.dsn)
    async with eng.begin() as conn:
        if a.truncate:
            await conn.execute(text("TRUNCATE " + ", ".join(f"rice_insurance.{t.name}" for t in ALL) + " RESTART IDENTITY"))
        for spec in ALL:
            rows = data[spec.name]
            size = chunk_size(spec)
            for i in range(0, len(rows), size):
                part = rows[i:i + size]
                await conn.execute(text(build_insert(spec, "rice_insurance", len(part), update=False)), build_params(spec, part))
            print(f"{spec.name:30s} {len(rows):>8d} rows")
    await eng.dispose()


if __name__ == "__main__":
    asyncio.run(main())
