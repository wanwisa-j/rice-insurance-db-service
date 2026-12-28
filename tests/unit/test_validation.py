"""Weird values and weird requests: every one must be refused before it can reach the platform."""
from __future__ import annotations

import math
from datetime import date
from decimal import Decimal

import pytest

from app.common.errors import InvalidRequest
from app.pipeline.tables import AGRI_REG, DROUGHT_FEATURE, FARMER_INFO, FLOOD_EVENTS, FLOOD_SUMMARY, RNR
from app.pipeline.validation import RowRejected, validate_province, validate_row, validate_year

SQUARE = "MULTIPOLYGON(((100.45 14.59,100.451 14.59,100.451 14.591,100.45 14.591,100.45 14.59)))"


def reg(**over):
    row = {"activity_id": "2600000001", "year_ad": "2026", "province_name": "อ่างทอง",
           "plantation_date": "2026-06-01", "produce_date": "2026-10-01", "geom": SQUARE, "geometry_type": "parcel"}
    row.update(over)
    return row


def ok(spec, row, settings, **kw):
    return validate_row(spec, row, settings, **kw)


def bad(spec, row, settings, fragment, **kw):
    with pytest.raises(RowRejected) as e:
        validate_row(spec, row, settings, **kw)
    assert fragment in str(e.value)


# ---- year: "this year is not 2027 yet" ----------------------------------------------------------------------------
class TestYear:
    def test_current_year_ok(self, settings):
        assert validate_year("2026", settings) == "2026"
        assert validate_year(2026, settings) == "2026"

    @pytest.mark.parametrize("y", ["2027", 2027, "2099", "9999"])
    def test_future_year_refused(self, settings, y):
        with pytest.raises(InvalidRequest, match="outside the accepted range"):
            validate_year(y, settings)

    @pytest.mark.parametrize("y", ["2019", "1999", "0000"])
    def test_too_old_refused(self, settings, y):
        with pytest.raises(InvalidRequest):
            validate_year(y, settings)

    @pytest.mark.parametrize("y", ["", " ", "26", "20260", "2O26", "2026-01", "-2026", "2026.0", "２０２６", "٢٠٢٦", None, True, 2026.0, [], {}, "2026\n"])
    def test_malformed_year_refused(self, settings, y):
        if y == "2026\n":    # surrounding whitespace is trimmed, not an error
            assert validate_year(y, settings) == "2026"
            return
        with pytest.raises(InvalidRequest):
            validate_year(y, settings)

    def test_offset_setting_allows_next_year(self, settings):
        settings.max_year_offset = 1
        assert validate_year("2027", settings) == "2027"

    def test_year_rolls_with_the_calendar(self, settings, monkeypatch):
        import app.core.config as config
        monkeypatch.setattr(config, "today_bangkok", lambda: date(2027, 1, 1))
        assert validate_year("2027", settings) == "2027"


class TestProvince:
    def test_thai_ok(self):
        assert validate_province("อ่างทอง") == "อ่างทอง"

    def test_nfc_normalised(self):
        assert validate_province("อ่างทอง") == validate_province("อ่างทอง")

    @pytest.mark.parametrize("p", ["", "   ", "'; DROP TABLE rnr;--", "a\x00b", "a\nb", "<script>", "x" * 101, "a​b", "../etc", "a;b", "%", None, 5, ["a"]])
    def test_refused(self, p):
        with pytest.raises(InvalidRequest):
            validate_province(p)


# ---- text ----------------------------------------------------------------------------------------------------------
class TestText:
    @pytest.mark.parametrize("v", ["abc", "12a", "", " ", "1" * 21, "１２３", "-1", "1.5", "1 2", "0x1F", "１２３４５６７８９０"])
    def test_activity_id_must_be_ascii_digits(self, settings, v):
        with pytest.raises(RowRejected):
            ok(AGRI_REG, reg(activity_id=v), settings)

    def test_activity_id_ok_and_trimmed(self, settings):
        assert ok(AGRI_REG, reg(activity_id=" 2600000001 "), settings)["activity_id"] == "2600000001"

    @pytest.mark.parametrize("v", ["a\x00b", "a\x07b", "a\tb", "a​b", "a b", "﻿a", "a\x7fb", "a\x85b"])
    def test_control_and_invisible_characters(self, settings, v):
        bad(AGRI_REG, reg(amphur_name=v), settings, "control or invisible")

    def test_too_long(self, settings):
        bad(AGRI_REG, reg(amphur_name="ก" * 101), settings, "longer than 100")

    def test_empty_string_becomes_null(self, settings):
        assert ok(AGRI_REG, reg(amphur_name="   "), settings)["amphur_name"] is None

    @pytest.mark.parametrize("v", [123, 1.5, True, ["a"], {"a": 1}, b"abc"])
    def test_non_string_for_text(self, settings, v):
        bad(AGRI_REG, reg(amphur_name=v), settings, "expected a string")

    def test_choices(self, settings):
        bad(AGRI_REG, reg(geometry_type="PARCEL"), settings, "not one of")
        bad(FLOOD_SUMMARY, flood_summary(flood_status="flooded; drop"), settings, "not one of")


def flood_summary(**over):
    row = {"activity_id": "2600000001", "year_ad": "2026", "province_name": "อ่างทอง", "flood_status": "damaged",
           "total_predicted_area": "10.0", "predicted_nonflood_area": "6.0", "predicted_flood_area": "4.0"}
    row.update(over)
    return row


# ---- numbers -------------------------------------------------------------------------------------------------------
class TestNumbers:
    @pytest.mark.parametrize("v", [float("nan"), float("inf"), float("-inf"), "NaN", "Infinity", "-Infinity", Decimal("NaN")])
    def test_nan_and_infinity_refused(self, settings, v):
        with pytest.raises(RowRejected):
            ok(FLOOD_SUMMARY, flood_summary(total_predicted_area=v, predicted_nonflood_area=None, predicted_flood_area=None), settings)

    def test_nan_probability_refused(self, settings):
        bad(RNR, rnr(probability_rice=math.nan), settings, "NaN")

    @pytest.mark.parametrize("v", [-0.1, 1.0001, 7, -3])
    def test_probability_range(self, settings, v):
        with pytest.raises(RowRejected):
            ok(RNR, rnr(probability_rice=v), settings)

    @pytest.mark.parametrize("v", [True, False, "abc", [1], {"a": 1}])
    def test_bool_and_junk_are_not_numbers(self, settings, v):
        with pytest.raises(RowRejected):
            ok(RNR, rnr(predicted_rice_area=v), settings)

    def test_negative_area(self, settings):
        bad(RNR, rnr(predicted_rice_area=-1), settings, "below the minimum")

    def test_numeric_becomes_decimal(self, settings):
        r = ok(FLOOD_SUMMARY, flood_summary(total_predicted_area="10.0000", predicted_nonflood_area=6.5, predicted_flood_area=3.5), settings)
        assert r["total_predicted_area"] == Decimal("10.0000") and isinstance(r["predicted_nonflood_area"], Decimal)

    def test_area_balance(self, settings):
        bad(FLOOD_SUMMARY, flood_summary(predicted_flood_area="9.0"), settings, "!=")

    def test_project_year_must_be_integer_in_range(self, settings):
        assert ok(RNR, rnr(project_year="2026"), settings)["project_year"] == 2026
        for v in (2027, 1999, 2026.5, "abc", None, True):
            with pytest.raises(RowRejected):
                ok(RNR, rnr(project_year=v), settings)


def rnr(**over):
    row = {"activity_id": "2600000001", "project_year": 2026, "predicted_rice_area": 5.0, "predicted_nonrice_area": 1.0,
           "probability_rice": 0.8333, "probability_nonrice": 0.1667, "geometry_rice": SQUARE, "geometry_nonrice": None}
    row.update(over)
    return row


# ---- dates ---------------------------------------------------------------------------------------------------------
class TestDates:
    def test_plantation_after_harvest(self, settings):
        bad(AGRI_REG, reg(plantation_date="2026-10-02", produce_date="2026-10-01"), settings, "before")

    @pytest.mark.parametrize("v", ["2026-13-01", "2026-02-30", "01/06/2026", "2026/06/01", "yesterday", "", 20260601, "1999-12-31", "0001-01-01", "2026-06-01T00:00:00Z junk"])
    def test_bad_dates(self, settings, v):
        with pytest.raises(RowRejected):
            ok(AGRI_REG, reg(plantation_date=v, produce_date=None), settings)

    def test_future_update_date_refused(self, settings):
        bad(AGRI_REG, reg(update_act_date="2027-01-15"), settings, "future")

    def test_harvest_may_be_next_year_but_not_absurd(self, settings):
        assert ok(AGRI_REG, reg(plantation_date="2026-09-01", produce_date="2027-01-05"), settings)
        bad(AGRI_REG, reg(plantation_date="2026-09-01", produce_date="2031-01-05"), settings, "future")

    def test_flood_date_in_the_future(self, settings):
        from app.pipeline.tables import FLOOD_OBSERVATIONS
        row = {"activity_id": "2600000001", "year_ad": "2026", "province_name": "อ่างทอง", "flood_date": "2027-01-01", "flood_percent": 10}
        bad(FLOOD_OBSERVATIONS, row, settings, "future")

    def test_flood_event_ranges(self, settings):
        row = {"event_id": "E1", "activity_id": "2600000001", "first_flood_date": "2026-08-10", "last_flood_date": "2026-08-01",
               "total_flood_days": 3, "year_ad": "2026", "province_name": "อ่างทอง"}
        bad(FLOOD_EVENTS, row, settings, "before")
        row.update(last_flood_date="2026-08-20", max_flood_date="2026-09-01")
        bad(FLOOD_EVENTS, row, settings, "outside the event range")

    def test_season_year_drift(self, settings):
        bad(AGRI_REG, reg(year_ad="2026", plantation_date="2024-06-01", produce_date="2024-10-01"), settings, "away from year_ad")


# ---- geometry ------------------------------------------------------------------------------------------------------
class TestGeometry:
    def test_valid_is_normalised(self, settings):
        g = ok(AGRI_REG, reg(), settings)["geom"]
        assert g.startswith("MULTIPOLYGON")

    def test_srid_prefix_accepted(self, settings):
        assert ok(AGRI_REG, reg(geom="SRID=4326;" + SQUARE), settings)["geom"].startswith("MULTIPOLYGON")

    def test_bowtie_refused(self, settings):
        bad(AGRI_REG, reg(geom="MULTIPOLYGON(((100 14,100.1 14.1,100.1 14,100 14.1,100 14)))"), settings, "invalid geometry")

    def test_lat_lon_swapped_refused(self, settings):
        bad(AGRI_REG, reg(geom="MULTIPOLYGON(((14.59 100.45,14.591 100.45,14.591 100.451,14.59 100.451,14.59 100.45)))"), settings, "outside Thailand")

    @pytest.mark.parametrize("wkt", ["MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)))", "MULTIPOLYGON(((-100 40,-100 41,-99 41,-99 40,-100 40)))"])
    def test_outside_thailand(self, settings, wkt):
        bad(AGRI_REG, reg(geom=wkt), settings, "outside Thailand")

    @pytest.mark.parametrize("wkt", ["POINT(100.45 14.59)", "LINESTRING(100 14,101 15)", "POLYGON((100.45 14.59,100.451 14.59,100.451 14.591,100.45 14.59))"])
    def test_wrong_type_for_multipolygon_column(self, settings, wkt):
        bad(AGRI_REG, reg(geom=wkt), settings, "not accepted here")

    @pytest.mark.parametrize("wkt", ["not wkt", "MULTIPOLYGON(((", "{\"type\":\"Point\"}", "DROP TABLE x", "", "MULTIPOLYGON(((100 14,nan 15,101 15,100 14)))"])
    def test_not_wkt(self, settings, wkt):
        with pytest.raises(RowRejected):
            ok(AGRI_REG, reg(geom=wkt), settings)

    def test_empty_geometry_is_null(self, settings):
        assert ok(RNR, rnr(geometry_nonrice="GEOMETRYCOLLECTION EMPTY"), settings)["geometry_nonrice"] is None
        assert ok(AGRI_REG, reg(geom="MULTIPOLYGON EMPTY"), settings)["geom"] is None

    def test_rnr_accepts_polygon_and_multipolygon(self, settings):
        assert ok(RNR, rnr(geometry_rice="POLYGON((100.45 14.59,100.451 14.59,100.451 14.591,100.45 14.59))"), settings)

    def test_vertex_cap(self, settings):
        settings.max_geom_vertices = 4
        bad(AGRI_REG, reg(), settings, "vertices")

    def test_non_string_geometry(self, settings):
        bad(AGRI_REG, reg(geom={"type": "Polygon"}), settings, "WKT")

    def test_huge_text_refused_without_parsing(self, settings):
        bad(AGRI_REG, reg(geom="MULTIPOLYGON(((" + "1 1," * 600_000 + ")))"), settings, "too large")


# ---- whole rows ----------------------------------------------------------------------------------------------------
class TestRows:
    def test_unknown_column(self, settings):
        bad(AGRI_REG, reg(provnce_name="x"), settings, "unknown column")

    @pytest.mark.parametrize("row", [None, [], "x", 5, [("a", 1)]])
    def test_row_must_be_object(self, settings, row):
        bad(AGRI_REG, row, settings, "must be an object")

    def test_required_missing(self, settings):
        row = reg()
        del row["province_name"]
        bad(AGRI_REG, row, settings, "required")
        bad(AGRI_REG, reg(activity_id=None), settings, "required")

    def test_scope_mismatch(self, settings):
        bad(AGRI_REG, reg(), settings, "does not match the requested year", expect_year="2025")
        bad(AGRI_REG, reg(), settings, "does not match the requested province", expect_year="2026", expect_province="สุพรรณบุรี")

    def test_row_with_year_2027_refused_even_if_scope_says_so(self, settings):
        bad(AGRI_REG, reg(year_ad="2027", plantation_date="2026-06-01"), settings, "outside the accepted range", expect_year="2027")

    def test_drought_cutoff_consistency(self, settings):
        row = {"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "1", "skip_future": False, "max_cutoff_done": 30, "prob_p60": 0.4}
        bad(DROUGHT_FEATURE, row, settings, "max_cutoff_done")
        bad(DROUGHT_FEATURE, {**row, "prob_p60": None, "max_cutoff_done": 45}, settings, "not one of 20/30/60")
        bad(DROUGHT_FEATURE, {**row, "prob_p60": None, "prob_p30": 1.5}, settings, "above the maximum")

    def test_bool_must_be_bool(self, settings):
        row = {"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "1", "skip_future": "false"}
        bad(DROUGHT_FEATURE, row, settings, "true/false")

    def test_personal_data_never_appears_in_a_rejection(self, settings):
        row = {"year_ad": "2026", "activity_id": "1", "profile_idcard": "SECRET-123", "profile_name": "x\x00y",
               "source_file": "f.txt", "source_run_date": "2026-06-01"}
        with pytest.raises(RowRejected) as e:
            validate_row(FARMER_INFO, row, settings)
        assert "SECRET" not in str(e.value) and "x\x00y" not in str(e.value)
