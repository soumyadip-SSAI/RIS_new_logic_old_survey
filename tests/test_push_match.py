"""db_push/push_to_db.py on a real (throwaway) Postgres: INSERT only the listed columns, UPDATE matched on the match
columns (NULL = NULL) only the value columns + updated_at. Skipped without pgserver (pip install pgserver)."""
import importlib.util
from pathlib import Path

import pandas as pd
import pytest

pgserver = pytest.importorskip("pgserver")
psycopg2 = pytest.importorskip("psycopg2")


def push_module():
    path = Path(__file__).resolve().parents[1] / "db_push" / "push_to_db.py"
    spec = importlib.util.spec_from_file_location("push_to_db_match_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


VIEW_DDL = """
CREATE TABLE ris_view_kpi (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    survey_source_id uuid, upc text, upc_id uuid, phase integer, cycle integer, defect_detected_on date,
    survey_id uuid, defect_type text, defect_type_id uuid, pavement_type text, status text,
    upc_length_km numeric, upc_lane_length_km numeric,
    total_defects_ca integer, affected_length_ca_m double precision, affected_length_ca_km double precision,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now())"""
U, S, D1, D2 = ("11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222",
                "33333333-3333-3333-3333-333333333333", "44444444-4444-4444-4444-444444444444")


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    server = pgserver.get_server(str(tmp_path_factory.mktemp("pg")), cleanup_mode="stop")
    yield server
    server.cleanup()


@pytest.fixture
def conn(db):
    c = psycopg2.connect(db.get_uri())
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS ris_view_kpi")
        cur.execute(VIEW_DDL)
        # A: values differ -> UPDATE | B: same values -> untouched | C: survey_source_id NULL, values differ -> UPDATE
        cur.execute(f"""INSERT INTO ris_view_kpi (id, survey_source_id, upc, upc_id, phase, cycle, defect_detected_on,
            survey_id, defect_type, defect_type_id, pavement_type, status, upc_length_km, upc_lane_length_km,
            total_defects_ca, affected_length_ca_m, affected_length_ca_km, created_at, updated_at) VALUES
            ('aaaaaaaa-0000-0000-0000-000000000001', '{S}', 'N/1', '{U}', 1, 1, '2026-01-05', '{S}', 'Pothole', '{D1}',
             'Asphalt', 'open', 10.5, 42, 1, 0, 0, '2020-01-01', '2020-01-01'),
            ('aaaaaaaa-0000-0000-0000-000000000002', '{S}', 'N/1', '{U}', 1, 1, '2026-01-05', '{S}', 'Pothole', '{D1}',
             'Asphalt', 'close', 10.5, 42, 0, 0, 0, '2020-01-01', '2020-01-01'),
            ('aaaaaaaa-0000-0000-0000-000000000003', NULL, 'N/1', '{U}', 1, 1, '2026-01-05', '{S}', 'Total', NULL,
             NULL, 'open', 10.5, 42, 5, 1, 0.001, '2020-01-01', '2020-01-01')""")
    c.commit()
    yield c
    c.close()


def csv_rows():
    def row(src, defect, dtid, pav, status, n, m):
        return {"id": "ffffffff-0000-0000-0000-000000000000", "survey_source_id": src, "upc": "N/1", "upc_id": U,
                "phase": "1.0", "cycle": "1", "defect_detected_on": "2026-01-05", "survey_id": S, "defect_type": defect,
                "defect_type_id": dtid, "pavement_type": pav, "status": status, "upc_length_km": "10.50",
                "upc_lane_length_km": "42.0", "total_defects_ca": n, "affected_length_ca_m": m,
                "affected_length_ca_km": str(float(m) / 1000), "created_at": "2026-12-09", "updated_at": "2026-12-09"}
    df = pd.DataFrame([row(S, "Pothole", D1, "Asphalt", "open", "3", "0"),        # A -> UPDATE (1 -> 3)
                       row(S, "Pothole", D1, "Asphalt", "close", "0", "0"),       # B -> same
                       row(None, "Total", None, None, "open", "7", "20"),         # C -> UPDATE (NULL = NULL)
                       row(S, "Pothole", D2, "Cement Concrete", "open", "2", "0")])  # D -> INSERT
    return df.astype(object).where(df.notna(), None)


def test_insert_listed_columns_and_update_on_match_columns(conn):
    push = push_module()
    cfg = push.TABLES["ris_view"]
    with conn.cursor() as cur:
        plan = push.plan_table(cur, "ris_view", cfg, "public", "test", csv_rows())
        assert plan["ok"], plan
        assert len(plan["inserts"]) == 1 and len(plan["updates"]) == 2 and plan["same"] == 1
        conn.rollback()
        assert push.write_table(cur, plan) == (2, 1)
        conn.commit()
        cur.execute("SELECT id::text, defect_type, status, total_defects_ca, affected_length_ca_m, "
                    "updated_at > '2025-01-01', created_at > '2025-01-01', pavement_type "
                    "FROM ris_view_kpi ORDER BY defect_type, pavement_type, status")
        got = {(r[1], r[7], r[2]): r for r in cur.fetchall()}
    a, b, c = got[("Pothole", "Asphalt", "open")], got[("Pothole", "Asphalt", "close")], got[("Total", None, "open")]
    assert a[0].endswith("1") and a[3] == 3 and a[5] and not a[6]            # updated, id / created_at kept
    assert b[3] == 0 and not b[5]                                          # untouched: updated_at unchanged
    assert c[3] == 7 and c[4] == 20 and c[5]                               # NULL survey_source_id matched
    d = got[("Pothole", None, "open")]                                      # pavement_type is not an insert column
    assert not d[0].startswith("ffffffff") and d[3] == 2 and d[5] and d[6]  # inserted: DB id / timestamps


def test_second_push_changes_nothing(conn):
    push = push_module()
    cfg = push.TABLES["ris_view"]
    with conn.cursor() as cur:
        push.write_table(cur, push.plan_table(cur, "ris_view", cfg, "public", "test", csv_rows()))
        conn.commit()
        plan = push.plan_table(cur, "ris_view", cfg, "public", "test", csv_rows())
        assert plan["ok"] and len(plan["inserts"]) == 0 and len(plan["updates"]) == 0 and plan["same"] == 4


def test_duplicates_in_csv_or_db_stop_the_push(conn, capsys):
    push = push_module()
    cfg = push.TABLES["ris_view"]
    rows = csv_rows()
    with conn.cursor() as cur:
        assert push.plan_table(cur, "ris_view", cfg, "public", "test", pd.concat([rows, rows.iloc[[0]]])) is None
        assert "share the same match columns" in capsys.readouterr().out
        cur.execute("INSERT INTO ris_view_kpi (survey_source_id, upc, upc_id, phase, cycle, defect_detected_on, "
                    "survey_id, defect_type, defect_type_id, pavement_type, status, upc_length_km, upc_lane_length_km) "
                    f"SELECT survey_source_id, upc, upc_id, phase, cycle, defect_detected_on, survey_id, defect_type, "
                    f"defect_type_id, pavement_type, status, upc_length_km, upc_lane_length_km FROM ris_view_kpi "
                    f"WHERE id = 'aaaaaaaa-0000-0000-0000-000000000001'")
        plan = push.plan_table(cur, "ris_view", cfg, "public", "test", rows)
        assert not plan["ok"] and "match more than one DB row" in capsys.readouterr().out


def test_corrected_lane_length_updates_instead_of_inserting(conn):
    push = push_module()
    rows = csv_rows().iloc[:3].assign(upc_lane_length_km="50")         # master lane length corrected 42 -> 50
    with conn.cursor() as cur:
        plan = push.plan_table(cur, "ris_view", push.TABLES["ris_view"], "public", "test", rows)
        assert len(plan["inserts"]) == 3                                # without the option: duplicates
        cfg = push.table_settings(update_lane_length=True)["ris_view"]
        plan = push.plan_table(cur, "ris_view", cfg, "public", "test", rows)
        assert plan["ok"] and len(plan["inserts"]) == 0 and len(plan["updates"]) == 3
        assert set(plan["changes"].loc[plan["changes"]["column"] == "upc_lane_length_km", "db_value"]) == {"42"}
        conn.rollback()
        assert push.write_table(cur, plan) == (3, 0)
        conn.commit()
        cur.execute("SELECT count(*), min(upc_lane_length_km), max(upc_lane_length_km) FROM ris_view_kpi")
        assert cur.fetchone() == (3, 50, 50)
        again = push.plan_table(cur, "ris_view", push.TABLES["ris_view"], "public", "test", rows)
        assert len(again["inserts"]) == 0 and again["same"] == 3       # a normal push now matches
    assert push.table_settings() is push.TABLES and "upc_lane_length_km" in push.TABLES["ris_view"]["match"]


def test_trends_lists():
    push = push_module()
    trends = push.TABLES["ris_trends"]
    assert "phase" not in trends["insert"] + trends["match"] and "id" not in trends["insert"]
    assert set(trends["update"]) <= set(trends["insert"]) and set(trends["match"]) <= set(trends["insert"])
    view = push.TABLES["ris_view"]
    assert "id" not in view["insert"] and "created_at" not in view["insert"] and "updated_at" not in view["insert"]
