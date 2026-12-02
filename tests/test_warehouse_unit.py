"""Chargement staging et pilotage de dbt, sans base : types, variables de connexion, résultats dbt."""
from __future__ import annotations

import json

import pandas as pd

from rail_pipeline import dq_metrics
from rail_pipeline.dbt_runner import dbt_env, parse_run_results, project_dir
from rail_pipeline.staging import pg_type


def test_types_postgres_deduits_de_pandas():
    df = pd.DataFrame({"a": pd.array([1], dtype="Int64"), "b": [1.5], "c": ["x"], "d": pd.to_datetime(["2020-01-01"])})
    assert [pg_type(t) for t in df.dtypes] == ["bigint", "double precision", "text", "timestamp"]


def test_connexion_dbt_deduite_de_database_url():
    env = dbt_env("postgresql+psycopg2://rail:secret@postgres:5433/rail_data")
    assert (env["DBT_HOST"], env["DBT_PORT"], env["DBT_USER"], env["DBT_PASSWORD"], env["DBT_DBNAME"]) == \
        ("postgres", "5433", "rail", "secret", "rail_data")
    assert dbt_env("postgresql+psycopg2://u:@/db?host=/tmp/sock")["DBT_HOST"] == "/tmp/sock"


def test_resultats_dbt_convertis_en_indicateurs(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.rail_entrepot.fait_transport", "status": "success", "execution_time": 0.5},
        {"unique_id": "test.rail_entrepot.volume_fait_flux_od.abc", "status": "pass", "failures": 0, "execution_time": 0.1},
        {"unique_id": "test.rail_entrepot.unique_dim_zone_zone_code.def", "status": "fail", "failures": 2, "execution_time": 0.1},
    ]}), encoding="utf-8")
    results = parse_run_results(path)
    assert [r["type"] for r in results] == ["model", "test", "test"]
    m = dq_metrics.dbt_tests_metrics([r for r in results if r["type"] == "test"])
    assert m.loc[m["metric"] == "taux_controles_ok", "value"].iloc[0] == 0.5
    assert "2 ligne(s) en défaut" in " ".join(m["detail"])


def test_projet_dbt_present_avec_seeds_et_tests():
    d = project_dir()
    assert (d / "dbt_project.yml").exists() and (d / "profiles.yml").exists()
    zones = pd.read_csv(d / "seeds" / "ref_zones.csv", dtype=str, keep_default_na=False)
    from rail_pipeline.geo import REGIONS_FR
    assert set(REGIONS_FR) | {"FR99", "XX", "NP", "ZZ", "CONF"} <= set(zones["zone_code"])
    assert "password: \"{{ env_var('DBT_PASSWORD') }}\"" in (d / "profiles.yml").read_text(encoding="utf-8")  # aucun secret
