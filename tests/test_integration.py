"""Tests d'intégration : les six CSV réels, et une vraie base PostgreSQL + dbt si disponibles.

Ils figent les résultats connus sur les sources réelles : un changement de code qui les modifie
doit être volontaire. Ignorés automatiquement si les CSV, la base ou dbt sont absents.

Base de test (jamais celle de production : les schémas staging, dwh, marts y sont recréés) :
    TEST_DATABASE_URL=postgresql+psycopg2://rail:<mot de passe>@postgres:5432/rail_data_test
dbt : DBT_EXECUTABLE (défini dans l'image Docker : /opt/dbt_venv/bin/dbt).
"""
from __future__ import annotations

import os
import shutil

import pytest
from sqlalchemy import create_engine, text

from conftest import needs_sources
from rail_pipeline import pipeline
from rail_pipeline.run_context import RunContext
from rail_pipeline.silver import build_silver

pytestmark = pytest.mark.integration
needs_db = pytest.mark.skipif(not os.environ.get("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL non défini")
needs_dbt = pytest.mark.skipif(not shutil.which(os.environ.get("DBT_EXECUTABLE", "dbt")), reason="dbt introuvable")


@needs_sources
def test_resultats_connus_sur_les_sources_reelles(real_sources):
    ctx = RunContext()
    result = build_silver(pipeline.stage_bronze(ctx))
    rows = result["rows"]
    assert rows["mensuel_par_type"] == 1536
    assert rows["annuel_type_marchandise"] == 840  # 800 + 40 agrégats confidentiels
    assert rows["flux_od"] == 3650                 # zéros structurels retirés, + 40 agrégats CONF
    assert rows["region_nst"] == 7975 and rows["region_flux_nst"] == 13457
    assert rows["technique"] == 27 and rows["conditionnement"] == 30 and rows["mode_region"] == 647

    filled = {(t["table"], t["method"]): t["rows_filled"] for t in result["report"]["traitements_valeurs_manquantes"]}
    assert filled[("annuel_par_marchandise", "zero_si_tkm_nul")] == 13
    assert filled[("mensuel_par_type", "repartition_prorata_tkm")] in (960, 240)  # deux mesures : même clé
    assert filled[("flux_od", "zeros_structurels_retires")] == 7220
    assert filled[("flux_od", "croisement_origine_destination")] == 3
    assert filled[("region_nst", "agregat_confidentiel")] == 375
    assert filled[("region_flux_nst", "agregat_confidentiel")] == 457

    report = result["report"]
    for checks in (report["controles_additivite"], report["controles_inter_fichiers"]):
        assert all(c["statut"] == "ok" for c in checks) and all(c["groupes_compares"] > 0 for c in checks)
    assert {c["statut"] for c in report["controles_volume"]} <= {"ok", "non_evalue"}


@needs_sources
@needs_db
@needs_dbt
def test_entrepot_dbt_et_meta_dans_postgres(real_sources):
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    ctx = RunContext()
    pipeline.stage_silver(ctx, pipeline.stage_bronze(ctx))
    rows = pipeline.stage_warehouse(ctx, engine)
    ctx.finish("succes")
    pipeline.publish(ctx, engine)

    assert rows["dwh.fait_transport"] == 3020 and rows["dwh.fait_flux_od"] == 3650
    assert sum(t.startswith("marts.") for t in rows) == 16
    with engine.connect() as c:
        q = lambda sql: c.execute(text(sql)).fetchall()
        assert {r[0] for r in q("SELECT schema_name FROM information_schema.schemata")} >= {"staging", "dwh", "marts", "meta"}
        assert not q("SELECT 1 FROM information_schema.schemata WHERE schema_name LIKE '%\\_\\_next'")
        pks = q("SELECT count(*) FROM information_schema.table_constraints WHERE table_schema='dwh' AND constraint_type='PRIMARY KEY'")
        assert pks[0][0] == 19  # 12 dimensions + 7 tables de faits
        kpi = q("SELECT distance_moyenne_km, charge_moyenne_t_par_train FROM marts.agg_periode_annuelle WHERE annee=2025")[0]
        assert float(kpi[0]) == pytest.approx(427.3, abs=0.1) and float(kpi[1]) == pytest.approx(631.9, abs=0.1)
        national_2025 = q("SELECT origine, destination, part_tkm_pct FROM marts.agg_origine_destination "
                          "WHERE annee = 2025 AND flux_code = '1'")[0]
        assert national_2025[:2] == ("Territoire national", "Territoire national")
        assert float(national_2025[2]) == pytest.approx(62.89, abs=0.01)
        regions = q("SELECT sum(tonnes_chargees) FROM marts.agg_region WHERE annee = 2024")[0][0]
        national = q("SELECT tonnes FROM marts.agg_periode_annuelle WHERE annee = 2024")[0][0]
        assert regions == national  # zones + agrégat confidentiel = total national, exactement

        ok = q(f"SELECT value FROM meta.dq_metrics WHERE run_id='{ctx.run_id}' AND metric='taux_controles_ok' "
               "AND table_name='test_dbt'")[0][0]
        assert ok == 1.0
        assert q(f"SELECT status FROM meta.pipeline_runs WHERE run_id='{ctx.run_id}'")[0][0] == "succes"
        stages = {r[0] for r in q(f"SELECT DISTINCT stage FROM meta.dq_metrics WHERE run_id='{ctx.run_id}'")}
        assert stages == {"source", "bronze", "silver_transform", "silver_valeurs_manquantes", "gold"}
        sources = {r[0] for r in q(f"SELECT DISTINCT source FROM meta.v_dq_avant_apres WHERE run_id='{ctx.run_id}'")}
        assert "rail_annuel" in sources and "tkm_modes" in sources
