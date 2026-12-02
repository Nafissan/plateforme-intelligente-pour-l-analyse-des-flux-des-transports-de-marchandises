"""Indicateurs qualité avant/après : exactitude des calculs et réconciliation entre étapes."""
from __future__ import annotations

import pandas as pd

from conftest import set_cells, to_bronze
from rail_pipeline import dq_metrics
from rail_pipeline.missing_values import handle_missing_values
from rail_pipeline.silver_transform import transform


def value(metrics, metric, column=None, table=None):
    m = metrics[metrics["metric"] == metric]
    m = m[m["column_name"].isna()] if column is None else m[m["column_name"] == column]
    if table:
        m = m[m["table_name"] == table]
    assert len(m) == 1, f"{metric}/{column}/{table} : {len(m)} lignes"
    return m["value"].iloc[0]


def test_profil_brut_compte_correctement():
    df = pd.DataFrame({"ANNEE": ["2014"] * 4, "TYPE_CODE": [""] * 4, "NST_2_CODE": [""] * 4, "MOIS": ["", "", "", ""],
                       "RID_CODE": ["", "", "", ""], "TONNES": ["10", "nd", "secret", "x"],
                       "TKM": ["1", "2", "3", "4"], "TRAINSKM": ["", "", "5", "6"]})
    p = dq_metrics.profile_raw(df, "source")
    assert value(p, "taux_completude", "tonnes") == 0.25
    assert value(p, "nb_nd", "tonnes") == 1 and value(p, "nb_secret", "tonnes") == 1
    assert value(p, "nb_valeurs_invalides", "tonnes") == 1  # "x"
    assert value(p, "nb_vide", "trainskm") == 2
    assert value(p, "nb_doublons_cle") == 3  # 4 lignes, même clé


def test_fidelite_bronze(raw):
    b = to_bronze(raw)
    assert value(dq_metrics.bronze_fidelity(raw, b), "taux_cellules_identiques") == 1.0
    b.loc[0, "TONNES"] = "0"
    assert value(dq_metrics.bronze_fidelity(raw, b), "taux_cellules_identiques") < 1.0


def test_le_decoupage_ne_perd_ni_ne_cree_de_valeur(raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="2", NST_2_CODE="", RID_CODE="")
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="1", NST_2_CODE="02")
    source = dq_metrics.profile_raw(raw, "source")
    facts, _ = transform(to_bronze(raw))
    silver = dq_metrics.profile_tables(facts, "silver_transform", completed=False)
    T = dq_metrics.synth_name(["rail_annuel"])  # synthèse de la source, comparable au CSV

    assert value(silver, "nb_lignes", table=T) == value(source, "nb_lignes", table=T)
    for m in ("tonnes", "tkm", "trainskm"):
        # manquantes de la source = manquantes du silver + cellules retirées car sans objet à ce niveau
        assert (value(silver, "nb_manquantes", m, T) + value(silver, "nb_retirees_decoupage", m, T)
                == value(source, "nb_manquantes", m, T)), m
        for metric in ("nb_nd", "nb_secret"):
            assert value(silver, metric, m, T) == value(source, metric, m, T), (metric, m)


def test_completude_apres_traitement(raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="1", NST_2_CODE="", RID_CODE="")
    mask = (raw["ANNEE"] == "2014") & (raw["TYPE_CODE"] == "1") & (raw["MOIS"] == "") & (raw["NST_2_CODE"] == "")
    raw.loc[mask, "TONNES"] = "7800"
    facts, dims = transform(to_bronze(raw))
    before = dq_metrics.profile_tables(facts, "silver_transform", completed=False)
    facts, _, _ = handle_missing_values(facts, dims)
    after = dq_metrics.profile_tables(facts, "silver_valeurs_manquantes", completed=True)
    t = "mensuel_par_type"

    assert value(before, "nb_manquantes", "tonnes", t) == 12
    assert value(after, "nb_manquantes", "tonnes", t) == 0
    assert value(after, "nb_estimees", "tonnes", t) == 12
    assert value(after, "taux_completude", "tonnes", t) == 1.0


def test_tableau_avant_apres_ordonne_par_etape(raw):
    facts, dims = transform(to_bronze(raw))
    metrics = pd.concat([dq_metrics.profile_raw(raw, "source"),
                         dq_metrics.profile_tables(facts, "silver_transform", completed=False)])
    table = dq_metrics.compare_stages(metrics)
    assert list(table.columns) == ["source", "silver_transform"]
    row = table.loc[("rail_annuel", "nb_lignes")]
    assert row["source"] == row["silver_transform"] == len(raw)
