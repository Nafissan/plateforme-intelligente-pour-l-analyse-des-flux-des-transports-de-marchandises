"""Règles de cohérence entre tables (contrôles d'additivité)."""
from __future__ import annotations

import pytest

from conftest import set_cells, to_bronze
from rail_pipeline.missing_values import handle_missing_values
from rail_pipeline.quality import TOLERANCE, QualityError, additivity_checks, build_report
from rail_pipeline.silver_transform import transform


def silver(raw):
    facts, dims = transform(to_bronze(raw))
    facts, _, report = handle_missing_values(facts, dims)
    return facts, report


def by_label(checks, label, measure):
    return next(c for c in checks if c["controle"].startswith(label) and c["mesure"] == measure)


def test_donnees_coherentes_tous_les_controles_ok(raw):
    facts, mv = silver(raw)
    report = build_report(facts, mv.to_dict(), {"rail_annuel": "sha"})
    assert all(c["statut"] == "ok" for c in report["controles_additivite"])
    # régression : avec 2 types au lieu de 4, le contrôle des types ne comparait plus rien
    assert all(c["groupes_compares"] > 0 for c in report["controles_additivite"])


def test_ecart_au_dela_de_la_tolerance_arrete_le_pipeline(raw):
    raw = set_cells(raw, "99999", ["TKM"], ANNEE="2014", NST_2_CODE="", MOIS="", RID_CODE="", TYPE_CODE="")  # total faux
    facts, mv = silver(raw)
    with pytest.raises(QualityError, match="somme des types = total annuel"):
        build_report(facts, mv.to_dict(), {"rail_annuel": "sha"})


def test_ecart_dans_la_tolerance_accepte(raw):
    total_mask = dict(ANNEE="2014", NST_2_CODE="", MOIS="", RID_CODE="", TYPE_CODE="")
    current = int(raw.loc[(raw[list(total_mask)] == list(total_mask.values())).all(axis=1), "TKM"].iloc[0])
    raw = set_cells(raw, str(int(current * (1 + TOLERANCE / 2))), ["TKM"], **total_mask)  # arrondi de source
    facts, mv = silver(raw)
    check = by_label(build_report(facts, mv.to_dict(), {"rail_annuel": "sha"})["controles_additivite"], "somme des types", "tkm")
    assert check["statut"] == "ok" and 0 < check["ecart_relatif_max"] <= TOLERANCE


def test_controle_des_marchandises_couvre_les_groupes_confidentiels(raw):
    # régression : ce contrôle excluait tout groupe contenant une cellule "secret" et ne comparait rien
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE="01")
    facts, _ = silver(raw)
    check = by_label(additivity_checks(facts), "somme des marchandises (agrégat", "tkm")
    assert check["groupes_compares"] == 4  # 2 années x 2 types, y compris le groupe confidentiel
    assert check["statut"] == "ok"


def test_un_controle_sans_groupe_n_est_jamais_ok(raw):
    raw = set_cells(raw, "nd", ["TONNES"], NST_2_CODE="01", TYPE_CODE="")  # aucune année complète par NST
    facts, _ = silver(raw)
    check = by_label(additivity_checks(facts), "somme des marchandises = total", "tonnes")
    assert check["groupes_compares"] == 0
    assert check["statut"] == "non_evalue" and check["ok"] is False


def test_une_estimation_fausse_serait_detectee(raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="1", NST_2_CODE="", RID_CODE="")
    mask = (raw["ANNEE"] == "2014") & (raw["TYPE_CODE"] == "1") & (raw["MOIS"] == "") & (raw["NST_2_CODE"] == "")
    raw.loc[mask, "TONNES"] = "7800"
    facts, _ = silver(raw)
    m = facts["mensuel_par_type"]
    m.loc[m.index[0], "tonnes_complete"] += 1000  # on corrompt une valeur estimée
    check = by_label(additivity_checks(facts), "somme des 12 mois", "tonnes")
    assert check["statut"] == "echec"
