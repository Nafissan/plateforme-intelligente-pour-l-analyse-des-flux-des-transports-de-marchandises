"""Contrôle de volume : années contiguës, combinaisons stables, comparaison à l'exécution précédente."""
from __future__ import annotations

import pandas as pd
import pytest

from rail_pipeline.volume import VolumeError, compare_with_previous, internal_checks, profile, volume_checks

KEYS = {"t": ["annee", "zone_code"], "technique": ["annee", "technique_code"], "mensuel_par_type": ["annee", "mois"]}


def table(rows, cols=("annee", "zone_code", "tonnes")):
    df = pd.DataFrame(rows, columns=list(cols))
    df["annee"] = df["annee"].astype("Int64")
    return df


def status(results, controle, name="t"):
    return next(r["statut"] for r in results if r["controle"] == controle and r["table"] == name)


def test_annee_manquante_detectee():
    r = internal_checks({"t": table([(2018, "11", 1), (2020, "11", 1)])}, KEYS)
    assert status(r, "annees_contigues") == "echec"


def test_combinaison_disparue_detectee_mais_pas_les_agregats_conf():
    t = table([(2019, "11", 1), (2019, "24", 1), (2019, "CONF", 3), (2020, "11", 1), (2020, "24", 1)])
    assert status(internal_checks({"t": t}, KEYS), "combinaisons_stables") == "ok"
    t = table([(2019, "11", 1), (2019, "24", 1), (2020, "11", 1)])
    assert status(internal_checks({"t": t}, KEYS), "combinaisons_stables") == "echec"


def test_technique_comparee_sur_le_groupe():
    t = pd.DataFrame({"annee": pd.array([2018, 2018, 2019, 2019, 2019], dtype="Int64"),
                      "technique_code": ["CONV", "COMBINE", "CONV_TE", "CONV_WI", "COMBINE"],
                      "technique_groupe": ["CONV", "COMBINE", "CONV", "CONV", "COMBINE"], "tonnes": [1] * 5})
    assert status(internal_checks({"technique": t}, KEYS), "combinaisons_stables", "technique") == "ok"


def test_derniere_annee_mensuelle_partielle_acceptee():
    t = pd.DataFrame({"annee": pd.array([2024] * 12 + [2025] * 3, dtype="Int64"),
                      "mois": list(range(1, 13)) + [1, 2, 3], "tonnes": [1] * 15})
    assert status(internal_checks({"mensuel_par_type": t}, KEYS), "combinaisons_stables", "mensuel_par_type") == "ok"


def test_comparaison_a_l_execution_precedente():
    old = profile({"t": table([(2019, "11", 10), (2020, "11", 10)])})
    same = compare_with_previous(old, old)
    assert {r["statut"] for r in same} == {"ok"}

    fewer = profile({"t": table([(2020, "11", 10)])})
    assert status(compare_with_previous(fewer, old), "annees_conservees") == "echec"

    revised = profile({"t": table([(2019, "11", 12), (2020, "11", 10), (2021, "11", 10)])})
    r = compare_with_previous(revised, old)
    assert status(r, "totaux_passes_stables") == "alerte"  # révision signalée, non bloquante
    assert status(r, "nouvelles_annees") == "info"

    assert status(compare_with_previous({}, old), "table_presente") == "echec"


def test_echec_bloquant_leve_une_erreur():
    with pytest.raises(VolumeError, match="annees_contigues"):
        volume_checks({"t": table([(2018, "11", 1), (2020, "11", 1)])}, KEYS)
    checks, prof = volume_checks({"t": table([(2019, "11", 1), (2020, "11", 1)])}, KEYS)
    assert prof["t"]["annees"]["2020"]["lignes"] == 1
    assert status(checks, "comparaison_execution_precedente", "*") == "non_evalue"
