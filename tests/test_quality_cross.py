"""Contrôles entre fichiers : somme des parties = total, secrets couverts par l'agrégat confidentiel."""
from __future__ import annotations

import pandas as pd

from rail_pipeline.quality_cross import _check, _sum, _total


def cells(values, qualities, keys=None):
    df = pd.DataFrame({"g": keys or ["a"] * len(values), "tonnes_complete": pd.array(values, dtype="Int64"),
                       "tonnes_qualite": qualities})
    return df


def test_secret_couvert_par_l_agregat_compte_pour_zero():
    df = cells([60, None, 40], ["observee", "confidentielle", "agregat_confidentiel"])
    assert _sum(df, ["g"], "tonnes").loc["a", "sum"] == 100


def test_groupe_avec_secret_non_couvert_ou_valeur_inconnue_ecarte():
    assert _sum(cells([60, None], ["observee", "confidentielle"]), ["g"], "tonnes").empty
    assert _sum(cells([60, None], ["observee", "non_disponible"]), ["g"], "tonnes").empty


def test_statuts():
    parts = _sum(cells([60, 40], ["observee", "observee"]), ["g"], "tonnes")
    total = _total(pd.DataFrame({"g": ["a"], "tonnes_complete": [100]}), ["g"], "tonnes")
    assert _check(parts, total, "x", "tonnes")["statut"] == "ok"
    wrong = _total(pd.DataFrame({"g": ["a"], "tonnes_complete": [120]}), ["g"], "tonnes")
    assert _check(parts, wrong, "x", "tonnes")["statut"] == "echec"
    other = _total(pd.DataFrame({"g": ["b"], "tonnes_complete": [100]}), ["g"], "tonnes")
    assert _check(parts, other, "x", "tonnes")["statut"] == "non_evalue"  # rien de comparable : jamais « ok »
