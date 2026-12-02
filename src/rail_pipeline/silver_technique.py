"""Couche silver : fichier ferroviaire « conventionnel et combiné » du SDES (2016-2025).

Deux niveaux empilés, reconnus aux colonnes renseignées :
    technique d'acheminement (ACHEM)  2016-2025 : COMBINE, CONV (jusqu'en 2018), CONV_TE et CONV_WI (depuis 2019)
    conditionnement (COND)            2020-2025 : 0 conventionnel, 1 conteneurs et caisses mobiles,
                                                  2 semi-remorques, 3 véhicules routiers, 4 UTI inconnue

Tables produites :
    technique        annee, technique_code (+ technique_groupe = CONV ou COMBINE, pour les séries longues)
    conditionnement  annee, conditionnement_code (+ technique_groupe)
Mesures : tonnes, tkm, et pour le combiné les unités de transport intermodal (UTI) et leurs EVP.

Valeurs manquantes : les colonnes UTI sont vides pour le conventionnel, où elles n'ont pas de sens :
qualité « sans_objet », jamais 0. Les zéros publiés restent des zéros observés.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.silver_transform import SourceError, _parse_measure

MEASURES = ["tonnes", "tkm", "uti_ch", "uti_v", "uti_ch_evp", "uti_v_evp"]
UTI = MEASURES[2:]
TECHNIQUES = {"COMBINE": "COMBINE", "CONV": "CONV", "CONV_TE": "CONV", "CONV_WI": "CONV"}
CONDITIONNEMENTS = {"0": "CONV", "1": "COMBINE", "2": "COMBINE", "3": "COMBINE", "4": "COMBINE"}
KEYS = {"technique": ["annee", "technique_code"], "conditionnement": ["annee", "conditionnement_code"]}


def transform_technique(raw: pd.DataFrame) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    df = raw.rename(columns=str.lower).copy()
    text = [c for c in df.columns if not c.startswith("_")]
    df[text] = df[text].apply(lambda s: s.str.strip())
    if not df["annee"].str.fullmatch(r"\d{4}").all():
        raise SourceError("ANNEE contient des valeurs qui ne sont pas des années sur 4 chiffres")
    df["annee"] = df["annee"].astype(int).astype("Int64")

    is_tech, is_cond = df["achem_code"] != "", df["cond_code"] != ""
    if (is_tech == is_cond).any():
        raise SourceError("Chaque ligne doit renseigner soit la technique, soit le conditionnement")
    bad = sorted(set(df.loc[is_tech, "achem_code"]) - set(TECHNIQUES)) + sorted(set(df.loc[is_cond, "cond_code"]) - set(CONDITIONNEMENTS))
    if bad:
        raise SourceError(f"Codes de technique ou de conditionnement inconnus : {bad}")

    df["technique_groupe"] = df["achem_code"].map(TECHNIQUES).where(is_tech, df["cond_code"].map(CONDITIONNEMENTS))
    for m in MEASURES:
        value, quality = _parse_measure(df[m], m.upper())
        if (value < 0).any():
            raise SourceError(f"Valeurs négatives dans {m.upper()}")
        if m in UTI:  # pas d'unité intermodale dans le conventionnel : sans objet
            conv = df["technique_groupe"] == "CONV"
            filled_conv = conv & (quality != "non_publiee")
            if filled_conv.any():
                raise SourceError(f"{m.upper()} renseigné pour du transport conventionnel")
            quality = quality.mask(conv, "sans_objet")
        df[m], df[f"{m}_qualite"], df[f"{m}_complete"] = value, quality, value
    df["_source_row"] = df.pop("_row_number").astype("Int64")

    cols = lambda keys: keys + ["technique_groupe"] + [c for m in MEASURES for c in (m, f"{m}_complete", f"{m}_qualite")] \
        + ["_source_row", "_source_sha256"]
    tables = {
        "technique": df[is_tech].rename(columns={"achem_code": "technique_code"})[cols(KEYS["technique"])],
        "conditionnement": df[is_cond].rename(columns={"cond_code": "conditionnement_code"})[cols(KEYS["conditionnement"])],
    }
    for name, t in tables.items():
        if t.duplicated(KEYS[name]).any():
            raise SourceError(f"Clés en double dans {name}")
        tables[name] = t.sort_values(KEYS[name]).reset_index(drop=True)
    n_so = int(sum((t[[f"{m}_qualite" for m in UTI]] == "sans_objet").sum().sum() for t in tables.values()))
    return tables, [{"table": "technique, conditionnement", "methode": "sans_objet", "lignes": n_so,
                     "note": "cellules UTI vides du conventionnel : sans objet, pas zéro"}]
