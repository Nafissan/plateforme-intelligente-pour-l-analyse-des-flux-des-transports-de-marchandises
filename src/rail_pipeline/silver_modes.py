"""Couche silver : tonnes-kilomètres par mode (ferroviaire, fluvial, routier) et par région d'origine.

Format long : une ligne par année, zone et mode, une seule valeur en t-km (d'après la description
des champs fournie avec le fichier). Table produite :
    mode_region   annee, zone_code, mode_code, tkm (décimal : le routier est une estimation d'enquête)

Points d'attention :
- Ce fichier ne mesure pas le ferroviaire comme les fichiers du SDES (3 valeurs régionales égales sur 117
  comparées) : il reste dans une table et un fait séparés, jamais additionné aux autres sources.
- Une ligne absente ne veut pas dire zéro (trafic nul ou non publié, impossible à distinguer) : aucune
  ligne n'est créée pour combler les absences.
- La date est le 1er janvier et désigne toute l'année.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline import geo
from rail_pipeline.silver_transform import SourceError

MODES = {"ferroviaire": "FER", "fluvial": "FLU", "routier": "ROU"}
KEYS = {"mode_region": ["annee", "zone_code", "mode_code"]}


def transform_modes(raw: pd.DataFrame) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    df = raw.copy()
    text = [c for c in df.columns if not c.startswith("_")]
    df[text] = df[text].apply(lambda s: s.str.strip())
    if not df["date_mesure"].str.fullmatch(r"\d{4}-01-01").all():
        raise SourceError("date_mesure doit être le 1er janvier d'une année (AAAA-01-01)")
    df["annee"] = df["date_mesure"].str[:4].astype(int).astype("Int64")
    unknown = sorted(set(df["mode_transport"]) - set(MODES))
    if unknown:
        raise SourceError(f"Modes de transport inconnus : {unknown}")
    df["mode_code"] = df["mode_transport"].map(MODES)
    df["zone_code"] = geo.modes_zone(df["geocode_region"])
    labels = df.groupby("geocode_region")["libelle_region"].nunique()
    if (labels > 1).any():
        raise SourceError(f"Un même code de zone a plusieurs libellés : {list(labels[labels > 1].index)[:5]}")

    if not df["valeur"].str.fullmatch(r"\d+(\.\d+)?").all():
        raise SourceError("valeur doit être un nombre positif (point décimal)")
    df["tkm"] = df["valeur"].astype(float)
    df["tkm_complete"] = df["tkm"]
    df["tkm_qualite"] = "observee"
    df["zone_libelle_source"] = df["libelle_region"]
    df["_source_row"] = df.pop("_row_number").astype("Int64")

    out = df[KEYS["mode_region"] + ["zone_libelle_source", "tkm", "tkm_complete", "tkm_qualite",
                                    "_source_row", "_source_sha256"]]
    if out.duplicated(KEYS["mode_region"]).any():
        raise SourceError("Clés en double dans mode_region")
    return {"mode_region": out.sort_values(KEYS["mode_region"]).reset_index(drop=True)}, [
        {"table": "mode_region", "methode": "absences_non_comblees", "lignes": 0,
         "note": "une combinaison année × zone × mode absente reste absente (pas de zéro créé)"}]
