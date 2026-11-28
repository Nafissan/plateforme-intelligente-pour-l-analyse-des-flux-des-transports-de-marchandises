"""Couche silver, étape 1 : transformation (typage, validation, découpage, dimensions).

Entrée : la table bronze (tout en texte, une ligne du CSV par ligne).
Sortie :
- six tables de faits, une par niveau d'agrégation (le CSV source les empile, et additionner
  des niveaux différents compterait plusieurs fois le même trafic) ;
- trois dimensions (types de trafic, groupes de marchandises NST, classes RID), les libellés
  étant retirés des tables de faits.

Pour chaque mesure présente dans une table, deux colonnes :
- `<mesure>` : la valeur publiée dans la source, entière, NULL si absente. Jamais modifiée ensuite.
- `<mesure>_qualite` : observee | non_disponible ("nd") | confidentielle ("secret") | non_publiee (vide)
L'étape suivante (missing_values.py) complète ce qui peut l'être de façon justifiée.

Toute anomalie structurelle (code inconnu, valeur non numérique, valeur négative, doublon de clé,
mois incohérent avec l'année) arrête le traitement : une source qui change de forme doit être
examinée avant d'alimenter la couche silver.
"""
from __future__ import annotations

import pandas as pd

MEASURES = ["tonnes", "tkm", "trainskm"]
SENTINELS = {"nd": "non_disponible", "secret": "confidentielle", "": "non_publiee"}

# dimensions renseignées -> (nom de la table, clés de la table)
LEVELS = {
    (): ("total_annuel", ["annee"]),
    ("type",): ("annuel_par_type", ["annee", "type_code"]),
    ("type", "mois"): ("mensuel_par_type", ["annee", "mois", "type_code"]),
    ("nst",): ("annuel_par_marchandise", ["annee", "nst_2_code"]),
    ("type", "nst"): ("annuel_type_marchandise", ["annee", "type_code", "nst_2_code"]),
    ("rid",): ("annuel_matieres_dangereuses", ["annee", "rid_code"]),
}
_LEVEL_COLUMNS = (("type", "type_code"), ("nst", "nst_2_code"), ("mois", "mois"), ("rid", "rid_code"))
_DIMENSIONS = {
    "dim_type_trafic": ("type_code", "type_libelle"),
    "dim_marchandise_nst": ("nst_2_code", "nst_2_libelle"),
    "dim_rid": ("rid_code", "rid_libelle"),
}


class SourceError(ValueError):
    """La source ne respecte pas la structure attendue."""


def _clean_label(code: str, label: str) -> str:
    """'01_Produits de l'agriculture - de la chasse' -> 'Produits de l'agriculture, de la chasse'."""
    prefix = f"{code}_"
    if not label.startswith(prefix):
        raise SourceError(f"Libellé {label!r} ne commence pas par son code {code!r}")
    # la source remplace les virgules des libellés officiels par " - "
    return label[len(prefix):].replace(" - ", ", ").strip()


def _parse_measure(raw: pd.Series, name: str) -> tuple[pd.Series, pd.Series]:
    raw = raw.str.strip()
    is_sentinel = raw.isin(list(SENTINELS))
    bad = raw[~is_sentinel & ~raw.str.fullmatch(r"\d+")]
    if not bad.empty:
        raise SourceError(f"Valeurs non numériques inattendues dans {name} : {sorted(bad.unique())[:5]}")
    value = pd.to_numeric(raw.where(~is_sentinel), errors="raise").astype("Int64")
    quality = raw.map(SENTINELS).fillna("observee")
    return value, quality


def conform(bronze: pd.DataFrame) -> pd.DataFrame:
    """Typage et contrôles ligne à ligne ; ajoute la colonne `niveau`."""
    df = bronze.rename(columns=str.lower).copy()
    text_cols = [c for c in df.columns if not c.startswith("_")]
    df[text_cols] = df[text_cols].apply(lambda s: s.str.strip())

    df["niveau"] = [
        tuple(name for name, col in _LEVEL_COLUMNS if row[col] != "")
        for _, row in df[[c for _, c in _LEVEL_COLUMNS]].iterrows()
    ]
    unknown = set(df["niveau"]) - set(LEVELS)
    if unknown:
        raise SourceError(f"Combinaisons de dimensions inattendues : {sorted(unknown)}")

    if not df["annee"].str.fullmatch(r"\d{4}").all():
        raise SourceError("ANNEE contient des valeurs qui ne sont pas des années sur 4 chiffres")
    df["annee"] = df["annee"].astype(int).astype("Int64")

    monthly = df["mois"] != ""
    if not df.loc[monthly, "mois"].str.fullmatch(r"\d{4}-(0[1-9]|1[0-2])").all():
        raise SourceError("MOIS doit être au format AAAA-MM")
    if not (df.loc[monthly, "mois"].str[:4].astype(int) == df.loc[monthly, "annee"]).all():
        raise SourceError("MOIS et ANNEE incohérents sur certaines lignes")
    df["periode"] = pd.to_datetime(df["mois"].where(monthly), format="%Y-%m")
    df["mois"] = df["mois"].where(monthly).str[5:].astype("Int64")

    for m in MEASURES:
        df[m], df[f"{m}_qualite"] = _parse_measure(df[m], m.upper())
        if (df[m] < 0).any():
            raise SourceError(f"Valeurs négatives dans {m.upper()}")

    df["_source_row"] = df.pop("_row_number").astype("Int64")
    return df


def build_dimensions(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    dims = {}
    for name, (code, label) in _DIMENSIONS.items():
        pairs = df.loc[df[code] != "", [code, label]].drop_duplicates()
        if pairs[code].duplicated().any():
            raise SourceError(f"Un même code a plusieurs libellés dans {code.upper()}")
        pairs[label] = [_clean_label(c, lab) for c, lab in zip(pairs[code], pairs[label])]
        dims[name] = pairs.sort_values(code, key=_code_sort_key).reset_index(drop=True)
    return dims


def _code_sort_key(s: pd.Series) -> pd.Series:
    # "5.1" < "6.1" < "8" et "02" < "10" : tri numérique quand c'est possible
    return pd.to_numeric(s, errors="coerce").fillna(float("inf"))


def split_tables(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Une table de faits par niveau d'agrégation, colonnes inutiles retirées, triée par clé."""
    tables = {}
    for level, (name, keys) in LEVELS.items():
        part = df[df["niveau"] == level]
        if part.empty:
            raise SourceError(f"Aucune ligne pour le niveau {name}")
        if part.duplicated(keys).any():
            raise SourceError(f"Clés en double dans {name} : {part[part.duplicated(keys)][keys].head(3).to_dict('records')}")

        cols = list(keys)
        if "mois" in keys:
            cols.append("periode")
        for m in MEASURES:
            # mesure jamais publiée à ce niveau (ex. trains-km par marchandise) : colonne retirée
            if not (part[f"{m}_qualite"] == "non_publiee").all():
                cols += [m, f"{m}_qualite"]
        cols += ["_source_row", "_source_sha256"]
        tables[name] = part[cols].sort_values(keys).reset_index(drop=True)
    return tables


def transform(bronze: pd.DataFrame) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame]]:
    df = conform(bronze)
    return split_tables(df), build_dimensions(df)
