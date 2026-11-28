"""Couche gold : construction du modèle en étoile (dimensions + table de faits), sans base de données.

Ce module transforme les tables silver en DataFrames prêts à être chargés tels quels dans PostgreSQL
(gold.py). Il est séparé du chargement pour être testable sans base.

Une seule table de faits, `fait_transport`, porte tous les niveaux d'agrégation publiés par la source.
Les niveaux agrégés pointent vers le membre « Tous » (id 0) des dimensions qu'ils ne détaillent pas :
une ligne de `total_annuel` a flux = Tous, marchandise = Toutes, matière dangereuse = Toutes.
La colonne `niveau_agregation` dit à quel niveau appartient chaque ligne. Elle doit toujours filtrer les
requêtes : additionner deux niveaux compterait le même trafic deux fois. Les agrégats (sql/gold/agg/)
le font pour l'analyste.

Pourquoi pas une table de faits au grain le plus fin, dont on déduirait les totaux ? Parce que les grains
de la source ne s'emboîtent pas : le mensuel n'a pas de marchandise, le croisement type × marchandise
n'existe que depuis 2016, et les totaux de 1980-2007 ne se déduisent d'aucune table plus fine.

Clés de substitution :
- dim_temps : AAAAMM (AAAA00 pour une année) ;
- autres dimensions : 0 = membre « Tous », puis 1, 2, ... dans l'ordre des codes (tri numérique).
Elles sont déterministes pour une source donnée. Le gold étant reconstruit entièrement à chaque
exécution, ce sont les codes (colonnes *_code, uniques) qui servent de référence d'une version à l'autre.
"""
from __future__ import annotations

import calendar
from datetime import date

import pandas as pd

from rail_pipeline.missing_values import CONF_CODE
from rail_pipeline.silver_transform import LEVELS, MEASURES, SourceError

ALL_ID = 0
NIVEAUX = [name for name, _ in LEVELS.values()]  # ordre de chargement et de tri
QUALITES = ["observee", "deduite", "estimee", "agregat_confidentiel",
            "non_disponible", "confidentielle", "non_publiee", "sans_objet"]
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin",
        "juillet", "août", "septembre", "octobre", "novembre", "décembre"]

# Sens de chaque type de trafic : c'est lui qui porte l'axe origine/destination (la source n'a pas de
# géographie plus fine). Le mot-clé vérifie que le code a toujours le même sens dans la source.
TERRITOIRE, ETRANGER = "Territoire national", "Étranger"
FLUX = {
    "1": {"mot_cle": "national", "origine": TERRITOIRE, "destination": TERRITOIRE,
          "perimetre": "Intérieur", "sens": "Interne", "est_international": False},
    "2": {"mot_cle": "entrant", "origine": ETRANGER, "destination": TERRITOIRE,
          "perimetre": "Échanges internationaux", "sens": "Importation", "est_international": True},
    "3": {"mot_cle": "sortant", "origine": TERRITOIRE, "destination": ETRANGER,
          "perimetre": "Échanges internationaux", "sens": "Exportation", "est_international": True},
    "4": {"mot_cle": "transit", "origine": ETRANGER, "destination": ETRANGER,
          "perimetre": "Transit", "sens": "Transit", "est_international": True},
}
# La source ne couvre que le rail. La dimension existe pour accueillir d'autres modes (route, fluvial)
# sans changer le modèle : il suffira d'y ajouter des lignes.
MODES = [{"mode_id": 1, "mode_code": "FER", "mode_libelle": "Ferroviaire", "categorie": "Terrestre"}]
MODE_SOURCE = "FER"

# colonnes des tables, dans l'ordre du DDL (sql/gold/ddl/)
COLUMNS = {
    "dim_temps": ["temps_id", "granularite", "annee", "semestre", "trimestre", "mois", "mois_libelle",
                  "date_debut", "date_fin", "nb_jours", "decennie", "libelle"],
    "dim_flux": ["flux_id", "flux_code", "flux_libelle", "origine", "destination", "perimetre", "sens",
                 "est_international", "est_membre_tous"],
    "dim_marchandise": ["marchandise_id", "nst_code", "nst_libelle", "nomenclature",
                        "est_agregat_confidentiel", "est_membre_tous"],
    "dim_matiere_dangereuse": ["rid_id", "rid_code", "rid_libelle", "est_membre_tous"],
    "dim_mode": ["mode_id", "mode_code", "mode_libelle", "categorie"],
    "dim_source": ["source_id", "source_sha256", "source_fichier", "nb_lignes_source", "premiere_ingestion"],
    "fait_transport": ["fait_id", "niveau_agregation", "temps_id", "flux_id", "marchandise_id", "rid_id",
                       "mode_id", "source_id",
                       "tonnes", "tonnes_publie", "tonnes_qualite",
                       "tkm", "tkm_publie", "tkm_qualite",
                       "trainskm", "trainskm_publie", "trainskm_qualite",
                       "source_ligne"],
}
LOAD_ORDER = ["dim_temps", "dim_flux", "dim_marchandise", "dim_matiere_dangereuse", "dim_mode",
              "dim_source", "fait_transport"]


def _sorted_codes(codes) -> list[str]:
    """Tri numérique quand c'est possible ("5.1" < "6.1" < "8", "02" < "10"), les autres codes à la fin."""
    def key(c):
        try:
            return (0, float(c), c)
        except ValueError:
            return (1, 0.0, c)
    return sorted(set(codes), key=key)


# --- dimensions ---------------------------------------------------------------------------------

def build_dim_temps(facts: dict[str, pd.DataFrame]) -> pd.DataFrame:
    years = sorted({int(y) for df in facts.values() for y in df["annee"].dropna()})
    months = facts["mensuel_par_type"][["annee", "mois"]].drop_duplicates().astype(int)
    rows = []
    for y in years:
        rows.append({"temps_id": y * 100, "granularite": "annee", "annee": y, "semestre": None,
                     "trimestre": None, "mois": None, "mois_libelle": None,
                     "date_debut": date(y, 1, 1), "date_fin": date(y, 12, 31),
                     "nb_jours": 366 if calendar.isleap(y) else 365, "decennie": y // 10 * 10, "libelle": str(y)})
    for y, m in sorted(months.itertuples(index=False)):
        last = calendar.monthrange(y, m)[1]
        rows.append({"temps_id": y * 100 + m, "granularite": "mois", "annee": y, "semestre": (m - 1) // 6 + 1,
                     "trimestre": (m - 1) // 3 + 1, "mois": m, "mois_libelle": MOIS[m - 1],
                     "date_debut": date(y, m, 1), "date_fin": date(y, m, last), "nb_jours": last,
                     "decennie": y // 10 * 10, "libelle": f"{MOIS[m - 1]} {y}"})
    df = pd.DataFrame(rows, columns=COLUMNS["dim_temps"])
    for c in ("semestre", "trimestre", "mois"):
        df[c] = df[c].astype("Int64")
    return df.sort_values("temps_id").reset_index(drop=True)


def build_dim_flux(silver_dim: pd.DataFrame) -> pd.DataFrame:
    rows = [{"flux_id": ALL_ID, "flux_code": "TOUS", "flux_libelle": "Tous flux", "origine": "Toutes",
             "destination": "Toutes", "perimetre": "Tous", "sens": "Tous", "est_international": None,
             "est_membre_tous": True}]
    labels = dict(zip(silver_dim["type_code"], silver_dim["type_libelle"]))
    for i, code in enumerate(_sorted_codes(labels), start=1):
        sem = FLUX.get(code)
        if sem is None or sem["mot_cle"] not in labels[code].lower():
            raise SourceError(f"Type de trafic {code!r} ({labels[code]!r}) : sens origine/destination inconnu. "
                              "Complétez FLUX dans gold_model.py.")
        rows.append({"flux_id": i, "flux_code": code, "flux_libelle": labels[code],
                     **{k: v for k, v in sem.items() if k != "mot_cle"}, "est_membre_tous": False})
    df = pd.DataFrame(rows, columns=COLUMNS["dim_flux"])
    df["est_international"] = df["est_international"].astype("boolean")
    return df


def build_dim_marchandise(silver_dim: pd.DataFrame) -> pd.DataFrame:
    rows = [{"marchandise_id": ALL_ID, "nst_code": "TOUS", "nst_libelle": "Toutes marchandises",
             "nomenclature": "NST 2007", "est_agregat_confidentiel": False, "est_membre_tous": True}]
    labels = dict(zip(silver_dim["nst_2_code"], silver_dim["nst_2_libelle"]))
    for i, code in enumerate(_sorted_codes(labels), start=1):
        rows.append({"marchandise_id": i, "nst_code": code, "nst_libelle": labels[code],
                     "nomenclature": "NST 2007", "est_agregat_confidentiel": code == CONF_CODE,
                     "est_membre_tous": False})
    return pd.DataFrame(rows, columns=COLUMNS["dim_marchandise"])


def build_dim_matiere_dangereuse(silver_dim: pd.DataFrame) -> pd.DataFrame:
    rows = [{"rid_id": ALL_ID, "rid_code": "TOUS", "rid_libelle": "Toutes marchandises, dangereuses ou non",
             "est_membre_tous": True}]
    labels = dict(zip(silver_dim["rid_code"], silver_dim["rid_libelle"]))
    for i, code in enumerate(_sorted_codes(labels), start=1):
        rows.append({"rid_id": i, "rid_code": code, "rid_libelle": labels[code], "est_membre_tous": False})
    return pd.DataFrame(rows, columns=COLUMNS["dim_matiere_dangereuse"])


def build_dim_mode() -> pd.DataFrame:
    return pd.DataFrame(MODES, columns=COLUMNS["dim_mode"])


def build_dim_source(sha256: str, ingestion_log: pd.DataFrame) -> pd.DataFrame:
    log = ingestion_log[ingestion_log["source_sha256"] == sha256].sort_values("ingested_at") \
        if not ingestion_log.empty else ingestion_log
    first = log.iloc[0] if len(log) else None
    return pd.DataFrame([{
        "source_id": 1,
        "source_sha256": sha256,
        "source_fichier": first["source_file"] if first is not None else None,
        "nb_lignes_source": int(first["rows"]) if first is not None else None,
        "premiere_ingestion": first["ingested_at"] if first is not None else None,
    }], columns=COLUMNS["dim_source"])


# --- table de faits ------------------------------------------------------------------------------

def _lookup(codes: pd.Series, dim: pd.DataFrame, code_col: str, id_col: str, label: str) -> pd.Series:
    mapping = dict(zip(dim[code_col], dim[id_col]))
    ids = codes.map(mapping)
    if ids.isna().any():
        raise SourceError(f"Codes {label} absents de la dimension : {sorted(codes[ids.isna()].unique())[:5]}")
    return ids.astype(int)


def build_fact(facts: dict[str, pd.DataFrame], dims: dict[str, pd.DataFrame]) -> pd.DataFrame:
    mode_id = int(dims["dim_mode"].set_index("mode_code").loc[MODE_SOURCE, "mode_id"])
    parts = []
    for niveau in NIVEAUX:
        df = facts[niveau].reset_index(drop=True)
        out = pd.DataFrame({"niveau_agregation": niveau}, index=df.index)
        out["temps_id"] = df["annee"].astype(int) * 100 + (df["mois"].astype(int) if "mois" in df else 0)
        out["flux_id"] = (_lookup(df["type_code"], dims["dim_flux"], "flux_code", "flux_id", "de type")
                          if "type_code" in df else ALL_ID)
        out["marchandise_id"] = (_lookup(df["nst_2_code"], dims["dim_marchandise"], "nst_code",
                                         "marchandise_id", "NST") if "nst_2_code" in df else ALL_ID)
        out["rid_id"] = (_lookup(df["rid_code"], dims["dim_matiere_dangereuse"], "rid_code", "rid_id", "RID")
                         if "rid_code" in df else ALL_ID)
        out["mode_id"] = mode_id
        out["source_id"] = 1
        for m in MEASURES:
            if m in df.columns:
                out[m] = df[f"{m}_complete"].astype("Int64")
                out[f"{m}_publie"] = df[m].astype("Int64")
                out[f"{m}_qualite"] = df[f"{m}_qualite"]
            else:  # mesure qui n'existe pas à ce niveau (ex. trains-km par marchandise)
                out[m] = pd.array([pd.NA] * len(df), dtype="Int64")
                out[f"{m}_publie"] = pd.array([pd.NA] * len(df), dtype="Int64")
                out[f"{m}_qualite"] = "sans_objet"
        out["source_ligne"] = df["_source_row"].astype("Int64")
        parts.append(out)

    fact = pd.concat(parts, ignore_index=True)
    order = {n: i for i, n in enumerate(NIVEAUX)}
    fact = fact.sort_values(["niveau_agregation", "temps_id", "flux_id", "marchandise_id", "rid_id"],
                            key=lambda s: s.map(order) if s.name == "niveau_agregation" else s).reset_index(drop=True)
    fact.insert(0, "fait_id", range(1, len(fact) + 1))
    unknown = set(fact[[f"{m}_qualite" for m in MEASURES]].stack()) - set(QUALITES)
    if unknown:
        raise SourceError(f"Qualités inconnues : {sorted(unknown)}")
    return fact[COLUMNS["fait_transport"]]


def build_model(facts: dict[str, pd.DataFrame], silver_dims: dict[str, pd.DataFrame],
                ingestion_log: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Toutes les tables du modèle en étoile, dans l'ordre de chargement."""
    shas = {s for df in facts.values() for s in df["_source_sha256"].dropna().unique()}
    if len(shas) != 1:
        raise SourceError(f"Les tables silver doivent provenir d'une seule source ({len(shas)} trouvées)")
    dims = {
        "dim_temps": build_dim_temps(facts),
        "dim_flux": build_dim_flux(silver_dims["dim_type_trafic"]),
        "dim_marchandise": build_dim_marchandise(silver_dims["dim_marchandise_nst"]),
        "dim_matiere_dangereuse": build_dim_matiere_dangereuse(silver_dims["dim_rid"]),
        "dim_mode": build_dim_mode(),
        "dim_source": build_dim_source(shas.pop(), ingestion_log),
    }
    return {**dims, "fait_transport": build_fact(facts, dims)}
