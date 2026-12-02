"""Couche silver, étape 2 : traitement des valeurs manquantes.

Règle générale : la valeur publiée (`<mesure>`) n'est jamais modifiée. Les valeurs complétées vont
dans `<mesure>_complete`, et `<mesure>_qualite` dit d'où vient chaque valeur :

    observee              publiée dans la source
    deduite               calculée sans hypothèse (contrainte logique ou arithmétique)
    estimee               calculée avec une hypothèse, validée par backtest
    agregat_confidentiel  somme des cellules confidentielles d'un groupe, calculée exactement
    recuperee             secrète dans un fichier, mais publiée dans un autre (fichiers origine/destination)
    non_disponible        "nd" non récupérable
    confidentielle        "secret" : valeur individuelle non récupérable (et non recherchée)
    non_publiee           cellule vide dans la source
    sans_objet            la mesure n'a pas de sens pour cette ligne (ex. unités intermodales du conventionnel)

Traitements appliqués, dans l'ordre :
1. Zéros déduits : tonnes "nd" avec tkm = 0 -> 0 tonne (sans distance parcourue, pas de tonnage).
2. Répartition mensuelle : quand l'annuel par type est connu mais pas les mois, l'annuel est réparti
   au prorata des tkm mensuels (hypothèse : distance moyenne constante dans l'année). Appliqué
   seulement si le backtest sur les années complètes donne une erreur (WAPE) <= MAX_BACKTEST_WAPE.
   La somme des 12 mois reste exactement égale à l'annuel.
3. Agrégat confidentiel : pour chaque année et type de trafic, la somme des cellules "secret" du
   croisement type x marchandise = annuel du type - somme des cellules publiées. Elle est ajoutée
   comme une ligne de marchandise "CONF", pour que les parts par marchandise somment à 100 %.
   Les valeurs individuelles restent NULL : chaque type-année compte au moins deux cellules
   confidentielles, elles ne sont donc pas déductibles (et la confidentialité doit être respectée).

Volontairement non estimés (backtest au-dessus du seuil, voir le rapport qualité) :
- trains-km par type 1980-2013 et trains-km mensuels avant 2014 ;
- tonnes par marchandise 2008-2015 (hors zéros déduits) : utiliser les tkm sur cette période.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd

from rail_pipeline.silver_transform import MEASURES

MAX_BACKTEST_WAPE = 0.05  # erreur absolue pondérée maximale acceptée pour une estimation
CONF_CODE = "CONF"
CONF_LABEL = "Confidentiel (agrégé)"
QUALITES = ["observee", "recuperee", "deduite", "estimee", "agregat_confidentiel",
            "non_disponible", "confidentielle", "non_publiee", "sans_objet"]
ABSENT = ["non_disponible", "confidentielle", "non_publiee", "sans_objet"]  # qualités sans valeur


def measures_of(df: pd.DataFrame) -> list[str]:
    """Mesures d'une table silver : toute colonne <m> accompagnée de <m>_qualite."""
    return [c[: -len("_qualite")] for c in df.columns if c.endswith("_qualite") and c[: -len("_qualite")] in df.columns]


def add_residual_rows(df: pd.DataFrame, group_keys: list[str], totals: pd.DataFrame, code_col: str,
                      fixed: dict | None = None) -> tuple[pd.DataFrame, int, int]:
    """Ajoute, pour chaque groupe contenant des cellules confidentielles, une ligne « CONF » égale à la
    somme exacte de ces cellules : total connu du groupe - somme des cellules connues.

    totals : group_keys + <m>_total pour chaque mesure (valeur du total publié ou complété).
    fixed : valeurs des autres colonnes de la ligne ajoutée (ex. {"zone_dest": "CONF"}).
    Les valeurs individuelles restent NULL. Une mesure sans cellule secrète dans le groupe reçoit 0.
    Un groupe dont le total est inconnu, ou dont le reste serait négatif (incohérence), est ignoré.
    Retourne (table, lignes ajoutées, groupes ignorés).
    """
    measures = measures_of(df)
    secret = (df[[f"{m}_qualite" for m in measures]] == "confidentielle")
    groups = df.loc[secret.any(axis=1), group_keys].drop_duplicates()
    if groups.empty:
        return df, 0, 0

    known = df.groupby(group_keys, dropna=False)[[f"{m}_complete" for m in measures]].sum()
    has_secret = df.assign(**{f"_s_{m}": secret[f"{m}_qualite"] for m in measures}) \
                   .groupby(group_keys, dropna=False)[[f"_s_{m}" for m in measures]].any()
    tot = totals.set_index(group_keys)
    rows, skipped = [], 0
    for key in groups.itertuples(index=False, name=None):
        k = key if len(group_keys) > 1 else key[0]  # clé d'index pandas (simple ou multiple)
        if k not in tot.index:
            skipped += 1
            continue
        row = dict(zip(group_keys, key), **{code_col: CONF_CODE}, **(fixed or {}))
        ok = True
        for m in measures:
            if not has_secret.loc[k, f"_s_{m}"]:
                value = 0
            else:
                total = tot.loc[k, f"{m}_total"]
                value = None if pd.isna(total) else int(total) - int(known.loc[k, f"{m}_complete"])
                if value is None or value < 0:
                    ok = False
                    break
            row.update({m: pd.NA, f"{m}_complete": value, f"{m}_qualite": "agregat_confidentiel"})
        if ok:
            rows.append(row)
        else:
            skipped += 1
    if not rows:
        return df, 0, skipped
    added = pd.DataFrame(rows).reindex(columns=df.columns)
    for c in df.columns:  # mêmes types que la table
        added[c] = added[c].astype(df[c].dtype)
    return pd.concat([df, added], ignore_index=True), len(rows), skipped


@dataclass
class Treatment:
    table: str
    measure: str
    method: str
    rows_filled: int
    applied: bool
    backtest_wape: float | None = None
    note: str = ""


@dataclass
class MissingValuesReport:
    treatments: list[Treatment] = field(default_factory=list)

    def to_dict(self) -> list[dict]:
        return [asdict(t) for t in self.treatments]


def _measures_of(df: pd.DataFrame) -> list[str]:
    return [m for m in MEASURES if m in df.columns]


def _init_complete(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for m in _measures_of(df):
        df[f"{m}_complete"] = df[m]
    return df


def _round_preserving_sum(values: pd.Series, total: int) -> pd.Series:
    """Arrondit à l'entier en conservant exactement la somme (méthode du plus fort reste)."""
    floor = np.floor(values.to_numpy(dtype=float)).astype(np.int64)
    remainder = int(total) - int(floor.sum())
    frac = values.to_numpy(dtype=float) - floor
    order = np.argsort(-frac, kind="stable")  # stable : résultat déterministe
    floor[order[:remainder]] += 1
    return pd.Series(floor, index=values.index, dtype="Int64")


# --- 1. zéros déduits -----------------------------------------------------------------

def deduce_zero_tonnes(df: pd.DataFrame, table: str, report: MissingValuesReport) -> pd.DataFrame:
    if not {"tonnes", "tkm"} <= set(df.columns):
        return df
    mask = df["tonnes_complete"].isna() & (df["tkm_complete"] == 0)
    df.loc[mask, "tonnes_complete"] = 0
    df.loc[mask, "tonnes_qualite"] = "deduite"
    if mask.any():
        report.treatments.append(Treatment(table, "tonnes", "zero_si_tkm_nul", int(mask.sum()), True,
                                           note="tkm = 0 implique 0 tonne"))
    return df


# --- 2. répartition mensuelle -----------------------------------------------------------

def _wape(estimate: pd.Series, actual: pd.Series) -> float:
    actual = actual.astype(float)
    return float((estimate.astype(float) - actual).abs().sum() / actual.abs().sum())


def backtest_monthly_split(monthly: pd.DataFrame, annual: pd.DataFrame, measure: str) -> float | None:
    """Erreur de la répartition au prorata des tkm, sur les type-années où les 12 mois sont publiés."""
    obs = monthly[monthly[f"{measure}_qualite"] == "observee"]
    full = obs.groupby(["annee", "type_code"])[measure].transform("size") == 12
    obs = obs[full]
    if obs.empty:
        return None
    share = obs["tkm"].astype(float) / obs.groupby(["annee", "type_code"])["tkm"].transform("sum").astype(float)
    ann = obs[["annee", "type_code"]].merge(annual[["annee", "type_code", measure]], how="left")[measure]
    estimate = share.to_numpy() * ann.astype(float).to_numpy()
    return round(_wape(pd.Series(estimate, index=obs.index), obs[measure]), 4)


def split_annual_into_months(monthly: pd.DataFrame, annual: pd.DataFrame, measure: str,
                             report: MissingValuesReport) -> pd.DataFrame:
    wape = backtest_monthly_split(monthly, annual, measure)
    if wape is None or wape > MAX_BACKTEST_WAPE:
        report.treatments.append(Treatment("mensuel_par_type", measure, "repartition_prorata_tkm", 0, False,
                                           wape, f"non appliqué : erreur de backtest > {MAX_BACKTEST_WAPE:.0%}"))
        return monthly

    annual_known = annual[annual[f"{measure}_complete"].notna()].set_index(["annee", "type_code"])[f"{measure}_complete"]
    filled = 0
    for (year, type_code), group in monthly.groupby(["annee", "type_code"]):
        missing = group[group[f"{measure}_complete"].isna()]
        if missing.empty or (year, type_code) not in annual_known.index:
            continue
        if group["tkm_complete"].isna().any() or len(group) != 12:
            continue  # prorata impossible sans les 12 mois de tkm
        residual = int(annual_known[(year, type_code)]) - int(group[f"{measure}_complete"].sum())
        weights = missing["tkm_complete"].astype(float)
        if residual < 0 or weights.sum() == 0:
            continue
        values = _round_preserving_sum(weights / weights.sum() * residual, residual)
        monthly.loc[missing.index, f"{measure}_complete"] = values
        monthly.loc[missing.index, f"{measure}_qualite"] = "estimee"
        filled += len(missing)

    report.treatments.append(Treatment("mensuel_par_type", measure, "repartition_prorata_tkm", filled, True, wape,
                                       "annuel du type réparti au prorata des tkm mensuels ; somme annuelle exacte"))
    return monthly


# --- 3. agrégat confidentiel ------------------------------------------------------------

def add_confidential_aggregate(cross: pd.DataFrame, annual: pd.DataFrame,
                               report: MissingValuesReport) -> pd.DataFrame:
    """Ajoute, par année et type, une ligne CONF égale à la somme des cellules confidentielles."""
    measures = [m for m in _measures_of(cross) if m in annual.columns]
    secret_groups = cross.loc[(cross[[f"{m}_qualite" for m in measures]] == "confidentielle").any(axis=1),
                              ["annee", "type_code"]].drop_duplicates()
    if secret_groups.empty:
        return cross

    # somme des cellules publiées (0 si toutes sont confidentielles)
    known = cross.groupby(["annee", "type_code"])[[f"{m}_complete" for m in measures]].sum()
    ann = annual.set_index(["annee", "type_code"])
    rows, skipped = [], 0
    for year, type_code in secret_groups.itertuples(index=False):
        row = {"annee": year, "type_code": type_code, "nst_2_code": CONF_CODE,
               "_source_row": pd.NA, "_source_sha256": cross["_source_sha256"].iloc[0]}
        ok = True
        for m in measures:
            total = ann.loc[(year, type_code), f"{m}_complete"]
            published = known.loc[(year, type_code), f"{m}_complete"]
            if pd.isna(total) or pd.isna(published) or total - published < 0:
                ok = False
                break
            row.update({m: pd.NA, f"{m}_qualite": "agregat_confidentiel", f"{m}_complete": int(total - published)})
        if ok:
            rows.append(row)
        else:
            skipped += 1

    report.treatments.append(Treatment("annuel_type_marchandise", "+".join(measures), "agregat_confidentiel",
                                       len(rows), True, None,
                                       "annuel du type - cellules publiées ; valeurs individuelles non déduites"
                                       + (f" ; {skipped} groupe(s) incohérent(s) ignoré(s)" if skipped else "")))
    if not rows:
        return cross
    out = pd.concat([cross, pd.DataFrame(rows).astype(cross.dtypes.to_dict())], ignore_index=True)
    return out.sort_values(["annee", "type_code", "nst_2_code"]).reset_index(drop=True)


# --- orchestration ----------------------------------------------------------------------

def handle_missing_values(tables: dict[str, pd.DataFrame], dims: dict[str, pd.DataFrame]
                          ) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame], MissingValuesReport]:
    report = MissingValuesReport()
    t = {name: _init_complete(df) for name, df in tables.items()}

    for name in t:
        t[name] = deduce_zero_tonnes(t[name], name, report)

    for m in ["tonnes", "trainskm"]:
        t["mensuel_par_type"] = split_annual_into_months(t["mensuel_par_type"], t["annuel_par_type"], m, report)

    t["annuel_type_marchandise"] = add_confidential_aggregate(t["annuel_type_marchandise"], t["annuel_par_type"], report)

    if (t["annuel_type_marchandise"]["nst_2_code"] == CONF_CODE).any():
        dims = dict(dims)
        dims["dim_marchandise_nst"] = pd.concat(
            [dims["dim_marchandise_nst"], pd.DataFrame([{"nst_2_code": CONF_CODE, "nst_2_libelle": CONF_LABEL}])],
            ignore_index=True)

    # ordre de colonnes stable : clés, puis par mesure (publiée, complétée, qualité), puis traçabilité
    for name, df in t.items():
        lineage = ["_source_row", "_source_sha256"]
        measure_cols = [c for m in _measures_of(df) for c in (m, f"{m}_complete", f"{m}_qualite")]
        keys = [c for c in df.columns if c not in measure_cols + lineage]
        t[name] = df[keys + measure_cols + lineage]
    return t, dims, report
