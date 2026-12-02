"""Indicateurs de qualité des données, mesurés avant et après chaque étape, pour chaque source.

Étapes mesurées (stage_order) :
    0 source                     chaque CSV tel que lu (texte)
    1 bronze                     la copie bronze (doit être identique à la source)
    2 silver_transform           tables typées et découpées (valeurs publiées seulement)
    3 silver_valeurs_manquantes  après traitement des valeurs manquantes (valeurs complétées)
    4 gold                       entrepôt PostgreSQL construit par dbt (lignes, tests dbt)

Les indicateurs portent les mêmes noms à chaque étape, pour comparer directement l'avant et l'après.
Ils suivent les dimensions usuelles de la qualité des données :

    volume       nb_lignes
    completude   taux_completude, nb_manquantes (par mesure). Dans le silver, les cellules « sans objet »
                 (mesure qui n'a pas de sens pour la ligne, ex. UTI du conventionnel) sont exclues du taux
                 et comptées dans nb_sans_objet ; nb_retirees_decoupage compte les cellules d'une mesure non
                 publiée à un niveau (ex. trains-km par marchandise), retirées avec la colonne au découpage.
    validite     nb_valeurs_invalides       (non numérique hors sentinelles, ou négatif)
    unicite      nb_doublons_cle
    origine      nb_nd, nb_secret, nb_vide, nb_recuperees, nb_deduites, nb_estimees, nb_agregats_confidentiels
    coherence    ecart_relatif_max des contrôles entre tables et entre fichiers ; statut des contrôles de volume
    exactitude   backtest_wape des estimations
    fidelite     taux_cellules_identiques (bronze vs source)

Lignes de synthèse : table_name = "source:<id>" (ou "source:<id1>+<id2>" pour les tables issues de deux
fichiers). Elles additionnent toutes les tables d'une source et se comparent au CSV de la même source.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.missing_values import measures_of
from rail_pipeline.schema import TABLE_KEYS, TABLE_SOURCES
from rail_pipeline.sources import SOURCES

STAGES = {"source": 0, "bronze": 1, "silver_transform": 2, "silver_valeurs_manquantes": 3, "gold": 4}
SYNTH_PREFIX = "source:"
ORIGIN_METRICS = {  # valeur de <mesure>_qualite -> indicateur
    "non_disponible": "nb_nd", "confidentielle": "nb_secret", "non_publiee": "nb_vide",
    "recuperee": "nb_recuperees", "deduite": "nb_deduites", "estimee": "nb_estimees",
    "agregat_confidentiel": "nb_agregats_confidentiels", "sans_objet": "nb_sans_objet",
}
SENTINEL_METRICS = {"nd": "nb_nd", "secret": "nb_secret", "": "nb_vide"}
RAW_MEASURE_NAMES = {("tkm_modes", "valeur"): "tkm"}  # colonne brute -> nom de la mesure dans le silver
COLUMNS = ["stage", "stage_order", "table_name", "column_name", "dimension", "metric", "value", "detail"]


def synth_name(source_ids) -> str:
    return SYNTH_PREFIX + "+".join(source_ids)


def _row(stage, table, column, dimension, metric, value, detail="") -> dict:
    return {"stage": stage, "stage_order": STAGES[stage], "table_name": table, "column_name": column,
            "dimension": dimension, "metric": metric, "value": float(value) if value is not None else None,
            "detail": detail}


def _frame(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=COLUMNS)


# --- étapes 0 et 1 : données brutes (texte) ----------------------------------------------

def profile_raw(df: pd.DataFrame, stage: str, source_id: str = "rail_annuel") -> pd.DataFrame:
    src = SOURCES[source_id]
    table = synth_name([source_id])
    key = list(src.cle)
    rows = [_row(stage, table, None, "volume", "nb_lignes", len(df)),
            _row(stage, table, None, "unicite", "nb_doublons_cle", df.duplicated(key).sum(), "clé : " + ", ".join(key))]
    for col in src.mesures:
        m = RAW_MEASURE_NAMES.get((source_id, col), col.lower())
        s = df[col].str.strip()
        numeric = s.str.fullmatch(r"\d+(\.\d+)?")
        rows += [
            _row(stage, table, m, "completude", "taux_completude", numeric.mean() if len(s) else None),
            _row(stage, table, m, "completude", "nb_manquantes", (~numeric).sum()),
            _row(stage, table, m, "validite", "nb_valeurs_invalides", (~numeric & ~s.isin(list(SENTINEL_METRICS))).sum()),
        ] + [_row(stage, table, m, "origine", metric, (s == v).sum()) for v, metric in SENTINEL_METRICS.items()]
    return _frame(rows)


def bronze_fidelity(source: pd.DataFrame, bronze: pd.DataFrame, source_id: str = "rail_annuel") -> pd.DataFrame:
    cols = list(source.columns)
    same = (len(source) == len(bronze)) and bool((source.values == bronze[cols].values).all())
    rate = 1.0 if same else float((source.reset_index(drop=True) == bronze[cols].reset_index(drop=True)).to_numpy().mean())
    return _frame([_row("bronze", synth_name([source_id]), None, "fidelite", "taux_cellules_identiques", rate,
                        "bronze vs source")])


# --- étapes 2 et 3 : tables typées --------------------------------------------------------

def _stats(df: pd.DataFrame, m: str, completed: bool) -> dict:
    values = df[f"{m}_complete"] if completed else df[m]
    quality = df[f"{m}_qualite"]
    applicable = quality != "sans_objet"
    origin = quality.value_counts()
    return {"n": int(applicable.sum()), "nb_manquantes": int((values.isna() & applicable).sum()),
            "nb_valeurs_invalides": int((values < 0).sum()),
            **{metric: int(origin.get(q, 0)) for q, metric in ORIGIN_METRICS.items()}}


def _measure_rows(stage, table, m, st) -> list[dict]:
    return [
        _row(stage, table, m, "completude", "taux_completude", 1 - st["nb_manquantes"] / st["n"] if st["n"] else None),
        _row(stage, table, m, "completude", "nb_manquantes", st["nb_manquantes"]),
        _row(stage, table, m, "validite", "nb_valeurs_invalides", st["nb_valeurs_invalides"]),
    ] + [_row(stage, table, m, "origine", metric, st[metric]) for metric in ORIGIN_METRICS.values()]


def profile_tables(tables: dict[str, pd.DataFrame], stage: str, completed: bool) -> pd.DataFrame:
    """completed=False : mesure les valeurs publiées (<m>) ; True : les valeurs complétées (<m>_complete)."""
    rows, groups = [], {}
    for name, df in tables.items():
        rows.append(_row(stage, name, None, "volume", "nb_lignes", len(df)))
        keys = TABLE_KEYS.get(name)
        if keys is None:  # dimension
            continue
        rows.append(_row(stage, name, None, "unicite", "nb_doublons_cle", df.duplicated(keys).sum(), "clé : " + ", ".join(keys)))
        group = groups.setdefault(TABLE_SOURCES[name], {"tables": [], "totals": {}})
        group["tables"].append(df)
        for m in measures_of(df):
            st = _stats(df, m, completed)
            rows += _measure_rows(stage, name, m, st)
            acc = group["totals"].setdefault(m, {k: 0 for k in st})
            for k, v in st.items():
                acc[k] += v

    for source_ids, group in groups.items():
        table = synth_name(source_ids)
        rows.append(_row(stage, table, None, "volume", "nb_lignes", sum(len(df) for df in group["tables"])))
        for m, acc in group["totals"].items():
            removed = sum(len(df) for df in group["tables"] if m not in df.columns)
            rows.append(_row(stage, table, m, "completude", "nb_retirees_decoupage", removed,
                             "cellules d'une mesure non publiée à ce niveau, retirées au découpage"))
            rows += _measure_rows(stage, table, m, acc)
    return _frame(rows)


def coherence_and_accuracy(report: dict) -> pd.DataFrame:
    stage = "silver_valeurs_manquantes"
    rows = [_row(stage, "controle_additivite", c["mesure"], "coherence", "ecart_relatif_max",
                 c["ecart_relatif_max"], c["controle"]) for c in report["controles_additivite"]]
    rows += [_row(stage, "controle_inter_fichiers", c["mesure"], "coherence", "ecart_relatif_max",
                  c["ecart_relatif_max"], c["controle"]) for c in report.get("controles_inter_fichiers", [])]
    rows += [_row(stage, "controle_volume", None, "coherence", "controle_ok",
                  1.0 if c["statut"] in ("ok", "info") else 0.0, f"{c['table']} : {c['controle']} ({c['detail']})")
             for c in report.get("controles_volume", []) if c["statut"] != "non_evalue"]
    rows += [_row(stage, t["table"], t["measure"], "exactitude", "backtest_wape", t["backtest_wape"],
                  f"{t['method']} ({'appliqué' if t['applied'] else 'non appliqué'})")
             for t in report["traitements_valeurs_manquantes"] if t.get("backtest_wape") is not None]
    return _frame(rows)


# --- étape 4 : gold (entrepôt construit par dbt) ----------------------------------------

def profile_gold(row_counts: dict[str, int], staging_rows: dict[str, int]) -> pd.DataFrame:
    """row_counts : {"schema.table": n} des modèles dbt ; staging_rows : lignes chargées en staging."""
    rows = [_row("gold", name, None, "volume", "nb_lignes", n) for name, n in sorted(row_counts.items())]
    rows += [_row("gold", f"staging.{name}", None, "volume", "nb_lignes", n) for name, n in sorted(staging_rows.items())]
    return _frame(rows)


def dbt_tests_metrics(results: list[dict]) -> pd.DataFrame:
    """Résultats des tests dbt : 1 = réussi, 0 = échec ; taux de réussite global."""
    rows = [_row("gold", "test_dbt", None, "coherence", "controle_ok", 1.0 if r["status"] == "pass" else 0.0,
                 f"{r['name']} ({r['status']}{', ' + str(r['failures']) + ' ligne(s) en défaut' if r.get('failures') else ''})")
            for r in results]
    rows.append(_row("gold", "test_dbt", None, "coherence", "taux_controles_ok",
                     sum(r["status"] == "pass" for r in results) / len(results) if results else None,
                     f"{len(results)} tests dbt"))
    return _frame(rows)


# --- comparaison avant / après -----------------------------------------------------------

def compare_stages(metrics: pd.DataFrame) -> pd.DataFrame:
    """Tableau avant/après : une ligne par source et indicateur de synthèse, une colonne par étape."""
    syn = metrics[metrics["table_name"].str.startswith(SYNTH_PREFIX, na=False)].copy()
    syn["source"] = syn["table_name"].str[len(SYNTH_PREFIX):]
    syn["indicateur"] = syn["metric"] + syn["column_name"].map(lambda c: f" ({c})" if isinstance(c, str) else "")
    pivot = syn.pivot_table(index=["source", "indicateur"], columns="stage", values="value", aggfunc="first")
    ordered = [s for s in STAGES if s in pivot.columns]
    return pivot[ordered]
