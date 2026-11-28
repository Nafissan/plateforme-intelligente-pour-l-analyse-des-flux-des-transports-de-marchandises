"""Indicateurs de qualité des données, mesurés avant et après chaque étape.

Étapes mesurées (stage_order) :
    0 source                     le CSV tel que lu (texte)
    1 bronze                     la copie bronze (doit être identique à la source)
    2 silver_transform           tables typées et découpées (valeurs publiées)
    3 silver_valeurs_manquantes  après traitement des valeurs manquantes (valeurs complétées)
    4 gold                       tables chargées dans PostgreSQL

Les indicateurs portent les mêmes noms à chaque étape, pour comparer directement l'avant et l'après.
Ils suivent les dimensions usuelles de la qualité des données :

    volume       nb_lignes
    completude   taux_completude, nb_manquantes, nb_sans_objet (par mesure)
                 Dans le silver, taux_completude porte sur les cellules où la mesure existe ;
                 nb_sans_objet compte celles retirées parce que la mesure n'existe pas à ce niveau.
    validite     nb_valeurs_invalides                      (non numérique hors sentinelles, ou négatif)
    unicite      nb_doublons_cle
    origine      nb_nd, nb_secret, nb_vide, nb_deduites, nb_estimees, nb_agregats_confidentiels
    coherence    ecart_relatif_max des contrôles d'additivité entre tables
    exactitude   backtest_wape des estimations
    fidelite     taux_cellules_identiques (bronze vs source), taux_lignes_identiques (gold vs silver)
    coherence    (gold) controle_ok pour chaque contrôle gold/silver, taux_controles_ok

Chaque étape typée a aussi une ligne de synthèse `__toutes_tables__` (sommes sur toutes les tables),
comparable à la source : elle montre que le découpage ne perd ni ne crée aucune valeur publiée.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.silver_transform import LEVELS, MEASURES

STAGES = {"source": 0, "bronze": 1, "silver_transform": 2, "silver_valeurs_manquantes": 3, "gold": 4}
ALL_TABLES = "__toutes_tables__"
RAW_KEY = ["ANNEE", "TYPE_CODE", "NST_2_CODE", "MOIS", "RID_CODE"]
TABLE_KEYS = {name: keys for name, keys in LEVELS.values()}
ORIGIN_METRICS = {  # valeur de <mesure>_qualite -> indicateur
    "non_disponible": "nb_nd", "confidentielle": "nb_secret", "non_publiee": "nb_vide",
    "deduite": "nb_deduites", "estimee": "nb_estimees", "agregat_confidentiel": "nb_agregats_confidentiels",
}
COLUMNS = ["stage", "stage_order", "table_name", "column_name", "dimension", "metric", "value", "detail"]


def _row(stage, table, column, dimension, metric, value, detail="") -> dict:
    return {"stage": stage, "stage_order": STAGES[stage], "table_name": table, "column_name": column,
            "dimension": dimension, "metric": metric, "value": float(value) if value is not None else None,
            "detail": detail}


def _frame(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=COLUMNS)


# --- étapes 0 et 1 : données brutes (texte) ----------------------------------------------

def profile_raw(df: pd.DataFrame, stage: str, table: str = "csv") -> pd.DataFrame:
    rows = [_row(stage, table, None, "volume", "nb_lignes", len(df)),
            _row(stage, table, None, "unicite", "nb_doublons_cle", df.duplicated(RAW_KEY).sum(),
                 "clé : " + ", ".join(RAW_KEY))]
    for m in MEASURES:
        s = df[m.upper()].str.strip()
        numeric = s.str.fullmatch(r"\d+")
        rows += [
            _row(stage, table, m, "completude", "taux_completude", numeric.mean()),
            _row(stage, table, m, "completude", "nb_manquantes", (~numeric).sum()),
            _row(stage, table, m, "validite", "nb_valeurs_invalides", (~numeric & ~s.isin(["nd", "secret", ""])).sum()),
            _row(stage, table, m, "origine", "nb_nd", (s == "nd").sum()),
            _row(stage, table, m, "origine", "nb_secret", (s == "secret").sum()),
            _row(stage, table, m, "origine", "nb_vide", (s == "").sum()),
        ]
    return _frame(rows)


def bronze_fidelity(source: pd.DataFrame, bronze: pd.DataFrame) -> pd.DataFrame:
    cols = list(source.columns)
    same = (len(source) == len(bronze)) and bool((source.values == bronze[cols].values).all())
    rate = 1.0 if same else float((source.reset_index(drop=True) == bronze[cols].reset_index(drop=True)).to_numpy().mean())
    return _frame([_row("bronze", "bronze", None, "fidelite", "taux_cellules_identiques", rate, "bronze vs source")])


# --- étapes 2 et 3 : tables typées --------------------------------------------------------

def profile_tables(tables: dict[str, pd.DataFrame], stage: str, completed: bool) -> pd.DataFrame:
    """completed=False : mesure les valeurs publiées (<m>) ; True : les valeurs complétées (<m>_complete)."""
    rows, totals = [], {}
    for name, df in tables.items():
        rows.append(_row(stage, name, None, "volume", "nb_lignes", len(df)))
        keys = TABLE_KEYS.get(name)
        if keys:
            rows.append(_row(stage, name, None, "unicite", "nb_doublons_cle", df.duplicated(keys).sum(), "clé : " + ", ".join(keys)))
        for m in MEASURES:
            if m not in df.columns:
                continue
            values = df[f"{m}_complete"] if completed else df[m]
            origin = df[f"{m}_qualite"].value_counts()
            stats = {
                "n": len(df), "nb_manquantes": int(values.isna().sum()),
                "nb_valeurs_invalides": int((values < 0).sum()),
                **{metric: int(origin.get(q, 0)) for q, metric in ORIGIN_METRICS.items()},
            }
            rows += [
                _row(stage, name, m, "completude", "taux_completude", 1 - stats["nb_manquantes"] / len(df) if len(df) else None),
                _row(stage, name, m, "completude", "nb_manquantes", stats["nb_manquantes"]),
                _row(stage, name, m, "validite", "nb_valeurs_invalides", stats["nb_valeurs_invalides"]),
            ] + [_row(stage, name, m, "origine", metric, stats[metric]) for metric in ORIGIN_METRICS.values()]
            acc = totals.setdefault(m, {k: 0 for k in stats})
            for k, v in stats.items():
                acc[k] += v

    # total sur les tables de faits seulement (les dimensions ne sont pas des données de trafic)
    facts = {name: df for name, df in tables.items() if name in TABLE_KEYS}
    rows.append(_row(stage, ALL_TABLES, None, "volume", "nb_lignes", sum(len(df) for df in facts.values())))
    for m, acc in totals.items():
        # cellules d'une mesure qui n'existe pas à ce niveau (ex. trains-km par marchandise) : retirées
        # avec la colonne au découpage ; nb_manquantes + nb_sans_objet = nb_manquantes de la source
        sans_objet = sum(len(df) for df in facts.values() if m not in df.columns)
        rows += [
            _row(stage, ALL_TABLES, m, "completude", "nb_sans_objet", sans_objet,
                 "cellules d'une mesure non publiée à ce niveau, retirées au découpage"),
            _row(stage, ALL_TABLES, m, "completude", "taux_completude", 1 - acc["nb_manquantes"] / acc["n"]),
            _row(stage, ALL_TABLES, m, "completude", "nb_manquantes", acc["nb_manquantes"]),
            _row(stage, ALL_TABLES, m, "validite", "nb_valeurs_invalides", acc["nb_valeurs_invalides"]),
        ] + [_row(stage, ALL_TABLES, m, "origine", metric, acc[metric]) for metric in ORIGIN_METRICS.values()]
    return _frame(rows)


def coherence_and_accuracy(report: dict) -> pd.DataFrame:
    stage = "silver_valeurs_manquantes"
    rows = [_row(stage, "controle_additivite", c["mesure"], "coherence", "ecart_relatif_max",
                 c["ecart_relatif_max"], c["controle"]) for c in report["controles_additivite"]]
    rows += [_row(stage, t["table"], t["measure"], "exactitude", "backtest_wape", t["backtest_wape"],
                  f"{t['method']} ({'appliqué' if t['applied'] else 'non appliqué'})")
             for t in report["traitements_valeurs_manquantes"] if t["backtest_wape"] is not None]
    return _frame(rows)


# --- étape 4 : gold (PostgreSQL) ----------------------------------------------------------

def profile_gold(db_stats: dict[str, dict], silver_rows: dict[str, int]) -> pd.DataFrame:
    """db_stats : {table: {"nb_lignes": n, "non_nuls": {mesure: n}}} lu dans PostgreSQL."""
    rows, same = [], 0
    for name, st in db_stats.items():
        rows.append(_row("gold", name, None, "volume", "nb_lignes", st["nb_lignes"]))
        same += st["nb_lignes"] == silver_rows.get(name)
        for m, n in st["non_nuls"].items():
            rows += [_row("gold", name, m, "completude", "taux_completude", n / st["nb_lignes"] if st["nb_lignes"] else None),
                     _row("gold", name, m, "completude", "nb_manquantes", st["nb_lignes"] - n)]
    rows.append(_row("gold", ALL_TABLES, None, "fidelite", "taux_lignes_identiques",
                     same / len(db_stats) if db_stats else None, "tables dont le nombre de lignes = silver"))
    rows.append(_row("gold", ALL_TABLES, None, "volume", "nb_lignes",
                     sum(st["nb_lignes"] for name, st in db_stats.items() if name in TABLE_KEYS)))
    for m in MEASURES:
        stats = [(st["nb_lignes"], st["non_nuls"][m]) for name, st in db_stats.items() if m in st["non_nuls"]]
        if stats:
            n, nn = map(sum, zip(*stats))
            rows += [_row("gold", ALL_TABLES, m, "completude", "taux_completude", nn / n),
                     _row("gold", ALL_TABLES, m, "completude", "nb_manquantes", n - nn)]
    return _frame(rows)


def gold_checks_metrics(checks: list[dict]) -> pd.DataFrame:
    """Contrôles de cohérence gold/silver : 1 = ok, 0 = échec ou non évalué ; l'écart maximal en détail."""
    rows = []
    for c in checks:
        gap = "" if c["ecart_max"] is None else f", écart max {c['ecart_max']:.6g}"
        rows.append(_row("gold", "controle_gold_silver", None, "coherence", "controle_ok",
                         1.0 if c["statut"] == "ok" else 0.0,
                         f"{c['controle']} ({c['groupes_compares']} groupes{gap})"))
    rows.append(_row("gold", ALL_TABLES, None, "coherence", "taux_controles_ok",
                     sum(c["statut"] == "ok" for c in checks) / len(checks) if checks else None,
                     "contrôles de cohérence gold/silver réussis"))
    return _frame(rows)


# --- comparaison avant / après -----------------------------------------------------------

def compare_stages(metrics: pd.DataFrame) -> pd.DataFrame:
    """Tableau avant/après : une ligne par indicateur de synthèse, une colonne par étape."""
    syn = metrics[metrics["table_name"].isin([ALL_TABLES, "csv", "bronze"])].copy()
    syn["indicateur"] = syn["metric"] + syn["column_name"].map(lambda c: f" ({c})" if isinstance(c, str) else "")
    pivot = syn.pivot_table(index="indicateur", columns="stage", values="value", aggfunc="first")
    ordered = [s for s in STAGES if s in pivot.columns]
    return pivot[ordered]
