"""Construction de la couche silver à partir de la dernière ingestion bronze, journalisée.

Étapes (modules dans src/rail_pipeline/) :
  1. silver_transform.py : typage, validation, découpage en six tables de faits + trois dimensions
  2. missing_values.py   : valeurs manquantes (déduction, estimation validée par backtest,
                           agrégat confidentiel) ; la valeur publiée n'est jamais modifiée
  3. quality.py          : contrôles d'additivité entre tables, rapport qualité
Indicateurs qualité mesurés après 1 et après 2 (data/runs/<run_id>/).

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/silver_build.py
    docker compose run --rm python python src/scripts/silver_build.py --bronze data/bronze/rail_freight/source=<empreinte>/data.parquet
"""
from __future__ import annotations

import argparse

from rail_pipeline import bronze
from rail_pipeline.pipeline import log_comparison, stage_silver
from rail_pipeline.run_context import RunContext


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bronze", default=None, help="partition bronze à traiter (défaut : dernière ingestion)")
    args = parser.parse_args()

    ctx = RunContext()
    try:
        stage_silver(ctx, args.bronze or str(bronze.latest_partition()))
        log_comparison(ctx)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        raise


if __name__ == "__main__":
    main()
