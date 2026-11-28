"""Pipeline complet, journalisé : CSV brut -> bronze -> silver -> gold (PostgreSQL) -> meta.

Chaque exécution produit :
    logs/pipeline/<run_id>.log                 journal
    data/runs/<run_id>/manifest.json           manifeste (empreintes code, source, sorties ; versions)
    data/runs/<run_id>/dq_metrics.parquet      indicateurs qualité de chaque étape
    data/runs/<run_id>/dq_avant_apres.csv      tableau avant/après
et, avec PostgreSQL, les schémas gold et meta.

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/run_pipeline.py
    docker compose run --rm python python src/scripts/run_pipeline.py --no-db    # sans PostgreSQL
"""
from __future__ import annotations

import argparse
import sys

from rail_pipeline import pipeline
from rail_pipeline.run_context import RunContext
from rail_pipeline.storage import raw_dir

DEFAULT_FILE = raw_dir() / "Rail-transport-de-marchandises-par-annee_2025-01.csv"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", default=str(DEFAULT_FILE), help="CSV brut à traiter")
    parser.add_argument("--no-db", action="store_true", help="ne pas charger PostgreSQL (pas de gold ni de meta)")
    parser.add_argument("--force-bronze", action="store_true", help="réingérer même un fichier déjà ingéré")
    args = parser.parse_args()

    ctx = RunContext()
    engine = None
    try:
        bronze_path = pipeline.stage_bronze(ctx, args.file, force=args.force_bronze)
        rows = pipeline.stage_silver(ctx, bronze_path)
        if not args.no_db:
            from rail_pipeline.gold import get_engine

            engine = get_engine()
            pipeline.stage_gold(ctx, engine, rows)
        pipeline.log_comparison(ctx)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        if engine is not None:
            _try_publish(ctx, engine)
        raise

    if engine is not None:
        try:
            pipeline.publish(ctx, engine)
        except Exception as err:
            ctx.finish("echec", f"publication meta impossible : {type(err).__name__}: {err}")
            raise
    print(f"\nExécution {ctx.run_id} : {ctx.manifest['status']} — manifeste {ctx.manifest_path}")
    return 0


def _try_publish(ctx: RunContext, engine) -> None:
    try:
        pipeline.publish(ctx, engine)
    except Exception as err:  # la base peut être la cause de l'échec : on n'empile pas les erreurs
        ctx.log.warning("Publication de l'échec dans meta impossible : %s", err)


if __name__ == "__main__":
    sys.exit(main())
