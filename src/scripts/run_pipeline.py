"""Pipeline complet, journalisé : 6 CSV bruts -> bronze -> silver -> PostgreSQL (staging -> dbt -> dwh, marts) -> meta.

Chaque exécution produit :
    logs/pipeline/<run_id>.log                 journal
    data/runs/<run_id>/manifest.json           manifeste (empreintes code et sources, profil de volume, versions)
    data/runs/<run_id>/dq_metrics.parquet      indicateurs qualité de chaque étape
    data/runs/<run_id>/dq_avant_apres.csv      tableau avant/après, par source
    data/runs/<run_id>/dbt/                    journal, résultats et SQL compilé de dbt
et, avec PostgreSQL, les schémas staging, dwh, marts et meta.

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/run_pipeline.py
    docker compose run --rm python python src/scripts/run_pipeline.py --no-db    # sans PostgreSQL
"""
from __future__ import annotations

import argparse
import sys

from rail_pipeline import pipeline
from rail_pipeline.run_context import RunContext


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw-dir", default=None, help="dossier des CSV bruts (défaut : data/raw)")
    parser.add_argument("--no-db", action="store_true", help="ne pas charger PostgreSQL (ni entrepôt, ni meta)")
    parser.add_argument("--force-bronze", action="store_true", help="réingérer même les fichiers déjà ingérés")
    args = parser.parse_args()

    ctx = RunContext()
    engine = None
    try:
        bronze_paths = pipeline.stage_bronze(ctx, args.raw_dir, force=args.force_bronze)
        pipeline.stage_silver(ctx, bronze_paths)
        if not args.no_db:
            from rail_pipeline.meta import get_engine

            engine = get_engine()
            pipeline.stage_warehouse(ctx, engine)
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
