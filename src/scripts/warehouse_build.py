"""Construction de l'entrepôt PostgreSQL à partir de la couche silver existante, journalisée.

  1. staging.py    : tables silver chargées telles quelles dans le schéma staging (une transaction) ;
  2. dbt build     : seeds, dimensions, faits, data marts et tests, dans dwh__next et marts__next ;
  3. publication   : échange atomique avec dwh et marts, seulement si tous les tests sont passés ;
  4. meta          : manifeste et indicateurs (dont un par test dbt) publiés dans le schéma meta.

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/warehouse_build.py
"""
from __future__ import annotations

from rail_pipeline import pipeline
from rail_pipeline.meta import get_engine
from rail_pipeline.run_context import RunContext, latest_manifest


def main() -> None:
    ctx = RunContext()
    engine = get_engine()
    last = latest_manifest("succes")
    if last and last.get("sources"):  # empreintes des sources de la dernière exécution réussie
        ctx.set("sources", last["sources"])
    try:
        pipeline.stage_warehouse(ctx, engine)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        raise
    finally:
        try:
            pipeline.publish(ctx, engine)
        except Exception as err:
            ctx.log.warning("Publication dans meta impossible : %s", err)


if __name__ == "__main__":
    main()
