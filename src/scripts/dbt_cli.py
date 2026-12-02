"""Lance une commande dbt sur le projet dbt/, avec la connexion déduite de DATABASE_URL.

Exemples (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/dbt_cli.py debug        # vérifie la connexion
    docker compose run --rm python python src/scripts/dbt_cli.py build        # écrit directement dans dwh et marts
    docker compose run --rm python python src/scripts/dbt_cli.py test --select fait_region
    docker compose run --rm python python src/scripts/dbt_cli.py docs generate

Attention : lancé ainsi, dbt construit dans dwh et marts directement (sans l'échange atomique du
pipeline). Pour une mise à jour complète et sûre, utilisez run_pipeline.py ou warehouse_build.py.
"""
from __future__ import annotations

import os
import subprocess
import sys

from rail_pipeline.dbt_runner import dbt_env, project_dir


def main() -> int:
    exe = os.environ.get("DBT_EXECUTABLE", "dbt")
    cmd = [exe, *sys.argv[1:], "--project-dir", str(project_dir()), "--profiles-dir", str(project_dir())]
    return subprocess.call(cmd, env=dbt_env(os.environ["DATABASE_URL"]))


if __name__ == "__main__":
    sys.exit(main())
