"""Exécution de dbt et publication atomique de l'entrepôt.

1. `dbt build` construit seeds, modèles et tests dans des schémas temporaires suffixés `__next`
   (dwh__next, marts__next ; voir macros/generate_schema_name.sql). dbt s'arrête au premier test
   bloquant en échec : les modèles qui en dépendent ne sont pas construits.
2. Les résultats (target/run_results.json) sont lus : chaque test devient un indicateur qualité.
3. Si tout est passé, `swap_schemas` remplace dwh et marts par les versions __next dans une seule
   transaction : un lecteur (Power BI, l'agent IA) voit l'ancien entrepôt complet, puis le nouveau
   complet, jamais un état intermédiaire. En cas d'échec, l'entrepôt en place n'est pas touché.

dbt est installé dans son propre environnement (/opt/dbt_venv dans l'image Docker) car ses dépendances
entrent en conflit avec les contraintes d'Airflow. Variables : DBT_EXECUTABLE, DBT_PROJECT_DIR.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import make_url

from rail_pipeline.run_context import LOGGER_NAME

SCHEMAS = ["dwh", "marts"]
SUFFIX = "__next"
OLD_SCHEMAS = ["gold"]  # ancien modèle construit en Python, remplacé par dbt
log = logging.getLogger(LOGGER_NAME)


class DbtError(RuntimeError):
    """dbt a échoué (erreur de modèle ou test bloquant)."""


def project_dir() -> Path:
    return Path(os.environ.get("DBT_PROJECT_DIR", Path(__file__).resolve().parents[2] / "dbt"))


def dbt_env(database_url: str) -> dict[str, str]:
    """Variables lues par profiles.yml, déduites de l'URL SQLAlchemy de la base."""
    url = make_url(database_url)
    host = url.host or url.query.get("host") or "localhost"  # ?host=/chemin : socket Unix
    return {**os.environ, "DBT_HOST": host, "DBT_PORT": str(url.port or 5432),
            "DBT_USER": url.username or "", "DBT_PASSWORD": url.password or "", "DBT_DBNAME": url.database or "",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}


def parse_run_results(path: Path) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    out = []
    for r in data["results"]:
        uid = r["unique_id"]
        out.append({"unique_id": uid, "type": uid.split(".")[0], "name": uid.split(".")[2],
                    "status": r["status"], "failures": r.get("failures"),
                    "message": r.get("message"), "duration_s": round(r.get("execution_time") or 0, 3)})
    return out


def run_dbt(database_url: str, work_dir: Path, command: str = "build") -> list[dict]:
    """Lance dbt ; retourne les résultats par nœud. Lève DbtError si un nœud est en erreur ou en échec."""
    work_dir = Path(work_dir)
    target, logs = work_dir / "target", work_dir / "logs"
    exe = os.environ.get("DBT_EXECUTABLE", "dbt")
    cmd = [exe, command, "--project-dir", str(project_dir()), "--profiles-dir", str(project_dir()),
           "--target-path", str(target), "--log-path", str(logs),
           "--vars", json.dumps({"schema_suffix": SUFFIX}), "--no-use-colors"]
    log.info("dbt : %s", " ".join(cmd[1:2] + cmd[-3:-1]))
    proc = subprocess.run(cmd, env=dbt_env(database_url), capture_output=True, text=True)
    (work_dir / "dbt_stdout.log").parent.mkdir(parents=True, exist_ok=True)
    (work_dir / "dbt_stdout.log").write_text(proc.stdout + proc.stderr, encoding="utf-8")

    results_path = target / "run_results.json"
    results = parse_run_results(results_path) if results_path.exists() else []
    for r in results:
        level = logging.INFO if r["status"] in ("pass", "success") else logging.ERROR
        log.log(level, "dbt %s %s : %s%s", r["type"], r["name"], r["status"],
                f" ({r['failures']} ligne(s) en défaut)" if r.get("failures") else "")
    bad = [r for r in results if r["status"] in ("error", "fail", "skipped", "runtime error")]
    if proc.returncode != 0 or bad:
        tail = "\n".join((proc.stdout + proc.stderr).strip().splitlines()[-15:])
        raise DbtError(f"dbt {command} en échec ({len(bad)} nœud(s) : {[r['name'] for r in bad][:8]})\n{tail}")
    return results


def swap_schemas(engine) -> None:
    """Remplace dwh et marts par dwh__next et marts__next, dans une seule transaction."""
    with engine.begin() as conn:
        for s in SCHEMAS:
            exists = conn.execute(text("SELECT 1 FROM information_schema.schemata WHERE schema_name = :s"),
                                  {"s": s + SUFFIX}).scalar()
            if not exists:
                raise DbtError(f"Schéma {s + SUFFIX} absent : dbt n'a rien construit")
        for s in SCHEMAS + OLD_SCHEMAS:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {s} CASCADE"))
        for s in SCHEMAS:
            conn.execute(text(f"ALTER SCHEMA {s}{SUFFIX} RENAME TO {s}"))
    log.info("Entrepôt publié : schémas %s remplacés", ", ".join(SCHEMAS))


def drop_next_schemas(engine) -> None:
    with engine.begin() as conn:
        for s in SCHEMAS:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {s}{SUFFIX} CASCADE"))


def row_counts(engine) -> dict[str, int]:
    """Lignes de chaque table publiée dans dwh et marts."""
    with engine.connect() as conn:
        tables = conn.execute(text(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_schema = ANY(:s) AND table_type = 'BASE TABLE' ORDER BY 1, 2"), {"s": SCHEMAS}).fetchall()
        return {f"{s}.{t}": conn.execute(text(f'SELECT COUNT(*) FROM {s}."{t}"')).scalar() for s, t in tables}
