"""Runs the full ETL pipeline in order: Bronze -> Silver -> Gold.

    python main.py

One batch ID is generated per execution and shared by every layer.
A layer is a package with a run(batch_id) function returning {"status": ...}.
Silver and Gold are picked up automatically as soon as silver_scripts/run_silver.py
and gold_scripts/run_gold.py exist; until then they are logged as skipped.
"""
import importlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from utils.batch import generate_batch_id  # noqa: E402
from utils.logger import get_logger, set_batch_id  # noqa: E402

log = get_logger("main")

LAYERS = [
    ("BRONZE", "bronze_scripts.orchestration_bronze.load_bronze"),
    ("SILVER", "silver_scripts.run_silver"),
    ("GOLD", "gold_scripts.run_gold"),
]


def run_layer(name, module_path, batch_id):
    try:
        module = importlib.import_module(module_path)
    except ModuleNotFoundError as exc:
        if exc.name in (module_path, module_path.split(".")[0]):
            log.warning("%s layer not implemented yet (%s) - skipped", name, module_path)
            return {"layer": name, "status": "SKIPPED"}
        raise
    return module.run(batch_id)


def main():
    batch_id = generate_batch_id()
    set_batch_id(batch_id)
    log.info("##### ETL pipeline started | batch_id=%s #####", batch_id)

    exit_code = 0
    for name, module_path in LAYERS:
        try:
            result = run_layer(name, module_path, batch_id)
        except Exception:
            log.exception("%s layer crashed", name)
            result = {"layer": name, "status": "FAILED"}
        log.info("%s layer finished with status %s", name, result["status"])
        if result["status"] == "FAILED":
            log.error("Stopping: %s failed, later layers will not run", name)
            exit_code = 1
            break

    log.info("##### ETL pipeline finished | batch_id=%s | exit_code=%s #####", batch_id, exit_code)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

