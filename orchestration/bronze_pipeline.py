"""Compatibility entry point for the Finance, Inventory, and Procurement Bronze loader."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from bronze_scripts.orchestration_bronze.load_bronze import run  # noqa: E402


def run_all():
    return run()


if __name__ == "__main__":
    result = run_all()
    sys.exit(1 if result["status"] == "FAILED" else 0)
