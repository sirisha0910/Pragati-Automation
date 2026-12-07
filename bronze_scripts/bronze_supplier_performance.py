"""Bronze load: supplier_performance.json -> bronze_supplier_performance"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.file_loader import load_source_file, run_standalone  # noqa: E402

SOURCE_FILE = "supplier_performance.json"
TABLE_NAME = "bronze_supplier_performance"


def run(conn, batch_id, file_path):
    return load_source_file(conn, batch_id, file_path, TABLE_NAME)


if __name__ == "__main__":
    run_standalone(SOURCE_FILE, run)
