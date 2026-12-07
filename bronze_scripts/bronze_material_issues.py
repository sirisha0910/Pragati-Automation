"""Bronze load: material_issues.csv -> bronze_material_issues"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.file_loader import load_source_file, run_standalone  # noqa: E402

SOURCE_FILE = "material_issues.csv"
TABLE_NAME = "bronze_material_issues"


def run(conn, batch_id, file_path):
    return load_source_file(conn, batch_id, file_path, TABLE_NAME)


if __name__ == "__main__":
    run_standalone(SOURCE_FILE, run)
