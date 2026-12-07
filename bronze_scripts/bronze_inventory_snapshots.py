"""Bronze load: inventory_snapshots.xlsx -> bronze_inventory_snapshots"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.file_loader import load_source_file, run_standalone  # noqa: E402

SOURCE_FILE = "inventory_snapshots.xlsx"
TABLE_NAME = "bronze_inventory_snapshots"
SHEET_TABLES = {
    "Monthly_Stock_Snapshots": "bronze_inventory_snapshots",
    "ABC_XYZ_Classification": "bronze_inventory_snapshots_abc_xyz_classification",
}


def run(conn, batch_id, file_path):
    return load_source_file(conn, batch_id, file_path, TABLE_NAME, SHEET_TABLES)


if __name__ == "__main__":
    run_standalone(SOURCE_FILE, run)
