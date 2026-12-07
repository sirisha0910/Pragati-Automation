"""Bronze load: plant_financial_summary.xlsx -> bronze_plant_financial_summary"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.file_loader import load_source_file, run_standalone  # noqa: E402

SOURCE_FILE = "plant_financial_summary.xlsx"
TABLE_NAME = "bronze_plant_financial_summary"
SHEET_TABLES = {
    "Plant_PnL_Summary": "bronze_plant_financial_summary",
    "FX_Rates_Monthly": "bronze_plant_financial_summary_fx_rates_monthly",
}


def run(conn, batch_id, file_path):
    return load_source_file(conn, batch_id, file_path, TABLE_NAME, SHEET_TABLES)


if __name__ == "__main__":
    run_standalone(SOURCE_FILE, run)
