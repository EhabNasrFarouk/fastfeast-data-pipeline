import sys
import polars as pl
from pathlib import Path
from datetime import date

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
from ingestion.file_tracker import start_file_tracking, change_file_phase
from ingestion.parser import read_file
from validation.file_validation import validate_file, ValidationResult
from warehouse.orphan_quarantine import load_with_quarantine

def process_file(run_id: str, file_path: str, file_type: str, run_date: date, run_hour=None):
    source_table = Path(file_path).stem
    start_file_tracking(file_path, run_id, "Tracking Phase", source_table, run_date, run_hour)

    # Parsing
    try:
        lf = read_file(file_path, run_id, source_table)
    except Exception as e:
        print(f"Error while parsing {source_table}: {e}")
        change_file_phase(run_id, source_table, "Parsing Failed")
        return
    if lf is None:
        return
    print(f"Parsing Phase for {source_table} table.", "\n" + "-" * 36 + "\n")
    change_file_phase(run_id, source_table, "Parsing")

    # Validation
    try:
        v_lf = validate_file(run_id, file_path, lf, file_type, source_table)
    except Exception as e:
        print(f"Error while validating {source_table}: {e}")
        change_file_phase(run_id, source_table, "Validation Failed")
        return
    change_file_phase(run_id, source_table, "Validation")

    # Loading
    try:
        result = load_with_quarantine(source_table, v_lf)
    except Exception as e:
        print(f"Error while loading {source_table}: {e}")
        change_file_phase(run_id, source_table, "Loading Failed")
        return

    print(f"[LOAD] {source_table}: {result['loaded']} loaded, {result['quarantined']} quarantined")
    change_file_phase(run_id, source_table, "Loaded")