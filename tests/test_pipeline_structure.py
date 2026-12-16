import ast
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_SILVER_DIR = REPO_ROOT / "sql" / "silver"
SQL_GOLD_DIR = REPO_ROOT / "sql" / "gold"
PIPELINES_DIR = REPO_ROOT / "src" / "pipelines"

EXPECTED_SILVER_SQL = [
    "00_create_silver_tables.sql",
    "01_merge_products.sql",
    "02_merge_customers.sql",
    "03_merge_orders_quarantine.sql",
    "04_merge_orders.sql",
]

EXPECTED_GOLD_SQL = [
    "01_dim_date.sql",
    "02_dim_products.sql",
    "03_dim_customers.sql",
    "04_fact_orders.sql",
]


def test_expected_silver_sql_files_exist() -> None:
    """Confirm every Silver DDL and merge SQL file exists and is non-empty."""
    for filename in EXPECTED_SILVER_SQL:
        sql_path = SQL_SILVER_DIR / filename
        assert sql_path.is_file(), f"Missing Silver SQL file: {sql_path}"
        assert sql_path.read_text(encoding="utf-8").strip(), f"Empty file: {sql_path}"


def test_expected_gold_sql_files_exist() -> None:
    """Confirm every Gold star-schema SQL file exists and is non-empty."""
    for filename in EXPECTED_GOLD_SQL:
        sql_path = SQL_GOLD_DIR / filename
        assert sql_path.is_file(), f"Missing Gold SQL file: {sql_path}"
        assert sql_path.read_text(encoding="utf-8").strip(), f"Empty file: {sql_path}"


def test_runner_sql_references_exist() -> None:
    """Confirm every .sql filename referenced by Silver and Gold runners exists."""
    runner_dirs = [
        (PIPELINES_DIR / "02_silver_transformations.py", SQL_SILVER_DIR),
        (PIPELINES_DIR / "03_gold_star_schema.py", SQL_GOLD_DIR),
    ]
    for runner_path, sql_dir in runner_dirs:
        code = runner_path.read_text(encoding="utf-8")
        referenced_files = re.findall(r'["\'](\d+_[a-zA-Z0-9_]+\.sql)["\']', code)
        assert referenced_files, f"No SQL files referenced in {runner_path.name}"
        for sql_file in referenced_files:
            assert (sql_dir / sql_file).is_file(), (
                f"{runner_path.name} references missing SQL file: {sql_file}"
            )


def test_pipeline_scripts_have_valid_python_syntax() -> None:
    """Confirm every Python pipeline script parses cleanly without syntax errors."""
    py_files = sorted(PIPELINES_DIR.glob("*.py"))
    assert len(py_files) >= 4, "Expected at least 4 pipeline scripts in src/pipelines/"
    for py_file in py_files:
        source = py_file.read_text(encoding="utf-8")
        ast.parse(source, filename=str(py_file))