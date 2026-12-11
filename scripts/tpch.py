"""Test-only TPC-H generator and reference results. Never imported by QueryFleet."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
SF1 = DATA / "tpch-sf1"
# Check the exported files before treating their answers as SF1 reference data.
ROWS = {
    "region": 5, "nation": 25, "supplier": 10_000, "customer": 150_000,
    "part": 200_000, "partsupp": 800_000, "orders": 1_500_000, "lineitem": 6_001_215,
}


def generate():
    # Publish only complete exports. A failed first run leaves no cache to reuse.
    with TemporaryDirectory(dir=DATA) as tmp, duckdb.connect(
        config={"extension_directory": str(DATA / "extensions")}
    ) as db:
        db.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=1)")
        export = Path(tmp) / "tables"
        for name, count in ROWS.items():
            table = export / name
            table.mkdir(parents=True)
            for part in range(4):
                start, end = part * count // 4, (part + 1) * count // 4
                # dbgen creates fresh, dense rowids. Split contiguous ranges so
                # each row occurs once, including the small dimension tables.
                db.execute(
                    f"COPY (SELECT * FROM {name} WHERE rowid >= {start} AND rowid < {end}) "
                    "TO $path (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 65536)",
                    {"path": str(table / f"part-{part}.parquet")},
                )
        export.rename(SF1)


def reference():
    # Reopen from scratch so the oracle can only query the exported Parquet.
    with duckdb.connect() as db:
        for name, expected in ROWS.items():
            files = sorted((SF1 / name).glob("*.parquet"))
            if len(files) != 4:
                raise ValueError(f"Expected four files for {name} under {SF1}")
            db.read_parquet([str(f) for f in files]).create_view(name)
            count = db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            if count != expected:
                raise ValueError(f"{name} has {count} rows, expected {expected}")
        answers = {}
        for number in (1, 3, 5, 6, 10, 12, 14):
            name = f"q{number}"
            sql = (ROOT / "queries" / "tpch" / f"{name}.sql").read_text()
            result = db.execute(sql)
            # String values keep exact decimals and integer keys out of JSON floats.
            answers[name] = {
                "sql": sql,
                "columns": [col[0] for col in result.description],
                "rows": [[None if v is None else str(v) for v in row] for row in result.fetchall()],
            }
        return answers


if __name__ == "__main__":
    DATA.mkdir(exist_ok=True)
    if not SF1.exists():
        print("Generating TPC-H SF1 with DuckDB", duckdb.__version__, flush=True)
        generate()
    print("Checking SF1 table counts and computing DuckDB answers", flush=True)
    (DATA / "tpch-answers.json").write_text(json.dumps(reference(), indent=2) + "\n")
