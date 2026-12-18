"""Generate TPC-H inputs and oracle results outside the engine."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"

def row_counts(scale):
    return {
        "region": 5, "nation": 25, "supplier": 10_000 * scale, "customer": 150_000 * scale,
        "part": 200_000 * scale, "partsupp": 800_000 * scale, "orders": 1_500_000 * scale,
        "lineitem": {1: 6_001_215, 10: 59_986_052}[scale],
    }


def generate(target, scale, parts):
    # Publish only complete exports. A failed first run leaves no cache to reuse.
    with TemporaryDirectory(dir=DATA) as tmp, duckdb.connect(
        config={"extension_directory": str(DATA / "extensions"), "threads": 8,
                "temp_directory": tmp, "memory_limit": "12GiB"}
    ) as db:
        db.execute(f"INSTALL tpch; LOAD tpch; CALL dbgen(sf={scale})")
        export = Path(tmp) / "tables"
        for name, count in row_counts(scale).items():
            actual = db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            if actual != count:
                raise ValueError(f"dbgen: expected {count} {name} rows, got {actual}")
            print(f"Writing {name} ({count:,} rows)", flush=True)
            table = export / name
            table.mkdir(parents=True)
            for part in range(parts):
                start, end = part * count // parts, (part + 1) * count // parts
                # dbgen creates fresh, dense rowids. Split contiguous ranges so
                # each row occurs once, including the small dimension tables.
                db.execute(
                    f"COPY (SELECT * FROM {name} WHERE rowid >= {start} AND rowid < {end}) "
                    "TO $path (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 65536)",
                    {"path": str(table / f"part-{part}.parquet")},
                )
        export.rename(target)


def reference(target, scale, parts):
    # Reopen from scratch so the oracle can only query the exported Parquet.
    with duckdb.connect(config={"threads": 8}) as db:
        for name, expected in row_counts(scale).items():
            files = sorted((target / name).glob("*.parquet"))
            if len(files) != parts:
                raise ValueError(f"Expected {parts} files for {name} under {target}")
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
    parser = argparse.ArgumentParser()
    parser.add_argument("--sf", type=int, choices=[1, 10], default=1)
    scale = parser.parse_args().sf
    target = DATA / f"tpch-sf{scale}"
    parts = 4 if scale == 1 else 8
    output = DATA / ("tpch-answers.json" if scale == 1 else "tpch-sf10-answers.json")
    DATA.mkdir(exist_ok=True)
    if not target.exists():
        print(f"Generating TPC-H SF{scale} with DuckDB", duckdb.__version__, flush=True)
        generate(target, scale, parts)
    print(f"Checking SF{scale} table counts and computing DuckDB answers", flush=True)
    output.write_text(json.dumps(reference(target, scale, parts), indent=2) + "\n")
