#!/usr/bin/env python3
"""Run the full SF10 comparison on one host. Keep every run separate."""

import hashlib
import json
import os
import platform
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
TABLES = DATA / "tpch-sf10"
ANSWERS = DATA / "tpch-sf10-answers.json"


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def environment(name, package, version):
    directory = DATA / name
    python = directory / "bin" / "python"
    if not python.exists():
        subprocess.run([sys.executable, "-m", "venv", directory], check=True)
    check = f"import importlib.metadata as m; print(m.version('{package}'))"
    installed = subprocess.run([python, "-c", check], text=True, capture_output=True)
    if installed.stdout.strip() != version:
        subprocess.run([python, "-m", "pip", "install", f"{package}=={version}"], check=True)
    return python


def cpu_name():
    if sys.platform == "darwin":
        return output("sysctl", "-n", "machdep.cpu.brand_string")
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.machine()


def fingerprint(files):
    digest = hashlib.sha256()
    for path in sorted(files):
        digest.update(str(path.relative_to(ROOT)).encode() + b"\0")
        with path.open("rb") as src:
            while block := src.read(1024 * 1024):
                digest.update(block)
    return digest.hexdigest()


def manifest(duckdb, spark):
    parquet = list(TABLES.glob("*/*.parquet"))
    return {
        "start_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "os": platform.platform(), "cpu": cpu_name(), "logical_cpus": os.cpu_count(),
        "ram_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "go": output("go", "version"), "gomaxprocs_per_process": 1,
        "python": output(spark, "-c", "import platform; print(platform.python_version())"),
        "duckdb": output(duckdb, "-c", "import duckdb; print(duckdb.__version__)"),
        "scale_factor": 10, "warmups": 1, "measured_runs": 3,
        "parquet_files": len(parquet), "parquet_bytes": sum(p.stat().st_size for p in parquet),
        "parquet_sha256": fingerprint(parquet),
        "sql_sha256": fingerprint((ROOT / "queries/tpch").glob("*.sql")),
    }


def run_queryfleet(worker, run):
    env = dict(os.environ, GOMAXPROCS="1", QUERYFLEET_BENCH_WORKER=str(worker),
               QUERYFLEET_BENCH_DATA=str(TABLES), QUERYFLEET_BENCH_ANSWERS=str(ANSWERS),
               QUERYFLEET_BENCH_CSV=str(run / "queryfleet.csv"))
    command = ["go", "test", "-count=1", "-timeout=2h", "-v", "-run",
               "^TestTPCHBenchmark$", "./tests/integration"]
    # Keep worker diagnostics alongside the CSV, including on failed runs.
    with (run / "queryfleet.log").open("w", buffering=1) as log, subprocess.Popen(
        command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    ) as proc:
        for line in proc.stdout:
            log.write(line)
            print(line, end="", flush=True)
        if proc.wait():
            raise subprocess.CalledProcessError(proc.returncode, command)


def main():
    os.chdir(ROOT)
    DATA.mkdir(exist_ok=True)
    # A macOS machine can have multiple JDKs. Prefer a Spark 3.5 compatible one.
    if sys.platform == "darwin" and not os.environ.get("JAVA_HOME"):
        os.environ["JAVA_HOME"] = output("/usr/libexec/java_home", "-v", "11")
    java = Path(os.environ["JAVA_HOME"]) / "bin/java" if "JAVA_HOME" in os.environ else "java"
    subprocess.run([java, "-version"], check=True)
    duckdb = environment("duckdb-env", "duckdb", "1.4.4")
    spark = environment("spark-env", "pyspark", "3.5.6")
    subprocess.run([duckdb, "scripts/tpch.py", "--sf", "10"], check=True)
    run = Path(mkdtemp(prefix="benchmark-sf10-", dir=DATA))
    print(f"Saving samples in {run}", flush=True)
    with TemporaryDirectory(prefix="queryfleet-bench-") as tmp:
        worker = Path(tmp) / "worker"
        subprocess.run(["go", "build", "-o", worker, "./cmd/worker"], check=True)
        (run / "run.json").write_text(json.dumps(manifest(duckdb, spark), indent=2) + "\n")
        # Finish Spark and release its JVM before starting the QueryFleet clusters.
        subprocess.run([spark, "scripts/bench_spark.py", TABLES, ANSWERS, run / "spark.csv"], check=True)
        run_queryfleet(worker, run)
    subprocess.run([sys.executable, "scripts/bench_report.py", run], check=True)


if __name__ == "__main__":
    main()
