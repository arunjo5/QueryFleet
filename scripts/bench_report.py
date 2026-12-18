"""Rebuild the SF10 table and scaling chart from verified, per-run timings."""

import argparse
import csv
import math
from pathlib import Path
from statistics import median

QUERIES = ("q1", "q3", "q5", "q6", "q10", "q12", "q14")
WORKERS = (1, 2, 4, 8)
CONFIGS = [("queryfleet", w) for w in WORKERS] + [("spark", 8)]


def medians(directory):
    samples = {}
    counts = {}
    for engine in ("queryfleet", "spark"):
        with (directory / f"{engine}.csv").open(newline="") as src:
            for row in csv.DictReader(src):
                config = engine, int(row["parallelism"])
                query, sample = row["query"], int(row["sample"])
                key = config, query, sample
                if (row["engine"] != engine or config not in CONFIGS or query not in QUERIES
                        or sample not in range(4) or key in samples):
                    raise ValueError(f"unexpected or duplicate sample {key}")
                ns, rows = int(row["elapsed_ns"]), int(row["rows"])
                if ns <= 0 or rows <= 0 or counts.setdefault(query, rows) != rows:
                    raise ValueError(f"invalid time or inconsistent row count for {key}")
                samples[key] = ns
    values = {}
    for query in QUERIES:
        times = []
        for config in CONFIGS:
            if any((config, query, i) not in samples for i in range(4)):
                raise ValueError(f"incomplete samples for {config} {query}")
            times.append(median(samples[config, query, i] for i in (1, 2, 3)))
        values[query.upper()] = times
    # Sum medians before rounding. This is not a separate suite timing.
    values["Total"] = [sum(column) for column in zip(*values.values())]
    return values


def table(values):
    lines = [
        "| Query | 1 worker | 2 workers | 4 workers | 8 workers | Spark local[8] | 1→8 speedup |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for name, times in values.items():
        seconds = " | ".join(f"{ns / 1e9:.3f}" for ns in times)
        lines.append(f"| {name} | {seconds} | {times[0] / times[3]:.2f}× |")
    return "\n".join(lines)


def scaling_chart(values):
    curves = {q: [t[0] / ns for ns in t[:4]] for q, t in values.items()}
    top = max(2, math.ceil(max(map(max, curves.values()))))
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1080 550" role="img" aria-labelledby="title desc">',
        '<title id="title">QueryFleet scaling at SF10</title>',
        '<desc id="desc">Each chart shows speedup relative to one worker. Total uses the sum of median runtimes.</desc>',
        '<rect width="1080" height="550" fill="#f6f8fb" rx="16"/>',
        '<g font-family="system-ui, sans-serif" fill="#152c43">',
        '<text x="32" y="44" font-size="28" font-weight="700">QueryFleet scaling at SF10</text>',
        '<text x="32" y="75" font-size="17">Speedup relative to one worker · Each step doubles the worker count</text>',
        '<text x="1046" y="75" font-size="16" text-anchor="end" fill="#50627a">Dashed line = 1×</text>',
    ]
    for i, (label, speedup) in enumerate(curves.items()):
        color = "#2752ad" if label == "Total" else "#006d64"
        svg.extend([
            f'<g transform="translate({24 + i % 4 * 260} {100 + i // 4 * 219})">',
            '<rect width="250" height="207" rx="12" fill="white" stroke="#dce4ed"/>',
            f'<text x="16" y="31" font-size="20" font-weight="650">{label}</text>',
            f'<text x="234" y="31" font-size="16" text-anchor="end" fill="{color}">{speedup[-1]:.2f}× at 8 workers</text>',
        ])
        for tick in sorted({0, 1, round(top / 2), top}):
            y = 165 - 110 * tick / top
            style = 'stroke="#8698ac" stroke-dasharray="4 4"' if tick == 1 else 'stroke="#dee6ed"'
            svg.append(f'<path d="M45 {y:.2f}h182" {style}/>')
            svg.append(f'<text x="35" y="{y+5:.2f}" font-size="14" text-anchor="end" fill="#50627a">{tick}×</text>')
        points = [(46 + j * 60, 165 - 110 * v / top) for j, v in enumerate(speedup)]
        coords = " ".join(f"{x},{y:.2f}" for x, y in points)
        svg.append(f'<polyline points="{coords}" stroke="{color}" stroke-width="3" fill="none"/>')
        for width, (x, y), ratio in zip(WORKERS, points, speedup):
            unit = "worker" if width == 1 else "workers"
            svg.append(f'<circle cx="{x}" cy="{y:.2f}" r="4.5" fill="{color}"><title>{width} {unit}, {ratio:.2f}×</title></circle>')
            svg.append(f'<text x="{x}" y="191" text-anchor="middle" font-size="15">{width}</text>')
        svg.append('</g>')
    svg.append('</g></svg>')
    return "\n".join(svg) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    directory = parser.parse_args().directory
    values = medians(directory)
    (directory / "scaling.svg").write_text(scaling_chart(values))
    print(table(values))
