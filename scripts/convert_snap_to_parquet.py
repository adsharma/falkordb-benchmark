#!/usr/bin/env python3
# /// script
# requires-python = ">=3.9,<3.10"
# dependencies = [
#     "pandas",
#     "pyarrow",
#     "snap-stanford",  # SNAP.py wheels only exist for CPython <= 3.9
# ]
# ///
"""Convert the SNAP-format Pokec dataset to Parquet files for LadybugDB bulk import.

Source dataset: https://www.kaggle.com/datasets/wolfram77/graphs-snap-soc-pokec
(Stanford SNAP network soc-Pokec, the Slovakian social network, CC BY 4.0).

The dataset ships as MatrixMarket / plain text files where every per-attribute
file holds one value per line, ordered by user id (1-based):

    soc-Pokec.mtx                      edges, MatrixMarket coordinate pattern
    soc-Pokec_completion_percentage.mtx  completion percentage, MatrixMarket array
    soc-Pokec_gender.txt                 gender (0/1) per user
    soc-Pokec_age.txt                    age per user

This script:
  1. streams the edge MatrixMarket file, strips comments/header and keeps the
     induced subgraph on users 1..max_users,
  2. loads the edges with the `snap` library (SNAP.py) when available, exactly
     like the reference snippet, otherwise falls back to reading the cleaned
     edge list directly,
  3. joins the per-user attributes (completion_percentage, gender, age),
  4. writes {prefix}_users.parquet and {prefix}_rels.parquet consumable by
     LadybugDB `COPY User FROM ...` / `COPY Friend FROM ...`.

Example:
    uv run scripts/convert_snap_to_parquet.py --size medium

The SNAP.py binding (`snap-stanford`) only publishes wheels for CPython <= 3.9,
so `uv run` pins the environment to 3.9; if you run the script directly with a
newer interpreter it transparently falls back to streaming the edge list.

Sizes (vertices / edges per the benchmark spec):
    small:   10,000   users,      121,716 edges
    medium: 100,000   users,    1,768,515 edges
    large: 1,632,803  users,   30,622,564 edges
"""

import argparse
import sys
import tempfile
from pathlib import Path

import pandas as pd

# Reference SNAP.py graph-loading pattern (needs the real snap-stanford wheels;
# the `snap` stub on PyPI is empty, hence the graceful fallback below).
try:
    import snap  # noqa: F401
except ImportError:
    snap = None

SIZES = {
    "small": (10_000, 121_716),
    "medium": (100_000, 1_768_515),
    "large": (1_632_803, 30_622_564),
}

EDGE_FILE = "soc-Pokec.mtx"
ATTR_FILES = {
    "completion_percentage": "soc-Pokec_completion_percentage.mtx",
    "gender": "soc-Pokec_gender.txt",
    "age": "soc-Pokec_age.txt",
}

# script is <repo>/scripts/convert_snap_to_parquet.py
REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA_DIR = REPO_ROOT.parent  # the ".." next to the repo
DEFAULT_OUTPUT_PREFIX = REPO_ROOT / "lbug-data" / "pokec_medium"


def read_attribute_rows(data_dir: Path, max_users: int) -> dict[str, list[str]]:
    """Read one-value-per-line attribute files ordered by user id (1-based).

    MatrixMarket files start with '%' comments and a "N M" header line; plain
    text files contain one value per line. Missing values appear as "null".
    """
    attrs: dict[str, list[str]] = {}
    for name, filename in ATTR_FILES.items():
        values: list[str] = []
        with open(data_dir / filename, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                if filename.endswith(".mtx"):
                    if line.startswith("%"):
                        continue
                    # MatrixMarket header line, e.g. "1632803 1" / "1632803 1632803 30622564"
                    if len(line.split()) > 1:
                        continue
                if len(values) >= max_users:
                    break
                values.append(line)
        if len(values) < max_users:
            print(
                f"warning: {filename} has only {len(values)} rows, "
                f"padding to {max_users} with defaults",
                file=sys.stderr,
            )
            while len(values) < max_users:
                values.append("null")
        attrs[name] = values
    return attrs


def load_edges(clean_file: Path, max_users: int) -> tuple[list[int], list[int]]:
    """Load a cleaned 'src dst' edge list with snap (reference pattern), falling
    back to a plain read when the snap module is unavailable or a stub."""
    if snap is not None and hasattr(snap, "LoadEdgeList"):
        print(f"Loading edges with snap (SNAP.py) from {clean_file}")
        graph = snap.LoadEdgeList(snap.PNGraph, str(clean_file), 0, 1, " ")
        src_ids: list[int] = []
        dst_ids: list[int] = []
        for ei in graph.Edges():
            src_ids.append(ei.GetSrcNId())
            dst_ids.append(ei.GetDstNId())
        return src_ids, dst_ids

    print(f"snap unavailable, streaming edge list from {clean_file}")
    src_ids = []
    dst_ids = []
    with open(clean_file, "r", encoding="utf-8") as f:
        for line in f:
            a, b = line.split()
            src_ids.append(int(a))
            dst_ids.append(int(b))
    return src_ids, dst_ids


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Convert the SNAP-format Pokec dataset "
            "(https://www.kaggle.com/datasets/wolfram77/graphs-snap-soc-pokec) "
            "to parquet for LadybugDB bulk import."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"directory with the soc-Pokec_* files (default: {DEFAULT_DATA_DIR})",
    )
    parser.add_argument(
        "--size",
        choices=sorted(SIZES),
        default="medium",
        help="dataset size, maps to the vertex count (default: medium)",
    )
    parser.add_argument(
        "--max-users",
        type=int,
        default=None,
        help="explicit vertex limit (overrides --size)",
    )
    parser.add_argument(
        "--output-prefix",
        type=Path,
        default=DEFAULT_OUTPUT_PREFIX,
        help=(
            "output prefix; writes {prefix}_users.parquet and {prefix}_rels.parquet "
            f"(default: {DEFAULT_OUTPUT_PREFIX})"
        ),
    )
    args = parser.parse_args()

    max_users, expected_edges = SIZES[args.size]
    if args.max_users is not None:
        max_users = args.max_users
        expected_edges = None

    data_dir: Path = args.data_dir
    for filename in [EDGE_FILE, *ATTR_FILES.values()]:
        if not (data_dir / filename).exists():
            sys.exit(f"error: {data_dir / filename} not found")

    attrs = read_attribute_rows(data_dir, max_users)

    # Clean + filter the MatrixMarket edge file: drop '%' comments and the
    # "N M E" header, keep only edges whose endpoints are both <= max_users.
    filtered = 0
    with tempfile.TemporaryDirectory() as tmp:
        clean_file = Path(tmp) / "pokec_edges.txt"
        with open(data_dir / EDGE_FILE, "r", encoding="utf-8") as src, \
                open(clean_file, "w", encoding="utf-8") as dst:
            for line in src:
                if line.startswith("%"):
                    continue
                parts = line.split()
                if len(parts) < 2 or not (parts[0].isdigit() and parts[1].isdigit()):
                    continue  # MatrixMarket header line
                if int(parts[0]) <= max_users and int(parts[1]) <= max_users:
                    dst.write(f"{parts[0]} {parts[1]}\n")
                    filtered += 1

        print(f"Filtered {filtered} edges with both endpoints <= {max_users}")
        if expected_edges is not None and filtered != expected_edges:
            print(
                f"warning: expected {expected_edges} edges for size '{args.size}', "
                f"got {filtered}",
                file=sys.stderr,
            )

        src_ids, dst_ids = load_edges(clean_file, max_users)

    # Per-user attributes: user id i is row i (1-based) of each attribute file.
    ids = list(range(1, max_users + 1))
    completion = [
        0 if v == "null" else int(float(v))
        for v in attrs["completion_percentage"]
    ]
    gender = ["" if v == "null" else v for v in attrs["gender"]]
    age = [0 if v == "null" else int(float(v)) for v in attrs["age"]]

    users_df = pd.DataFrame(
        {
            "id": ids,
            "completion_percentage": completion,
            "gender": gender,
            "age": age,
        }
    )
    users_df["id"] = users_df["id"].astype("int64")
    users_df["completion_percentage"] = users_df["completion_percentage"].astype("int64")
    users_df["age"] = users_df["age"].astype("int64")

    rels_df = pd.DataFrame({"src_id": src_ids, "dst_id": dst_ids})
    rels_df["src_id"] = rels_df["src_id"].astype("int64")
    rels_df["dst_id"] = rels_df["dst_id"].astype("int64")

    args.output_prefix.parent.mkdir(parents=True, exist_ok=True)
    users_parquet = f"{args.output_prefix}_users.parquet"
    rels_parquet = f"{args.output_prefix}_rels.parquet"

    users_df.to_parquet(users_parquet, engine="pyarrow")
    rels_df.to_parquet(rels_parquet, engine="pyarrow")

    print(f"Wrote {len(users_df)} users to {users_parquet}")
    print(f"Wrote {len(rels_df)} relationships to {rels_parquet}")


if __name__ == "__main__":
    main()
