#!/usr/bin/env python3
"""Convert Cypher CREATE statements to Parquet for LadybugDB bulk import."""

import re
import sys
import polars as pl

def parse_user_create(line: str) -> tuple | None:
    """Parse CREATE (:User {id: X, completion_percentage: Y, gender: "Z", age: W});"""
    pattern = r'CREATE \(\:User \{id\: (\d+), completion_percentage\: (\d+), gender\: "([^"]+)", age\: (\d+)\}\);'
    match = re.match(pattern, line)
    if match:
        return match.groups()
    return None

def parse_friend_create(line: str) -> tuple | None:
    """Parse MATCH (n:User {id: X}), (m:User {id: Y}) CREATE (n)-[e: Friend]->(m);"""
    pattern = r'MATCH \(n\:User \{id\: (\d+)\}\), \(m\:User \{id\: (\d+)\}\) CREATE \(n\)-\[e\: Friend\]->\(m\);'
    match = re.match(pattern, line)
    if match:
        return match.groups()
    return None

def main():
    if len(sys.argv) != 3:
        print(f"Usage: {sys.argv[0]} <input.cypher> <output.parquet>")
        sys.exit(1)

    input_file = sys.argv[1]
    output_prefix = sys.argv[2]

    users_data: list[dict] = []
    rels_data: list[dict] = []

    user_count = 0
    rel_count = 0

    with open(input_file, 'r') as f:
        for line in f:
            line = line.strip()
            if not line or line == ';':
                continue

            if user_data := parse_user_create(line):
                id_, completion, gender, age = user_data
                users_data.append({
                    "id": int(id_),
                    "completion_percentage": int(completion),
                    "gender": gender,
                    "age": int(age)
                })
                user_count += 1
                if user_count % 10000 == 0:
                    print(f"Parsed {user_count} users")
            elif rel_data := parse_friend_create(line):
                src, dst = rel_data
                rels_data.append({
                    "src_id": int(src),
                    "dst_id": int(dst)
                })
                rel_count += 1
                if rel_count % 10000 == 0:
                    print(f"Parsed {rel_count} relationships")

    print(f"Total: {user_count} users, {rel_count} relationships")

    # Write Parquet files
    if users_data:
        users_df = pl.DataFrame(users_data)
        users_parquet = f"{output_prefix}_users.parquet"
        users_df.write_parquet(users_parquet)
        print(f"Wrote {len(users_data)} users to {users_parquet}")

    if rels_data:
        rels_df = pl.DataFrame(rels_data)
        rels_parquet = f"{output_prefix}_rels.parquet"
        rels_df.write_parquet(rels_parquet)
        print(f"Wrote {len(rels_data)} relationships to {rels_parquet}")

if __name__ == "__main__":
    main()
