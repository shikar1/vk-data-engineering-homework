"""Transfer and shard the original HW3 input, then aggregate exactly the same pairs."""
import argparse
import csv
import io
import json
import os
import subprocess
import sys
import tempfile
from collections import Counter
from itertools import combinations
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

from mapreduce import parse_skills, table_bytes

BUCKET = "hh-lake"
SOURCE = "it_vacancies_2024.csv"
ROLE = "DevOps-инженер"
SHARDS = 4
S3_CONFIG = Config(s3={"addressing_style": "path"}, retries={"max_attempts": 4})


def client(endpoint):
    return boto3.client(
        "s3", endpoint_url=endpoint,
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1", config=S3_CONFIG,
    )


def peak():
    for name in ("/sys/fs/cgroup/memory.peak", "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        try:
            value = int(Path(name).read_text().strip())
            print(f"CGROUP_MEMORY_PEAK_BYTES={value} CGROUP_MEMORY_PEAK_MIB={value / 1048576:.2f}", flush=True)
            return
        except (FileNotFoundError, ValueError, PermissionError):
            pass
    print("CGROUP_MEMORY_PEAK_UNAVAILABLE", flush=True)


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception:
        s3.create_bucket(Bucket=BUCKET)


def copy_source(s3):
    old = client(os.environ.get("OLD_S3_ENDPOINT", "http://host.docker.internal:9000"))
    src = old.get_object(Bucket=BUCKET, Key=SOURCE)
    expected_size = src["ContentLength"]
    print(f"SOURCE_BYTES={expected_size}", flush=True)
    ensure_bucket(s3)
    # boto3 uses multipart uploads; data does not pass through local disk.
    s3.upload_fileobj(src["Body"], BUCKET, SOURCE,
                      Config=TransferConfig(multipart_threshold=64 * 1048576,
                                            multipart_chunksize=64 * 1048576,
                                            use_threads=False))
    actual = s3.head_object(Bucket=BUCKET, Key=SOURCE)["ContentLength"]
    if actual != expected_size:
        raise ValueError(f"Copy size mismatch: {actual} != {expected_size}")
    print(f"COPIED_BYTES={actual}", flush=True)


def split(s3):
    body = s3.get_object(Bucket=BUCKET, Key=SOURCE)["Body"]
    csv.field_size_limit(16 * 1024 * 1024)
    stream = io.TextIOWrapper(body, encoding="utf-8-sig", newline="")
    reader = csv.DictReader(stream)
    if not {"role", "key_skills"}.issubset(reader.fieldnames or []):
        raise ValueError(f"Missing input columns: {reader.fieldnames}")
    total = matched = 0
    with tempfile.TemporaryDirectory() as directory:
        paths = [Path(directory) / f"part-{i}.csv" for i in range(SHARDS)]
        files = [p.open("w", encoding="utf-8", newline="") for p in paths]
        try:
            writers = [csv.DictWriter(f, fieldnames=reader.fieldnames) for f in files]
            for writer in writers:
                writer.writeheader()
            for row in reader:
                total += 1
                if None in row or any(value is None for value in row.values()):
                    raise ValueError(f"Malformed CSV record: {total}")
                if (row["role"] or "").strip().casefold() == ROLE.casefold():
                    writers[matched % SHARDS].writerow(row)
                    matched += 1
                if total % 50000 == 0:
                    print(f"SPLIT_PROGRESS={total} MATCHED={matched}", flush=True)
        finally:
            for f in files:
                f.close()
        if (total, matched) != (229388, 5158):
            raise ValueError(f"Unexpected source counts: {total}, {matched}")
        for i, path in enumerate(paths):
            s3.upload_file(str(path), BUCKET, f"k8s/devops/part-{i}.csv")
            print(f"SHARD={i} BYTES={path.stat().st_size}", flush=True)
    print(f"SOURCE_TOTAL={total} SOURCE_MATCHED={matched}", flush=True)


def map_shard(s3, index):
    body = s3.get_object(Bucket=BUCKET, Key=f"k8s/devops/part-{index}.csv")["Body"]
    reader = csv.DictReader(io.TextIOWrapper(body, encoding="utf-8-sig", newline=""))
    counts = Counter()
    matched = empty = 0
    for row in reader:
        if (row["role"] or "").strip().casefold() != ROLE.casefold():
            raise ValueError("Shard has an unrelated role")
        matched += 1
        skills = parse_skills(row["key_skills"])
        empty += not skills
        counts.update(combinations(skills, 2))
    payload = {"matched": matched, "empty": empty,
               "pairs": [[a, b, count] for (a, b), count in sorted(counts.items())]}
    s3.put_object(Bucket=BUCKET, Key=f"k8s/devops/map-{index}.json",
                  Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    print(f"SHARD={index} MATCHED={matched} WITHOUT_SKILLS={empty} UNIQUE_PAIRS={len(counts)}", flush=True)


def reduce_shards(s3):
    counts = Counter()
    matched = empty = 0
    for index in range(SHARDS):
        payload = json.loads(s3.get_object(Bucket=BUCKET, Key=f"k8s/devops/map-{index}.json")["Body"].read())
        matched += payload["matched"]
        empty += payload["empty"]
        counts.update({(a, b): count for a, b, count in payload["pairs"]})
    if (matched, empty) != (5158, 1624):
        raise ValueError(f"Input mismatch: matched={matched}, empty={empty}")
    result = table_bytes(counts, 2)
    expected = Path("/app/reference-pairs.csv").read_bytes()
    if result != expected:
        raise ValueError("Aggregated pairs.csv differs from HW3 reference")
    s3.put_object(Bucket=BUCKET, Key="k8s/devops/pairs.csv", Body=result)
    print(f"VERIFIED_FULL_PAIRS=True MATCHED={matched} WITHOUT_SKILLS={empty} UNIQUE_PAIRS={len(counts)}", flush=True)
    for (a, b), count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]:
        print(f"TOP10 {a} + {b}: {count}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("copy", "split", "map", "reduce", "single"))
    parser.add_argument("--index", type=int, choices=range(SHARDS))
    args = parser.parse_args()
    s3 = client(os.environ.get("S3_ENDPOINT", "http://rustfs:9000"))
    if args.mode == "copy":
        copy_source(s3)
    elif args.mode == "split":
        split(s3)
    elif args.mode == "map":
        if args.index is None:
            if "JOB_COMPLETION_INDEX" not in os.environ:
                parser.error("map requires --index or JOB_COMPLETION_INDEX")
            args.index = int(os.environ["JOB_COMPLETION_INDEX"])
        map_shard(s3, args.index)
    elif args.mode == "reduce":
        reduce_shards(s3)
    else:
        # Reuse the exact program from HW3, including its S3 read-back checks.
        env = os.environ.copy()
        env["S3_ENDPOINT"] = env.get("S3_ENDPOINT", "http://rustfs:9000")
        result = subprocess.run([sys.executable, "-u", "/app/mapreduce.py", "--output-dir", "/tmp/output"], env=env)
        if result.returncode:
            raise SystemExit(result.returncode)
    peak()


if __name__ == "__main__":
    main()
