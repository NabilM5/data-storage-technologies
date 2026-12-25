import argparse
import csv
import json
import math
import re
from collections import defaultdict
from datetime import date
from pathlib import Path
from statistics import median


def read_json(path):
    return json.loads(Path(path).read_text())


def reference_orders(snapshot_path):
    snapshot = read_json(snapshot_path)
    customers = snapshot["customers"]
    returned = next(row for row in customers if row["october_orders"])
    non_returned = next(row for row in customers if not row["october_orders"])
    another = next(row for row in customers if row["segment_id"] != returned["segment_id"]
                   and row["customer_id"] != non_returned["customer_id"])
    selected = {row["customer_id"]: row for row in (returned, non_returned, another)}
    orders = defaultdict(list)
    with open("data/orders.csv", newline="", encoding="utf-8-sig") as source:
        seen = set()
        for row in csv.DictReader(source):
            values = tuple(row.values())
            if values in seen:
                continue
            seen.add(values)
            customer_id = int(row["customer_id"])
            if customer_id in selected and row["status"] == "paid":
                orders[customer_id].append((row["order_date"], int(row["amount_rub"])))

    print("customer_id,segment,recency,frequency,monetary_rub,october_orders,october_revenue_rub,match")
    for key, published in sorted(selected.items()):
        training = [(day, amount) for day, amount in orders[key] if "2026-07-03" <= day < "2026-10-01"]
        month = [amount for day, amount in orders[key] if "2026-10-01" <= day < "2026-11-01"]
        recency = (date(2026, 10, 1) - date.fromisoformat(max(day for day, _ in training))).days
        expected = (recency, len(training), sum(amount for _, amount in training), len(month), sum(month))
        actual = tuple(published[field] for field in
                       ("recency", "frequency", "monetary", "october_orders", "october_revenue"))
        assert actual == expected, (key, actual, expected)
        print(*[key, published["segment_id"], *expected, "yes"], sep=",")


def memberships(snapshot):
    groups = defaultdict(list)
    for row in snapshot["customers"]:
        groups[row["segment_id"]].append(row["customer_id"])
    return {tuple(sorted(ids)): label for label, ids in groups.items()}


def compare(before_path, after_path, failed):
    before, after = read_json(before_path), read_json(after_path)
    assert before["snapshot"] and after["snapshot"]
    if failed:
        assert before == after, "Failed run changed published customers, model metrics, or scaling"
        print("Failure check passed: published snapshot and all rows are exactly equal.")
        return

    left_groups, right_groups = memberships(before), memberships(after)
    assert left_groups.keys() == right_groups.keys(), "Selected-model cluster membership changed"
    mapping = {right_groups[members]: left_groups[members] for members in left_groups}
    left, right = before["customers"], after["customers"]
    assert len(left) == len(right) == 4952
    assert len({row["customer_id"] for row in right}) == len(right)
    assert left == [row | {"segment_id": mapping[row["segment_id"]]} for row in right]
    base, repeat = before["snapshot"], after["snapshot"]
    assert (base["data_version"], base["model_version"]) == (repeat["data_version"], repeat["model_version"])
    for feature, values in base["scaling"].items():
        for key, value in values.items():
            assert math.isclose(value, repeat["scaling"][feature][key], rel_tol=1e-8, abs_tol=1e-8)
    for first, second in zip(before["models"], after["models"], strict=True):
        for key in ("k", "selected", "parameters"):
            assert first[key] == second[key]
        for key in ("sse", "silhouette"):
            assert math.isclose(first[key], second[key], rel_tol=1e-8, abs_tol=1e-8)
        assert sorted(row["customers"] for row in before["sizes"] if row["k"] == first["k"]) == sorted(
            row["customers"] for row in after["sizes"] if row["k"] == first["k"]
        )
    print(f"Repeat equivalent for 4952 customers. Segment mapping repeat -> original: {mapping}")
    print("Both models and scaling agree within relative and absolute tolerance 1e-8.")


def summarize_plans(path):
    text = Path(path).read_text()
    assert re.search(r"^\s*t\s*\|\s*\d+\s*$", text, re.MULTILINE), "Index changed the query answer"
    print("variant,repeat,execution_ms,median_ms,local_hit_blocks,local_read_blocks")
    for phase in ("before_index", "after_index"):
        runs = []
        for repeat in range(1, 4):
            block = re.split(r"\n(?:before_index|after_index)_", text.split(f"{phase}_{repeat}\n", 1)[1])[0]
            time_ms = float(re.search(r"Execution Time: ([\d.]+) ms", block)[1])
            buffer_line = re.search(r"Buffers: (.*)", block)
            local = re.search(r"local ((?:hit=\d+\s*|read=\d+\s*|dirtied=\d+\s*|written=\d+\s*)+)", buffer_line[1])
            counts = dict(re.findall(r"(\w+)=(\d+)", local[1])) if local else {}
            runs.append((time_ms, counts.get("hit", 0), counts.get("read", 0)))
        for index, (time_ms, hit, read) in enumerate(runs, 1):
            print(phase, index, time_ms, median(run[0] for run in runs), hit, read, sep=",")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("reference", "repeat", "failure", "plans"))
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    if args.action == "reference":
        reference_orders(*args.files)
    elif args.action == "plans":
        summarize_plans(*args.files)
    else:
        compare(*args.files, failed=args.action == "failure")
