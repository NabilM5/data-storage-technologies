from collections import defaultdict
from datetime import date

from src.ingestion import COLUMNS, FIRST_DATE, LAST_DATE

RULES = (
    "header", "empty_source", "required_fields", "order_id", "customer_id",
    "amount_rub", "order_date", "status", "conflicting_order_id", "ods_unique_order_id",
)


def positive_integer(value):
    if not value.isascii() or not value.isdecimal():
        return None
    digits = value.lstrip("0")
    if not digits or len(digits) > 19:
        return None
    number = int(digits)
    return number if 0 < number <= 2**63 - 1 else None


def validate_orders(header, rows):
    checks = dict.fromkeys(RULES, 0)
    checks["header"] = int(header != COLUMNS)
    checks["empty_source"] = int(not rows)
    versions = defaultdict(set)
    cleaned = []
    duplicates = 0
    if checks["header"]:
        return cleaned, checks, duplicates, []
    for row in rows:
        if len(row) != len(COLUMNS) or any(not field.strip() for field in row):
            checks["required_fields"] += 1
            continue
        order_id, customer_id, amount = (positive_integer(row[i]) for i in (0, 1, 3))
        try:
            day = date.fromisoformat(row[2])
            valid_date = day.isoformat() == row[2] and FIRST_DATE <= day <= LAST_DATE
        except ValueError:
            valid_date = False
        valid_status = row[4] in {"paid", "cancelled"}
        checks["order_id"] += order_id is None
        checks["customer_id"] += customer_id is None
        checks["amount_rub"] += amount is None
        checks["order_date"] += not valid_date
        checks["status"] += not valid_status

        if order_id is not None:
            if tuple(row) in versions[order_id]:
                duplicates += 1
                continue
            versions[order_id].add(tuple(row))
        if None not in (order_id, customer_id, amount) and valid_date and valid_status:
            cleaned.append((order_id, customer_id, row[2], amount, row[4]))

    conflicts = sorted(key for key, records in versions.items() if len(records) > 1)
    checks["conflicting_order_id"] = len(conflicts)
    checks["ods_unique_order_id"] = len(cleaned) - len({row[0] for row in cleaned})
    return cleaned, checks, duplicates, [(key, sorted(versions[key])) for key in conflicts[:10]]


def require_pass(checks):
    failures = {name: count for name, count in checks.items() if count}
    if failures:
        raise ValueError(f"Data quality gate failed: {failures}")
