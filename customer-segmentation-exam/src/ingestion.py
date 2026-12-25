import csv
import hashlib
import io
from datetime import date, timedelta
from pathlib import Path

COLUMNS = ["order_id", "customer_id", "order_date", "amount_rub", "status"]
FIRST_DATE = date(2026, 7, 3)
LAST_DATE = date(2026, 10, 31)


def windows(as_of):
    anchor = date.fromisoformat(as_of)
    if anchor.isoformat() != as_of:
        raise ValueError("as_of must use YYYY-MM-DD")
    start, end = anchor - timedelta(days=90), anchor + timedelta(days=31)
    if start < FIRST_DATE or end > LAST_DATE + timedelta(days=1):
        raise ValueError("The requested 90-day and 31-day windows must fit the CSV coverage")
    return start.isoformat(), as_of, end.isoformat()


def read_source(path):
    contents = Path(path).read_bytes()
    reader = csv.reader(io.StringIO(contents.decode("utf-8-sig"), newline=""), strict=True)
    header = next(reader, [])
    return hashlib.sha256(contents).hexdigest(), header, list(reader)
