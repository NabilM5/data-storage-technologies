import csv
from pathlib import Path

source = Path("data/orders.csv")
with source.open(encoding="utf-8-sig", newline="") as file:
    reader = csv.reader(file)
    next(reader)
    changed = next(reader)
original = changed.copy()
changed[3] = str(int(changed[3]) + 1)

with Path("data/orders_conflict.csv").open("wb") as file:
    contents = source.read_bytes()
    file.write(contents)
    if not contents.endswith(b"\n"):
        file.write(b"\n")
    file.write((",".join(changed) + "\n").encode("utf-8"))

print(f"Original row: {original}")
print(f"Appended conflicting row: {changed}")
