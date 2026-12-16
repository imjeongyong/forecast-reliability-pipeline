import csv
from datetime import date, datetime, timedelta

START = date(2025, 12, 1)
END = date(2026, 11, 30)
HOURS = range(10, 19)  # 낮 10~18시
VARS = ["PTY", "POP"]

def issues(d):
    # 판단 회차: 3·2·1일 전 17시 + 당일 05시
    base = datetime(d.year, d.month, d.day)
    return [base + timedelta(hours=17) - timedelta(days=k) for k in (3, 2, 1)] + [base + timedelta(hours=5)]

rows = []
d = START
while d <= END:
    for tmfc in issues(d):
        for h in HOURS:
            tmef = datetime(d.year, d.month, d.day, h)
            for var in VARS:
                rows.append([tmfc.strftime("%Y%m%d%H"), tmef.strftime("%Y%m%d%H"), var])
    d += timedelta(days=1)

with open("docs/fcst_manifest.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["tmfc", "tmef", "var"])
    w.writerows(rows)

print("calls:", len(rows))
print("first:", rows[0])
print("last:", rows[-1])
