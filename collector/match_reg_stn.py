import csv

# 예보구역 중 C(도시)만: 이름 -> 구역코드
regs = {}
with open("docs/fct_shrt_reg.txt", encoding="utf-8") as f:
    for line in f:
        if line.startswith("#") or not line.strip():
            continue
        p = line.split()
        if len(p) >= 5 and p[3] == "C":
            regs[" ".join(p[4:])] = p[0]

with open("docs/asos_stations.csv", encoding="utf-8-sig") as f:
    stns = list(csv.DictReader(f))

rows, miss = [], []
for s in stns:
    name = s["stn_nm"]
    short = name[:-1] if name.endswith(("시", "군")) else name
    reg_id = regs.get(name) or regs.get(short)
    if reg_id and reg_id not in [r[0] for r in rows]:
        rows.append([reg_id, s["stn_nm"], s["stn_id"]])
    else:
        miss.append(s["stn_nm"])

with open("docs/reg_stn_map.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["reg_id", "name", "stn_id"])
    w.writerows(rows)

print("matched:", len(rows), "/", len(stns))
print("unmatched:", miss)
print("성남 구역:", regs.get("성남"))
