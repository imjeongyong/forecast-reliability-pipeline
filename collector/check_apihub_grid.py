import os
import re
import urllib.parse
import urllib.request
import time

from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/cgi-bin/url/nph-dfs_shrt_grd?"
NX, NY = 149, 253


def grid(tmfc, tmef, var="PCP"):
    params = {"tmfc": tmfc, "tmef": tmef, "vars": var, "disp": "0",
              "authKey": os.environ["KMA_APIHUB_KEY"]}
    with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=120) as r:
        body = r.read().decode("utf-8", errors="replace")
    vals = [float(v) for v in re.findall(r"-?\d+\.\d+", body)]
    return vals

def grid_retry(tmfc, tmef, var, tries=5):
    for i in range(tries):
        try:
            return grid(tmfc, tmef, var)
        except Exception as e:
            print(f"  재시도 {i+1}/{tries}: {e}")
            time.sleep(15)
    raise RuntimeError(f"{tmfc} {tmef} {var} 5번 모두 실패")

def show(label, vals, x=60, y=127):
    print(f"[{label}] 값 개수={len(vals)} (기대 {NX * NY})")
    bottom_first = vals[(y - 1) * NX + (x - 1)]
    top_first = vals[(NY - y) * NX + (x - 1)]
    print(f"  아래부터 센 경우 (60,127) = {bottom_first}")
    print(f"  위부터 센 경우   (60,127) = {top_first}")
    print(f"  0보다 큰 칸 수 = {sum(1 for v in vals if v > 0)}, 서로 다른 값 = {sorted(set(vals))[:15]}")


vals = grid_retry("2025112817", "2025120118", "POP")
print("values:", len(vals), "distinct:", sorted(set(vals)))
for x, y in [(54, 125), (60, 127), (69, 120), (87, 142)]:
    bottom = vals[(y - 1) * NX + (x - 1)]
    top = vals[(NY - y) * NX + (x - 1)]
    print(f"{x}/{y}  아래부터={bottom}  위부터={top}")
