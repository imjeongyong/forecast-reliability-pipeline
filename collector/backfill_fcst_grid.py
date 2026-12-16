import csv
import gzip
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/cgi-bin/url/nph-dfs_shrt_grd?"
KEY = os.environ["KMA_APIHUB_KEY"]
OUT = "data/fcst_grid"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 10  # 이번 실행에서 새로 받을 최대 개수


def fetch(tmfc, tmef, var, tries=5):
    params = {"tmfc": tmfc, "tmef": tmef, "vars": var, "disp": "0", "authKey": KEY}
    for i in range(tries):
        try:
            with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=120) as r:
                body = r.read()
            n = len(re.findall(rb"-?\d+\.\d+", body))
            if n == 149 * 253:
                return body
            print(f"  값 개수 이상({n}), 재시도")
        except Exception as e:
            print(f"  재시도 {i+1}/{tries}: {e}")
        time.sleep(15)
    raise RuntimeError(f"{tmfc} {tmef} {var} 실패")

start = time.time()
done = 0
with open("docs/fcst_manifest.csv") as f:
    for row in csv.DictReader(f):
        tmfc, tmef, var = row["tmfc"], row["tmef"], row["var"]
        path = f"{OUT}/var={var}/tmfc={tmfc}/{tmef}.txt.gz"
        if os.path.exists(path):
            continue
        os.makedirs(os.path.dirname(path), exist_ok=True)
        body = fetch(tmfc, tmef, var)
        with gzip.open(path + ".tmp", "wb") as g:
            g.write(body)
        os.replace(path + ".tmp", path)
        done += 1
        print(f"[{done}] {var} {tmfc} -> {tmef}  {len(body):,} bytes")
        if done >= LIMIT:
            break

print("new files:", done)
elapsed = time.time() - start
print(f"elapsed: {elapsed:.0f}s, avg: {elapsed / max(done, 1):.1f}s/file")
