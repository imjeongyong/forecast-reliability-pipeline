import csv
import gzip
import os
import time
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/url/fct_afs_dl.php?"
KEY = os.environ["KMA_APIHUB_KEY"]
TMFC1, TMFC2 = "2025120100", "2026113023"
OUT = "data/fcst_land"
EXTRA = ["11B20605"]  # 성남 (관측소 짝은 따로 정함)


def fetch(reg, tries=5):
    params = {"reg": reg, "tmfc1": TMFC1, "tmfc2": TMFC2, "disp": "0", "help": "1", "authKey": KEY}
    for i in range(tries):
        try:
            with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=120) as r:
                body = r.read()
            if b"#7777END" in body:
                return body
            print("  끝 표시 없음, 재시도")
        except Exception as e:
            print(f"  재시도 {i+1}/{tries}: {e}")
        time.sleep(15)
    raise RuntimeError(f"{reg} 실패")


with open("docs/reg_stn_map.csv", encoding="utf-8") as f:
    regs = [row["reg_id"] for row in csv.DictReader(f)] + EXTRA

start = time.time()
done = 0
for reg in regs:
    path = f"{OUT}/reg={reg}/{TMFC1}_{TMFC2}.txt.gz"
    if os.path.exists(path):
        continue
    os.makedirs(os.path.dirname(path), exist_ok=True)
    body = fetch(reg)
    with gzip.open(path + ".tmp", "wb") as g:
        g.write(body)
    os.replace(path + ".tmp", path)
    done += 1
    rows = sum(1 for l in body.splitlines() if l.strip() and not l.startswith(b"#"))
    print(f"[{done}] {reg}  {rows:,} rows")

print("new files:", done, f"elapsed: {time.time() - start:.0f}s")
