import calendar
import csv
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()
URL = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList?"
KEY = os.environ["KMA_SERVICE_KEY"]
MONTHS = ["202512"] + [f"2026{m:02d}" for m in range(1, 12)]
OUT = "data/asos_hourly"


def fetch(stn, ym, tries=5):
    last = calendar.monthrange(int(ym[:4]), int(ym[4:]))[1]
    params = {
        "serviceKey": KEY, "pageNo": 1, "numOfRows": 999, "dataType": "JSON",
        "dataCd": "ASOS", "dateCd": "HR", "stnIds": stn,
        "startDt": f"{ym}01", "startHh": "00", "endDt": f"{ym}{last}", "endHh": "23",
    }
    for i in range(tries):
        try:
            with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=60) as r:
                body = r.read()
            data = json.loads(body.decode("utf-8"))
            if data["response"]["header"]["resultCode"] != "00":
                raise RuntimeError(data["response"]["header"])
            b = data["response"]["body"]
            n = len(b["items"]["item"])
            if n == b["totalCount"]:
                return body, n
            print(f"  행 수 불일치 {n} != {b['totalCount']}")
        except Exception as e:
            print(f"  재시도 {i+1}/{tries}: {e}")
        time.sleep(5)
    raise RuntimeError(f"{stn} {ym} 실패")


with open("docs/reg_stn_map.csv", encoding="utf-8") as f:
    stns = [row["stn_id"] for row in csv.DictReader(f)]

start = time.time()
done = 0
for stn in stns:
    for ym in MONTHS:
        path = f"{OUT}/stn={stn}/{ym}.json.gz"
        if os.path.exists(path):
            continue
        os.makedirs(os.path.dirname(path), exist_ok=True)
        body, n = fetch(stn, ym)
        with gzip.open(path + ".tmp", "wb") as g:
            g.write(body)
        os.replace(path + ".tmp", path)
        done += 1
        print(f"[{done}] stn={stn} {ym}  {n} rows")
        time.sleep(0.1)

print("new files:", done, f"elapsed: {time.time() - start:.0f}s")
