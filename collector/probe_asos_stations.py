import csv
import json
import os
import time
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv()
URL = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList?"


def first_row(stn, day):
    params = {
        "serviceKey": os.environ["KMA_SERVICE_KEY"],
        "pageNo": 1, "numOfRows": 1, "dataType": "JSON",
        "dataCd": "ASOS", "dateCd": "HR",
        "startDt": day, "startHh": "00", "endDt": day, "endHh": "00",
        "stnIds": stn,
    }
    try:
        with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=30) as r:
            data = json.loads(r.read().decode("utf-8"))
        if data["response"]["header"]["resultCode"] != "00":
            return None
        return data["response"]["body"]["items"]["item"][0]
    except Exception:
        return None


rows = []
for stn in range(90, 300):
    start = first_row(stn, "20211201")
    end = first_row(stn, "20261130")
    if start and end:
        rows.append({"stn_id": str(stn), "stn_nm": end["stnNm"]})
        print(stn, end["stnNm"])
    time.sleep(0.1)

with open("docs/asos_stations.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=["stn_id", "stn_nm"])
    w.writeheader()
    w.writerows(rows)
print("stations:", len(rows))
