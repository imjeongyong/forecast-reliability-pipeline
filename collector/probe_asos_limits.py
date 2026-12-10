import json
import os
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv()
URL = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList?"


def probe(label, start_dt, end_dt, num_rows, stn="108"):
    params = {
        "serviceKey": os.environ["KMA_SERVICE_KEY"],
        "pageNo": 1, "numOfRows": num_rows, "dataType": "JSON",
        "dataCd": "ASOS", "dateCd": "HR",
        "startDt": start_dt, "startHh": "00", "endDt": end_dt, "endHh": "23",
        "stnIds": stn,
    }
    try:
        with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=60) as r:
            body = r.read().decode("utf-8")
        data = json.loads(body)
        header = data["response"]["header"]
        b = data["response"].get("body", {})
        items = b.get("items", {}).get("item", []) if b else []
        print(f"[{label}] code={header['resultCode']} msg={header['resultMsg']} "
              f"total={b.get('totalCount')} got={len(items)}")
    except Exception as e:
        print(f"[{label}] ERROR {type(e).__name__}: {str(e)[:200]}")


probe("A 30일, 999행", "20261101", "20261130", 999)
probe("B 30일, 1000행", "20261101", "20261130", 1000)
probe("C 1년, 999행", "20250101", "20251231", 999)
probe("D 1년, 10000행", "20250101", "20251231", 10000)
