import json
import os
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv()

params = {
    "serviceKey": os.environ["KMA_SERVICE_KEY"],
    "pageNo": 1,
    "numOfRows": 100,
    "dataType": "JSON",
    "dataCd": "ASOS",
    "dateCd": "HR",
    "startDt": "20261120",
    "startHh": "00",
    "endDt": "20261123",
    "endHh": "23",
    "stnIds": "108",
}
url = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList?" + urllib.parse.urlencode(params)

with urllib.request.urlopen(url, timeout=10) as r:
    body = r.read().decode("utf-8")

data = json.loads(body)
print(data["response"]["header"])
print("totalCount:", data["response"]["body"]["totalCount"])

items = data["response"]["body"]["items"]["item"]
print(json.dumps(items[0], ensure_ascii=False, indent=2))

print("강수 기록이 있는 시각:")
for i in items:
    if i.get("rn") not in (None, ""):
        print(i["tm"], "rn=", repr(i["rn"]), "rnQcflg =", repr(i.get("rnQflg")))
