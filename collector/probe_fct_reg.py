import os
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/url/fct_shrt_reg.php?"
params = {"tmfc": "0", "disp": "0", "help": "1", "authKey": os.environ["KMA_APIHUB_KEY"]}
with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=120) as r:
    body = r.read().decode("euc-kr", errors="replace")

with open("docs/fct_shrt_reg.txt", "w", encoding="utf-8") as f:
    f.write(body)

lines = [l for l in body.splitlines() if l.strip() and not l.startswith("#")]
print("regions:", len(lines))
for l in body.splitlines():
    if l.startswith("#") or "서울" in l or "성남" in l:
        print(l)
