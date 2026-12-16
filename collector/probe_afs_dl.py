import os
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/url/fct_afs_dl.php?"
params = {
    "reg": "11B10101",       # 서울
    "tmfc1": "2025120100",   # 발표 시작
    "tmfc2": "2026113023",   # 발표 끝
    "disp": "0",
    "help": "1",             # 칸 설명 같이 받기
    "authKey": os.environ["KMA_APIHUB_KEY"],
}
for i in range(5):
    try:
        with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=120) as r:
            body = r.read().decode("euc-kr", errors="replace")
        lines = [l for l in body.splitlines() if l.strip() and not l.startswith("#")]
        print("rows:", len(lines))
        print("first:", lines[0])
        print("last:", lines[-1])
        break
    except Exception as e:
        print(f"  재시도 {i+1}/5: {e}")
        time.sleep(15)
