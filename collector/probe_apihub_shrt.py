import os
import urllib.error
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv()
URL = "https://apihub.kma.go.kr/api/typ01/cgi-bin/url/nph-dfs_shrt_grd?"


def probe(label, **kw):
    params = {"vars": "PCP", "disp": "0", "authKey": os.environ["KMA_APIHUB_KEY"], **kw}
    try:
        with urllib.request.urlopen(URL + urllib.parse.urlencode(params), timeout=60) as r:
            body = r.read().decode("utf-8", errors="replace")
        lines = body.splitlines()
        print(f"[{label}] OK bytes={len(body)} lines={len(lines)}")
        print(body[:400])
    except urllib.error.HTTPError as e:
        print(f"[{label}] HTTP {e.code}: {e.read().decode('utf-8', errors='replace')[:300]}")
    except Exception as e:
        print(f"[{label}] ERROR {type(e).__name__}: {str(e)[:300]}")
    print("-" * 60)


probe("A 1년 전 발표, 대상 시각 지정", tmfc="2025110105", tmef="2025110112")
probe("B 1년 전 발표, 대상 시각 생략", tmfc="2025110105")
probe("C 5년 전 발표, 대상 시각 지정", tmfc="2021120105", tmef="2021120112")


def probe_point(label, base_date, base_time="0500", nx="60", ny="127"):
    url = "https://apihub.kma.go.kr/api/typ02/openApi/VilageFcstInfoService_2.0/getVilageFcst?"
    params = {"pageNo": 1, "numOfRows": 1000, "dataType": "JSON",
              "base_date": base_date, "base_time": base_time, "nx": nx, "ny": ny,
              "authKey": os.environ["KMA_APIHUB_KEY"]}
    try:
        with urllib.request.urlopen(url + urllib.parse.urlencode(params), timeout=60) as r:
            body = r.read().decode("utf-8", errors="replace")
        print(f"[{label}] bytes={len(body)}")
        print(body[:400])
    except urllib.error.HTTPError as e:
        print(f"[{label}] HTTP {e.code}: {e.read().decode('utf-8', errors='replace')[:300]}")
    print("-" * 60)


probe_point("D 1년 전, 서울 격자", "20251101")
probe_point("E 5년 전, 서울 격자", "20211201")
