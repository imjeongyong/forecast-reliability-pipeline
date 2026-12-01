import json
import os
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import Param, dag, task

SQL_DIR = Path(__file__).parent / "sql"
KST = ZoneInfo("Asia/Seoul")
START_DATE = date(2026, 11, 15)
STATIONS = ["108", "112", "90", "203"]
API_URL = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList"

@dag(
    dag_id="load_raw_asos",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries":2},
    tags=["raw", "asos"],
    params={
        "recollect_from": Param(None, type=["null", "string"], description="재수집 시작일 YYYYMMDD"),
        "recollect_to": Param(None, type=["null", "string"], description="재수집 종료일 YYYYMMDD"),
    },
)
def load_raw_asos():

    @task
    def ensure_tables():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="dw_postgres")
        hook.run((SQL_DIR / "create_raw.sql").read_text(encoding="utf-8"))
        print("raw 테이블 확인 완료")

    @task
    def collect_missing(params=None):
        import boto3

        bucket = os.environ["S3_BUCKET"]
        service_key = os.environ["KMA_SERVICE_KEY"]
        s3 = boto3.client("s3")

        yesterday = datetime.now(KST).date() - timedelta(days=1)
        start, end = params.get("recollect_from"), params.get("recollect_to")
        force = bool(start and end)

        done = set()
        if not force:
            paginator = s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix="manifest/asos_hourly/"):
                for obj in page.get("Contents", []):
                    m = json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read())
                    if m["succeeded"] == m["expected"]:
                        done.add(m["obs_date"])

        targets = []
        d = START_DATE
        while d <= yesterday:
            ymd = d.strftime("%Y%m%d")
            if (force and start <= ymd <= end) or (not force and ymd not in done):
                targets.append(ymd)
            d += timedelta(days=1)

        for ymd in targets:
            results = []
            for stn in STATIONS:
                r = {"stn_id": stn, "status": "fail", "rows": None, "raw_key": None, "error": None}
                try:
                    query = {
                        "serviceKey": service_key, "pageNo": 1, "numOfRows": 100, "dataType": "JSON",
                        "dataCd": "ASOS", "dateCd": "HR",
                        "startDt": ymd, "startHh": "00", "endDt": ymd, "endHh": "23",
                        "stnIds": stn,
                    }
                    url = API_URL + "?" + urllib.parse.urlencode(query)
                    with urllib.request.urlopen(url, timeout=10) as resp:
                        data = json.loads(resp.read().decode("utf-8"))

                    header = data["response"]["header"]
                    if header["resultCode"] != "00":
                        raise RuntimeError(f"API {header['resultCode']} {header['resultMsg']}")
                    items = data["response"]["body"]["items"]["item"]
                    if len(items) != 24:
                        raise RuntimeError(f"rows {len(items)} != 24")

                    raw_key = f"raw/asos_hourly/obs_date={ymd}/stn={stn}.json"
                    raw = {
                                "obs_date": ymd, "stn_id": stn,
                                "fetched_at": datetime.now(KST).isoformat(),
                                "total_count": data["response"]["body"]["totalCount"],
                                "items": items,
                            }
                    s3.put_object(Bucket=bucket, Key=raw_key, Body=json.dumps(raw, ensure_ascii=False).encode("utf-8"),
                                ContentType="application/json")
                    r.update(status="success", rows=len(items), raw_key=raw_key)
                except Exception as e:
                    r["error"] = str(e)[:500]
                results.append(r)

            manifest = {
                "obs_date": ymd,
                "expected": len(STATIONS),
                "succeeded": sum(1 for r in results if r["status"] == "success"),
                "results": results,
            }
            s3.put_object(Bucket=bucket, Key=f"manifest/asos_hourly/obs_date={ymd}.json",
                          Body=json.dumps(manifest, ensure_ascii=False).encode("utf-8"),
                          ContentType="application/json")
            print(f"{ymd}: {manifest['succeeded']}/{manifest['expected']}")

        print(f"수집 대상 {len(targets)}일 (강제 재수집 {force})")
        return len(targets)

    @task
    def find_pending(params=None):
        import boto3
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        start, end = params.get("recollect_from"), params.get("recollect_to")
        force = bool(start and end)

        hook = PostgresHook(postgres_conn_id="dw_postgres")
        rows = hook.get_records(
            "SELECT obs_date, stn_id FROM raw.asos_load_log WHERE status = 'loaded'"
        )
        loaded = {tuple(r) for r in rows}

        bucket = os.environ["S3_BUCKET"]
        s3 = boto3.client("s3")
        paginator = s3.get_paginator("list_objects_v2")

        pending = []
        for page in paginator.paginate(Bucket=bucket, Prefix="manifest/asos_hourly/"):
            for obj in page.get("Contents", []):
                m = json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read())

                if force and not (start <= m["obs_date"] <= end):
                    continue

                for r in m["results"]:
                    key = (m["obs_date"], r["stn_id"])
                    if not force and key in loaded:
                        continue
                    pending.append({
                        "obs_date": key[0], "stn_id": key[1],
                        "status": r["status"], "raw_key": r.get("raw_key"), "rows": r.get("rows"),
                    })

        print(f"이미 적재 {len(loaded)}건 / 적재 대상 {len(pending)}건 / 강제 {force}")
        return pending

    @task
    def load_files(pending):
        import boto3
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        LOG_SQL = """
            INSERT INTO raw.asos_load_log
                (obs_date, stn_id, s3_key, expected_rows, loaded_rows,
                status, error, fetched_at, loaded_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (obs_date, stn_id) DO UPDATE SET
                s3_key = EXCLUDED.s3_key,
                expected_rows = EXCLUDED.expected_rows,
                loaded_rows = EXCLUDED.loaded_rows,
                status = EXCLUDED.status,
                error = EXCLUDED.error,
                fetched_at = EXCLUDED.fetched_at,
                loaded_at = now()
        """

        bucket = os.environ["S3_BUCKET"]
        s3 = boto3.client("s3")
        conn = PostgresHook(postgres_conn_id="dw_postgres").get_conn()

        def write_log(p, loaded_rows, status, error=None, fetched_at=None):
            with conn.cursor() as cur:
                cur.execute(LOG_SQL, (p["obs_date"], p["stn_id"], p["raw_key"], p["rows"], loaded_rows, status, error, fetched_at))

        results = []
        for p in pending:
            try:
                if p["status"] != "success":
                    write_log(p, None, "source_missing")
                    conn.commit()
                    results.append("source_missing")
                    continue

                raw = json.loads(s3.get_object(Bucket=bucket, Key=p["raw_key"])["Body"].read())
                values = [
                    (i["stnId"], i.get("tm"), i.get("rn"), i.get("rnQcflg"), i.get("ta"), i.get("taQcflg"), p["raw_key"])
                    for i in raw["items"]
                ]

                with conn.cursor() as cur:
                    cur.execute("DELETE FROM raw.asos_hourly WHERE s3_key = %s", (p["raw_key"],))
                    cur.executemany(
                        "INSERT INTO raw.asos_hourly (stn_id, tm, rn, rn_qcflg, ta, ta_qcflg, s3_key)"
                        " VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        values,
                    )
                    cur.execute("SELECT count(*) FROM raw.asos_hourly WHERE s3_key = %s", (p["raw_key"],))
                    loaded = cur.fetchone()[0]

                if loaded == p["rows"]:
                    write_log(p, loaded, "loaded", fetched_at=raw.get("fetched_at"))
                    conn.commit()
                    results.append("loaded")
                else:
                    conn.rollback()
                    write_log(p, loaded, "count_mismatch", error=f"expected {p['rows']}, loaded {loaded}",
                              fetched_at=raw.get("fetched_at"))
                    conn.commit()
                    results.append("count_mismatch")

            except Exception as e:
                conn.rollback()
                write_log(p, None, "error", error=str(e)[:500])
                conn.commit()
                results.append("error")

        conn.close()
        summary = {s: results.count(s) for s in set(results)}
        print(f"처리 {len(results)}건: {summary}")
        return summary

    @task(retries=0)
    def report(summary):
        print(f"적재 결과: {summary}")
        bad = {k: v for k, v in summary.items() if k != "loaded"}
        if bad:
            raise RuntimeError(f"적재되지 않은 파일 {sum(bad.values())}건: {bad}")
        print("적재 정상")

    collected = collect_missing()
    pending = find_pending()
    ensure_tables() >> collected >> pending
    report(load_files(pending))

load_raw_asos()
