# forecast_dw (dbt)

[forecast-reliability-pipeline](../README.md)의 변환 계층. Airflow가 `raw` 스키마에 적재한
기상청 단기예보·ASOS 관측 원본을 `core`에서 정규화하고, `mart`에서 리드타임별 예보 신뢰도 지표를 계산한다.

```
raw  (Airflow 적재: raw.vilage_fcst, raw.asos_hourly)
 └─ core  정규화 · 3시간 창 (예보·관측)
     └─ mart  적중률 · 활동 단위 신뢰도
```

## 모델

| 층 | 이름 | grain |
|---|---|---|
| source | `raw.vilage_fcst`, `raw.asos_hourly` | API 응답 그대로 (`models/sources.yml`) |
| seed | `stations` | 관측소 4곳 (서울·인천·속초·이천) |
| seed | `activities` | 활동 5개 (3시간 3개 · 6시간 2개) |
| core | `core_forecast_hourly` | 관측소 × 발표 × 예보 대상 시각 |
| core | `core_forecast_3h` | 관측소 × 발표 × 3시간 창 |
| core | `core_obs_3h` | 관측소 × 3시간 창 |
| mart | `mart_hit_rate_by_lead` | 가정 × 기준 × 리드 구간 |
| mart | `mart_activity_reliability` | 가정 × 기준 × 활동 유형 × 리드 구간 |

- 발표·대상 시각을 KST(`timestamptz`)로 바꾸는 계산은 `core_forecast_hourly` 한 곳에만 둔다.
- 비 판정 기준(1mm·3mm)과 `1mm 미만` 가정(0mm·0.5mm)은 `mart`에서 교차 적용해 결과를 범위로 낸다.
- 스키마 이름은 `macros/generate_schema_name.sql` 규칙대로 `core`, `mart`를 그대로 쓴다.

## 테스트 (21개)

| 종류 | 개수 | 내용 |
|---|---|---|
| 기본 테스트 | 13 | `models/core/_core.yml` — `not_null`, `accepted_values`(PTY 0~4), `relationships`(관측소가 seed에 있는지) |
| SQL 테스트 | 8 | `tests/` — core·mart grain 중복, POP 범위 0~100, 혼동행렬 네 칸의 합 = 전체 건수 |

SQL 테스트는 위반한 행만 반환하고, 0행이면 통과한다.

## 실행

`~/.dbt/profiles.yml`에 `dw` 접속 정보(profile 이름 `forecast_dw`, host `localhost`, port `5433`, dbname `dw`, schema `core`)를 두고 실행한다.

```bash
pip install -r ../requirements-dev.txt
dbt seed      # stations · activities
dbt build     # 모델 + 테스트
dbt test      # 테스트만
dbt docs generate && dbt docs serve
```

`dbt build`는 모델 생성과 테스트를 함께 실행한다. `docker compose up -d`로 PostgreSQL(5433)이 떠 있어야 한다.
