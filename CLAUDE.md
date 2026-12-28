# CLAUDE.md

## 프로젝트
기상청 단기예보 신뢰도 분석 파이프라인. Claude Code의 작업 범위는 `service/`(예보 신뢰도 조회 화면)뿐이다.

## 작업 범위
- `service/` 밖의 파일은 수정하지 않는다. 필요하면 먼저 묻는다.
- `service/data/serving_reliability.csv`는 Databricks에서 만든 결과물이다. 읽기만 하고 수정하지 않는다.

## 구조
- `service/domain/`: 판단 규칙 같은 순수 파이썬. 파일 읽기, 네트워크, Streamlit을 import하지 않는다.
- `service/adapters/`: CSV 읽기, 기상청 API 호출 등 바깥과 연결하는 코드.
- `service/app.py`: Streamlit 화면. 계산 로직을 넣지 않고 domain과 adapters를 호출만 한다.

## 개발 방식 (TDD)
- 테스트는 사용자가 먼저 쓴다. Claude는 그 테스트를 통과시키는 코드를 쓴다.
- 기존 테스트를 삭제, 수정, skip하지 않는다. 테스트가 틀렸다고 판단되면 이유를 설명하고 묻는다.
- 테스트는 네트워크 없이 돌아야 한다. API 응답은 `service/tests/fixtures/`에 저장한 샘플을 쓴다.

## 보안
- API 키와 비밀번호는 `.env`에서만 읽는다. 코드, 테스트, 커밋 메시지, PR 본문에 키 값을 쓰지 않는다.
- `.env` 파일은 열거나 출력하지 않는다. 새 변수가 필요하면 이름만 `.env.example`에 추가한다.
- 사용자의 집 위치 같은 개인 정보는 코드에 쓰지 않는다. 설정값(`.env`)으로 받는다.

## Git과 PR
- main에 직접 커밋하지 않는다. 브랜치 이름은 `feat/`, `fix/`, `chore/`로 시작한다.
- 커밋 메시지는 `feat: 한국어 설명` 형식.
- PR 본문은 `## 변경 사항` / `## 확인 결과` / `## 남은 것` 세 칸. 확인 결과에는 실행한 명령과 결과(예: 테스트 12개 통과)를 적는다.

## 환경
- Windows, PowerShell. `python3` 대신 `py` 또는 `python`을 쓴다.