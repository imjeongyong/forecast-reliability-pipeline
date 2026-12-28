"""PreToolUse 훅: 터미널 명령으로 .env를 읽으려 하면 막는다."""
import json
import re
import sys

sys.stdin.reconfigure(encoding="utf-8")
sys.stderr.reconfigure(encoding="utf-8")

data = json.load(sys.stdin)
command = data.get("tool_input", {}).get("command", "")

# ".env" 바로 뒤에 글자나 점이 없을 때만 막는다 (.env.example, .venv는 통과)
if re.search(r"\.env(?![\w.])", command):
    print(".env는 명령어로도 읽을 수 없습니다. 변수 이름은 .env.example을 보세요.", file=sys.stderr)
    sys.exit(2)

sys.exit(0)
