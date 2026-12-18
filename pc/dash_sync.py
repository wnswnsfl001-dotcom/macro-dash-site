"""대시보드 동기화 (구글 Apps Script 웹앱으로 보내기).

- 매크로를 멈추지 않음: 보내기는 뒤에서(스레드) 하고, 실패하면 조용히 나중에 다시 보냄.
- 상태(status)는 바뀌었을 때 + 5분마다만 보냄 (불필요한 전송 줄이기).
- 실패 로그(error)는 실패했을 때만 부르면 됨.

설정 (위에 있는 것이 우선):
    1. 환경 변수 LM_DASH_URL, LM_DASH_KEY
    2. dash_config.json (이 파일 옆, 실행 파일 옆, 또는 현재 폴더)
       {"url": "https://script.google.com/macros/s/.../exec", "key": "API_KEY", "pc": "작업장07", "pc_no": 7}
    3. dash_defaults.py (bot/ 안, .py라서 배포에 같이 묶임): URL = "...", KEY = "..."
    PC 이름·번호는 매크로가 dash.set_pc("작업장07", 7) 로 정해 주면 PC마다 설정 파일이 필요 없음.
    (아무것도 없으면 PC 이름 = 컴퓨터 이름, 번호 = 자동)

매크로에서 쓰기:
    import dash_sync as dash
    dash.status("1-1", group=1, status="사냥", character="기사01", location="용계 6층", diamonds=1234, version=VER)
    dash.status("1-1", group=1, account="계정A")    # 계정 이름 (모르면 생략 → 시트 '계정' 탭에 적기)
    dash.status("1-1", group=1, status="무접속")      # 무접속이면 보고가 끊겨도 '응답없음'으로 안 봄
    dash.status("1-1", group=1, weight=72, deaths=1)   # 무게 %, 오늘 사망 횟수 (사망은 안 보내도 '사망' 상태로 바뀔 때 자동으로 셈)
    dash.set_pc("작업장07", 7)                         # 시작할 때 한 번 (PC 이름, 대시보드 번호)
    dash.error("1-1", group=1, stage="층 이동", message="6층 도착 실패", detail=traceback.format_exc())
    dash.progress("MAPLESS 6/6 성공")
    dash.todo("거래소에도 튕김 복구 넣기", priority="높음")

명령줄 (Claude 세션이나 사람이 기록할 때):
    python dash_sync.py 진행 "MAPLESS 판정 완료"
    python dash_sync.py 할일 "신녀 복구" 높음
    python dash_sync.py 시험          # 연결 확인 (시험용 상태 1건 보냄)
"""
import atexit
import json
import os
import socket
import sys
import threading
import time
import urllib.request
from collections import deque

HEARTBEAT_SEC = 600      # 보고가 없어도 매크로가 살아 있으면 이 간격마다 '살아 있음'을 자동으로 보냄 (10분)
BATCH_DELAY_SEC = 3      # 이 시간 동안 모인 것을 한 번에 보냄
RETRY_SEC = 60           # 보내기 실패 후 다시 시도까지
MAX_QUEUE = 500          # 못 보낸 것이 이보다 많으면 오래된 것부터 버림
TIMEOUT_SEC = 20

_here = os.path.dirname(os.path.abspath(__file__))
_lock = threading.Lock()
_queue = deque()
_wake = threading.Event()
_last_status = {}        # inst -> (보낸 내용, 보낸 시각)
_worker = None
_inflight = 0            # 지금 보내는 중인 개수
_cfg = None


_pc_override = {}


def _read_json_config():
    dirs = [_here, os.path.dirname(os.path.abspath(sys.executable)), os.getcwd()]
    for d in dict.fromkeys(dirs):
        try:
            with open(os.path.join(d, "dash_config.json"), encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            continue
    return {}


def _defaults():
    try:
        try:
            from . import dash_defaults as m  # bot 패키지 안에서 불릴 때
        except ImportError:
            import dash_defaults as m
        return {"url": getattr(m, "URL", ""), "key": getattr(m, "KEY", "")}
    except Exception:
        return {}


def _config():
    global _cfg
    if _cfg is None:
        cfg = _read_json_config()
        dflt = _defaults()
        cfg["url"] = os.environ.get("LM_DASH_URL") or cfg.get("url") or dflt.get("url", "")
        cfg["key"] = os.environ.get("LM_DASH_KEY") or cfg.get("key") or dflt.get("key", "")
        cfg["pc"] = str(_pc_override.get("pc") or cfg.get("pc") or socket.gethostname())
        cfg["pc_no"] = _pc_override.get("pc_no", cfg.get("pc_no"))
        _cfg = cfg
    return _cfg


def set_pc(pc=None, pc_no=None):
    """PC 이름과 대시보드 번호를 코드에서 정함 (dash_config.json보다 우선). 시작할 때 한 번."""
    global _cfg
    if pc:
        _pc_override["pc"] = str(pc)
    if pc_no not in (None, ""):
        _pc_override["pc_no"] = pc_no
    _cfg = None


def enabled():
    c = _config()
    return bool(c["url"] and c["key"])


def _push(item):
    if not enabled():
        return
    with _lock:
        _queue.append(item)
        while len(_queue) > MAX_QUEUE:
            _queue.popleft()
    _start()
    _wake.set()


def _start():
    global _worker
    if _worker is None or not _worker.is_alive():
        _worker = threading.Thread(target=_run, name="dash_sync", daemon=True)
        _worker.start()


def _send(items):
    c = _config()
    body = json.dumps({"key": c["key"], "items": items}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(c["url"], data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as r:
        res = json.loads(r.read().decode("utf-8", "replace") or "{}")
    if not res.get("ok"):
        raise RuntimeError(res.get("err", "unknown"))
    return res


def _heartbeat():
    """상태 보고가 한동안 없어도, 매크로가 살아 있으면 10분마다 '살아 있음'을 보냄 (응답없음 방지)."""
    now = time.time()
    beats = []
    with _lock:
        for slot, (fields, sent_at) in list(_last_status.items()):
            if now - sent_at >= HEARTBEAT_SEC:
                _last_status[slot] = (fields, now)
                beats.append(slot)
    for group, inst in beats:
        _push({"type": "status", **_who(inst, group)})


def _run():
    global _inflight
    while True:
        if not _wake.wait(timeout=60):
            _heartbeat()
            continue
        time.sleep(BATCH_DELAY_SEC)
        _wake.clear()
        while True:
            with _lock:
                batch = [_queue.popleft() for _ in range(min(50, len(_queue)))]
                _inflight = len(batch)
            if not batch:
                break
            try:
                _send(batch)
            except Exception as e:  # 네트워크·구글 오류: 되돌려 놓고 나중에 다시
                if str(e) == "bad key":
                    _log("대시보드 키가 맞지 않아 보내지 않음 (dash_config.json의 key 확인)")
                    break
                with _lock:
                    _queue.extendleft(reversed(batch))
                _log(f"대시보드 보내기 실패, {RETRY_SEC}초 뒤 재시도: {e}")
                time.sleep(RETRY_SEC)
            finally:
                with _lock:
                    _inflight = 0


def _log(msg):
    try:
        print(f"[dash] {msg}", file=sys.stderr)
    except Exception:
        pass


def flush(timeout=15):
    """남은 것을 다 보낼 때까지 잠깐 기다림 (프로그램 끝날 때 자동 호출)."""
    end = time.time() + timeout
    _wake.set()
    while time.time() < end:
        with _lock:
            if not _queue and not _inflight:
                return True
        time.sleep(0.3)
    return False


atexit.register(lambda: enabled() and _queue and flush(8))


# ───────────── 매크로에서 부르는 함수 ─────────────

def status(inst, status=None, character=None, location=None, diamonds=None, version=None, message=None,
           group=None, account=None, weight=None, deaths=None, offline_at=None, force=False):
    """창(inst) 하나의 현재 상태. group = 조 번호(4창 한 조). 바뀌었거나 10분 지났을 때만 실제로 보냄.
    무접속 상태로 바꾼 조는 그 뒤 보고가 없어도 대시보드에서 정상(무접속)으로 보임."""
    fields = {"status": status, "character": character, "location": location,
              "diamonds": diamonds, "version": version, "message": message, "account": account,
              "weight": weight, "deaths": deaths,
              "offline_at": offline_at.isoformat() if hasattr(offline_at, "isoformat") else offline_at}
    fields = {k: v for k, v in fields.items() if v is not None}
    now = time.time()
    slot = (group, inst)
    with _lock:
        prev, sent_at = _last_status.get(slot, ({}, 0))
        merged = {**prev, **fields}
        changed = merged != prev
        if not (force or changed or now - sent_at >= HEARTBEAT_SEC):
            return False
        _last_status[slot] = (merged, now)
    _push({"type": "status", **_who(inst, group), **fields})
    return True


def _who(inst, group):
    c = _config()
    w = {"pc": c["pc"], "inst": str(inst)}
    if c.get("pc_no") not in (None, ""):
        w["pcNo"] = c["pc_no"]
    if group not in (None, ""):
        w["group"] = str(group)
    return w


def error(inst, stage="", message="", detail="", version=None, group=None):
    """실패했을 때만 부르기. detail은 끝부분 2000자만 보냄."""
    detail = str(detail or "")
    if len(detail) > 2000:
        detail = "…" + detail[-1999:]
    _push({"type": "error", **_who(inst, group), "stage": str(stage)[:60],
           "message": str(message)[:300], "detail": detail, "version": version or ""})


def progress(text, author=None):
    _push({"type": "progress", "author": author or _config()["pc"], "text": str(text)[:500]})


def todo(text, priority="보통"):
    _push({"type": "todo", "text": str(text)[:300], "priority": priority})


# ───────────── 명령줄 ─────────────

def _cli(argv):
    if not enabled():
        print("dash_config.json에 url과 key를 먼저 넣어 주세요.")
        return 1
    if len(argv) >= 2 and argv[0] == "진행":
        progress(" ".join(argv[1:]))
    elif len(argv) >= 2 and argv[0] == "할일":
        words, pri = argv[1:], "보통"
        if len(words) > 1 and words[-1] in ("높음", "보통", "낮음"):
            pri = words.pop()
        todo(" ".join(words), pri)
    elif argv[:1] == ["시험"]:
        status("시험", status="연결 시험", message="dash_sync 시험 보내기", force=True)
    else:
        print(__doc__)
        return 1
    ok = flush(30)
    print("보냈어요." if ok else "아직 못 보냈어요. 인터넷 연결이나 url을 확인해 주세요.")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(_cli(sys.argv[1:]))
