import os
import random
import signal
import sys
import time
import requests as http_requests
from curl_cffi import requests as curl_requests
from supabase import create_client

WEIGHTS_URL = os.getenv("WEIGHTS_URL", "https://fwastats.com/Weights.json")
MEMBER_URL_TEMPLATE = os.getenv(
    "MEMBER_URL_TEMPLATE",
    "https://cc.fwafarm.com/cc_n/member.php?tag={tag}",
)
MIN_SLEEP_SEC = int(os.getenv("MIN_SLEEP_SEC", "120"))
MAX_SLEEP_SEC = int(os.getenv("MAX_SLEEP_SEC", "180"))
IMPERSONATE = os.getenv("IMPERSONATE", "chrome120")

STOP = False


def handle_stop(signum, frame):
    global STOP
    STOP = True
    print(f"[Worker] Received signal {signum}, stopping...")


signal.signal(signal.SIGTERM, handle_stop)
signal.signal(signal.SIGINT, handle_stop)


def fetch_tags() -> list[str]:
    resp = curl_requests.get(WEIGHTS_URL, impersonate=IMPERSONATE, timeout=30)
    resp.raise_for_status()
    tags = []
    for item in resp.json():
        clean = str((item or {}).get("tag", "")).strip().lstrip("#").upper()
        if clean:
            tags.append(clean)
    if not tags:
        raise RuntimeError("No tags in Weights.json")
    return tags


def init_supabase():
    url = (os.getenv("SUPABASE_URL") or "").strip()
    key = (os.getenv("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
    if not url or not key:
        raise RuntimeError("SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is empty")
    return create_client(url, key)


def save_d1_fallback(row: dict) -> None:
    acc = os.getenv("CLOUDFLARE_ACCOUNT_ID")
    db = os.getenv("CLOUDFLARE_DATABASE_ID")
    tok = os.getenv("CLOUDFLARE_API_TOKEN")
    if not (acc and db and tok):
        return
    sql = """
    CREATE TABLE IF NOT EXISTS monitor_logs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_url TEXT,
      status_code INTEGER,
      ok INTEGER,
      latency_ms INTEGER,
      cf_ray TEXT,
      error_message TEXT,
      body_preview TEXT,
      body_length INTEGER,
      checked_at TEXT DEFAULT CURRENT_TIMESTAMP
    );
    """
    api = f"https://api.cloudflare.com/client/v4/accounts/{acc}/d1/database/{db}/query"
    hdr = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
    http_requests.post(api, headers=hdr, json={"sql": sql}, timeout=20)
    ins = """
    INSERT INTO monitor_logs
      (target_url, status_code, ok, latency_ms, cf_ray, error_message, body_preview, body_length)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?);
    """
    params = [
        row["target_url"],
        row["status_code"],
        1 if row["ok"] else 0,
        row["latency_ms"],
        row["cf_ray"],
        row["error_message"],
        row["body_preview"],
        row["body_length"],
    ]
    http_requests.post(api, headers=hdr, json={"sql": ins, "params": params}, timeout=20)


def main() -> int:
    supabase = init_supabase()
    tags_cache: list[str] = []
    last_refresh = 0.0

    print("[Worker] Direct mode started (no proxy, 2-3 min interval).")

    while not STOP:
        now = time.time()
        if not tags_cache or (now - last_refresh) > 3600:
            try:
                tags_cache = fetch_tags()
                last_refresh = now
                print(f"[Worker] Loaded {len(tags_cache)} tags")
            except Exception as exc:
                print(f"[Worker] Weights fetch failed: {exc}")
                if not tags_cache:
                    time.sleep(30)
                    continue

        tag = random.choice(tags_cache)
        target_url = MEMBER_URL_TEMPLATE.format(tag=tag)

        start = time.perf_counter()
        status_code = None
        ok = False
        cf_ray = None
        error_message = None
        body_text = None
        headers_dict = None

        try:
            res = curl_requests.get(
                target_url,
                impersonate=IMPERSONATE,
                timeout=25,
                headers={
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9",
                    "Referer": "https://cc.fwafarm.com/cc_n/",
                },
            )
            status_code = res.status_code
            ok = 200 <= res.status_code < 300
            headers_dict = {k.lower(): v for k, v in res.headers.items()}
            cf_ray = headers_dict.get("cf-ray")
            body_text = res.text
        except Exception as exc:
            error_message = str(exc)

        latency_ms = round((time.perf_counter() - start) * 1000)

        row = {
            "target_url": target_url,
            "status_code": status_code,
            "ok": ok,
            "latency_ms": latency_ms,
            "cf_ray": cf_ray,
            "error_message": error_message,
            "body_preview": body_text,
            "body_length": len(body_text) if body_text is not None else None,
            "response_headers": headers_dict,
        }

        try:
            ins = supabase.table("monitor_logs").insert(row).execute()
            row_id = ins.data[0]["id"] if ins.data else None
        except Exception as exc:
            row_id = None
            print(f"[Worker] Supabase insert failed: {exc}")
            save_d1_fallback(row)

        cf_mitigated = headers_dict.get("cf-mitigated") if headers_dict else None
        print(
            f"[Worker] id={row_id} tag={tag} status={status_code} ok={ok} "
            f"cf_ray={cf_ray} cf_mitigated={cf_mitigated} latency={latency_ms}ms err={error_message}"
        )

        sleep_for = random.uniform(MIN_SLEEP_SEC, MAX_SLEEP_SEC)
        slept = 0.0
        while not STOP and slept < sleep_for:
            step = min(5.0, sleep_for - slept)
            time.sleep(step)
            slept += step

    return 0


if __name__ == "__main__":
    sys.exit(main())
