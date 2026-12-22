import os
import random
import signal
import sys
import time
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
PROXY_URL = os.getenv("PROXY_URL")

STOP = False


def handle_stop(signum, frame):
    global STOP
    STOP = True
    print(f"[Worker] Received signal {signum}, shutting down cleanly...")


signal.signal(signal.SIGTERM, handle_stop)
signal.signal(signal.SIGINT, handle_stop)


def fetch_tags() -> list[str]:
    proxies = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None
    resp = curl_requests.get(
        WEIGHTS_URL,
        proxies=proxies,
        impersonate=IMPERSONATE,
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    tags = []
    for item in data:
        raw_tag = (item or {}).get("tag", "")
        clean_tag = str(raw_tag).strip().lstrip("#").upper()
        if clean_tag:
            tags.append(clean_tag)
    if not tags:
        raise RuntimeError("No tags found in Weights.json")
    return tags


def main() -> int:
    supabase_url = os.environ["SUPABASE_URL"]
    supabase_key = os.environ["SUPABASE_SERVICE_ROLE_KEY"]
    supabase = create_client(supabase_url, supabase_key)

    proxies = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None
    tags_cache: list[str] = []
    last_refresh = 0.0

    print("[Worker] Continuous random member monitor started (2-3 min interval).")

    while not STOP:
        now = time.time()
        if not tags_cache or (now - last_refresh) > 3600:
            try:
                tags_cache = fetch_tags()
                last_refresh = now
                print(f"[Worker] Loaded {len(tags_cache)} tags from Weights.json")
            except Exception as exc:
                print(f"[Worker] Weights refresh failed: {exc}")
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
                proxies=proxies,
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
            inserted_id = ins.data[0]["id"] if ins.data else None
        except Exception as exc:
            inserted_id = None
            print(f"[Worker] Supabase insert error: {exc}")

        cf_mitigated = headers_dict.get("cf-mitigated") if headers_dict else None
        print(
            f"[Worker] id={inserted_id} tag={tag} status={status_code} ok={ok} "
            f"cf_ray={cf_ray} cf_mitigated={cf_mitigated} latency={latency_ms}ms err={error_message}"
        )

        sleep_for = random.uniform(MIN_SLEEP_SEC, MAX_SLEEP_SEC)
        print(f"[Worker] Sleeping {sleep_for:.1f}s before next single request...")
        slept = 0.0
        while not STOP and slept < sleep_for:
            step = min(5.0, sleep_for - slept)
            time.sleep(step)
            slept += step

    return 0


if __name__ == "__main__":
    sys.exit(main())
