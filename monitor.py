import os
import sys
import time
from curl_cffi import requests
from supabase import create_client


def env_required(name: str) -> str:
    val = os.getenv(name)
    if not val:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return val


def main() -> int:
    target_url = os.getenv("TARGET_URL", "https://cc.fwafarm.com/cc_n/")
    timeout_s = float(os.getenv("REQUEST_TIMEOUT", "20"))
    impersonate = os.getenv("IMPERSONATE", "chrome131")

    supabase_url = env_required("SUPABASE_URL")
    supabase_key = env_required("SUPABASE_SERVICE_ROLE_KEY")

    supabase = create_client(supabase_url, supabase_key)

    start = time.perf_counter()
    status_code = None
    ok = False
    cf_ray = None
    error_message = None
    body_text = None
    headers_dict = None

    try:
        res = requests.get(
            target_url,
            impersonate=impersonate,
            timeout=timeout_s,
            headers={
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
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

    resp = supabase.table("monitor_logs").insert(row).execute()
    inserted_id = resp.data[0]["id"] if resp.data else None
    cf_mitigated = headers_dict.get("cf-mitigated") if headers_dict else None

    print(
        f"inserted_id={inserted_id} status={status_code} ok={ok} "
        f"latency_ms={latency_ms} cf_ray={cf_ray} cf_mitigated={cf_mitigated} "
        f"body_len={row['body_length']} err={error_message}"
    )

    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
