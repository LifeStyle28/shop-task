import json
import logging
import os
import signal
import sys
import time
from pathlib import Path

import requests

# =======================
# Config
# =======================

SHARED_DIR = "/shared"
SPLITTER_DIR = os.path.join(SHARED_DIR, "shard-splitter")

SHARD_ID = int(os.getenv("SHARD_ID", "0"))
WORKER_DIR = os.path.join(SHARED_DIR, f"shard-worker-{SHARD_ID}")

PIPELINE_API = os.getenv(
    "PIPELINE_URL",
    "http://pipeline-apid:8080/api/v1/pipeline",
)

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SEC", "5"))
OUT_OF_ORDER_WAIT_SEC = 3

Path(WORKER_DIR).mkdir(parents=True, exist_ok=True)

# =======================
# Logging
# =======================

log_file = os.path.join(WORKER_DIR, "activity.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(log_file), logging.StreamHandler()],
)

logger = logging.getLogger(f"shard-worker-{SHARD_ID}")

# =======================
# API helper
# =======================


def call_api(method: str, url: str, payload: dict | None = None) -> dict | None:
    try:
        resp = requests.request(
            method=method,
            url=url,
            json=payload,
            timeout=10,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.error("API %s %s failed: %s", method, url, exc)
        return None


# =======================
# Parsing & helpers
# =======================


def parse_event(line: str) -> dict | None:
    try:
        ev = json.loads(line.strip())
        payload = ev.get("payload", {})
        return {
            "event_type": ev.get("event_type"),
            "order_id": payload.get("order_id"),
            "user_id": payload.get("user_id"),
            "shop_id": payload.get("shop_id"),
            "amount": payload.get("amount", 0),
            "timestamp": ev.get("timestamp"),
        }
    except Exception:
        return None


def dedupe_key(ev: dict) -> str | None:
    if ev["event_type"] in (1, 3) and ev["order_id"] is not None:
        return f"{ev['event_type']}:{ev['order_id']}:{ev['timestamp']}"
    return None


# =======================
# Core logic
# =======================


def read_input_file(path: str) -> list[dict]:
    events = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            ev = parse_event(line)
            if ev:
                events.append(ev)
    return events


def apply_deduplication(events: list[dict]) -> list[dict]:
    seen = set()
    result = []

    for ev in events:
        key = dedupe_key(ev)
        if key:
            if key in seen:
                logger.info("Duplicate skipped: %s", key)
                continue
            seen.add(key)
        result.append(ev)

    return result


def apply_business_rules(events: list[dict]) -> list[dict]:
    balances = {}
    purchases = []
    returns = []
    others = []

    for ev in events:
        if ev["event_type"] == 1:
            purchases.append(ev)
        elif ev["event_type"] == 3:
            returns.append(ev)
        else:
            others.append(ev)

    for ev in purchases + returns:
        balances.setdefault(ev["user_id"], 10000)

    valid = []

    for ev in purchases:
        if balances[ev["user_id"]] >= ev["amount"]:
            balances[ev["user_id"]] -= ev["amount"]
            valid.append(ev)
        else:
            logger.warning(
                "Insufficient balance user=%s amount=%s",
                ev["user_id"],
                ev["amount"],
            )

    purchase_ids = {ev["order_id"] for ev in purchases}

    for ev in returns:
        if ev["order_id"] in purchase_ids:
            valid.append(ev)
        else:
            logger.info(
                "Out-of-order return order_id=%s, waiting %ss",
                ev["order_id"],
                OUT_OF_ORDER_WAIT_SEC,
            )
            time.sleep(OUT_OF_ORDER_WAIT_SEC)
            valid.append(ev)

    valid.extend(others)
    return valid


def write_output_file(path: str, events: list[dict]) -> None:
    tmp_path = path + ".tmp"

    with open(tmp_path, "w", encoding="utf-8") as f:
        for ev in events:
            out = {
                "event_type": ev["event_type"],
                "shop_id": ev["shop_id"],
                "user_id": ev["user_id"],
                "timestamp": ev["timestamp"],
                "shard": SHARD_ID,
            }
            f.write(json.dumps(out, ensure_ascii=False) + "\n")

    os.replace(tmp_path, path)


def process_task(filename: str, shard: int) -> None:
    input_path = os.path.join(
        SPLITTER_DIR,
        f"{filename}.shard-splitter.{shard}.txt",
    )

    if not os.path.exists(input_path):
        logger.warning(
            "Input file not found, skip filename=%s shard=%s",
            filename,
            shard,
        )
        return

    req = {"filename": filename, "shard": shard}

    if (
        call_api(
            "POST",
            f"{PIPELINE_API}/stages/shard-worker/start",
            req,
        )
        is None
    ):
        return

    output_path = os.path.join(
        WORKER_DIR,
        f"{filename}.shard-worker.{shard}.prepared.txt",
    )

    try:
        events = read_input_file(input_path)
        events = apply_deduplication(events)
        events = apply_business_rules(events)

        write_output_file(output_path, events)

        call_api(
            "POST",
            f"{PIPELINE_API}/stages/shard-worker/done",
            req,
        )

        logger.info(
            "DONE filename=%s shard=%s events=%s",
            filename,
            shard,
            len(events),
        )

    except Exception as exc:
        logger.error(
            "FAILED filename=%s shard=%s: %s",
            filename,
            shard,
            exc,
        )

        call_api(
            "POST",
            f"{PIPELINE_API}/stages/shard-worker/fail",
            req,
        )

        try:
            if os.path.exists(output_path):
                os.remove(output_path)
        except Exception:
            pass


# =======================
# Queue loop
# =======================


def fetch_queue() -> list[dict]:
    resp = call_api(
        "GET",
        f"{PIPELINE_API}/queues/shard-worker?limit=10",
    )
    if resp and "items" in resp:
        return [i for i in resp["items"] if i["shard"] == SHARD_ID]
    return []


# =======================
# Shutdown / cleanup
# =======================


def shutdown(signum, frame):
    logger.info("shard-worker-%s stopping (signal %s)", SHARD_ID, signum)

    try:
        for file in Path(WORKER_DIR).glob("*"):
            if file.is_file() and file.suffix != ".log":
                try:
                    file.unlink()
                except Exception as e:
                    print(f"Failed to delete {file}: {e}")
    except Exception:
        pass

    sys.exit(0)


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

# =======================
# Entrypoint
# =======================


def main():
    logger.info("shard-worker-%s started", SHARD_ID)

    while True:
        tasks = fetch_queue()
        for task in tasks:
            process_task(task["filename"], task["shard"])
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
