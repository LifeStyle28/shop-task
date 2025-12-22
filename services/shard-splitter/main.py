import json
import logging
import os
import signal
import sys
import time
from collections.abc import Iterable
from pathlib import Path

import requests

# =======================
# Config
# =======================

SHARED_DIR = "/shared"
EVENTS_DIR = os.path.join(SHARED_DIR, "events")
OUTPUT_DIR = os.path.join(SHARED_DIR, "shard-splitter")

PIPELINE_API = os.getenv(
    "PIPELINE_URL",
    "http://pipeline-apid:8080/api/v1/pipeline",
)

POLL_INTERVAL_SEC = int(os.getenv("POLL_INTERVAL_SEC", "5"))

Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

# =======================
# Logging
# =======================

log_file = os.path.join(OUTPUT_DIR, "activity.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger("shard-splitter")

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
# Core logic
# =======================


def iter_events(path: str) -> Iterable[tuple[str, int]]:
    with open(path, "r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue

            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON at line {line_no}") from exc

            payload = event.get("payload")
            if not isinstance(payload, dict):
                raise ValueError(f"Missing payload at line {line_no}")

            if "shop_id" not in payload:
                raise ValueError(f"Missing shop_id at line {line_no}")

            yield line + "\n", int(payload["shop_id"])


def process_one_task(filename: str, shard: int) -> None:
    input_path = os.path.join(EVENTS_DIR, f"{filename}.event-ingest.txt")
    output_tmp = os.path.join(
        OUTPUT_DIR,
        f"{filename}.shard-splitter.{shard}.tmp",
    )
    output_final = os.path.join(
        OUTPUT_DIR,
        f"{filename}.shard-splitter.{shard}.txt",
    )

    written = 0

    try:
        if not os.path.exists(input_path):
            raise FileNotFoundError(input_path)

        with open(output_tmp, "w", encoding="utf-8") as fout:
            for raw_line, shop_id in iter_events(input_path):
                if shop_id % 2 == shard:
                    fout.write(raw_line)
                    written += 1

        os.replace(output_tmp, output_final)

        resp = call_api(
            "POST",
            f"{PIPELINE_API}/stages/shard-splitter/done",
            {"filename": filename, "shard": shard},
        )
        if resp is None:
            raise RuntimeError("Failed to mark shard-splitter done")

        logger.info(
            "DONE filename=%s shard=%s events=%s",
            filename,
            shard,
            written,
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
            f"{PIPELINE_API}/stages/shard-splitter/fail",
            {"filename": filename, "shard": shard},
        )

        try:
            if os.path.exists(output_tmp):
                os.remove(output_tmp)
        except Exception:
            pass


# =======================
# Main loop
# =======================


def main() -> None:
    logger.info("shard-splitter started")

    while True:
        resp = call_api(
            "GET",
            f"{PIPELINE_API}/queues/shard-splitter?limit=10",
        )

        if resp and resp.get("items"):
            for item in resp["items"]:
                filename = item["filename"]
                shard = item["shard"]

                start_resp = call_api(
                    "POST",
                    f"{PIPELINE_API}/stages/shard-splitter/start",
                    {"filename": filename, "shard": shard},
                )

                if start_resp is None:
                    logger.warning(
                        "Skip task filename=%s shard=%s (failed to start)",
                        filename,
                        shard,
                    )
                    continue

                process_one_task(filename, shard)

        time.sleep(POLL_INTERVAL_SEC)


# =======================
# Shutdown / cleanup
# =======================


def shutdown(signum, frame):
    logger.info("shard-splitter stopping (signal %s)", signum)

    try:
        for file in Path(OUTPUT_DIR).glob("*"):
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

if __name__ == "__main__":
    main()
