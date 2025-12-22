import json
import logging
import os
import signal
import sys
import time
from pathlib import Path

import mysql.connector
import requests

# =======================
# Config
# =======================

SHARED_DIR = "/shared"
WORKER_BASE_DIR = os.path.join(SHARED_DIR, "shard-worker-")
OUTPUT_DIR = os.path.join(SHARED_DIR, "mysql-sender")

PIPELINE_API = os.getenv(
    "PIPELINE_URL",
    "http://pipeline-apid:8080/api/v1/pipeline",
)

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SEC", "5"))

MYSQL_CONFIG = {
    0: {
        "host": os.getenv("MYSQL_SHARD_0_HOST"),
        "port": int(os.getenv("MYSQL_SHARD_0_PORT", "3306")),
        "user": os.getenv("MYSQL_USER_0"),
        "password": os.getenv("MYSQL_PASSWORD_0"),
        "database": os.getenv("MYSQL_DB_0"),
    },
    1: {
        "host": os.getenv("MYSQL_SHARD_1_HOST"),
        "port": int(os.getenv("MYSQL_SHARD_1_PORT", "3306")),
        "user": os.getenv("MYSQL_USER_1"),
        "password": os.getenv("MYSQL_PASSWORD_1"),
        "database": os.getenv("MYSQL_DB_1"),
    },
}

Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

# =======================
# Logging
# =======================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(os.path.join(OUTPUT_DIR, "activity.log")),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger("mysql-sender")

# =======================
# Helpers
# =======================


def call_api(method: str, url: str, payload: dict | None = None) -> dict | None:
    try:
        r = requests.request(method, url, json=payload, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as exc:
        logger.error("API %s %s failed: %s", method, url, exc)
        return None


def get_mysql_conn(shard: int):
    if shard not in MYSQL_CONFIG:
        raise ValueError(f"Unknown shard {shard}")
    return mysql.connector.connect(**MYSQL_CONFIG[shard])


# =======================
# Processing
# =======================


def process_task(filename: str, shard: int) -> None:
    worker_dir = f"{WORKER_BASE_DIR}{shard}"
    input_path = os.path.join(
        worker_dir,
        f"{filename}.shard-worker.{shard}.prepared.txt",
    )

    if not os.path.exists(input_path):
        logger.warning(
            "Input file missing, skip filename=%s shard=%s",
            filename,
            shard,
        )
        return

    req = {"filename": filename, "shard": shard}

    if (
        call_api(
            "POST",
            f"{PIPELINE_API}/stages/mysql-sender/start",
            req,
        )
        is None
    ):
        return

    conn = None
    cursor = None

    try:
        conn = get_mysql_conn(shard)
        cursor = conn.cursor()
        conn.start_transaction()

        with open(input_path, "r", encoding="utf-8") as f:
            for line_no, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue

                event = json.loads(line)

                cursor.execute(
                    """
                    INSERT INTO events (
                        event_type,
                        shop_id,
                        user_id,
                        timestamp,
                        shard
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        event["event_type"],
                        event.get("shop_id"),
                        event.get("user_id"),
                        event["timestamp"],
                        shard,
                    ),
                )

        conn.commit()

        call_api(
            "POST",
            f"{PIPELINE_API}/stages/mysql-sender/done",
            req,
        )

        logger.info(
            "DONE filename=%s shard=%s",
            filename,
            shard,
        )

    except Exception as exc:
        if conn:
            conn.rollback()

        logger.error(
            "FAILED filename=%s shard=%s: %s",
            filename,
            shard,
            exc,
        )

        call_api(
            "POST",
            f"{PIPELINE_API}/stages/mysql-sender/fail",
            req,
        )

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


# =======================
# Main loop
# =======================


def main():
    logger.info("mysql-sender started")

    while True:
        resp = call_api(
            "GET",
            f"{PIPELINE_API}/queues/mysql-sender?limit=10",
        )

        if resp and resp.get("items"):
            for item in resp["items"]:
                process_task(
                    filename=item["filename"],
                    shard=item["shard"],
                )

        time.sleep(POLL_INTERVAL)


# =======================
# Shutdown
# =======================


def shutdown(signum, frame):
    logger.info("mysql-sender stopping (signal %s)", signum)
    sys.exit(0)


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

# =======================
# Entrypoint
# =======================

if __name__ == "__main__":
    main()
