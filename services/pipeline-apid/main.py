import logging
import os
from pathlib import Path

import mysql.connector
from fastapi import APIRouter, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from models import Stage, Transition
from schemas import *

# ------------------------------------------------------------------------------
# Config
# ------------------------------------------------------------------------------

DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST"),
    "user": os.getenv("MYSQL_USER"),
    "password": os.getenv("MYSQL_PASSWORD"),
    "database": os.getenv("MYSQL_DB"),
}

SHARED_DIR = "/shared"
OUTPUT_DIR = os.path.join(SHARED_DIR, "pipeline-apid")
Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

log_file = os.path.join(OUTPUT_DIR, "activity.log")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(log_file), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)

# ------------------------------------------------------------------------------
# DB helpers
# ------------------------------------------------------------------------------


def get_db():
    return mysql.connector.connect(**DB_CONFIG)


STAGE_COLUMN = {
    Stage.SHARD_SPLITTER: "shard_splitter_status",
    Stage.SHARD_WORKER: "shard_worker_status",
    Stage.MYSQL_SENDER: "mysql_sender_status",
}

QUEUE_CONDITIONS = {
    Stage.SHARD_SPLITTER: "event_ingest_status='done' AND shard_splitter_status='new'",
    Stage.SHARD_WORKER: "shard_splitter_status='done' AND shard_worker_status='new'",
    Stage.MYSQL_SENDER: "shard_worker_status='done' AND mysql_sender_status='new'",
}

# ------------------------------------------------------------------------------
# API
# ------------------------------------------------------------------------------

router = APIRouter(prefix="/api/v1/pipeline")


@router.post("/files/register", response_model=RegisterFileResponse)
def register_file(req: RegisterFileRequest):
    logger.info("Registering file: %s with shards: %s", req.filename, req.shards)
    created = False
    with get_db() as conn:
        cur = conn.cursor()
        for shard in req.shards:
            cur.execute(
                """
                INSERT INTO pipeline_tracking (filename, shard, event_ingest_status)
                VALUES (%s, %s, 'new')
                ON DUPLICATE KEY UPDATE filename = filename
                """,
                (req.filename, shard),
            )
            if cur.rowcount == 1:
                created = True
        conn.commit()

    return RegisterFileResponse(
        filename=req.filename,
        shards=req.shards,
        created=created,
    )


@router.post("/stages/event-ingest/done", response_model=DoneEventIngestResponse)
def event_ingest_done(req: DoneEventIngestRequest):
    logger.info("Marking event ingest done for file: %s", req.filename)
    with get_db() as conn:
        cur = conn.cursor()
        cur.execute(
            """
            UPDATE pipeline_tracking
            SET event_ingest_status='done', updated_at=NOW()
            WHERE filename=%s
            """,
            (req.filename,),
        )
        updated = cur.rowcount
        conn.commit()

    return DoneEventIngestResponse(filename=req.filename, updated_rows=updated)


@router.post("/stages/{stage}/{transition}", response_model=StatusTransitionResponse)
def stage_transition(
    stage: Stage, transition: Transition, req: StatusTransitionRequest
):
    logger.info(
        "Stage transition: stage=%s transition=%s filename=%s shard=%s",
        stage.value,
        transition.value,
        req.filename,
        req.shard,
    )
    col = STAGE_COLUMN[stage]
    status_map = {
        Transition.START: "started",
        Transition.DONE: "done",
        Transition.FAIL: "failed",
    }
    new_status = status_map[transition]

    with get_db() as conn:
        cur = conn.cursor()
        cur.execute(
            f"""
            UPDATE pipeline_tracking
            SET {col}=%s, updated_at=NOW()
            WHERE filename=%s AND shard=%s
            """,
            (new_status, req.filename, req.shard),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Record not found")

    return StatusTransitionResponse(
        filename=req.filename,
        shard=req.shard,
        stage=stage.value,
        status=new_status,
    )


@router.post("/stages/{stage}/retry", response_model=RetryResponse)
def retry_stage(stage: Stage, req: RetryRequest):
    logger.info(
        "Retrying stage: stage=%s filename=%s shard=%s",
        stage.value,
        req.filename,
        req.shard,
    )
    col = STAGE_COLUMN[stage]
    with get_db() as conn:
        cur = conn.cursor()
        cur.execute(
            f"""
            UPDATE pipeline_tracking
            SET {col}='new', updated_at=NOW()
            WHERE filename=%s AND shard=%s AND {col}='failed'
            """,
            (req.filename, req.shard),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=400, detail="Not in failed state")

    return RetryResponse(
        filename=req.filename,
        shard=req.shard,
        stage=stage.value,
        status="new",
    )


@router.get("/queues/{stage}", response_model=QueueResponse)
def get_queue(
    stage: Stage,
    limit: int = Query(10, ge=1, le=100),
):
    logger.info("Fetching queue for stage=%s limit=%d", stage.value, limit)
    where_clause = QUEUE_CONDITIONS[stage]

    with get_db() as conn:
        cur = conn.cursor(dictionary=True)

        cur.execute(
            f"""
            SELECT filename, shard, created_at
            FROM pipeline_tracking
            WHERE {where_clause}
            ORDER BY created_at
            LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()

    items = [
        QueueItem(
            filename=r["filename"],
            shard=r["shard"],
            created_at=r["created_at"].isoformat() + "Z",
        )
        for r in rows
    ]

    return QueueResponse(
        stage=stage.value,
        items=items,
    )


@router.get("/files/{filename}", response_model=FileStatusResponse)
def get_file_status(filename: str):
    logger.info("Fetching file status for filename=%s", filename)
    with get_db() as conn:
        cur = conn.cursor(dictionary=True)
        cur.execute(
            """
            SELECT shard, event_ingest_status,
                   shard_splitter_status,
                   shard_worker_status,
                   mysql_sender_status,
                   updated_at
            FROM pipeline_tracking
            WHERE filename=%s
            ORDER BY shard
            """,
            (filename,),
        )
        rows = cur.fetchall()

    if not rows:
        raise HTTPException(status_code=404, detail="File not found")

    return FileStatusResponse(
        filename=filename,
        shards=[
            FileStatusItem(
                shard=r["shard"],
                event_ingest_status=r["event_ingest_status"],
                shard_splitter_status=r["shard_splitter_status"],
                shard_worker_status=r["shard_worker_status"],
                mysql_sender_status=r["mysql_sender_status"],
                updated_at=r["updated_at"].isoformat() + "Z",
            )
            for r in rows
        ],
    )


@router.get("/metrics/summary", response_model=MetricsSummaryResponse)
def metrics_summary():
    logger.info("Fetching metrics summary")
    with get_db() as conn:
        cur = conn.cursor(dictionary=True)

        cur.execute("SELECT COUNT(*) AS total FROM pipeline_tracking")
        total = cur.fetchone()["total"]

        by_stage = {}
        for stage, col in STAGE_COLUMN.items():
            cur.execute(
                f"""
                SELECT
                  SUM({col}='new') AS new_cnt,
                  SUM({col}='started') AS started_cnt,
                  SUM({col}='done') AS done_cnt,
                  SUM({col}='failed') AS failed_cnt
                FROM pipeline_tracking
                """
            )
            r = cur.fetchone()
            by_stage[stage.value.replace("-", "_")] = {
                "new": int(r["new_cnt"] or 0),
                "started": int(r["started_cnt"] or 0),
                "done": int(r["done_cnt"] or 0),
                "failed": int(r["failed_cnt"] or 0),
            }

        cur.execute(
            """
            SELECT shard,
                   COUNT(*) AS total,
                   SUM(mysql_sender_status='done') AS done_cnt,
                   SUM(mysql_sender_status='failed') AS failed_cnt
            FROM pipeline_tracking
            GROUP BY shard
            ORDER BY shard
            """
        )
        by_shard = [
            {
                "shard": r["shard"],
                "total": int(r["total"]),
                "done": int(r["done_cnt"] or 0),
                "failed": int(r["failed_cnt"] or 0),
            }
            for r in cur.fetchall()
        ]

    return MetricsSummaryResponse(
        total=total,
        by_stage=by_stage,
        by_shard=by_shard,
    )


# ------------------------------------------------------------------------------
# App
# ------------------------------------------------------------------------------

app = FastAPI(title="Pipeline API", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router)
