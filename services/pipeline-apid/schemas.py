from pydantic import BaseModel


class RegisterFileRequest(BaseModel):
    filename: str
    shards: list[int]


class RegisterFileResponse(BaseModel):
    filename: str
    shards: list[int]
    created: bool


class DoneEventIngestRequest(BaseModel):
    filename: str


class DoneEventIngestResponse(BaseModel):
    filename: str
    updated_rows: int


class StatusTransitionRequest(BaseModel):
    filename: str
    shard: int


class StatusTransitionResponse(BaseModel):
    filename: str
    shard: int
    stage: str
    status: str


class RetryRequest(BaseModel):
    filename: str
    shard: int


class RetryResponse(BaseModel):
    filename: str
    shard: int
    stage: str
    status: str


class QueueItem(BaseModel):
    filename: str
    shard: int
    created_at: str


class QueueResponse(BaseModel):
    stage: str
    items: list[QueueItem]


class FileStatusItem(BaseModel):
    shard: int
    event_ingest_status: str
    shard_splitter_status: str
    shard_worker_status: str
    mysql_sender_status: str
    updated_at: str


class FileStatusResponse(BaseModel):
    filename: str
    shards: list[FileStatusItem]


class MetricsSummaryResponse(BaseModel):
    total: int
    by_stage: dict
    by_shard: list[dict]
