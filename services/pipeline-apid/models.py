from enum import Enum


class Stage(str, Enum):
    SHARD_SPLITTER = "shard-splitter"
    SHARD_WORKER = "shard-worker"
    MYSQL_SENDER = "mysql-sender"


class Transition(str, Enum):
    START = "start"
    DONE = "done"
    FAIL = "fail"
