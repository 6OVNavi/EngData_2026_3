import os
from datetime import datetime

from pyiceberg.catalog.sql import SqlCatalog

LAKE = os.environ.get("LAKE", "/work/lakehouse")
KAFKA = os.environ.get("KAFKA", "kafka:9092")
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "hw9-decision"
GROUP_SINK = "hw9-sink"
BATCH = "data/batch.jsonl"
ANSWERS_TABLE = "stream.answers"

os.makedirs("logs", exist_ok=True)
os.makedirs("data", exist_ok=True)


def catalog():
    return SqlCatalog("lake", uri=f"sqlite:///{LAKE}/catalog.db", warehouse=f"file://{LAKE}/warehouse")


class Log:
    def __init__(self, name, mode="w"):
        self.f = open(f"logs/{name}.txt", mode, encoding="utf-8")

    def __call__(self, *parts):
        line = " ".join(str(p) for p in parts)
        print(line, flush=True)
        self.f.write(line + "\n")
        self.f.flush()


def now():
    return datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
