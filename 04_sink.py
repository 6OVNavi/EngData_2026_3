import json

import pyarrow as pa
from kafka import KafkaConsumer
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from common import ANSWERS_TABLE, GROUP_SINK, KAFKA, TOPIC_ANSWERS, Log, catalog, now

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)
COLS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]

log = Log("04_sink", mode="a")
cat = catalog()
cat.create_namespace_if_not_exists("stream")
try:
    table = cat.load_table(ANSWERS_TABLE)
except NoSuchTableError:
    table = cat.create_table(ANSWERS_TABLE, schema=SCHEMA)
    log("создана таблица", ANSWERS_TABLE)

# если сервис модели упал между отправкой ответа и commit, он пришлёт ответ повторно: такие отбрасываем
seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
log("=== старт приёмника", now(), "в таблице уже строк:", len(seen))

consumer = KafkaConsumer(TOPIC_ANSWERS, bootstrap_servers=KAFKA, group_id=GROUP_SINK,
                         auto_offset_reset="earliest", enable_auto_commit=False,
                         value_deserializer=lambda b: json.loads(b.decode("utf-8")))
while True:
    batch = consumer.poll(timeout_ms=5000, max_records=20)
    rows = [m.value for msgs in batch.values() for m in msgs]
    if not rows:
        continue
    new = [r for r in rows if r["vacancy_id"] not in seen]
    if new:
        table.append(pa.Table.from_pylist([{c: r[c] for c in COLS} for r in new], schema=table.schema().as_arrow()))
        seen.update(r["vacancy_id"] for r in new)
    consumer.commit()  # offset фиксируется после записи в Iceberg
    log(f"{now()}  прочитано {len(rows):2}, записано {len(new):2}, повторов {len(rows) - len(new)}, всего в таблице {len(seen)}")
