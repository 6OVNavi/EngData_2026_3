import json

from kafka import KafkaProducer

from common import BATCH, KAFKA, TOPIC_VACANCIES, Log, now

log = Log("02_producer")
producer = KafkaProducer(bootstrap_servers=KAFKA, acks="all",
                         key_serializer=lambda k: str(k).encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))

log("старт", now())
n = 0
for line in open(BATCH, encoding="utf-8"):
    v = json.loads(line)
    msg = {"vacancy_id": v["vacancy_id"], "name": v["name"], "description": v["description"], "sent_at": now()}
    meta = producer.send(TOPIC_VACANCIES, key=msg["vacancy_id"], value=msg).get(timeout=30)
    n += 1
    log(f"отправлено {n:3}  offset={meta.offset:3}  vacancy_id={msg['vacancy_id']}  {msg['name'][:60]}")
producer.flush()
log("всего отправлено:", n, "готово", now())
