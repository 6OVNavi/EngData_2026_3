import json
import time

from kafka import KafkaConsumer, KafkaProducer

from common import GROUP_DECISION, KAFKA, TOPIC_ANSWERS, TOPIC_VACANCIES, Log, now
from rules import MODEL, grade, work_format

PAUSE = 1.5  # искусственная пауза на каждую вакансию, иначе поток проскочит мгновенно

log = Log("03_decision", mode="a")  # журнал дописывается, чтобы были видны оба запуска до и после остановки
consumer = KafkaConsumer(TOPIC_VACANCIES, bootstrap_servers=KAFKA, group_id=GROUP_DECISION,
                         auto_offset_reset="earliest", enable_auto_commit=False,
                         value_deserializer=lambda b: json.loads(b.decode("utf-8")))
producer = KafkaProducer(bootstrap_servers=KAFKA, acks="all",
                         key_serializer=lambda k: str(k).encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))

log("=== старт сервиса", now(), "группа", GROUP_DECISION, "модель", MODEL, "пауза", PAUSE, "с")
first = True
for msg in consumer:
    if first:
        log("первое прочитанное сообщение: offset", msg.offset)
        first = False
    v = msg.value
    time.sleep(PAUSE)
    ans = {"vacancy_id": v["vacancy_id"], "grade": grade(v["name"], v["description"]),
           "work_format": work_format(v["name"], v["description"]), "model": MODEL, "answered_at": now()}
    producer.send(TOPIC_ANSWERS, key=ans["vacancy_id"], value=ans).get(timeout=30)
    consumer.commit()  # offset фиксируется только после того, как ответ ушёл в топик answers
    log(f"offset={msg.offset:3}  vacancy_id={ans['vacancy_id']}  {ans['grade']:8} {ans['work_format']:10} {ans['answered_at']}")
