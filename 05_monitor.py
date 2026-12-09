import time

from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

from common import ANSWERS_TABLE, GROUP_DECISION, GROUP_SINK, KAFKA, TOPIC_ANSWERS, TOPIC_VACANCIES, Log, catalog, now

STEP = 15
log = Log("05_monitor", mode="a")
admin = KafkaAdminClient(bootstrap_servers=KAFKA)
probe = KafkaConsumer(bootstrap_servers=KAFKA)
cat = catalog()
tv, ta = TopicPartition(TOPIC_VACANCIES, 0), TopicPartition(TOPIC_ANSWERS, 0)


def committed(group, tp):
    off = admin.list_consumer_group_offsets(group).get(tp)
    return off.offset if off and off.offset >= 0 else 0


log("=== старт мониторинга", now(), "шаг", STEP, "с")
log("время                 в топике  обработано  лаг  ответов  в Iceberg  за минуту")
history = []
while True:
    end = probe.end_offsets([tv, ta])
    done = committed(GROUP_DECISION, tv)
    rows = len(cat.load_table(ANSWERS_TABLE).scan(selected_fields=("vacancy_id",)).to_arrow())
    t = time.time()
    history.append((t, done))
    old = [h for h in history if t - h[0] >= 60]
    speed = done - old[-1][1] if old else "-"
    log(f"{now()}   {end[tv]:6}  {done:10}  {end[tv] - done:4}  {end[ta]:7}  {rows:9}  {speed:>8}")
    if end[tv] > 0 and rows >= end[tv]:
        log("все вакансии из топика записаны в Iceberg, мониторинг остановлен", now())
        break
    time.sleep(STEP)
