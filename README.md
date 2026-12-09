# ДЗ 9. Потоковая обработка вакансий: Kafka → сервис на регулярках → Iceberg

Вариант 9, мобильные разработчики. Источник: таблица `silver.vacancies` из ДЗ 8 (ДЗ № 6 по нумерации курса),
таблица ответов `stream.answers` создаётся в том же каталоге `lakehouse/catalog.db`.

| файл | что делает |
|:--|:--|
| `docker-compose.yml` | Kafka 3.9 (один контейнер, KRaft), сервис модели, приёмник |
| `schemas/` | JSON-схемы сообщений топиков `vacancies` и `answers` |
| `01_prepare.py` | 150 вакансий из silver: от новых к старым, при равной дате по vacancy_id по убыванию, без повторов description |
| `02_producer.py` | Отправитель: по одной вакансии в топик `vacancies` |
| `03_decision.py` + `rules.py` | Сервис модели, группа `hw9-decision`: грейд и формат по регулярным выражениям, пауза 1,5 с на вакансию, ответ в топик `answers` |
| `04_sink.py` | Приёмник, группа `hw9-sink`: дописывает ответы в Iceberg |
| `05_monitor.py` | раз в 15 с: лаг группы, строк в Iceberg, скорость за минуту |
| `06_check.py` | пропуски, дубли, скорость, выгрузка `answers.csv` |

Запуск (PowerShell, из корня репозитория):

```
docker compose build
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic vacancies
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic answers
docker compose run --rm app python 01_prepare.py
docker compose run --rm app python 02_producer.py
docker compose up -d decision sink
docker compose run --rm app python 05_monitor.py
docker compose run --rm app python 06_check.py
```

Журналы в `logs/`, ответы в `answers.csv`.
