import json

import pandas as pd

from common import ANSWERS_TABLE, BATCH, Log, catalog

log = Log("06_check")
table = catalog().load_table(ANSWERS_TABLE)
df = table.scan().to_pandas()
sent = [json.loads(line)["vacancy_id"] for line in open(BATCH, encoding="utf-8")]

log("отправлено вакансий:", len(sent))
log("строк в Iceberg:", len(df))
dup = df[df.duplicated("vacancy_id", keep=False)]
log("дубликатов по vacancy_id:", dup["vacancy_id"].nunique())
log("потеряно (отправлены, но нет в таблице):", len(set(sent) - set(df["vacancy_id"])))
log("лишних (в таблице, но не отправлялись):", len(set(df["vacancy_id"]) - set(sent)))

log("\nгрейд:")
log(df["grade"].value_counts().to_string())
log("\nформат работы:")
log(df["work_format"].value_counts().to_string())

t = pd.to_datetime(df["answered_at"]).sort_values()
span = (t.iloc[-1] - t.iloc[0]).total_seconds() / 60
gap = t.diff().max().total_seconds() / 60
log(f"\nпервый ответ {t.iloc[0]}, последний {t.iloc[-1]}, всего {span:.1f} мин")
log(f"самый длинный перерыв между ответами {gap:.1f} мин (остановка сервиса)")
log(f"средняя скорость с учётом остановки: {len(df) / span:.1f} вакансий/мин")
log(f"средняя скорость без остановки: {len(df) / (span - gap):.1f} вакансий/мин")
log("по минутам:")
log(t.dt.floor("min").value_counts().sort_index().to_string())

df.sort_values("answered_at")[["vacancy_id", "grade", "work_format", "model", "answered_at"]].to_csv(
    "answers.csv", index=False, encoding="utf-8")
log("\nтаблица ответов выгружена в answers.csv, снапшотов у таблицы:", len(table.snapshots()))
