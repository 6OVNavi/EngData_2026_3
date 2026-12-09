import json

import pyarrow.compute as pc
from pyiceberg.expressions import In

from common import BATCH, Log, catalog

N = 150
log = Log("01_prepare")
cat = catalog()

silver = cat.load_table("silver.vacancies").scan(selected_fields=("vacancy_id", "published_at", "name")).to_pandas()
log("вакансий в silver:", len(silver))

# в silver нет текста описания, берём его из bronze по тем же vacancy_id
ids = [str(i) for i in silver["vacancy_id"]]
bronze = cat.load_table("bronze.vacancies").scan(
    row_filter=In("vacancy_id", ids), selected_fields=("vacancy_id", "description")).to_pandas()
bronze["vacancy_id"] = bronze["vacancy_id"].astype("int64")
bronze = bronze.drop_duplicates("vacancy_id")
df = silver.merge(bronze, on="vacancy_id", how="left")
df["description"] = df["description"].fillna("")
log("описаний найдено в bronze:", (df["description"] != "").sum())

df = df.sort_values(["published_at", "vacancy_id"], ascending=[False, False])
before = len(df)
df = df.drop_duplicates("description", keep="first")
log("дубликатов по description убрано:", before - len(df))
df = df.head(N)
log("в батче:", len(df), "вакансий, даты публикации от", df["published_at"].min(), "до", df["published_at"].max())
log("длина описания: медиана", int(df["description"].str.len().median()), "максимум", df["description"].str.len().max())

with open(BATCH, "w", encoding="utf-8") as f:
    for r in df.itertuples():
        f.write(json.dumps({"vacancy_id": int(r.vacancy_id), "name": r.name, "description": r.description},
                           ensure_ascii=False) + "\n")
log("записано в", BATCH)
log("первые 5:")
for r in df.head(5).itertuples():
    log(" ", r.published_at, r.vacancy_id, r.name)
