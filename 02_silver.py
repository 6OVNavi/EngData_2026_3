import pyarrow as pa
from pyiceberg.transforms import IdentityTransform
from pyspark.sql import functions as F

from common import VARIANT_EXCLUDE, VARIANT_REGEX, VARIANT_ROLE, Log, catalog, now, spark

log = Log("02_silver")
log("старт", now())
cat = catalog()
sp = spark("silver")

cols = ("vacancy_id", "published_at", "area", "name", "role", "salary_from", "salary_to",
        "currency", "gross", "experience", "schedule", "key_skills")
bronze = cat.load_table("bronze.vacancies").scan(selected_fields=cols).to_arrow()
df = sp.createDataFrame(bronze)
log("строк в bronze:", df.count())

# отбор варианта 9 — то же условие, что в ДЗ 3
df = df.filter((F.col("role") == VARIANT_ROLE)
               & F.lower("name").rlike(VARIANT_REGEX)
               & ~F.lower("name").rlike(VARIANT_EXCLUDE))
log("вакансий варианта:", df.count())

# приведение типов
df = (df
      .withColumn("vacancy_id", F.col("vacancy_id").cast("long"))
      .withColumn("published_at", F.to_date("published_at"))
      .withColumn("salary_from", F.col("salary_from").cast("double"))
      .withColumn("salary_to", F.col("salary_to").cast("double"))
      .withColumn("gross", F.col("gross") == "true"))

# навыки: строка "a; b; a" -> отсортированный список без пустых и повторов, как в ДЗ 3
df = df.withColumn("skills", F.array_sort(F.array_distinct(F.filter(
    F.transform(F.split(F.coalesce("key_skills", F.lit("")), ";"), lambda x: F.trim(x)),
    lambda x: x != ""))))

# зарплата как в ДЗ 3: середина вилки или указанная граница, только рубли
df = df.withColumn("salary_raw", F.when(F.col("currency") == "RUR", F.coalesce(
    (F.col("salary_from") + F.col("salary_to")) / 2, "salary_from", "salary_to")))
# на руки: если в вакансии указано gross = true, вычитаем НДФЛ 13 %
df = df.withColumn("salary_net", F.when(F.col("gross"), F.col("salary_raw") * 0.87)
                   .otherwise(F.col("salary_raw")))

# --- проверки качества ---
# 1. Обязательные поля. Без id вакансию не отличить от другой, без названия не проверить вариант,
#    без даты не положить в партицию по месяцу. Такие строки выкидываем.
bad = df.filter(F.col("vacancy_id").isNull() | F.col("name").isNull() | F.col("published_at").isNull())
log("проверка 1, нет обязательного поля (id, название, дата):", bad.count(), "строк выкинуто")
df = df.subtract(bad)

# 2. Дата публикации не из будущего и не раньше 2000 года. Ловим ошибки ввода и сбой разбора даты.
bad = df.filter((F.col("published_at") > F.current_date()) | (F.col("published_at") < F.lit("2000-01-01")))
log("проверка 2, дата публикации из будущего или до 2000:", bad.count(), "строк выкинуто")
df = df.subtract(bad)

# 3. Зарплата на руки от 10 000 до 2 000 000 рублей. Меньше — это обычно опечатка или почасовая ставка,
#    больше — лишние нули. Вакансию оставляем (навыки нужны для числа вакансий), а зарплату обнуляем,
#    чтобы она не попала в медиану.
out = F.col("salary_net").isNotNull() & ~F.col("salary_net").between(10000, 2000000)
log("проверка 3, зарплата вне 10 000 – 2 000 000:", df.filter(out).count(), "зарплат обнулено")
df = df.withColumn("salary_net", F.when(out, None).otherwise(F.col("salary_net")))

# 4. Навыки разобраны правильно: нет пустых строк, нет пробелов по краям, нет повторов.
#    Ловим ошибку в самом разборе: любая такая строка дала бы лишние пары навыков. Должно быть 0.
bad = df.filter(F.exists("skills", lambda x: (x == "") | (x != F.trim(x)))
                | (F.size("skills") != F.size(F.array_distinct("skills"))))
n = bad.count()
log("проверка 4, неверно разобранные навыки:", n)
assert n == 0, "навыки разобраны с ошибкой"

# 5. Одна строка на вакансию. Повтор vacancy_id посчитал бы вакансию дважды во всех стеках. Должно быть 0.
n = df.groupBy("vacancy_id").count().filter("count > 1").count()
log("проверка 5, повторы vacancy_id:", n)
assert n == 0, "есть повторы vacancy_id"

df = df.withColumn("pub_month", F.date_format("published_at", "yyyy-MM")).drop("key_skills", "role")
df = df.select("vacancy_id", "pub_month", "published_at", "name", "area", "experience", "schedule",
               "currency", "gross", "salary_from", "salary_to", "salary_raw", "salary_net", "skills")
log("строк в silver:", df.count(), "из них с зарплатой на руки:", df.filter("salary_net is not null").count())
log("по месяцам:")
for r in df.groupBy("pub_month").count().orderBy("pub_month").collect():
    log(f"  {r['pub_month']}: {r['count']}")

data = df.toArrow()
cat.create_namespace_if_not_exists("silver")
if cat.table_exists("silver.vacancies"):
    cat.drop_table("silver.vacancies")
tbl = cat.create_table("silver.vacancies", schema=data.schema)
with tbl.update_spec() as spec:
    spec.add_field("pub_month", IdentityTransform(), "pub_month")
tbl.append(data)
tbl = cat.load_table("silver.vacancies")
log("партиционирование:", tbl.spec())
parts = sorted({t.file.partition[0] for t in tbl.scan().plan_files()})
log("партиций:", len(parts), parts)
log("готово", now())
