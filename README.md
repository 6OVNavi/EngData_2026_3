# ДЗ 8. Lakehouse на Iceberg и PySpark: медианные зарплаты по стекам навыков, вариант 9

Слои в таблицах Iceberg, каталог — файл SQLite `lakehouse/catalog.db`, таблицы — `lakehouse/warehouse/`.

| файл | что делает |
|:--|:--|
| `01_bronze.py` | весь CSV в `bronze.vacancies`, все колонки строкой, Parquet |
| `02_silver.py` | PySpark: отбор варианта 9, типы, навыки списком, зарплата на руки, 5 проверок качества, `silver.vacancies` с партициями по месяцу |
| `03_gold.py`, `gold.py` | PySpark: стеки из 1, 2, 3 навыков, число вакансий и медиана, `gold.stacks`, порог 30 |
| `04_compare_hw3.py` | сверка топ-10 и медиан с ДЗ 3, метка `hw3` |
| `05_snapshots.py` | порог 10, новая версия витрины, история снапшотов, сравнение с `hw3` |
| `06_spark_sql.py` | усложнение: те же таблицы из Spark SQL |

```
docker build -t hw8-spark .
docker run --rm -v "${PWD}:/work" -v "C:\rustfs\data:/data" hw8-spark python 01_bronze.py
```

Журналы запусков — `logs/`. Отчёт — `report.pdf`. Таблица bronze с полным CSV в репозиторий не кладётся, silver и gold лежат в `lakehouse/`.
