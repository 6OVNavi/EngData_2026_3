# Усложнение: работа с теми же таблицами Iceberg напрямую из Spark SQL.
# Spark подключается к тому же каталогу SQLite, что и PyIceberg, через JdbcCatalog Iceberg.
import glob
import os

from pyspark.sql import SparkSession

from common import LAKE, Log, now

JARS = ",".join(sorted(glob.glob(os.environ.get("JARS", "/opt/jars") + "/*.jar")))

log = Log("06_spark_sql")
log("старт", now())
sp = (SparkSession.builder.appName("spark_sql").master("local[*]")
      .config("spark.jars", JARS)
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.lake.type", "jdbc")
      .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{LAKE}/catalog.db")
      .config("spark.sql.catalog.lake.warehouse", f"file://{LAKE}/warehouse")
      .config("spark.sql.catalog.lake.jdbc.schema-version", "V1")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.showConsoleProgress", "false")
      .getOrCreate())
sp.sparkContext.setLogLevel("ERROR")


def q(title, sql):
    log(f"\n-- {title}\n{sql.strip()}")
    df = sp.sql(sql)
    log(df._jdf.showString(30, 60, False))


q("таблицы каталога", "SHOW TABLES IN lake.silver")
q("silver по месяцам публикации", """
SELECT pub_month, count(*) AS vacancies, count(salary_net) AS with_salary,
       percentile(salary_net, 0.5) AS median_net
FROM lake.silver.vacancies GROUP BY pub_month ORDER BY pub_month""")
q("партиции silver из метаданных", "SELECT partition, record_count, file_count FROM lake.silver.vacancies.partitions ORDER BY partition")
q("топ-10 пар в текущей версии витрины", """
SELECT stack, vacancies, with_salary, median_salary FROM lake.gold.stacks
WHERE k = 2 ORDER BY vacancies DESC, stack LIMIT 10""")
q("история снапшотов витрины", "SELECT committed_at, snapshot_id, parent_id, operation FROM lake.gold.stacks.snapshots ORDER BY committed_at")
q("метки и ветки", "SELECT name, type, snapshot_id FROM lake.gold.stacks.refs")
q("сравнение версий: hw3 и текущая", """
SELECT o.k,
       count(*) AS stacks,
       count(o.median_salary) AS with_median_hw3,
       count(n.median_salary) AS with_median_now
FROM lake.gold.stacks VERSION AS OF 'hw3' o
JOIN lake.gold.stacks n ON o.k = n.k AND o.stack = n.stack
GROUP BY o.k ORDER BY o.k""")
q("стеки, у которых медиана появилась после снижения порога", """
SELECT n.k, n.stack, n.with_salary, n.median_salary
FROM lake.gold.stacks n
JOIN lake.gold.stacks VERSION AS OF 'hw3' o ON o.k = n.k AND o.stack = n.stack
WHERE o.median_salary IS NULL AND n.median_salary IS NOT NULL
ORDER BY n.with_salary DESC, n.stack LIMIT 10""")
log("готово", now())
