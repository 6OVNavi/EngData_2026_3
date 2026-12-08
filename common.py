import os
from datetime import datetime

from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession

CSV = os.environ.get("CSV", "/data/it_vacancies_2024.csv")
LAKE = os.environ.get("LAKE", "/work/lakehouse")

VARIANT_ROLE = "Программист, разработчик"
VARIANT_REGEX = r"\bios\b|android|flutter|react[ -]?native|\bkmp\b|multiplatform|мобильн|\bmobile\b"
VARIANT_EXCLUDE = r"\bqa\b|\baqa\b|тестиров|\btest"

os.makedirs(f"{LAKE}/warehouse", exist_ok=True)
os.makedirs("logs", exist_ok=True)


def catalog():
    return SqlCatalog("lake", uri=f"sqlite:///{LAKE}/catalog.db", warehouse=f"file://{LAKE}/warehouse")


def spark(name):
    s = (SparkSession.builder.appName(name).master("local[*]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


class Log:
    def __init__(self, name):
        self.f = open(f"logs/{name}.txt", "w", encoding="utf-8")

    def __call__(self, *parts):
        line = " ".join(str(p) for p in parts)
        print(line)
        self.f.write(line + "\n")
        self.f.flush()


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
