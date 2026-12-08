from pyspark.sql import functions as F

from common import catalog


def build_stacks(sp, min_n):
    """Стеки из 1, 2, 3 навыков одной вакансии: число вакансий и медиана зарплаты на руки.
    Медиана выводится, только если зарплата указана хотя бы в min_n вакансиях стека."""
    silver = catalog().load_table("silver.vacancies").scan(
        selected_fields=("vacancy_id", "skills", "salary_net", "salary_raw")).to_arrow()
    df = sp.createDataFrame(silver)
    s = df.select("vacancy_id", "salary_net", "salary_raw", F.explode("skills").alias("skill"))
    a, b, c = s.alias("a"), s.alias("b"), s.alias("c")
    k1 = s.select(F.lit(1).alias("k"), F.col("skill").alias("stack"), "salary_net", "salary_raw")
    k2 = (a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.skill") < F.col("b.skill")))
          .select(F.lit(2).alias("k"), F.concat_ws(" + ", "a.skill", "b.skill").alias("stack"),
                  F.col("a.salary_net").alias("salary_net"), F.col("a.salary_raw").alias("salary_raw")))
    k3 = (a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.skill") < F.col("b.skill")))
          .join(c, (F.col("b.vacancy_id") == F.col("c.vacancy_id")) & (F.col("b.skill") < F.col("c.skill")))
          .select(F.lit(3).alias("k"), F.concat_ws(" + ", "a.skill", "b.skill", "c.skill").alias("stack"),
                  F.col("a.salary_net").alias("salary_net"), F.col("a.salary_raw").alias("salary_raw")))
    agg = (k1.unionByName(k2).unionByName(k3).groupBy("k", "stack")
           .agg(F.count("*").alias("vacancies"),
                F.count("salary_net").alias("with_salary"),
                F.percentile("salary_net", 0.5).alias("med"),
                F.count("salary_raw").alias("with_salary_raw"),
                F.percentile("salary_raw", 0.5).alias("med_raw")))
    return (agg
            .withColumn("median_salary", F.when(F.col("with_salary") >= min_n, F.round("med")))
            .withColumn("median_salary_raw", F.when(F.col("with_salary_raw") >= min_n, F.col("med_raw")))
            .withColumn("min_n", F.lit(min_n))
            .select("k", "stack", "vacancies", "with_salary", "median_salary",
                    "with_salary_raw", "median_salary_raw", "min_n")
            .orderBy("k", F.desc("vacancies"), "stack"))


def write_gold(df):
    cat = catalog()
    cat.create_namespace_if_not_exists("gold")
    data = df.toArrow()
    if not cat.table_exists("gold.stacks"):
        cat.create_table("gold.stacks", schema=data.schema)
    tbl = cat.load_table("gold.stacks")
    tbl.overwrite(data)
    return cat.load_table("gold.stacks")
