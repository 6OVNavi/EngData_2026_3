from gold import build_stacks, write_gold
from common import Log, now, spark

log = Log("03_gold")
log("старт", now())
sp = spark("gold")
df = build_stacks(sp, min_n=30)
for k in (1, 2, 3):
    part = df.filter(f"k = {k}")
    log(f"k={k}: стеков {part.count()}, вхождений {part.groupBy().sum('vacancies').first()[0]}, "
        f"с медианой (порог 30) {part.filter('median_salary is not null').count()}")
tbl = write_gold(df)
snap = tbl.current_snapshot()
log("gold.stacks записана, снапшот", snap.snapshot_id, "строк", tbl.scan().to_arrow().num_rows)
log("готово", now())
