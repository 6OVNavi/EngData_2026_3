from datetime import datetime

from gold import build_stacks, write_gold
from common import Log, catalog, now, spark

log = Log("05_snapshots")
log("старт", now())
sp = spark("gold_v2")
df = build_stacks(sp, min_n=10)
tbl = write_gold(df)
log("витрина пересчитана с порогом 10 и перезаписана, снапшот", tbl.current_snapshot().snapshot_id)

log("\nИстория снапшотов gold.stacks:")
snaps = tbl.inspect.snapshots().to_pandas()
for _, r in snaps.iterrows():
    summary = dict(r.summary)
    parent = "" if r.parent_id != r.parent_id else int(r.parent_id)
    log(f"  {r.committed_at}  id={r.snapshot_id}  parent={parent}  {r.operation}  "
        f"записей добавлено={summary.get('added-records', 0)}  удалено={summary.get('deleted-records', 0)}")
log("\nИстория версий (history):")
for h in tbl.history():
    log(f"  {datetime.fromtimestamp(h.timestamp_ms / 1000):%Y-%m-%d %H:%M:%S}  id={h.snapshot_id}")
log("ссылки:", {name: ref.snapshot_id for name, ref in tbl.metadata.refs.items()})

old_id = tbl.snapshot_by_name("hw3").snapshot_id
old = tbl.scan(snapshot_id=old_id).to_pandas()
new = tbl.scan().to_pandas()
log(f"\nверсия hw3 (снапшот {old_id}): строк {len(old)}, порог {old.min_n.iloc[0]}")
log(f"новая версия (снапшот {tbl.current_snapshot().snapshot_id}): строк {len(new)}, порог {new.min_n.iloc[0]}")

log(f"\n{'k':>2} {'стеков':>8} {'с медианой hw3':>15} {'с медианой новая':>17}")
for k in (1, 2, 3):
    o, n = old[old.k == k], new[new.k == k]
    log(f"{k:>2} {len(n):>8} {o.median_salary.notna().sum():>15} {n.median_salary.notna().sum():>17}")

m = old.merge(new, on=["k", "stack"], suffixes=("_hw3", "_new"))
changed = m[(m.median_salary_hw3.fillna(-1) != m.median_salary_new.fillna(-1))]
same = m[m.median_salary_hw3.notna() & (m.median_salary_hw3 == m.median_salary_new)]
log(f"\nмедиана была и не изменилась: {len(same)} стеков")
log(f"медиана появилась только в новой версии: {len(changed)} стеков, примеры:")
for _, r in changed.sort_values("with_salary_new", ascending=False).head(10).iterrows():
    log(f"  k={r.k} {r['stack']:<34} вакансий с зп {r.with_salary_new:>3}  медиана {r.median_salary_new:,.0f}".replace(",", " "))
log("готово", now())
