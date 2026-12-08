from common import Log, catalog, now

log = Log("04_compare_hw3")
log("старт", now())

# Числа из ДЗ 3: топ-10 из журнала MapReduce, медианы из журнала salary.py (порог 30 вакансий с зарплатой)
HW3_TOP = {
    1: [("Android", 1155), ("Kotlin", 1039), ("iOS", 882), ("Git", 822), ("Swift", 682),
        ("Android SDK", 605), ("Java", 590), ("Flutter", 391), ("MVVM", 330), ("ООП", 307)],
    2: [("Android + Kotlin", 760), ("Swift + iOS", 538), ("Android SDK + Kotlin", 503), ("Java + Kotlin", 484),
        ("Android + Android SDK", 454), ("Android + Java", 410), ("Android + Git", 368),
        ("Android SDK + Java", 330), ("Git + Kotlin", 294), ("Git + iOS", 280)],
    3: [("Android + Android SDK + Kotlin", 385), ("Android + Java + Kotlin", 355),
        ("Android SDK + Java + Kotlin", 282), ("Android + Android SDK + Java", 250),
        ("Android + Git + Kotlin", 225), ("Android + Android SDK + Git", 177),
        ("Android SDK + Git + Kotlin", 177), ("Git + Java + Kotlin", 160), ("Git + Swift + iOS", 152),
        ("Android + Kotlin + MVVM", 151)],
}
HW3_MEDIANS = [("Kotlin", 330, 200000), ("Android", 457, 160000), ("Android SDK", 206, 175000),
               ("Java", 202, 160000), ("Swift", 192, 175000), ("Flutter", 196, 140000), ("ООП", 138, 140000),
               ("Dart", 134, 135000), ("JavaScript", 91, 125000), ("SOLID", 69, 200000)]

tbl = catalog().load_table("gold.stacks")
gold = tbl.scan().to_pandas()
all_ok = True
for k, ref in HW3_TOP.items():
    top = gold[gold.k == k].sort_values(["vacancies", "stack"], ascending=[False, True]).head(10)
    got = list(zip(top["stack"], top.vacancies))
    ok = got == ref
    all_ok &= ok
    log(f"\nk={k}, топ-10 по числу вакансий: {'СОВПАЛО с ДЗ 3' if ok else 'НЕ СОВПАЛО'}")
    log(f"  {'стек':<34} {'ДЗ 3':>6} {'Spark':>6} {'медиана на руки':>16}")
    for (s, n), (s2, n2, med) in zip(ref, zip(top["stack"], top.vacancies, top.median_salary)):
        med = "" if med != med or med is None else f"{med:,.0f}".replace(",", " ")
        log(f"  {s2:<34} {n if s == s2 else '≠ ' + s:>6} {n2:>6} {med:>16}")

log("\nМедианы одиночных навыков, порог 30 вакансий с зарплатой:")
log(f"  {'навык':<12} {'ДЗ 3: n':>8} {'медиана':>9} {'Spark как в ДЗ 3: n':>20} {'медиана':>9} {'на руки: n':>11} {'медиана':>9}")
singles = gold[gold.k == 1].set_index("stack")
med_ok = True
for s, n, med in HW3_MEDIANS:
    r = singles.loc[s] if s in singles.index else None
    if r is None:
        log(f"  {s:<12} навыка нет в витрине")
        med_ok = False
        continue
    same = int(r.with_salary_raw) == n and r.median_salary_raw == med
    med_ok &= same
    log(f"  {s:<12} {n:>8} {med:>9,.0f} {int(r.with_salary_raw):>20} {r.median_salary_raw:>9,.0f} "
        f"{int(r.with_salary):>11} {r.median_salary:>9,.0f}".replace(",", " "))
log("\nмедианы по правилу ДЗ 3:", "СОВПАЛИ" if med_ok else "НЕ СОВПАЛИ")
log("итог сверки топ-10:", "СОВПАЛИ" if all_ok else "ЕСТЬ РАСХОЖДЕНИЯ")

snap = tbl.current_snapshot().snapshot_id
tbl.manage_snapshots().create_tag(snap, "hw3").commit()
tbl = catalog().load_table("gold.stacks")
log("\nметка hw3 поставлена на снапшот", snap)
log("ссылки таблицы:", {name: ref.snapshot_id for name, ref in tbl.metadata.refs.items()})
log("готово", now())
