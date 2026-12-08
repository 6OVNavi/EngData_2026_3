import pyarrow as pa
import pyarrow.csv as pacsv

from common import CSV, Log, catalog, now

log = Log("01_bronze")
log("старт", now(), "файл", CSV)

with open(CSV, encoding="utf-8-sig") as f:
    columns = f.readline().strip().split(",")

# все колонки читаем строками: типы приводим только в silver
table = pacsv.read_csv(
    CSV,
    read_options=pacsv.ReadOptions(encoding="utf-8"),
    parse_options=pacsv.ParseOptions(newlines_in_values=True),
    convert_options=pacsv.ConvertOptions(column_types={c: pa.string() for c in columns},
                                         strings_can_be_null=True),
)
log("прочитано строк:", table.num_rows, "колонок:", table.num_columns)

cat = catalog()
cat.create_namespace_if_not_exists("bronze")
if cat.table_exists("bronze.vacancies"):
    cat.drop_table("bronze.vacancies")
tbl = cat.create_table("bronze.vacancies", schema=table.schema)
tbl.append(table)

tbl = cat.load_table("bronze.vacancies")
log("таблица bronze.vacancies:", tbl.metadata_location)
log("схема:", ", ".join(f"{f.name}:{f.field_type}" for f in tbl.schema().fields))
log("строк в таблице:", tbl.scan(selected_fields=("vacancy_id",)).to_arrow().num_rows)
files = [t.file.file_path for t in tbl.scan().plan_files()]
log("файлов данных:", len(files), "формат:", files[0].rsplit(".", 1)[-1])
log("готово", now())
