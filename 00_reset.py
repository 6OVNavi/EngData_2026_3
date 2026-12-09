from common import ANSWERS_TABLE, catalog

# для повторного прогона: удалить таблицу ответов (silver и gold не трогает)
cat = catalog()
if cat.table_exists(ANSWERS_TABLE):
    cat.purge_table(ANSWERS_TABLE)
    print("таблица", ANSWERS_TABLE, "удалена")
