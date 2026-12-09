import re

MODEL = "regex-v1"

# грейд: английские слова, русская транслитерация и синонимы; \w* после основы ловит окончания
# (сеньора, джуниора, старшего, удалённой), это простой стемминг по основе слова. «Старший», «ведущий»,
# «младший» считаются только рядом с «разработчик» и т.п., иначе «ведущие компании» дали бы senior
GRADES = [
    ("lead", r"\b(team ?lead|tech ?lead|teamlead|techlead|lead|тимлид\w*|техлид\w*|лид|руководител\w* (группы|команды|отдела|разработки))\b"),
    ("senior", r"\b(senior|сеньор\w*|синьор\w*|(старш|ведущ)\w* (\w+ )?(разработчик|программист|инженер|специалист|developer)\w*)\b"),
    ("middle", r"\b(middle|мидл\w*|миддл\w*)\b"),
    ("junior", r"\b(junior|джун\w*|джуниор\w*|младш\w* (\w+ )?(разработчик|программист|инженер|специалист|developer)\w*|стаж[её]р\w*|intern\w*)\b"),
]

FORMATS = {
    "гибрид": r"\b(гибрид\w*|hybrid|смешанн\w* (формат|график)\w*)\b",
    "удалённо": r"\b(удал[её]нн?\w*|remote|из дома|home ?office)\b",
    "офис": r"\b(офис\w*|office)\b",
}


def text_of(s):
    return (s or "").lower().replace("ё", "е")


def grade(name, description):
    # сначала название: там грейд пишут прямо (Senior iOS Developer); потом самое раннее упоминание в описании
    for text in (text_of(name), text_of(description)):
        found = []
        for g, rx in GRADES:
            m = re.search(rx, text)
            if m:
                found.append((m.start(), g))
        if found:
            return min(found)[1]
    return "unknown"


def work_format(name, description):
    text = text_of(name) + " " + text_of(description)
    hit = {f: re.search(rx, text) is not None for f, rx in FORMATS.items()}
    if hit["гибрид"] or (hit["удалённо"] and hit["офис"]):
        return "гибрид"
    if hit["удалённо"]:
        return "удалённо"
    if hit["офис"]:
        return "офис"
    return "не указано"
