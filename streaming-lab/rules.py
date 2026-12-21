import re
import html

grades = {
    "lead": r"lead|team[ -]?lead|тим[ -]?лид\w*|ведущ\w*|руководител\w*",
    "senior": r"senior|sr|сень?ор\w*|синь?ор\w*|старш\w*",
    "middle": r"middle|mid|мидд?л\w*",
    "junior": r"junior|jr|джун\w*|стаж[её]р\w*|младш\w*|intern",
}
formats = {
    "гибрид": r"гибрид\w*|hybrid|смешанн\w* формат|частично удаленн\w*",
    "удалённо": r"удален\w*|дистанционн\w*|remote|из дома|на дому",
    "офис": r"офис\w*|on[ -]?site|office",
}

def clean(s):
    return " ".join(re.sub("<[^>]+>", " ", html.unescape(s)).lower().replace("ё","е").split())

def match(rules, text):
    return next((k for k,p in rules.items() if re.search(r"\b(?:"+p+r")\b",text)), None)

def decide(name, description):
    title, body = map(clean, (name, description))
    grade = match(grades,title) or match(grades,body) or "unknown"
    text = re.sub(r"\b(?:без |не )удален\w*|удален\w* (?:нет|не предусмотрена)|не remote\b"," ",title+" "+body)
    return grade, match(formats,text) or "не указано"

def select(rows):
    seen, batch = set(), []
    for r in sorted(rows,key=lambda x:(x["published_date"],int(x["vacancy_id"])), reverse=True):
        if r["description"] in seen:
            continue
        seen.add(r["description"])
        batch.append(dict(vacancy_id=int(r["vacancy_id"]),name=r["name"],description=r["description"]))
        if len(batch)==150:
            break
    if len({r["vacancy_id"] for r in batch}) != 150:
        raise ValueError("Expected 150 unique IDs")
    return batch
