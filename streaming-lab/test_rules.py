import unittest, json
from pathlib import Path
from rules import select, decide
from jsonschema import Draft202012Validator

class Tests(unittest.TestCase):
    def test_select(self):
        rows = [dict(vacancy_id=str(i),name="DevOps",description=str(i),published_date=1) for i in range(160)]
        rows += [dict(rows[159],published_date=2,vacancy_id="3"),dict(rows[0],description="159 ",vacancy_id="199")]
        self.assertEqual([x["vacancy_id"] for x in select(rows)],[3,199,*range(158,10,-1)])
    def test_title(self):
        self.assertEqual(decide("Junior DevOps","senior работает в офисе"),("junior","офис"))
    def test_tail(self):
        self.assertEqual(decide("Старший инженер","a "*50000+"УДАЛЁННО"),("senior","удалённо"))
    def test_hybrid(self):
        self.assertEqual(decide("Тимлид","Гибридный формат, офис"),("lead","гибрид"))
    def test_unknown(self):
        self.assertEqual(decide("DevOps","Linux"),("unknown","не указано"))
    def test_negative(self):
        self.assertEqual(decide("Мидл","без удалёнки, в офисе"),("middle","офис"))
    def test_schemas(self):
        for f in ["answers.json","vacancies.json"]:
            Draft202012Validator.check_schema(json.loads(Path(f).read_text()))
