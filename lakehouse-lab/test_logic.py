import unittest
from logic import checked_skills, parse_skills, stacks


class LogicTests(unittest.TestCase):
    def test_normalization_and_deduplication(self):
        self.assertEqual(parse_skills(" Linux ;LINUX;  CI\t CD ;  ;Straße;STRASSE"), ["ci cd", "linux", "strasse"])

    def test_literal_and_json(self):
        self.assertEqual(parse_skills('["Python", "linux", " PYTHON "]'), ["linux", "python"])
        self.assertEqual(parse_skills("['Linux', 'Docker']"), ["docker", "linux"])

    def test_invalid_is_distinct_from_empty(self):
        self.assertFalse(checked_skills('[1, "Linux"]')["valid"])
        self.assertFalse(checked_skills('[broken')["valid"])
        self.assertTrue(checked_skills(None)["valid"])
        self.assertEqual(parse_skills(" ; "), [])

    def test_combinations_unordered_without_replacement(self):
        result = stacks(["a", "b", "c", "d"])
        self.assertEqual(len(result), 14)
        self.assertEqual(len({tuple(x) for x in result}), 14)
        self.assertNotIn(["b", "a"], result)
        self.assertEqual(stacks([]), [])


if __name__ == "__main__":
    unittest.main()
