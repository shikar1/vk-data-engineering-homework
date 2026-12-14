import ast
import itertools
import json


def normalize(value):
    return " ".join((value or "").split()).casefold()


def parse_skills(value):
    value = (value or "").strip()
    if not value:
        return []
    if value.startswith("["):
        try:
            tokens = json.loads(value)
        except json.JSONDecodeError:
            tokens = ast.literal_eval(value)
        if not isinstance(tokens, list) or not all(isinstance(x, str) for x in tokens):
            raise ValueError("Expected a list of strings")
    else:
        tokens = value.split(";")
    return sorted({normalize(x) for x in tokens if x.strip()})


def checked_skills(value):
    try:
        return {"values": parse_skills(value), "valid": True}
    except (ValueError, SyntaxError, TypeError):
        return {"values": [], "valid": False}


def stacks(skills):
    return [list(c) for n in (1, 2, 3) for c in itertools.combinations(skills, n)]
