"""Git-backed issue processing, version 2."""

import json
import math
import re

__version__ = "2.0.0a1"


class Error(Exception):
    def __init__(self, code, **details):
        super().__init__(code)
        self.code = code
        self.details = details

    def result(self):
        return {"error": self.code, **self.details}


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", value):
        raise Error("invalid_id")
    return value


def object_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Error("duplicate_key", key=key)
        result[key] = value
    return result


def finite_number(token):
    value = float(token)
    if not math.isfinite(value):
        raise Error("invalid_json")
    return value


def decode(data):
    try:
        return json.loads(data, object_pairs_hook=object_pairs, parse_float=finite_number,
                          parse_constant=finite_number)
    except (ValueError, UnicodeError) as exc:
        raise Error("invalid_json") from exc


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n").encode()
