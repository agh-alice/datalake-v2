"""JDL texts that are out to break the parser."""

from __future__ import annotations

import json
import random


def hostile_jdls(seed: int, count: int) -> list[str]:
    """Random JSON, well-formed and not, out of the pieces that are known to
    trouble parsers, plain and in production's escaped form."""
    rng = random.Random(seed)
    strings = ["", " ", "a", "\\ud800", "\\udc00x", "\\ud83d\\ude00", "\\u0000", "\\\\ud800", "\\\"", "\\/", "é", "\u2028",
               "2026-12-01T10:00:00Z", "2026-12-01", "true", "null", "NaN", "1", "{}", "x" * 300, "%s", "__", "\\n"]  # fmt: skip
    numbers = ["0", "-0", "-0.0", "1.0", "1e400", "-1e400", "1e1000000000000000000", "1e-1000000000000000000", "5e-324",
               "0.1234567890123456789", "123456789012345678901234567890", "1" * 5000, "NaN", "Infinity", "-Infinity", "1E5",
               "9007199254740993", "9007199254740993.0"]  # fmt: skip
    keys = ["TTL", "ttl", "CPUCores", "cpuCores", "cpu_cores", "LPMPassName", "LPMPASSNAME", "lpmpassname", "a__b", "a_b",
            "_dlt_id", "job_id", "jdl", "123", "!!!", "???", "ä", "ö", *strings]  # fmt: skip

    def value(depth):
        kind = rng.random()
        if kind < 0.35 or depth > 3:
            return f'"{rng.choice(strings)}"'
        if kind < 0.7:
            return rng.choice(numbers)
        if kind < 0.8:
            return rng.choice(["true", "false", "null"])
        if kind < 0.9:
            return "[" + ", ".join(value(depth + 1) for _ in range(rng.randrange(4))) + "]"
        return document(depth + 1)

    def document(depth=0):
        return "{" + ", ".join(f'"{rng.choice(keys)}": {value(depth)}' for _ in range(rng.randrange(6))) + "}"

    jdls = ["", "null", "[]", '"{}"', "{", "[" * 100_000, '{"a": ' * 5_000 + "1" + "}" * 5_000, "\\", '"', "\ufeff{}"]
    jdls += [f'{{"A": {n}}}' for n in numbers] + [f'{{"A": "{s}", "{s}": 1}}' for s in strings]
    while len(jdls) < count:
        text = document()
        if rng.random() < 0.1:
            cut = rng.randrange(len(text))
            text = text[:cut] + rng.choice(['"', "\\", "}", "\n", "", "\\u"]) + text[cut + 1 :]
        jdls.append(text)
    escaped = lambda text: json.dumps(text, ensure_ascii=rng.random() < 0.5)[1:-1]  # noqa: E731
    half_escaped = lambda text: escaped(text).replace("\\\\u", "\\u005cu")  # noqa: E731
    return [rng.choice([str, escaped, half_escaped])(text).replace("\0", "") for text in jdls]
