"""Compare the typed view with fixture expectations and the canonical ClickHouse query."""

import json
import sys
from pathlib import Path

from article3_bootstrap_oracle import decode_cell

COLUMNS = dict(id=20, amount_cents=20, status=25, items=25, note=25,
               small=21, medium=23, label=1043, paid=16)
INTEGER_WIDTHS = {20: 8, 21: 2, 23: 4}


def rows(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def decoded_row(row):
    cells = {int(cell[0]): cell for cell in row["explicit_cells"]}
    assert len(cells) == len(row["explicit_cells"]) == len(COLUMNS)
    values = {}
    for ordinal, (name, oid) in enumerate(COLUMNS.items()):
        cell = cells[ordinal]
        if cell[1] == "explicit_null":
            values[name] = None
            continue
        raw = decode_cell(cell, oid)
        if oid in INTEGER_WIDTHS:
            assert len(raw) == INTEGER_WIDTHS[oid], name
            values[name] = int.from_bytes(raw, "big", signed=True)
        elif oid == 16:
            assert raw in (b"\x00", b"\x01")
            values[name] = raw == b"\x01"
        else:
            values[name] = raw.decode()
    assert values["id"] == json.loads(row["canonical_key"])[0]["value"]
    return values


def main():
    expected_rows = rows(sys.argv[1])
    canonical = sorted(map(decoded_row, rows(sys.argv[2])), key=lambda row: row["id"])
    view = rows(sys.argv[3])
    assert [row["id"] for row in expected_rows] == [-7, 4, 12]
    assert [row["id"] for row in view] == [-7, 4, 12]
    for expected, decoded, typed in zip(expected_rows, canonical, view, strict=True):
        assert expected == decoded == typed, expected["id"]
    assert view[0]["items"] == "é" * 6000
    assert view[1]["note"] == "" and view[2]["note"] is None
    assert view[1]["small"] == -32768 and view[1]["medium"] == -2147483648
    assert view[1]["label"] == "漢字" and view[1]["paid"] is False
    assert view[2]["items"] == "fresh items" and view[2]["label"] == "" and view[2]["paid"] is True
    print("ARTICLE4_VIEWS_CONVERGENCE_OK keys=-7,4,12")


if __name__ == "__main__":
    main()
