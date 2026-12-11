from digital_land.phase.parse import ParsePhase


def test_parse_keeps_header_when_there_are_no_rows():
    phase = ParsePhase()

    rows = list(phase.process(iter([{"line": ["WKT", "ID", "TITLE"]}])))

    assert rows == []
    assert phase.fieldnames == ["WKT", "ID", "TITLE"]


def test_parse_has_no_header_for_an_empty_stream():
    phase = ParsePhase()

    rows = list(phase.process(iter([])) or [])

    assert rows == []
    assert phase.fieldnames is None


def test_parse_builds_rows_from_header():
    phase = ParsePhase()

    rows = list(
        phase.process(iter([{"line": ["ID", "TITLE"]}, {"line": ["1", "Zone"]}]))
    )

    assert phase.fieldnames == ["ID", "TITLE"]
    assert rows == [{"row": {"ID": "1", "TITLE": "Zone"}, "entry-number": 1}]
