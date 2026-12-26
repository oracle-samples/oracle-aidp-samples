"""Drafted repairs: prompt, extraction, validation (stub Spark parser), the two gate rules, the ledger rows, and the
drain that turns an approved statement_repair into a runbook."""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from nightshift import draft as D
from nightshift import gate, ledger
from nightshift.types import Action, TickContext
from nightshift.watch import checked_watch, walk_tree

NOW = datetime(2026, 11, 3, 3, 0, 0, tzinfo=timezone.utc)
GOOD = ("MERGE INTO demo.silver.sensor_reading t USING demo.bronze.sensor_reading_raw s "
        "ON t.sensor_id = s.sensor_id AND t.event_ts = s.event_ts WHEN NOT MATCHED THEN INSERT *")
UPSERT = ("MERGE INTO demo.silver.sensor_reading t USING demo.bronze.sensor_reading_raw s "
          "ON t.sensor_id = s.sensor_id AND t.event_ts = s.event_ts WHEN MATCHED AND s.ingest_ts >= t.ingest_ts THEN UPDATE SET * "
          "WHEN NOT MATCHED THEN INSERT *")
VALUES_DRAFT = ("MERGE INTO demo.silver.sensor_reading t USING demo.bronze.sensor_reading_raw s "
                "ON t.sensor_id = s.sensor_id WHEN MATCHED AND s.ingest_ts >= t.ingest_ts THEN UPDATE SET value = COALESCE(s.value, t.value) "
                "WHEN NOT MATCHED THEN INSERT (sensor_id, value, ingest_ts) VALUES (s.sensor_id, COALESCE(s.value, CAST(0 AS DOUBLE)), s.ingest_ts)")


# --------------------------------------------------------------------------------------------- prompt + extraction
def test_prompt_contains_facts_and_forces_the_reply_shape():
    p = D.build_prompt(GOOD, "demo.silver.sensor_reading", "demo.bronze.sensor_reading_raw",
                       ["sensor_id", "event_ts"], "ingest_ts", [("sensor_id", "string"), ("ingest_ts", "timestamp")],
                       ["revision"], {"revision": 50000}, attempt=0)
    assert "demo.silver.sensor_reading" in p and "Ordering column: ingest_ts" in p
    assert "revision" in p and "50000" in p and "<sql>" in p and "nothing else" in p
    assert len(p) <= D.PROMPT_MAX_CHARS
    assert D.build_prompt(GOOD, "t", "s", ["k"], "ts", [], [], None, attempt=1) != D.build_prompt(GOOD, "t", "s", ["k"], "ts", [], [], None, attempt=0)


# a wide table: the key and ordering columns sit at both ends, 200 measurement columns between them
WIDE = [("sensor_id", "string"), *[(f"measurement_value_{i:03d}", "decimal(18,4)") for i in range(200)],
        ("event_ts", "timestamp"), ("ingest_ts", "timestamp")]


def _prompt(statement=UPSERT, columns=WIDE, attempt=0):
    return D.build_prompt(statement, "demo.silver.sensor_reading", "demo.bronze.sensor_reading_raw", ["sensor_id", "event_ts"],
                          "ingest_ts", columns, ["late", "revision"], {"late": 3, "revision": 2}, attempt=attempt)


def _listed(prompt):
    return prompt.split("Columns: ", 1)[1].split("\n", 1)[0]


def test_a_prompt_that_fits_lists_every_column_as_before():
    p = _prompt(columns=WIDE[:40] + WIDE[-2:])
    assert _listed(p) == ", ".join(f"{c} {t}" for c, t in WIDE[:40] + WIDE[-2:])
    assert "not listed" not in p and len(p) <= D.PROMPT_MAX_CHARS


def test_a_prompt_that_only_just_fits_still_lists_every_column():
    """Exactly at the limit is not too long: nothing is taken from a prompt that was sent whole before."""
    columns = WIDE[:100]
    spare = D.PROMPT_MAX_CHARS - len(_prompt(columns=columns))
    columns = [*columns[:-1], (columns[-1][0], columns[-1][1] + "x" * spare)]
    p = _prompt(columns=columns)
    assert len(p) == D.PROMPT_MAX_CHARS and "not listed" not in p
    assert _listed(p) == ", ".join(f"{c} {t}" for c, t in columns)


@pytest.mark.parametrize("attempt", [0, 1, 2])
def test_a_wide_table_shortens_the_column_list_and_keeps_everything_else(attempt):
    """The prompt used to be cut at the end, where the statement and the final instruction are: on a wide table the
    model was asked to repair a statement it was not given. What gives way now is the column list."""
    p = _prompt(attempt=attempt)
    assert len(p) <= D.PROMPT_MAX_CHARS
    assert f"<sql>\n{UPSERT}\n</sql>\n" in p and p.endswith("Answer with the corrected MERGE statement only.")
    assert "Rules for your answer:" in p and "- late: " in p and "- revision: " in p and "(differing rows: 2)" in p
    listed = _listed(p)
    for typed in ("sensor_id string", "event_ts timestamp", "ingest_ts timestamp"):   # key and ordering columns keep their type
        assert typed in listed
    shown = listed.count("decimal(18,4)") + 3
    assert 3 < shown < len(WIDE) and listed.endswith(f" (and {len(WIDE) - shown} more columns not listed)")
    assert D.PROMPT_MAX_CHARS - len(p) < 45                                            # the room that is left is used


def test_one_column_left_out_is_one_column():
    spare = D.PROMPT_MAX_CHARS - len(_prompt(columns=WIDE[:100]))
    columns = [*WIDE[:99], (WIDE[99][0], WIDE[99][1] + "x" * (spare + 1))]      # one character too long with every column
    listed = _listed(_prompt(columns=columns))
    assert listed.endswith(" (and 1 more column not listed)")


NARROW = [("sensor_id", "string"), ("ingest_ts", "timestamp")]                  # the whole list is shorter than "(2 columns, not listed)"


def _at_the_limit(attempt):
    """A statement whose prompt for this attempt is exactly PROMPT_MAX_CHARS on the two-column table."""
    spare = D.PROMPT_MAX_CHARS - len(_prompt(UPSERT, NARROW, attempt))
    return UPSERT.replace("INSERT *", "INSERT (sensor_id) VALUES (s.sensor_id" + " " * (spare - len("INSERT (sensor_id) VALUES (s.sensor_id)") + len("INSERT *")) + ")")


@pytest.mark.parametrize("attempt", [0, 1, 2])
def test_a_prompt_at_the_limit_on_a_narrow_table_is_sent_whole_as_before(attempt):
    """The three wordings differ in length. A prompt that fits with its own wording was sent whole before and still
    is: it is not refused because a longer wording would not fit, and no marker is used for it."""
    statement = _at_the_limit(attempt)
    p = _prompt(statement, NARROW, attempt)
    assert len(p) == D.PROMPT_MAX_CHARS and f"<sql>\n{statement}\n</sql>\n" in p
    assert _listed(p) == "sensor_id string, ingest_ts timestamp" and D._ATTEMPT_STYLE[attempt] in p
    assert _prompt_and_lists(statement, attempt, NARROW) == (p, {})


def test_an_attempt_whose_wording_does_not_fit_uses_the_shortest_wording_instead_of_refusing():
    """At the limit for the shortest wording, the longer ones do not fit even with no column listed. The statement is
    not refused for those attempts (it is refused for all or for none): they are sent with the shortest wording."""
    statement = _at_the_limit(0)
    shortest = min(D._ATTEMPT_STYLE, key=len)
    assert D._ATTEMPT_STYLE[0] == shortest
    for attempt in (1, 2):
        p = _prompt(statement, NARROW, attempt)
        assert p == _prompt(statement, NARROW, 0) and shortest in p


def test_columns_the_statement_names_are_listed_before_the_rest():
    statement = UPSERT.replace("UPDATE SET *", "UPDATE SET t.measurement_value_199 = s.measurement_value_199")
    listed = _listed(_prompt(statement))
    assert "measurement_value_199 decimal(18,4)" in listed and "measurement_value_198 decimal(18,4)" not in listed
    assert listed.index("measurement_value_000") < listed.index("measurement_value_199") < listed.index("event_ts timestamp")


def test_the_ordering_column_is_listed_although_the_statement_does_not_name_it():
    """An insert-only statement has no guard yet, so it does not name the ordering column. The repair is a guard on
    that column, and it is the last column of the table: it must not be one of those left out."""
    assert "ingest_ts" not in GOOD
    listed = _listed(_prompt(GOOD))
    assert "ingest_ts timestamp" in listed and listed.count("decimal(18,4)") < 200


def _long_values(n):
    """UPSERT with a VALUES expression of n terms: about 10 more characters per term."""
    return UPSERT.replace("INSERT *", "INSERT (sensor_id, v) VALUES (s.sensor_id, " + " + ".join(["s.value"] * n) + ")")


def test_a_long_statement_takes_the_room_and_the_column_list_only_says_how_many_there_are():
    none_listed = f"({len(WIDE)} columns, not listed)"
    fitting = []
    for n in range(380, 470):
        try:
            fitting.append((n, _listed(_prompt(_long_values(n)))))
        except D.PromptTooLong:
            break
    n = next(n for n, listed in fitting if listed == none_listed)      # the first statement that leaves room for no column
    assert fitting[0][1] != none_listed and fitting[-1][1] == none_listed
    p = _prompt(_long_values(n))
    assert len(p) <= D.PROMPT_MAX_CHARS and f"<sql>\n{_long_values(n)}\n</sql>\n" in p


def test_a_statement_too_long_for_the_prompt_is_refused_and_never_cut():
    statement = _long_values(900)
    with pytest.raises(D.PromptTooLong) as refused:
        _prompt(statement)
    assert f"the statement is {len(statement)}" in str(refused.value) and f"the limit is {D.PROMPT_MAX_CHARS}" in str(refused.value)


def test_whether_a_statement_fits_does_not_depend_on_the_attempt():
    """The three wordings differ in length. A statement on the edge is refused for all of them or for none, so a run
    never asks once and then finds the next attempt has no prompt."""
    seen = set()
    for n in range(380, 470):
        outcomes = set()
        for attempt in range(3):
            try:
                _prompt(_long_values(n), attempt=attempt)
                outcomes.add("fits")
            except D.PromptTooLong:
                outcomes.add("refused")
        assert len(outcomes) == 1, (n, outcomes)
        seen |= outcomes
    assert seen == {"fits", "refused"}                                 # the range does cross the edge


# --------------------------------------------------------------------------------------------- column lists as markers
NAMES = ["sensor_id", "event_ts", "ingest_ts", *[f"measurement_value_{i:03d}" for i in range(60)]]
HEAD = ("MERGE INTO demo.silver.sensor_reading t USING demo.bronze.sensor_reading_raw s "
        "ON t.sensor_id = s.sensor_id AND t.event_ts = s.event_ts ")
SET_LIST = ", ".join(f"t.{n} = s.{n}" for n in NAMES)
INSERT_LIST = "(" + ", ".join(NAMES) + ") VALUES (" + ", ".join(f"s.{n}" for n in NAMES) + ")"
# a statement that lists its 63 columns in both clauses: too long for the prompt even with no column listed
LISTED = (HEAD + "WHEN MATCHED AND s.ingest_ts > t.ingest_ts THEN UPDATE SET " + SET_LIST + " WHEN NOT MATCHED THEN INSERT " + INSERT_LIST)
LISTED_SHOWN = (HEAD + "WHEN MATCHED AND s.ingest_ts > t.ingest_ts THEN UPDATE SET [[SET_LIST_1]] WHEN NOT MATCHED THEN INSERT [[INSERT_LIST_1]]")


def test_mark_lists_hides_the_long_column_lists_and_restoring_them_gives_the_statement_back():
    shown, lists = D.mark_lists(LISTED)
    assert shown == LISTED_SHOWN
    assert lists == {"[[SET_LIST_1]]": SET_LIST, "[[INSERT_LIST_1]]": INSERT_LIST}
    assert D.restore_lists(shown, lists) == LISTED


LONG_SET = ", ".join(f"t.c{i:02d} = s.c{i:02d}" for i in range(12))                       # over the marker threshold
LONG_INSERT = "(" + ", ".join(f"c{i:02d}" for i in range(12)) + ") VALUES (" + ", ".join(f"s.c{i:02d}" for i in range(12)) + ")"


@pytest.mark.parametrize("statement, markers", [
    (UPSERT, []),                                                                       # SET * and INSERT * are already short
    (HEAD + "WHEN MATCHED THEN UPDATE SET t.value = s.value WHEN NOT MATCHED THEN INSERT (sensor_id, value) VALUES (s.sensor_id, s.value)",
     []),                                                                               # lists under the threshold stay as written
    (HEAD + f"WHEN MATCHED THEN UPDATE SET {LONG_SET} WHEN NOT MATCHED THEN INSERT *", ["[[SET_LIST_1]]"]),
    (HEAD + f"WHEN NOT MATCHED THEN INSERT {LONG_INSERT}", ["[[INSERT_LIST_1]]"]),
    (HEAD + f"WHEN NOT MATCHED THEN INSERT {LONG_INSERT} WHEN MATCHED THEN UPDATE SET {LONG_SET}", ["[[INSERT_LIST_1]]", "[[SET_LIST_1]]"]),
    # two matched clauses, each with its own list
    (HEAD + f"WHEN MATCHED AND s.v > 0 THEN UPDATE SET {LONG_SET} WHEN MATCHED THEN UPDATE SET {LONG_SET}, t.x = 1 "
            "WHEN NOT MATCHED THEN INSERT *", ["[[SET_LIST_1]]", "[[SET_LIST_2]]"]),
    # a CASE inside the list has its own WHEN: the list ends at the next clause, not there
    (HEAD + f"WHEN MATCHED THEN UPDATE SET t.a = CASE WHEN s.a > 0 THEN s.a ELSE t.a END, {LONG_SET} WHEN NOT MATCHED THEN INSERT *",
     ["[[SET_LIST_1]]"]),
    # text inside quotes, backticks and parentheses is not the statement's own keywords
    (HEAD + f"WHEN MATCHED THEN UPDATE SET t.note = 'WHEN NOT MATCHED THEN INSERT (x) VALUES (y)', t.`odd)name` = s.`odd)name`, {LONG_SET} "
            "WHEN NOT MATCHED THEN INSERT *", ["[[SET_LIST_1]]"]),
    (HEAD + "WHEN NOT MATCHED THEN INSERT (a, b, c) VALUES (COALESCE(s.a, CAST(0 AS DECIMAL(18,4))), 'it\\'s (not) a ) paren', "
            + ", ".join(["COALESCE(s.c, 0)"] * 8) + ")", ["[[INSERT_LIST_1]]"]),
    # written on several lines
    (HEAD + "\nWHEN MATCHED THEN\n  UPDATE SET\n    " + LONG_SET.replace(", ", ",\n    ") + "\nWHEN NOT MATCHED THEN\n  INSERT *", ["[[SET_LIST_1]]"]),
    # a statement that already holds marker text, or any [[...]], is left alone: its own text could not be told from a marker
    (HEAD + f"WHEN MATCHED THEN UPDATE SET t.note = '[[SET_LIST_1]]', {LONG_SET} WHEN NOT MATCHED THEN INSERT *", []),
    (HEAD + f"WHEN MATCHED AND s.status <> '[[void]]' THEN UPDATE SET {LONG_SET} WHEN NOT MATCHED THEN INSERT *", []),
    (HEAD + f"WHEN MATCHED THEN UPDATE SET t.set_list_1 = s.set_list_1, {LONG_SET} WHEN NOT MATCHED THEN INSERT *", []),
])
def test_mark_lists_finds_the_lists_of_the_statement_itself_and_always_restores_exactly(statement, markers):
    shown, lists = D.mark_lists(statement)
    assert list(lists) == markers
    assert D.restore_lists(shown, lists) == statement
    assert all(marker in shown and listed not in shown for marker, listed in lists.items())
    assert (shown == statement) == (not markers)


@pytest.mark.parametrize("set_list", [
    LONG_SET + ", t.src = 'etl'",                                        # ends with a string literal
    "`status` = s.`status`, " + LONG_SET,                                # starts with a backticked name
    LONG_SET + ", t.`odd name` = s.`odd name`",                          # ends with a backticked name
    't.note = "double quoted", ' + LONG_SET + ", t.v = (s.v)",           # ends with a parenthesis
    "t.path = r'C:\\tmp\\', " + LONG_SET,                                # a raw string ends at its quote, backslash or not
])
def test_a_set_marker_stands_for_the_whole_assignment_list_and_nothing_else(set_list):
    statement = HEAD + f"WHEN MATCHED THEN UPDATE SET {set_list} WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, 'x')"
    shown, lists = D.mark_lists(statement)
    assert lists == {"[[SET_LIST_1]]": set_list}
    assert shown == HEAD + "WHEN MATCHED THEN UPDATE SET [[SET_LIST_1]] WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, 'x')"


def test_an_insert_marker_stands_for_the_columns_and_the_values_also_without_spaces():
    statement = HEAD + "WHEN NOT MATCHED THEN INSERT" + LONG_INSERT.replace(") VALUES (", ")VALUES(")
    shown, lists = D.mark_lists(statement)
    assert shown == HEAD + "WHEN NOT MATCHED THEN INSERT[[INSERT_LIST_1]]"
    assert lists == {"[[INSERT_LIST_1]]": LONG_INSERT.replace(") VALUES (", ")VALUES(")}


def test_a_trailing_semicolon_is_not_part_of_the_last_list():
    """checked_watch accepts a statement that ends with ';'. Hidden in the list, it would come back in the middle of
    any reply that adds a clause after that list."""
    statement = HEAD + f"WHEN NOT MATCHED THEN INSERT * WHEN MATCHED THEN UPDATE SET {LONG_SET} ;\n"
    shown, lists = D.mark_lists(statement)
    assert lists == {"[[SET_LIST_1]]": LONG_SET} and shown.endswith("UPDATE SET [[SET_LIST_1]] ;\n")


def test_marking_is_exact_and_fast_on_any_text():
    """Whatever the text is, putting the lists back gives it again; and a long quoted or parenthesised run inside a
    list is scanned once, not once per character."""
    import random
    import time
    rnd = random.Random(11)
    words = ["UPDATE SET ", "INSERT ", "VALUES ", "WHEN MATCHED ", "WHEN NOT MATCHED ", "(", ")", "'", '"', "`", "\\", "[[", "]]", "[[x]]",
             "[[SET_LIST_1]]", "SET_LIST_2", ";", "\n", " ", "t.a = s.a, ", "r'", "é", "CASE WHEN x THEN y END, "]
    for _ in range(3000):
        text = "".join(rnd.choices(words, k=rnd.randint(0, 40)))
        for min_chars in (1, 20):
            shown, lists = D.mark_lists(text, min_chars)
            assert D.restore_lists(shown, lists) == text
    huge = HEAD + "WHEN MATCHED THEN UPDATE SET t.a = CASE WHEN s.k IN (" + ", ".join(["1"] * 60000) + ") THEN 1 ELSE 0 END, t.n = '" + " " * 150000 + "'"
    started = time.time()
    shown, lists = D.mark_lists(huge)
    assert time.time() - started < 2.0 and D.restore_lists(shown, lists) == huge and list(lists) == ["[[SET_LIST_1]]"]


def test_a_list_with_a_case_expression_is_hidden_whole():
    statement = HEAD + f"WHEN MATCHED THEN UPDATE SET t.a = CASE WHEN s.a > 0 THEN s.a ELSE t.a END, {LONG_SET} WHEN NOT MATCHED THEN INSERT *"
    shown, lists = D.mark_lists(statement)
    assert shown == HEAD + "WHEN MATCHED THEN UPDATE SET [[SET_LIST_1]] WHEN NOT MATCHED THEN INSERT *"
    assert lists["[[SET_LIST_1]]"].startswith("t.a = CASE WHEN") and lists["[[SET_LIST_1]]"].endswith("t.c11 = s.c11")


def test_marking_and_restoring_is_exact_on_random_statements():
    import random
    rnd = random.Random(7)
    pieces = ["t.a = s.a", "t.b = COALESCE(s.b, t.b)", "t.c = 'WHEN MATCHED THEN UPDATE SET x'", "t.`d)` = s.`d)`", "t.e = CASE WHEN s.e > 0 THEN 1 ELSE 0 END",
              "t.f = CAST(s.f AS DECIMAL(18,4))", "t.g = 'it\\'s'", "t.h = \"q)\"", "t.i = (s.i + (1 * (2)))"]
    for _ in range(500):
        clauses = []
        for _ in range(rnd.randint(1, 4)):
            if rnd.random() < 0.5:
                clauses.append("WHEN MATCHED " + rnd.choice(["", "AND s.ts >= t.ts "]) + "THEN UPDATE SET "
                               + rnd.choice(["*", rnd.choice([", ", ",\n  "]).join(rnd.choices(pieces, k=rnd.randint(1, 12)))]))
            else:
                n = rnd.randint(1, 14)
                clauses.append("WHEN NOT MATCHED THEN INSERT " + rnd.choice(
                    ["*", "(" + ", ".join(f"c{i}" for i in range(n)) + ")" + rnd.choice([" ", "\n"]) + "VALUES ("
                     + ", ".join(rnd.choice(["s.c", "COALESCE(s.c, 'x)')", "CAST(s.c AS INT)"]) for _ in range(n)) + ")"]))
        statement = HEAD + rnd.choice([" ", "\n"]).join(clauses)
        shown, lists = D.mark_lists(statement)
        assert D.restore_lists(shown, lists) == statement
        assert all(len(listed) >= D.LIST_MARKER_MIN_CHARS for listed in lists.values())


def test_restore_lists_with_nothing_hidden_is_the_statement():
    literal = HEAD + "WHEN MATCHED THEN UPDATE SET t.note = '[[SET_LIST_1]]' WHEN NOT MATCHED THEN INSERT *"
    assert D.restore_lists(literal, {}) == literal


def test_restore_lists_puts_a_list_back_where_its_marker_stands_and_leaves_a_reply_without_markers_alone():
    lists = {"[[SET_LIST_1]]": "t.a = s.a, t.b = 'x\\1 \\g<0>'", "[[INSERT_LIST_1]]": "(a) VALUES (s.a)"}
    reply = "MERGE INTO x t USING y s ON t.k = s.k WHEN MATCHED AND s.v > 0 THEN UPDATE SET [[SET_LIST_1]], t.seen = 1 WHEN NOT MATCHED THEN INSERT [[INSERT_LIST_1]]"
    assert D.restore_lists(reply, lists) == reply.replace("[[SET_LIST_1]]", lists["[[SET_LIST_1]]"]).replace("[[INSERT_LIST_1]]", "(a) VALUES (s.a)")
    assert D.restore_lists(UPSERT, lists) == UPSERT               # the model wrote * instead of a list: nothing to put back


@pytest.mark.parametrize("reply, named", [
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN NOT MATCHED THEN INSERT [[INSERT_LIST_2]]", "[[INSERT_LIST_2]]"),   # not given
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN NOT MATCHED THEN INSERT [[insert list 1]]", "[[insert list 1]]"),   # changed
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN NOT MATCHED THEN INSERT [INSERT_LIST_1]", "INSERT_LIST_1"),         # brackets lost
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN MATCHED THEN UPDATE SET SET_LIST_1", "SET_LIST_1"),
    # a marker stands once in the prompt: a reply that repeats it could grow without bound when the lists go back
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN MATCHED AND s.v > 0 THEN UPDATE SET [[SET_LIST_1]] WHEN MATCHED THEN UPDATE SET [[SET_LIST_1]]",
     "[[SET_LIST_1]] more than once"),
    # a list put back inside quotes or parentheses is not the list any more
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN MATCHED THEN UPDATE SET t.note = '[[SET_LIST_1]]'", "[[SET_LIST_1]] inside quotes or parentheses"),
    ("MERGE INTO x t USING y s ON t.k = s.k WHEN NOT MATCHED THEN INSERT ([[INSERT_LIST_1]]) VALUES (s.a)", "[[INSERT_LIST_1]] inside quotes or parentheses"),
])
def test_restore_lists_refuses_a_marker_the_prompt_did_not_give(reply, named):
    with pytest.raises(ValueError) as refused:
        D.restore_lists(reply, {"[[SET_LIST_1]]": "t.a = s.a", "[[INSERT_LIST_1]]": "(a) VALUES (s.a)"})
    assert named in str(refused.value)


def _prompt_and_lists(statement, attempt=0, columns=WIDE):
    return D.prompt_and_lists(statement, "demo.silver.sensor_reading", "demo.bronze.sensor_reading_raw", ["sensor_id", "event_ts"],
                              "ingest_ts", columns, ["late", "revision"], {"late": 3, "revision": 2}, attempt=attempt)


def test_a_statement_too_long_for_the_prompt_is_shown_with_markers_for_its_column_lists():
    with pytest.raises(D.PromptTooLong):                              # the statement as written does not fit
        _prompt(LISTED)
    prompt, lists = _prompt_and_lists(LISTED)
    assert len(prompt) <= D.PROMPT_MAX_CHARS and f"<sql>\n{LISTED_SHOWN}\n</sql>\n" in prompt
    assert prompt.endswith("Answer with the corrected MERGE statement only.")
    assert "t.measurement_value_059 = s.measurement_value_059" not in prompt
    assert ("[[SET_LIST_1]] stands for the assignments after UPDATE SET and [[INSERT_LIST_1]] stands for the whole "
            "\"(columns) VALUES (values)\" after INSERT") in prompt
    assert "Write each marker at most once, exactly as written" in prompt
    assert D.restore_lists(LISTED_SHOWN, lists) == LISTED
    assert "sensor_id string" in _listed(prompt) and "more columns not listed)" in _listed(prompt)   # the room goes to the columns


def test_a_statement_that_fits_is_shown_whole_and_the_prompt_is_the_same_text():
    for attempt in range(3):
        assert _prompt_and_lists(UPSERT, attempt) == (_prompt(UPSERT, attempt=attempt), {})
        assert "marker" not in _prompt(UPSERT, attempt=attempt)


def test_the_same_lists_are_hidden_whatever_the_attempt():
    assert len({tuple(_prompt_and_lists(LISTED, attempt)[1]) for attempt in range(3)}) == 1


def test_a_statement_too_long_even_with_markers_is_refused():
    statement = LISTED.replace("AND t.event_ts = s.event_ts ", "AND t.event_ts = s.event_ts" + " AND s.sensor_id = s.sensor_id" * 220 + " ")
    with pytest.raises(D.PromptTooLong) as refused:
        _prompt_and_lists(statement)
    assert "replaced by markers" in str(refused.value) and f"the statement is {len(statement)}" in str(refused.value)


@pytest.mark.parametrize("raw", [
    LISTED_SHOWN + " This keeps the newest row.",
    LISTED_SHOWN.replace("INSERT [[", "INSERT[[") + " This keeps the newest row.",
    "```sql\n" + LISTED_SHOWN + ";\n```",
    "Here is the fix:\n\n" + LISTED_SHOWN + "\n\nThe markers are kept: [[SET_LIST_1]] and [[INSERT_LIST_1]].",
])
def test_extract_sql_finds_the_end_of_a_statement_that_ends_with_an_insert_marker(raw):
    assert D.extract_sql(raw).replace("INSERT[[", "INSERT [[") == LISTED_SHOWN


def test_ai_generate_sql_escapes_and_refuses_openai():
    sql = D.ai_generate_sql("xai.grok-4.7", "it's a 'test'\\n")
    assert sql.startswith("SELECT ai_generate('xai.grok-4.7', '") and "it\\'s" in sql and "\\\\n" in sql
    with pytest.raises(ValueError, match="is refused: the draft step does not use openai"):   # a rule, not a missing entry
        D.ai_generate_sql("openai.gpt-5.4", "x")
    with pytest.raises(ValueError):
        D.ai_generate_sql(None, "x")


@pytest.mark.parametrize("raw, expected", [
    ("```sql\n" + UPSERT + ";\n```", UPSERT),
    ("Here is the fix:\n\n" + UPSERT + "\n\nThis keeps the newest row.", UPSERT),
    (UPSERT.replace(" USING ", "\n  USING ") + ";", UPSERT),
    (UPSERT + " This keeps the newest row.", UPSERT),                                  # same-line prose after INSERT *
    (VALUES_DRAFT + " This keeps the newest row.", VALUES_DRAFT),                      # balanced VALUES with calls inside
    (VALUES_DRAFT.replace(" WHEN NOT MATCHED", " WHEN NOT MATCHED") , VALUES_DRAFT),
    ("I cannot help with that.", None),
    ("", None), (None, None),
    # prose that names the statement before giving it: the statement starts where a MERGE INTO <table> ... USING does
    ("Here is the corrected MERGE INTO statement:\n" + UPSERT, UPSERT),
    ("I rewrote the MERGE INTO statement so the newest row wins.\n\n" + UPSERT + ";", UPSERT),
    ("The MERGE INTO statement using a guard on the ordering column:\n" + UPSERT, UPSERT),
    ("Fixed: " + UPSERT, UPSERT),
])
def test_extract_sql(raw, expected):
    assert D.extract_sql(raw) == expected


# --------------------------------------------------------------------------------------------- validation (stub parser)
class _Node:
    def __init__(self, tree): self._t = tree
    def toJSON(self): return json.dumps(self._t)


class _StubSpark:
    """A stand-in for the Spark parser: a tiny MERGE grammar good enough to produce the node classes walk_tree checks."""
    def __init__(self, extra_nodes=()): self.extra = list(extra_nodes)

    def _plan(self, stmt):
        s = stmt.lower()
        nodes = [{"class": "org.apache.spark.sql.catalyst.plans.logical.MergeIntoTable"},
                 {"class": "org...UnresolvedRelation"}, {"class": "org...UnresolvedRelation"},
                 {"class": "org...EqualTo"}, {"class": "org...UnresolvedAttribute"}, {"class": "org...InsertStarAction"}]
        if "when matched" in s:
            nodes += [{"class": "org...GreaterThanOrEqual"}, {"class": "org...UpdateStarAction"}]
        if "reflect(" in s:
            nodes.append({"class": "org...UnresolvedFunction", "nameParts": "[reflect]"})
        if "(select" in s:
            nodes = [n for n in nodes if "UnresolvedRelation" not in n["class"]] + [{"class": "org...UnresolvedRelation"}, {"class": "org...Project"}]
        return _Node(nodes + self.extra)

    class _J:
        def __init__(self, outer): self.o = outer
        def sessionState(self): return self
        def sqlParser(self): return self
        def parsePlan(self, stmt): return self.o._plan(stmt)

    @property
    def _jsparkSession(self): return _StubSpark._J(self)


def test_walk_tree_allowlist():
    seen, bad = walk_tree([{"class": "a.MergeIntoTable"}, {"class": "a.UnresolvedFunction", "nameParts": "[coalesce]"},
                           {"class": "a.UnresolvedFunction", "nameParts": ["reflect"]}, {"class": "a.ScalarSubquery"}])
    assert seen[0] == "MergeIntoTable" and bad == ["function reflect", "ScalarSubquery"]


def test_checked_watch_accepts_good_and_rejects_hostile():
    sp = _StubSpark()
    w = {"table": "demo.silver.sensor_reading", "ts": "ingest_ts", "source": "demo.bronze.sensor_reading_raw"}
    t, ts, keys, a = checked_watch(sp, {**w, "statement": GOOD})
    assert keys == ["sensor_id", "event_ts"] and a.template.startswith("MERGE INTO {target}")
    t, ts, keys, a = checked_watch(sp, {**w, "statement": UPSERT})
    assert a.has_ordering_guard
    for bad in [GOOD.replace("t.sensor_id = s.sensor_id", "reflect('x','y') = s.sensor_id"),
                GOOD.replace("USING demo.bronze.sensor_reading_raw s", "USING (SELECT * FROM x) s"),
                GOOD + "; DROP TABLE x", GOOD.replace("INTO demo.silver.sensor_reading", "INTO other.table"),
                GOOD.replace("USING demo.bronze.sensor_reading_raw", "USING delta.`/tmp/x`"),
                GOOD.replace("USING demo.bronze.sensor_reading_raw", "USING somewhere.else")]:
        with pytest.raises(ValueError):
            checked_watch(sp, {**w, "statement": bad})


def test_checked_watch_refuses_an_ordering_column_that_is_a_key():
    """GOOD joins on sensor_id and event_ts. Ordered by event_ts, a correction would be a new key and the revision
    check would exercise nothing; the entry is refused whether the keys come from the ON clause or from `key`."""
    sp = _StubSpark()
    w = {"table": "demo.silver.sensor_reading", "source": "demo.bronze.sensor_reading_raw", "statement": GOOD}
    with pytest.raises(ValueError, match="ordering column cannot be a key"):
        checked_watch(sp, {**w, "ts": "event_ts"})                                      # keys from the ON equalities
    with pytest.raises(ValueError, match="ordering column cannot be a key"):
        checked_watch(sp, {**w, "ts": "ingest_ts", "key": ["sensor_id", "INGEST_TS"]})  # declared keys, any case
    _, ts, keys, _ = checked_watch(sp, {**w, "ts": "event_ts", "key": ["sensor_id"]})   # the business key alone is graded
    assert (ts, keys) == ("event_ts", ["sensor_id"])


# --------------------------------------------------------------------------------------------- gate rules
def _ctx(verdicts):
    return TickContext(now_utc=NOW, budget_remaining_pct=80.0, projected_overrun_pct=0.0, llm_remaining_pct=50.0,
                       budget_source="ledger", kv={"tier": "high", "replay_verdicts": verdicts})


def _repair(draft_sha="d" * 64):
    return Action("statement_repair", "demo.silver.sensor_reading",
                  D.draft_action_params("demo.silver.sensor_reading", "s" * 64, "draft1", draft_sha, "xai.grok-4.7"))


def test_repair_without_verdict_is_denied_and_with_verdict_quarantined():
    audit = []
    eng = gate.PolicyEngine(gate.default_rules(), lambda d, a: audit.append(d), decision_counter=lambda *a: 0)
    d = eng.evaluate(_repair(), _ctx({}))
    assert d.decision == "deny" and d.rule_id == "verify.replay_required" and "NO_REPLAY_VERDICT" in d.reason
    d = eng.evaluate(_repair(), _ctx({"d" * 64: {"verdict": "silent_wrong", "age_hours": 0.1}}))
    assert d.decision == "deny" and "SILENT_WRONG" in d.reason
    d = eng.evaluate(_repair(), _ctx({"d" * 64: {"verdict": "replay_safe", "age_hours": 30.0}}))
    assert d.decision == "deny" and "STALE" in d.reason
    d = eng.evaluate(_repair(), _ctx({"d" * 64: {"verdict": "replay_safe", "age_hours": 0.5}}))
    assert d.decision == "quarantine" and d.rule_id == "tier.repair_quarantine"
    # the verdict must be for the draft's own hash, not the original statement's
    d = eng.evaluate(_repair(draft_sha="e" * 64), _ctx({"d" * 64: {"verdict": "replay_safe", "age_hours": 0.5}}))
    assert d.decision == "deny"
    assert len(audit) == 5


# --------------------------------------------------------------------------------------------- ledger rows
def test_repair_draft_rows_and_lookups():
    ops = "o.s"
    sql = ledger.insert_repair_draft(ops, {"statement_sha256": "s1", "draft_sha256": "d1", "model": "m", "table_name": "t",
                                           "draft_sql": "MERGE INTO t", "validation": "accepted", "verdict": "replay_safe",
                                           "diff_rows": 0, "attempt": 0}, NOW)
    assert "INSERT INTO o.s.repair_drafts" in sql and "'graded'" in sql and "CAST(0 AS BIGINT)" in sql
    rej = ledger.insert_repair_draft(ops, {"statement_sha256": "s1", "draft_sha256": "d2", "model": "m", "table_name": "t",
                                           "draft_sql": "nope", "validation": "rejected: no MERGE", "attempt": 1}, NOW)
    assert "'rejected'" in rej
    # one row per model call: the default draft_id carries tick and attempt, so the same text on a later tick is a new row
    same_text_later = ledger.insert_repair_draft(ops, {"tick_id": "t2", "statement_sha256": "s1", "draft_sha256": "d1", "model": "m",
                                                       "table_name": "t", "draft_sql": "MERGE INTO t", "validation": "accepted",
                                                       "verdict": "silent_wrong", "diff_rows": 3, "attempt": 0}, NOW)
    assert same_text_later.split("WHERE draft_id = ")[1] != sql.split("WHERE draft_id = ")[1]
    up = ledger.update_draft_status_sql(ops, "draft1", "approved", runbook_id="rb1", now=NOW)
    assert up.startswith("UPDATE o.s.repair_drafts SET status = 'approved'") and "runbook_id = 'rb1'" in up and up.endswith("'draft1'")
    guarded = ledger.update_draft_status_sql(ops, "draft1", "proposed", approval_id="ap1", now=NOW, only_from=("graded",))
    assert guarded.endswith("WHERE draft_id = 'draft1' AND status IN ('graded')")
    today = ledger.drafts_today_sql(ops, "s1", NOW)
    assert "FROM o.s.repair_drafts d LEFT JOIN o.s.approvals a ON a.approval_id = d.approval_id" in today
    assert "d.statement_sha256 = 's1'" in today and "INTERVAL 24 HOURS" in today and "AS failed_recent" in today
    decided = ledger.decided_draft_sql(ops, "d" * 64)
    assert decided.startswith("SELECT approval_id, status FROM o.s.approvals") and '"draft_sha256": "' + "d" * 64 in decided
    assert "'rejected'" in decided and "'expired'" not in decided
    latest = ledger.latest_replay_verdicts_sql(ops, 24, NOW)
    assert "ROW_NUMBER() OVER (PARTITION BY statement_sha256 ORDER BY created_at DESC, verdict_id DESC)" in latest and "age_hours" in latest
    assert "repair_drafts" in ledger.TABLE_ORDER and ledger.IDEMPOTENCY_KEY["repair_drafts"] == "draft_id"


# --------------------------------------------------------------------------------------------- drain: approved repair -> runbook
class _Store:
    def __init__(self, draft_sql, statement_sha="s" * 64, table="demo.silver.sensor_reading", validation="accepted"):
        self.sql = []; self.row = (draft_sql, table, "inc1", statement_sha, validation)

    def run_sql(self, sql):
        self.sql.append(sql)
        if "FROM o.s.repair_drafts WHERE draft_id" in sql:
            return [self.row]
        return []


def test_apply_statement_repair_writes_runbook_and_marks_draft():
    from nightshift.actuator import _apply_statement_repair
    sha = D.sha(UPSERT)
    a = Action("statement_repair", "demo.silver.sensor_reading",
               D.draft_action_params("demo.silver.sensor_reading", "s" * 64, "draft1", sha, "xai.grok-4.7"))
    st = _Store(UPSERT)
    out = _apply_statement_repair(st, "o.s", a, "reviewer", NOW)
    assert out["op"] == "runbook_upsert" and out["approved_by"] == "reviewer"
    joined = "\n".join(st.sql)
    assert "MERGE INTO o.s.runbooks" in joined and "STATEMENT_REPAIR" in joined
    assert "UPDATE o.s.repair_drafts SET status = 'approved'" in joined and "AND status IN ('proposed', 'graded')" in joined
    # refused: text changed since approval, graded for another statement, another table, or never accepted by the validator
    for bad in [_Store(UPSERT + " "), _Store(UPSERT, statement_sha="z" * 64), _Store(UPSERT, table="other.silver.t"),
                _Store(UPSERT, validation="rejected: no MERGE")]:
        with pytest.raises(ValueError):
            _apply_statement_repair(bad, "o.s", a, "reviewer", NOW)
        assert not any("runbooks" in s for s in bad.sql)


def test_draft_check_requires_a_declared_source():
    sp = _StubSpark()
    w = {"table": "demo.silver.sensor_reading", "ts": "ingest_ts", "statement": UPSERT}
    checked_watch(sp, w)                                   # a watch entry may leave the source implicit
    with pytest.raises(ValueError):
        checked_watch(sp, w, require_source=True)          # a model draft may not
    with pytest.raises(ValueError):
        checked_watch(sp, "not an object")
    t, ts, keys, a = checked_watch(sp, {**w, "source": "demo.bronze.sensor_reading_raw"}, require_source=True)
    assert a.source == "demo.bronze.sensor_reading_raw"


def test_a_merge_with_a_delete_branch_is_not_graded(monkeypatch):
    """The watched table is the statement's own output, so it holds no row the DELETE branch would remove; replay
    would pass without ever running it. Such a statement (watched or drafted) is refused with the reason."""
    from nightshift import watch

    def tree(_spark, stmt):
        return {"class": "x.MergeIntoTable", "children": [{"class": "x.UnresolvedRelation"}, {"class": "x.UnresolvedRelation"},
                                                          {"class": "x.DeleteAction"}, {"class": "x.InsertStarAction"}]}

    monkeypatch.setattr(watch, "parse_tree", tree)
    stmt = "MERGE INTO c.s.orders t USING c.b.orders s ON t.id = s.id WHEN MATCHED AND s.status = 'CANCELLED' THEN DELETE WHEN NOT MATCHED THEN INSERT *"
    with pytest.raises(ValueError, match="DELETE branch is not graded"):
        watch.checked_watch(None, {"table": "c.s.orders", "ts": "updated_at", "statement": stmt})
    assert "DeleteAction" not in watch.ALLOWED_NODES
