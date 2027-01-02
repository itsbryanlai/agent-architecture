"""What a tool's schema lets through, and what the refusal says about the rest."""

import pytest

from agentos.connectors.input_check import MAX_SHOWN, check_input

SECRET = "salary-of-bob"


def of(**properties) -> dict:
    return {"type": "object", "properties": properties}


TEXT = {"type": "string"}
PERSON = {**of(name=TEXT, age={"type": "integer"}), "required": ["name"]}


@pytest.mark.parametrize(
    ("schema", "value", "problem"),
    [
        (of(a=TEXT), {"a": "x"}, None),
        (of(a=TEXT), [SECRET], "the input must be an object"),
        (of(a=TEXT), {"a": 7}, "'a' must be a string"),
        ({**of(a=TEXT), "required": ["a"]}, {}, "missing required field 'a'"),
        (of(a=TEXT), {"b": SECRET}, "unexpected field 'b'"),
        ({**of(a=TEXT), "additionalProperties": True}, {"b": SECRET}, None),
        ({**of(), "additionalProperties": TEXT}, {"b": 7}, "'b' must be a string"),
        (of(p=PERSON), {"p": {"name": "x", "age": 3}}, None),
        (of(p=PERSON), {"p": {"age": 3}}, "missing required field 'p.name'"),
        (of(p=PERSON), {"p": {"name": "x", "age": SECRET}}, "'p.age' must be an integer"),
        (of(p=PERSON), {"p": {"name": "x", "pay": SECRET}}, "unexpected field 'p.pay'"),
        (of(p={"type": "object"}), {"p": {"any": SECRET}}, None),
        (
            of(rows={"type": "array", "items": TEXT}),
            {"rows": ["x", 7]},
            "'rows[1]' must be a string",
        ),
        (
            of(rows={"type": "array", "items": PERSON}),
            {"rows": [{}]},
            "missing required field 'rows[0].name'",
        ),
        (of(a={"type": ["string", "null"]}), {"a": None}, None),
        (of(a={"type": ["string", "null"]}), {"a": 7}, "'a' must be a string or null"),
        (of(a=TEXT), {"a": None}, "'a' must be a string"),
        (of(a={"type": "integer"}), {"a": True}, "'a' must be an integer"),
        (of(a={"enum": ["x", None]}), {"a": None}, None),
        (of(a={"enum": ["x"]}), {"a": SECRET}, "'a' is not one of the allowed values"),
        (of(a={"enum": [1]}), {"a": True}, "'a' is not one of the allowed values"),
        (of(a={"enum": [{"k": [1]}]}), {"a": {"k": [1.0]}}, None),
    ],
)
def test_the_input_fits_or_the_refusal_names_the_field_and_no_value(schema, value, problem):
    """Fails if input that does not fit is let through, input that fits is refused, or a refusal
    repeats what the model wrote."""
    assert check_input(schema, value) == problem


def test_a_name_the_model_made_up_is_cleaned_and_cut():
    """Fails if a long or odd field name reaches the history as the model wrote it."""
    made_up = "bob@example.com earns " + "9" * 500

    problem = check_input(of(a=TEXT), {made_up: 1})

    assert problem == f"unexpected field '{('bob_example_com_earns_' + '9' * 500)[:MAX_SHOWN]}'"


def _deep(levels: int) -> tuple[dict, dict]:
    schema, value = {}, 1
    for _ in range(levels):
        schema, value = of(a=schema), {"a": value}
    return schema, value


@pytest.mark.parametrize(
    ("schema", "value", "problem"),
    [
        (*_deep(500), "the input is nested too deeply"),
        (
            of(rows={"type": "array", "items": {"enum": [[0] * 1000 + [n] for n in range(1000)]}}),
            {"rows": [[0] * 1001] * 1000},
            "the input is too large",
        ),
        (
            of(rows={"type": "array", "items": {"type": "object", "required": ["x"] * 1000}}),
            {"rows": [{"x": 1}] * 1000},
            "the input is too large",
        ),
    ],
    ids=["nested", "a long enum", "a long required list"],
)
def test_no_schema_keeps_the_check_busy(schema, value, problem):
    """Fails if a schema and a value together cost more than the check's budget."""
    assert check_input(schema, value) == problem
