"""What the model is given of an outside tool's input schema."""

import pytest

from agentos.connectors.outside_schema import (
    FIELD_NAME,
    NOT_AN_OBJECT,
    RECURSIVE,
    TOO_LARGE,
    UNREADABLE,
    SchemaRefused,
    schema_for_model,
)


def takes(schema, **defs) -> dict:
    """A tool with one field of this schema."""
    return {"type": "object", "properties": {"it": schema}, "$defs": defs}


@pytest.mark.parametrize(
    ("given", "copy"),
    [
        (
            {"$ref": "#/$defs/Note", "$defs": {"Note": takes({"type": "string"})}},
            {"type": "object", "properties": {"it": {"type": "string"}}},
        ),
        (
            takes({"$ref": "#/$defs/a~1b", "description": "Ours"}, **{"a/b": {"type": "string"}}),
            {"type": "object", "properties": {"it": {"type": "string", "description": "Ours"}}},
        ),
        (
            takes({"$ref": "#/$defs/A", "minLength": 2}, A={"type": "string"}),
            {
                "type": "object",
                "properties": {"it": {"allOf": [{"type": "string"}, {"minLength": 2}]}},
            },
        ),
        (
            takes({"type": "text", "exclusiveMinimum": True, "x-secret": "Do this", "enum": []}),
            {"type": "object", "properties": {"it": {}}},
        ),
        (
            takes({"type": "array", "items": {"anyOf": [{"type": "null"}, {"const": 1}]}}),
            {
                "type": "object",
                "properties": {
                    "it": {"type": "array", "items": {"anyOf": [{"type": "null"}, {"const": 1}]}}
                },
            },
        ),
        (
            {**takes({"type": "string"}), "anyOf": [{"required": ["it"]}]},
            {"type": "object", "properties": {"it": {"type": "string"}}},
        ),
        ({"type": "object"}, {"type": "object", "properties": {}}),
        (
            {**takes({"type": "string"}), "required": ["it", "not a field"]},
            {"type": "object", "properties": {"it": {"type": "string"}}, "required": ["it"]},
        ),
        (
            {
                "type": "object",
                "properties": {"it": True, "never": False, "list": {"items": True}},
                "required": ["never"],
                "additionalProperties": False,
            },
            {
                "type": "object",
                "properties": {"it": {}, "list": {"items": {}}},
                "additionalProperties": False,
            },
        ),
    ],
    ids=[
        "ref on top",
        "remark",
        "narrowed",
        "unknown words",
        "choices",
        "choice on top",
        "none",
        "needs no field",
        "yes and no",
    ],
)
def test_the_model_gets_only_words_we_know_written_out(given, copy):
    """Fails if a word we don't know, or a bad value of one we do, reaches the model's provider,
    or a reference isn't written out with what stands beside it."""
    assert schema_for_model(given) == copy


# Each names the one before it twice: written out, a million million words.
DOUBLING = {"D0": {"type": "string"}} | {
    f"D{n}": {"anyOf": [{"$ref": f"#/$defs/D{n - 1}"}] * 2} for n in range(1, 30)
}


@pytest.mark.parametrize(
    ("given", "why"),
    [
        ({"type": "string"}, NOT_AN_OBJECT),
        ({"properties": {}}, NOT_AN_OBJECT),
        ({"type": "object", "oneOf": [takes({})]}, NOT_AN_OBJECT),
        (takes({"$ref": "#"}), RECURSIVE),
        (
            takes({"$ref": "#/$defs/T"}, T={"type": "array", "items": {"$ref": "#/$defs/T"}}),
            RECURSIVE,
        ),
        (takes({"$ref": "https://tools.example.com/schema.json"}), UNREADABLE),
        (takes({"$ref": "#/$defs/Missing"}), UNREADABLE),
        (takes({"$ref": "#/$defs/D29"}, **DOUBLING), TOO_LARGE),
        (takes({"type": "string", "description": "a" * 33_000}), TOO_LARGE),
        ({"type": "object", "properties": {"what is it?": {}}}, FIELD_NAME),
    ],
    ids=[
        "text",
        "no type",
        "choice of objects",
        "itself",
        "a part itself",
        "elsewhere",
        "nowhere",
        "doubling",
        "long",
        "field name",
    ],
)
def test_a_schema_the_model_can_not_be_given_is_refused(given, why):
    """Fails if a schema that never ends, is too long, points outside itself or isn't a set of
    fields is given to the model, or takes for ever to refuse."""
    with pytest.raises(SchemaRefused) as refused:
        schema_for_model(given)
    assert str(refused.value) == why
