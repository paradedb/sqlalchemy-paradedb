from __future__ import annotations

from paradedb import IndexOptions

import pytest
from sqlalchemy import Column, Index, Integer, MetaData, String, Table, Text
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import CompileError
from sqlalchemy.schema import CreateIndex

from paradedb import Tokenizer
from paradedb.sqlalchemy.indexing import (
    ParadeDBField,
    IndexMeta,
    VectorField,
    VectorIndexOptions,
    _extract_alias,
    _extract_paradedb_field_list,
    _extract_field_name,
    _extract_tokenizer_name,
    _extract_trailing_opclass,
    _is_paradedb_index,
    assert_indexed,
    validate_paradedb_index,
)
from paradedb.sqlalchemy.vector import Vector
from paradedb.sqlalchemy import tokenizer
from paradedb.sqlalchemy.errors import FieldNotIndexedError, InvalidArgumentError, InvalidIndexOptionError
from paradedb.sqlalchemy import pdb
from paradedb.sqlalchemy.expr import json_text


metadata = MetaData()
products = Table(
    "products",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("description", Text),
    Column("category", String),
    Column("metadata", JSONB),
    Column("embedding", Vector(3)),
)


def _sql(sql) -> str:
    return "\n".join(line.rstrip() for line in str(sql).split("\n")).strip()


def test_tokenizer_renderers_cover_public_wrappers():
    assert tokenizer.unicode_words(
        options={"alias": "description_unicode", "lowercase": True, "stemmer": "english"}
    ).render() == ("pdb.unicode_words('alias=description_unicode','lowercase=true','stemmer=english')")
    assert tokenizer.simple(
        options={"alias": "description_simple", "lowercase": True, "stemmer": "english"}
    ).render() == ("pdb.simple('alias=description_simple','lowercase=true','stemmer=english')")
    assert tokenizer.whitespace(options={"alias": "description_whitespace", "positions": True}).render() == (
        "pdb.whitespace('alias=description_whitespace','positions=true')"
    )
    assert tokenizer.icu(options={"alias": "description_icu", "lowercase": True}).render() == (
        "pdb.icu('alias=description_icu','lowercase=true')"
    )
    assert tokenizer.chinese_compatible(options={"alias": "description_cjk"}).render() == (
        "pdb.chinese_compatible('alias=description_cjk')"
    )
    assert tokenizer.jieba(options={"alias": "description_jieba", "lowercase": True}).render() == (
        "pdb.jieba('alias=description_jieba','lowercase=true')"
    )
    assert tokenizer.literal(options={"alias": "category_literal"}).render() == "pdb.literal('alias=category_literal')"
    assert tokenizer.literal_normalized(options={"alias": "category_exact"}).render() == (
        "pdb.literal_normalized('alias=category_exact')"
    )
    assert tokenizer.ngram(3, 8, options={"alias": "description_ngram", "prefix_only": True}).render() == (
        "pdb.ngram(3,8,'alias=description_ngram','prefix_only=true')"
    )
    assert tokenizer.edge_ngram(3, 8, options={"alias": "description_ngram"}).render() == (
        "pdb.edge_ngram(3,8,'alias=description_ngram')"
    )
    assert tokenizer.lindera("japanese", options={"alias": "description_jp"}).render() == (
        "pdb.lindera('japanese','alias=description_jp')"
    )
    assert tokenizer.regex_pattern(r"(?i)\\bh\\w*", options={"alias": "description_regex"}).render() == (
        "pdb.regex_pattern('(?i)\\\\bh\\\\w*','alias=description_regex')"
    )
    assert tokenizer.source_code(options={"alias": "description_source_code", "ascii_folding": True}).render() == (
        "pdb.source_code('alias=description_source_code','ascii_folding=true')"
    )
    assert Tokenizer("source_code", options={"alias": "description_source_code", "ascii_folding": True}).render() == (
        "pdb.source_code('alias=description_source_code','ascii_folding=true')"
    )


def test_tokenizer_invalid_argument_types():
    with pytest.raises(InvalidArgumentError):
        tokenizer.whitespace(options={"invalid_type": None}).render()
    with pytest.raises(InvalidArgumentError):
        Tokenizer("ngram", positional_args=(None,)).render()


@pytest.mark.parametrize("value", ["50%", "100%%", "%s"])
@pytest.mark.parametrize("paramstyle", ["pyformat", "format", "named"])
def test_index_preserves_literal_percents(value, paramstyle):
    config = tokenizer.regex_pattern(value, options={"alias": value})
    assert config.render() == f"pdb.regex_pattern('{value}','alias={value}')"
    assert config.render_search() == f"regex_pattern({value},alias={value})"
    idx = Index(
        "percent_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(products.c.description, tokenizer=config),
        postgresql_using="paradedb",
        postgresql_with={"search_tokenizer": config.render_search()},
        postgresql_where=products.c.category == value,
    )
    compiled = CreateIndex(idx).compile(dialect=postgresql.dialect(paramstyle=paramstyle))
    escaped = value if paramstyle == "named" else value.replace("%", "%%")
    assert str(compiled) == (
        "CREATE INDEX percent_idx ON products USING paradedb "
        f"(id, ((description)::pdb.regex_pattern('{escaped}','alias={escaped}'))) "
        f"WITH (search_tokenizer = 'regex_pattern({escaped},alias={escaped})') WHERE category = '{escaped}'"
    )
    assert compiled.params is None


def test_paradedb_index_compile_with_tokenizers():
    idx = Index(
        "products_search_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description,
            tokenizer=tokenizer.unicode_words(options={"lowercase": True, "stemmer": "english"}),
        ),
        ParadeDBField(products.c.category, tokenizer=tokenizer.literal_normalized(options={"alias": "category_exact"})),
        postgresql_using="paradedb",
    )

    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_search_idx ON products USING paradedb (id, ((description)::pdb.unicode_words('lowercase=true','stemmer=english')), ((category)::pdb.literal_normalized('alias=category_exact')))"""
    )


def test_paradedb_index_compile_unicode_omits_none_options():
    idx = Index(
        "products_search_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(products.c.description, tokenizer=tokenizer.unicode_words(options={"lowercase": True})),
        postgresql_using="paradedb",
    )

    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_search_idx ON products USING paradedb (id, ((description)::pdb.unicode_words('lowercase=true')))"""
    )


def test_paradedb_index_compile_with_structured_tokenizer_config():
    idx = Index(
        "products_structured_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description,
            tokenizer=tokenizer.simple(
                options={"alias": "description_simple", "lowercase": True, "stemmer": "english"}
            ),
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_structured_idx ON products USING paradedb (id, ((description)::pdb.simple('alias=description_simple','lowercase=true','stemmer=english')))"""
    )


def test_paradedb_index_compile_with_tokenizer_positional_and_named_args():
    idx = Index(
        "products_ngram_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description,
            tokenizer=tokenizer.ngram(
                3, 8, options={"alias": "description_ngram", "prefix_only": True, "positions": True}
            ),
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_ngram_idx ON products USING paradedb (id, ((description)::pdb.ngram(3,8,'alias=description_ngram','prefix_only=true','positions=true')))"""
    )


def test_paradedb_index_compile_lindera_wrapper():
    idx = Index(
        "products_lindera_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description, tokenizer=tokenizer.lindera("japanese", options={"alias": "description_jp"})
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_lindera_idx ON products USING paradedb (id, ((description)::pdb.lindera('japanese','alias=description_jp')))"""
    )


def test_paradedb_index_compile_regex_pattern_wrapper():
    idx = Index(
        "products_regex_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description,
            tokenizer=tokenizer.regex_pattern(r"(?i)\\bh\\w*", options={"alias": "description_regex"}),
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_regex_idx ON products USING paradedb (id, ((description)::pdb.regex_pattern('(?i)\\\\bh\\\\w*','alias=description_regex')))"""
    )


def test_paradedb_index_compile_json_key_with_tokenizer():
    idx = Index(
        "products_json_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            json_text(products.c.metadata, "color"),
            tokenizer=tokenizer.literal(options={"alias": "metadata_color"}),
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_json_idx ON products USING paradedb (id, ((metadata ->> 'color')::pdb.literal('alias=metadata_color')))"""
    )


def test_paradedb_index_compile_multiple_json_keys():
    idx = Index(
        "products_json_multi_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            json_text(products.c.metadata, "color"),
            tokenizer=tokenizer.literal(options={"alias": "metadata_color"}),
        ),
        ParadeDBField(
            json_text(products.c.metadata, "location"),
            tokenizer=tokenizer.literal(options={"alias": "metadata_location"}),
        ),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_json_multi_idx ON products USING paradedb (id, ((metadata ->> 'color')::pdb.literal('alias=metadata_color')), ((metadata ->> 'location')::pdb.literal('alias=metadata_location')))"""
    )


def test_paradedb_index_compile_non_text_expression_with_pdb_alias():
    idx = Index(
        "products_expr_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(products.c.description),
        ParadeDBField(pdb.alias(products.c.id + 1, "next_id")),
        postgresql_using="paradedb",
    )

    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_expr_idx ON products USING paradedb (id, description, ((id + 1)::pdb.alias('next_id')))"""
    )


def test_paradedb_field_non_postgres_compile_raises():
    with pytest.raises(CompileError, match="ParadeDBField is only supported"):
        str(ParadeDBField(products.c.id).compile(dialect=sqlite.dialect()))


def test_is_paradedb_index_accepts_paradedb_and_bm25():
    for am in ("paradedb", "bm25"):
        idx = Index(
            f"products_{am}_recognition_idx",
            ParadeDBField(products.c.id),
            postgresql_using=am,
        )
        assert _is_paradedb_index(idx), am

    for am in ("gin", "gist", "btree", None):
        other = Index(f"products_{am or 'default'}_idx", products.c.description, postgresql_using=am)
        assert not _is_paradedb_index(other), am


def test_duplicate_alias_validation_raises():
    idx = Index(
        "products_alias_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(
            products.c.description, tokenizer=tokenizer.unicode_words(options={"alias": "description_alias"})
        ),
        ParadeDBField(products.c.category, tokenizer=tokenizer.literal(options={"alias": "description_alias"})),
        postgresql_using="paradedb",
    )

    with pytest.raises(ValueError, match="Duplicate tokenizer alias"):
        validate_paradedb_index(idx)


def test_extract_paradedb_field_list_parses_tokenizer_casts():
    indexdef = (
        "CREATE INDEX idx ON public.products USING paradedb "
        "(id, ((description)::pdb.unicode_words('lowercase=true')), "
        "((category)::pdb.literal_normalized('alias=category_exact')))"
    )
    parts = _extract_paradedb_field_list(indexdef)
    assert parts == [
        "id",
        "((description)::pdb.unicode_words('lowercase=true'))",
        "((category)::pdb.literal_normalized('alias=category_exact'))",
    ]
    assert _extract_field_name(parts[0]) == "id"
    assert _extract_field_name(parts[1]) == "description"
    assert _extract_field_name(parts[2]) == "category"
    assert _extract_alias(parts[2]) == "category_exact"


def test_extract_paradedb_field_list_parses_vector_opclass():
    indexdef = (
        "CREATE INDEX idx ON public.items USING paradedb "
        "(id, ((description)::pdb.unicode_words('lowercase=true')), embedding pdb.vector_cosine_ops) "
        ""
    )
    parts = _extract_paradedb_field_list(indexdef)
    assert parts[2] == "embedding pdb.vector_cosine_ops"
    assert _extract_trailing_opclass(parts[2]) == "pdb.vector_cosine_ops"


def test_extract_trailing_opclass():
    assert _extract_trailing_opclass("embedding pdb.vector_l2_ops") == "pdb.vector_l2_ops"
    assert _extract_trailing_opclass("embedding pdb.vector_cosine_ops") == "pdb.vector_cosine_ops"
    assert _extract_trailing_opclass("embedding pdb.vector_ip_ops") == "pdb.vector_ip_ops"
    assert _extract_trailing_opclass("embedding") is None
    assert _extract_trailing_opclass("id") is None


def test_extract_paradedb_field_list_parses_legacy_bm25_indexdef():
    indexdef = "CREATE INDEX idx ON public.products USING bm25 (id, description)"
    assert _extract_paradedb_field_list(indexdef) == ["id", "description"]


def test_extract_field_name_from_json_key_tokenizer_cast():
    expr = "((metadata ->> 'color')::pdb.literal('alias=metadata_color'))"
    assert _extract_field_name(expr) == "metadata"


def test_extract_field_name_from_qualified_tokenizer_cast():
    expr = "((public.products.description)::pdb.unicode_words('lowercase=true'))"
    assert _extract_field_name(expr) == "description"


def test_extract_field_name_from_quoted_identifier():
    expr = "((\"Display Name\")::pdb.literal('alias=display_name'))"
    assert _extract_field_name(expr) == "Display Name"


def test_extract_field_name_from_escaped_quoted_identifier():
    expr = '(("Display ""Name""")::pdb.literal(\'alias=display_name\'))'
    assert _extract_field_name(expr) == 'Display "Name"'


def test_extract_field_name_from_qualified_json_key_tokenizer_cast():
    expr = "(((public.products.metadata ->> 'color'::text))::pdb.literal(2))"
    assert _extract_field_name(expr) == "metadata"


# ---------------------------------------------------------------------------
# _extract_tokenizer_name
# ---------------------------------------------------------------------------


def test_extract_tokenizer_name_unicode():
    expr = "(description::pdb.unicode_words('lowercase=true'))"
    assert _extract_tokenizer_name(expr) == "unicode_words"


def test_extract_tokenizer_name_literal_normalized():
    expr = "(category::pdb.literal_normalized('alias=category_exact'))"
    assert _extract_tokenizer_name(expr) == "literal_normalized"


def test_extract_tokenizer_name_no_options():
    expr = "(category::pdb.literal)"
    assert _extract_tokenizer_name(expr) == "literal"


def test_extract_tokenizer_name_plain_field_returns_none():
    assert _extract_tokenizer_name("id") is None


# ---------------------------------------------------------------------------
# IndexMeta.tokenizers population (unit-level, via describe helper stubs)
# ---------------------------------------------------------------------------


def test_index_meta_tokenizers_field_defaults_empty():
    meta = IndexMeta(
        index_name="idx",
        fields=("id",),
        aliases={},
    )
    assert meta.tokenizers == {}


def test_index_meta_tokenizers_stored():
    meta = IndexMeta(
        index_name="idx",
        fields=("id", "description"),
        aliases={},
        tokenizers={"description": ("unicode_words",)},
    )
    assert meta.tokenizers["description"] == ("unicode_words",)


# ---------------------------------------------------------------------------
# assert_indexed — error paths (no DB needed)
# ---------------------------------------------------------------------------


def test_assert_indexed_raises_when_column_has_no_table():
    from sqlalchemy import column, Integer

    bare_col = column("id", Integer)
    with pytest.raises(InvalidArgumentError, match="table-bound"):
        assert_indexed(None, bare_col)


def test_assert_indexed_raises_field_not_indexed(monkeypatch):
    """assert_indexed raises FieldNotIndexedError when describe() returns no matching index."""
    from paradedb.sqlalchemy import indexing as idx_module

    meta = IndexMeta(
        index_name="products_search_idx",
        fields=("id", "description"),
        aliases={},
    )
    monkeypatch.setattr(idx_module, "describe", lambda engine, table, schema=None: [meta])

    with pytest.raises(FieldNotIndexedError, match="'category'"):
        assert_indexed(None, products.c.category)


def test_assert_indexed_passes_when_field_found(monkeypatch):
    from paradedb.sqlalchemy import indexing as idx_module

    meta = IndexMeta(
        index_name="products_search_idx",
        fields=("id", "description", "category"),
        aliases={},
    )
    monkeypatch.setattr(idx_module, "describe", lambda engine, table, schema=None: [meta])

    # Should not raise
    assert_indexed(None, products.c.category)


def test_assert_indexed_tokenizer_match(monkeypatch):
    from paradedb.sqlalchemy import indexing as idx_module

    meta = IndexMeta(
        index_name="products_search_idx",
        fields=("id", "category"),
        aliases={},
        tokenizers={"category": ("literal",)},
    )
    monkeypatch.setattr(idx_module, "describe", lambda engine, table, schema=None: [meta])

    assert_indexed(None, products.c.category, tokenizer="literal")  # passes


def test_assert_indexed_tokenizer_mismatch_raises(monkeypatch):
    from paradedb.sqlalchemy import indexing as idx_module

    meta = IndexMeta(
        index_name="products_search_idx",
        fields=("id", "category"),
        aliases={},
        tokenizers={"category": ("unicode_words",)},
    )
    monkeypatch.setattr(idx_module, "describe", lambda engine, table, schema=None: [meta])

    with pytest.raises(FieldNotIndexedError, match="tokenizer 'literal'"):
        assert_indexed(None, products.c.category, tokenizer="literal")


def test_assert_indexed_passes_schema_override_to_describe(monkeypatch):
    from paradedb.sqlalchemy import indexing as idx_module

    meta = IndexMeta(
        index_name="products_search_idx",
        fields=("id", "category"),
        aliases={},
    )
    captured: dict[str, object] = {}

    def _describe(engine, table, schema=None):
        captured["schema"] = schema
        return [meta]

    monkeypatch.setattr(idx_module, "describe", _describe)
    assert_indexed(None, products.c.category, schema="analytics")
    assert captured["schema"] == "analytics"


def test_vector_index_default_metric_compile():
    idx = Index(
        "products_vector_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(products.c.description),
        VectorField(products.c.embedding),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_vector_idx ON products USING paradedb (id, description, embedding pdb.vector_l2_ops)"""
    )
    validate_paradedb_index(idx)


def test_vector_index_cosine_metric_compile():
    idx = Index(
        "products_vector_cosine_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding, metric="cosine"),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_vector_cosine_idx ON products USING paradedb (id, embedding pdb.vector_cosine_ops)"""
    )


def test_vector_index_ip_metric_compile():
    idx = Index(
        "products_vector_ip_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding, metric="ip"),
        postgresql_using="paradedb",
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_vector_ip_idx ON products USING paradedb (id, embedding pdb.vector_ip_ops)"""
    )


def test_vector_field_invalid_metric_raises():
    with pytest.raises(InvalidArgumentError, match="metric must be one of: cosine, ip, l2"):
        VectorField(products.c.embedding, metric="euclidean")


def test_vector_field_non_postgres_compile_raises():
    with pytest.raises(CompileError, match="VectorField is only supported"):
        str(VectorField(products.c.embedding).compile(dialect=sqlite.dialect()))


def test_vector_index_options_compile():
    idx = Index(
        "products_vector_options_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding, metric="cosine"),
        postgresql_using="paradedb",
        postgresql_with={
            **VectorIndexOptions(
                training_sample_ratio=0.01,
                target_leaf_size=32,
                partition_by=["id"],
                target_segment_count=8,
                quantization=[1, 4],
            ),
        },
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_vector_options_idx ON products USING paradedb (id, embedding pdb.vector_cosine_ops) WITH (training_sample_ratio = 0.01, target_leaf_size = 32, partition_by = 'id', target_segment_count = 8, quantization = '[1,4]')"""
    )
    validate_paradedb_index(idx)


def test_vector_index_options_dict_passthrough_compile():
    idx = Index(
        "products_vector_single_option_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding),
        postgresql_using="paradedb",
        postgresql_with={"training_sample_ratio": 0.5},
    )
    assert (
        _sql(CreateIndex(idx).compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        == """\
CREATE INDEX products_vector_single_option_idx ON products USING paradedb (id, embedding pdb.vector_l2_ops) WITH (training_sample_ratio = 0.5)"""
    )
    validate_paradedb_index(idx)


def test_vector_index_options_allowed_without_vector_field():
    idx = Index(
        "products_options_no_vector_idx",
        ParadeDBField(products.c.id),
        ParadeDBField(products.c.description),
        postgresql_using="paradedb",
        postgresql_with={"training_sample_ratio": 0.01},
    )
    validate_paradedb_index(idx)


_INVALID_OPTION_VALUES = [
    ("training_sample_ratio", 0.0000001),
    ("training_sample_ratio", 1.5),
    ("training_sample_ratio", "not-a-number"),
    ("training_sample_ratio", True),
    ("target_leaf_size", 0),
    ("target_leaf_size", 2147483648),
    ("target_leaf_size", 32.5),
]

_BOUNDARY_OPTION_VALUES = [
    ("training_sample_ratio", 0.000001),
    ("training_sample_ratio", 1.0),
    ("training_sample_ratio", "0.01"),
    ("target_leaf_size", 1),
    ("target_leaf_size", 2147483647),
]


@pytest.mark.parametrize(("name", "value"), _INVALID_OPTION_VALUES)
def test_vector_index_option_invalid_values_raise(name, value):
    idx = Index(
        f"products_invalid_{name}_{str(value).replace('.', '_').replace('-', '_')}_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding),
        postgresql_using="paradedb",
        postgresql_with={name: value},
    )
    with pytest.raises(InvalidIndexOptionError, match=name):
        validate_paradedb_index(idx)


@pytest.mark.parametrize(("name", "value"), _BOUNDARY_OPTION_VALUES)
def test_vector_index_option_boundary_values_pass(name, value):
    idx = Index(
        f"products_valid_{name}_{str(value).replace('.', '_')}_idx",
        ParadeDBField(products.c.id),
        VectorField(products.c.embedding),
        postgresql_using="paradedb",
        postgresql_with={name: value},
    )
    validate_paradedb_index(idx)


@pytest.mark.parametrize(("name", "value"), _INVALID_OPTION_VALUES)
def test_vector_index_options_class_invalid_values_raise(name, value):
    with pytest.raises(InvalidIndexOptionError, match=name):
        VectorIndexOptions(**{name: value})


@pytest.mark.parametrize(("name", "value"), _BOUNDARY_OPTION_VALUES)
def test_vector_index_options_class_boundary_values_pass(name, value):
    assert dict(VectorIndexOptions(**{name: value})) == {name: value}


def test_vector_index_options_class_omits_unset_fields():
    assert dict(VectorIndexOptions()) == {}
    assert dict(VectorIndexOptions(training_sample_ratio=0.01)) == {"training_sample_ratio": 0.01}
    with pytest.raises(KeyError):
        VectorIndexOptions(training_sample_ratio=0.01)["target_leaf_size"]


def test_invalid_mutable_segment_rows():
    with pytest.raises(ValueError, match="mutable_segment_rows"):
        IndexOptions(mutable_segment_rows=10001)
