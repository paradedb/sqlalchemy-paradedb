import pytest
from sqlalchemy import column, select
from sqlalchemy.dialects import postgresql

from paradedb.sqlalchemy import search, tokenizer
from paradedb.sqlalchemy.errors import InvalidArgumentError


def test_dismax():
    first = search.match_any(column("description"), "shoes")
    second = search.match_any(column("category"), "footwear")
    stmt = select(column("id")).where(search.dismax(first, second, tie_breaker=0.2))
    compiled = stmt.compile(dialect=postgresql.dialect())
    assert " OR " in str(compiled) and ")::pdb.dismax(0.2)" in str(compiled)
    assert list(compiled.params.values()) == ["shoes", "footwear"]
    with pytest.raises(InvalidArgumentError):
        search.dismax(first, second, tie_breaker=1.1)


def test_json_dynamic():
    assert tokenizer.json_dynamic("match_key(it's)=literal", "fallback_tokenizer=simple").render() == (
        "pdb.json_dynamic('match_key(it''s)=literal','fallback_tokenizer=simple')"
    )
