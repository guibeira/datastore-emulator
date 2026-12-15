"""GQL compatibility cases exercised against both servers, including structured replay."""

import pytest
from google.api_core.exceptions import InvalidArgument
from google.cloud.datastore_v1.types import Query, RunQueryRequest
from parity_common import (
    cleanup_kind, google_client, put_entity, request_ids, run_query_raw, rust_client,
    unique_kind,
)


def gql(client, statement):
    return client._datastore_api.run_query(request=RunQueryRequest(
        **request_ids(client), gql_query={"query_string": statement, "allow_literals": True},
    ))


@pytest.mark.parametrize("path", ["User,0", "User,''", "Root,0,User,1", "Root,'',User,1",
                                  "Root,1,User,0", "Root,1,User,''"])
def test_invalid_key_literal_elements(rust_client, google_client, path):
    for client in (google_client, rust_client):
        with pytest.raises(InvalidArgument):
            gql(client, f"SELECT * FROM User WHERE __key__ > KEY({path})")


def test_negative_key_literal_ids_are_preserved(rust_client, google_client):
    # Discouraged by the Key API, but accepted by the official emulator.
    for client in (google_client, rust_client):
        q = gql(client, "SELECT * FROM User WHERE __key__ = KEY(Root,-2,User,-1)").query
        assert [part.id for part in q.filter.property_filter.value.key_value.path] == [-2, -1]


def test_quoted_identifiers_strings_and_key_names(rust_client, google_client):
    kind = unique_kind("Quote")
    prop = "a`b"
    name = "O'Brien\n"
    label = "é\x00\b\n\r\t\x1a\\'\"`\\%\\_"
    for client in (google_client, rust_client):
        try:
            put_entity(client, kind, name, {prop: label})
            for projection, predicate in [
                ("*", r'''`a\`b` = 'é\0\b\n\r\t\Z\\\'\"\`\%\_' '''),
                ("`a``b`", rf"__key__ = KEY({kind},'O''Brien\n')"),
            ]:
                response = gql(client, f"SELECT {projection} FROM {kind} WHERE {predicate}")
                if projection != "*":
                    assert response.query.projection[0].property.name == prop
                assert [row.entity.properties[prop].string_value for row in response.batch.entity_results] == [label]
        finally:
            cleanup_kind(client, kind)


@pytest.mark.parametrize("token", [r"'bad\q'", r"'bad\u0041'", "'dangling\\'"])
def test_malformed_quoted_tokens(rust_client, google_client, token):
    for client in (google_client, rust_client):
        with pytest.raises(InvalidArgument):
            gql(client, f"SELECT * FROM User WHERE label = {token}")


def test_nested_order_in_gql_and_structured_cursor_pages(rust_client, google_client):
    kind = unique_kind("NestedOrder")
    for client in (google_client, rust_client):
        try:
            put_entity(client, kind, "z", {"a": {"b": 3}})
            put_entity(client, kind, "a", {"a": {"b": 6}})
            put_entity(client, kind, "flat", {"a.b": 1, "a": {"b": 8}})
            put_entity(client, kind, "hidden", {"a": {"b": 4}}, exclude=("a",))
            put_entity(client, kind, "missing", {"a": {"c": 0}})
            for clause, expected in [
                ("WHERE a.b > 2", ["z", "a"]),
                ("ORDER BY a.b", ["flat", "z", "a"]),
                ("ORDER BY a.b DESC", ["a", "z", "flat"]),
            ]:
                first = gql(client, f"SELECT * FROM {kind} {clause} LIMIT 1")
                assert [row.entity.key.path[-1].name for row in first.batch.entity_results] == expected[:1]
                query = Query(first.query, limit={"value": 10}, start_cursor=first.batch.end_cursor)
                rest = run_query_raw(client, query)
                assert [row.entity.key.path[-1].name for row in rest.batch.entity_results] == expected[1:]
        finally:
            cleanup_kind(client, kind)
