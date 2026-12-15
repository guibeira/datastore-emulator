//! Regressions from comparing third-party Datastore clients with the Google emulator.
use datastore_emulator::{DatastoreStorage, core};
use parking_lot::RwLock;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::Arc;
use tonic::Code;

type Store = Arc<RwLock<DatastoreStorage>>;
fn request<T: DeserializeOwned>(mut body: Value) -> T {
    body["projectId"] = json!("project");
    serde_json::from_value(body).unwrap()
}
fn key(name: &str) -> Value {
    json!({"path":[{"kind":"User", "name":name}]})
}
async fn put(store: &Store, database: &str, name: &str, props: Value) {
    core::commit(
        store,
        request(json!({"databaseId":database, "mode":"NON_TRANSACTIONAL",
        "mutations":[{"upsert":{"key":key(name), "properties":props}}]})),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn gql_binds_values_and_returns_the_structured_query_it_executed() {
    let store = Store::default();
    for (name, score) in [("one", 1), ("two", 2), ("three", 3)] {
        put(&store, "", name, json!({"score":{"integerValue":score}})).await;
    }
    let translated = core::run_query(&store, request(json!({"gqlQuery":{
        "queryString":"SELECT DISTINCT `score` FROM User WHERE score >= @min ORDER BY score DESC LIMIT @1",
        "namedBindings":{"min":{"value":{"integerValue":"2"}}},
        "positionalBindings":[{"value":{"integerValue":"1"}}]
    }}))).await.unwrap();
    let batch = translated.batch.unwrap();
    assert_eq!(batch.entity_results.len(), 1);
    let entity = batch.entity_results[0].entity.as_ref().unwrap();
    assert_eq!(
        serde_json::to_value(entity).unwrap()["properties"]["score"]["integerValue"],
        "3"
    );
    let structured = serde_json::to_value(translated.query.unwrap()).unwrap();
    assert_eq!(structured["distinctOn"][0]["name"], "score");
    assert_eq!(
        structured["filter"]["propertyFilter"]["op"],
        "GREATER_THAN_OR_EQUAL"
    );
    let replay = core::run_query(&store, request(json!({"query":structured})))
        .await
        .unwrap();
    assert!(replay.query.is_none());
    assert_eq!(replay.batch.unwrap().entity_results, batch.entity_results);
}

#[tokio::test]
async fn gql_rejects_missing_bindings_disallowed_literals_and_unconsumed_input() {
    for statement in [
        "SELECT * FROM User WHERE score = @1",
        "SELECT * FROM User WHERE score = 2",
        "SELECT * FROM User ORDER BY",
        "SELECT * FROM User WHERE name = 'open",
        "SELECT * FROM User extra",
    ] {
        let err = core::run_query(
            &Store::default(),
            request(json!({"gqlQuery":{"queryString":statement}})),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{statement}");
    }
}

#[tokio::test]
async fn rollback_after_aborted_commit_allows_retry_without_reusing_the_old_snapshot() {
    let store = Store::default();
    let tx = core::begin_transaction(&store, request(json!({})))
        .await
        .unwrap();
    let tx = serde_json::to_value(tx).unwrap()["transaction"].clone();
    let lookup =
        |tx: &Value| request(json!({"readOptions":{"transaction":tx}, "keys":[key("one")]}));
    assert_eq!(
        core::lookup(&store, lookup(&tx))
            .await
            .unwrap()
            .missing
            .len(),
        1
    );
    put(&store, "", "one", json!({})).await;
    let err = core::commit(
        &store,
        request(json!({"mode":"TRANSACTIONAL", "transaction":tx,
        "mutations":[{"delete": key("one")}]})),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Aborted);
    let rollback = |db| request(json!({"databaseId":db, "transaction":tx}));
    assert_eq!(
        core::rollback(&store, rollback("other"))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    core::rollback(&store, rollback("")).await.unwrap();
    assert_eq!(
        core::rollback(&store, rollback(""))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let retry = core::begin_transaction(
        &store,
        request(json!({"transactionOptions":{"readWrite":{"previousTransaction":tx}}})),
    )
    .await
    .unwrap();
    let retry = serde_json::to_value(retry).unwrap();
    assert_eq!(
        core::lookup(&store, lookup(&retry["transaction"]))
            .await
            .unwrap()
            .found
            .len(),
        1
    );
}

#[tokio::test]
async fn unqualified_keys_inherit_the_named_database_and_never_leak_into_default() {
    let store = Store::default();
    put(&store, "db1", "one", json!({})).await;
    let lookup = |db| request(json!({"databaseId":db, "keys":[key("one")]}));
    let named = core::lookup(&store, lookup("db1")).await.unwrap();
    assert_eq!(
        serde_json::to_value(named).unwrap()["found"][0]["entity"]["key"]["partitionId"]["databaseId"],
        "db1"
    );
    assert_eq!(
        core::lookup(&store, lookup(""))
            .await
            .unwrap()
            .missing
            .len(),
        1
    );
    let query = request(json!({"databaseId":"db1", "query":{"kind":[{"name":"User"}]}}));
    assert_eq!(
        core::run_query(&store, query)
            .await
            .unwrap()
            .batch
            .unwrap()
            .entity_results
            .len(),
        1
    );
}

#[tokio::test]
async fn incomplete_lookup_and_negative_offset_are_invalid_even_when_no_entities_exist() {
    let store = Store::default();
    let err = core::lookup(
        &store,
        request(json!({"keys":[{"path":[{"kind":"User"}]}]})),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = core::run_query(
        &store,
        request(json!({"query":{"kind":[{"name":"User"}],"offset":-1}})),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn one_indexed_array_element_must_satisfy_both_range_bounds() {
    let store = Store::default();
    for (name, tokens) in [
        ("admin", ["admin", "user"]),
        ("alex", ["alexandre", "ondet"]),
    ] {
        put(
            &store,
            "",
            name,
            json!({"tokens":{"arrayValue":{"values":tokens.map(|v| json!({"stringValue":v}))}}}),
        )
        .await;
    }
    let bound = |op, s| json!({"propertyFilter":{"property":{"name":"tokens"},"op":op,"value":{"stringValue":s}}});
    let query = request(
        json!({"query":{"kind":[{"name":"User"}],"filter":{"compositeFilter":{"op":"AND","filters":[
            bound("GREATER_THAN_OR_EQUAL", "ond"), bound("LESS_THAN", "ond\u{fffd}")
        ]}}}}),
    );
    let batch = core::run_query(&store, query).await.unwrap().batch.unwrap();
    assert_eq!(batch.entity_results.len(), 1);
    assert_eq!(
        serde_json::to_value(&batch.entity_results[0]).unwrap()["entity"]["key"]["path"][0]["name"],
        "alex"
    );
}

#[tokio::test]
async fn rejected_gql_cursor_does_not_open_a_transaction() {
    let store = Store::default();
    for bound in ["LIMIT", "OFFSET"] {
        let err = core::run_query(
            &store,
            request(json!({
                "readOptions":{"newTransaction":{"readWrite":{}}},
                "gqlQuery":{"queryString":format!("SELECT * FROM User {bound} @cursor"),
                    "namedBindings":{"cursor":{"cursor":"YmFk"}}}
            })),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert!(store.read().transactions.is_empty(), "{bound}");
    }
}

#[tokio::test]
async fn only_a_successful_gql_cursor_read_observes_the_query_scope() {
    let store = Store::default();
    let batch = core::run_query(&store, request(json!({"query":{"kind":[{"name":"User"}]}})))
        .await
        .unwrap()
        .batch
        .unwrap();
    let valid = serde_json::to_value(batch).unwrap()["endCursor"].clone();
    for (cursor, rejected) in [(json!("YmFk"), true), (valid, false)] {
        let tx = core::begin_transaction(&store, request(json!({})))
            .await
            .unwrap();
        let tx = serde_json::to_value(tx).unwrap()["transaction"].clone();
        let result = core::run_query(&store, request(json!({"readOptions":{"transaction":tx},
            "gqlQuery":{"queryString":"SELECT * FROM User OFFSET @c","namedBindings":{"c":{"cursor":cursor}}}
        }))).await;
        assert_eq!(
            result.err().map(|e| e.code()),
            rejected.then_some(Code::InvalidArgument)
        );
        put(&store, "", "changed", json!({})).await;
        let commit = core::commit(
            &store,
            request(json!({"mode":"TRANSACTIONAL", "transaction":tx,
            "mutations":[{"delete":key("other")}]})),
        )
        .await;
        assert_eq!(
            commit.err().map(|e| e.code()),
            (!rejected).then_some(Code::Aborted)
        );
    }
}

#[tokio::test]
async fn array_range_bounds_follow_the_selected_or_branch() {
    let store = Store::default();
    put(
        &store,
        "",
        "one",
        json!({"p":{"arrayValue":{"values":[{"integerValue":1},{"integerValue":10}]}}}),
    )
    .await;
    for (predicate, expected) in [
        ("p > 5 AND (p < 3 OR p = 99)", 0),
        ("(p < 3 OR p = 99) AND p > 5", 0),
        ("(p > 5 OR p = 99) AND (p < 3 OR p = 99)", 0),
        ("p > 5 AND (p < 3 OR p >= 10)", 1),
        ("p > 5 AND (p < 3 OR p = 1)", 1),
    ] {
        let result = core::run_query(
            &store,
            request(json!({"gqlQuery":{
                "queryString":format!("SELECT * FROM User WHERE {predicate}"),"allowLiterals":true
            }})),
        )
        .await
        .unwrap();
        assert_eq!(
            result.batch.unwrap().entity_results.len(),
            expected,
            "{predicate}"
        );
        let replay = core::run_query(&store, request(json!({"query":result.query})))
            .await
            .unwrap();
        assert_eq!(
            replay.batch.unwrap().entity_results.len(),
            expected,
            "{predicate}"
        );
    }
}

#[tokio::test]
async fn distributed_or_plans_respect_the_disjunction_limit() {
    for (alternatives, valid) in [(15, true), (16, false)] {
        let choices = (0..alternatives)
            .map(|n| format!("p = {n}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let result = core::run_query(
            &Store::default(),
            request(json!({"gqlQuery":{
                "queryString":format!("SELECT * FROM User WHERE (p < 2 OR p > 4) AND ({choices})"),
                "allowLiterals":true
            }})),
        )
        .await;
        assert_eq!(
            result.err().map(|e| e.code()),
            (!valid).then_some(Code::InvalidArgument)
        );
    }
}

#[tokio::test]
async fn quoted_and_unquoted_dots_project_the_same_nested_property_as_google() {
    let store = Store::default();
    put(
        &store,
        "",
        "one",
        json!({"a":{"entityValue":{"properties":{"b":{"integerValue":3}}}}}),
    )
    .await;
    for path in ["`a.b`", "a.b"] {
        let result = core::run_query(
            &store,
            request(json!({"gqlQuery":{"queryString":format!("SELECT {path} FROM User")}})),
        )
        .await
        .unwrap();
        assert_eq!(
            result.query.unwrap().projection[0]
                .property
                .as_ref()
                .unwrap()
                .name,
            "a.b"
        );
        assert_eq!(result.batch.unwrap().entity_results.len(), 1);
    }
}

#[tokio::test]
async fn gql_key_literals_inherit_namespace_unless_explicit() {
    let store = Store::default();
    let mut ns_key = key("one");
    ns_key["partitionId"] = json!({"namespaceId":"ns"});
    let mut default_key = key("one");
    default_key["partitionId"] = json!({"projectId":"project"});
    core::commit(
        &store,
        request(json!({"mode":"NON_TRANSACTIONAL","mutations":[{"upsert":{
            "key":ns_key,"properties":{"reference":{"keyValue":default_key}}
        }}]})),
    )
    .await
    .unwrap();
    for predicate in [
        "__key__ = KEY(User,'one')",
        "__key__ = KEY(NAMESPACE('ns'),User,'one')",
        "reference = KEY(NAMESPACE(''),User,'one')",
    ] {
        let result = core::run_query(
            &store,
            request(json!({"partitionId":{"namespaceId":"ns"},"gqlQuery":{
                "queryString":format!("SELECT * FROM User WHERE {predicate}"),"allowLiterals":true
            }})),
        )
        .await
        .unwrap();
        assert_eq!(result.batch.unwrap().entity_results.len(), 1, "{predicate}");
    }
}

#[tokio::test]
async fn gql_key_filter_rejects_an_explicit_default_namespace_in_a_named_query() {
    let result = core::run_query(&Store::default(), request(json!({"partitionId":{"namespaceId":"ns"}, "gqlQuery":{
        "queryString":"SELECT * FROM User WHERE __key__ = KEY(NAMESPACE(''),User,'one')", "allowLiterals":true
    }}))).await;
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
}

#[tokio::test]
async fn gql_membership_and_ancestor_operators_validate_bound_values() {
    let store = Store::default();
    put(&store, "", "one", json!({"score":{"integerValue":2}})).await;
    let scalar = json!({"integerValue":2});
    let array = json!({"arrayValue":{"values":[scalar]}});
    let ancestor = json!({"keyValue":key("one")});
    for (predicate, operand, rows) in [
        ("score IN @x", scalar.clone(), Some(1)),
        ("score IN @x", array.clone(), Some(1)),
        ("score NOT IN @x", scalar.clone(), None),
        ("score NOT IN @x", array, Some(0)),
        ("score IN @x", json!({"arrayValue":{}}), None),
        (
            "score NOT IN @x",
            json!({"arrayValue":{"values":vec![scalar.clone();11]}}),
            None,
        ),
        ("score HAS ANCESTOR @x", ancestor.clone(), None),
        ("__key__ HAS ANCESTOR @x", scalar, None),
        ("__key__ HAS ANCESTOR @x", ancestor, Some(1)),
    ] {
        let result = core::run_query(&store, request(json!({"gqlQuery":{
            "queryString":format!("SELECT * FROM User WHERE {predicate}"),"namedBindings":{"x":{"value":operand}}
        }}))).await;
        match rows {
            Some(n) => assert_eq!(
                result.unwrap().batch.unwrap().entity_results.len(),
                n,
                "{predicate}"
            ),
            None => assert_eq!(
                result.unwrap_err().code(),
                Code::InvalidArgument,
                "{predicate}"
            ),
        }
    }
}

#[tokio::test]
async fn projection_retains_nested_order_values_until_the_cursor_is_built() {
    let store = Store::default();
    let embedded = |b| json!({"entityValue":{"properties":{"b":{"integerValue":b}}}});
    let mut excluded = embedded(1);
    excluded["excludeFromIndexes"] = json!(true);
    for (name, a) in [
        (
            "z",
            json!({"arrayValue":{"values":[embedded(3), embedded(9)]}}),
        ),
        ("a", embedded(6)),
        (
            "b",
            json!({"arrayValue":{"values":[excluded, embedded(8)]}}),
        ),
    ] {
        put(
            &store,
            "",
            name,
            json!({"a":a,"label":{"stringValue":name}}),
        )
        .await;
    }
    for (direction, expected) in [("ASC", ["z", "a", "b"]), ("DESC", ["z", "b", "a"])] {
        let page = core::run_query(&store, request(json!({"gqlQuery":{
            "queryString":format!("SELECT label FROM User ORDER BY a.b {direction} LIMIT 1"), "allowLiterals":true
        }}))).await.unwrap();
        let first = page.batch.unwrap();
        let mut query = page.query.unwrap();
        query.start_cursor = first.end_cursor;
        query.limit = None;
        let rest = core::run_query(&store, request(json!({"query":query})))
            .await
            .unwrap()
            .batch
            .unwrap();
        let names: Vec<_> = first
            .entity_results
            .into_iter()
            .chain(rest.entity_results)
            .map(|row| {
                let properties = row.entity.unwrap().properties;
                assert_eq!(properties.len(), 1);
                serde_json::to_value(&properties["label"]).unwrap()["stringValue"].clone()
            })
            .collect();
        assert_eq!(names, expected, "{direction}");
    }
}
