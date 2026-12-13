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
