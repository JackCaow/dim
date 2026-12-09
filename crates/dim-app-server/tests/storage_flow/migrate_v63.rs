use super::content_compression::{call, prepare, request};
use super::*;
use dim_agent_runtime::testing::store_records;

#[tokio::test]
async fn daemon_migrate_upgrades_pre_policy_stores_in_place() {
    for (format, compression_columns) in [(62, false), (63, false), (63, true)] {
        verify_additive_upgrade(format, compression_columns).await;
    }
}

async fn verify_additive_upgrade(format: u32, compression_columns: bool) {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("migrate", &SessionConfig::default())
        .await
        .unwrap();
    let prompt = if compression_columns {
        "migrate me ".repeat(4_000)
    } else {
        "migrate me".to_owned()
    };
    let request = request(
        vec![
            Message::text(Role::User, &prompt),
            Message::text(Role::Assistant, "migrated"),
        ],
        false,
    );
    append(
        &store,
        key("migrate", "main"),
        vec![prepare(1, request.clone()), call(2, request)],
    )
    .await
    .unwrap();
    let expected = store_records(store.as_ref(), &key("migrate", "main"), 1..=2)
        .await
        .unwrap();
    store.close().await.unwrap();
    db.close().await.unwrap();

    let before = {
        let connection = Connection::open(&database.0).unwrap();
        if !compression_columns {
            content_encoding::without_content_encoding(&connection);
        }
        connection
            .execute_batch(&format!(
                "DROP TABLE agent_store_format;
                 CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = {format}));
                 INSERT INTO agent_store_format VALUES ({format});"
            ))
            .unwrap();
        connection
            .prepare(
                "SELECT lower(hex(hash)) || '|' || kind || '|' || quote(body) \
                 FROM timeline_content WHERE session_id='migrate' ORDER BY hash",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert!(!before.is_empty());

    let mut exported = Vec::new();
    dim_app_server::storage::export_timeline(database.0.clone(), "migrate", &mut exported)
        .await
        .unwrap();
    assert!(String::from_utf8(exported).unwrap().contains(&prompt));

    let migrated = dim_app_server::storage::migrate_store(database.0.clone()).unwrap();
    assert_eq!(migrated.from, format);
    assert_eq!(migrated.to, STORE_FORMAT);
    assert!(
        migrated.backup.is_none(),
        "a format step that only adds columns upgrades in place without a backup; a step that rewrites stored rows takes the offline staged migration with a backup"
    );
    let connection = Connection::open(&database.0).unwrap();
    let after: Vec<String> = connection
        .prepare(
            "SELECT lower(hex(hash)) || '|' || kind || '|' || quote(body) \
             FROM timeline_content WHERE session_id='migrate' ORDER BY hash",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        after, before,
        "the in-place migration must not rewrite a row"
    );
    assert_eq!(schema(&connection), schema_of(STORE_FORMAT));
    assert_eq!(
        connection
            .query_row("SELECT version FROM agent_store_format", [], |row| row
                .get::<_, u32>(0))
            .unwrap(),
        STORE_FORMAT
    );
    let has_encoded_content = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM timeline_content WHERE encoding != 0)",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap();
    assert_eq!(has_encoded_content, compression_columns);
    drop(connection);

    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let reread = store_records(store.as_ref(), &key("migrate", "main"), 1..=2)
        .await
        .unwrap();
    assert_eq!(reread.len(), expected.len());
    for (actual, expected) in reread.iter().zip(&expected) {
        assert_eq!(actual.event, expected.event);
        assert_eq!(
            serde_json::to_value(&actual.trace).unwrap(),
            serde_json::to_value(&expected.trace).unwrap()
        );
    }
    store.close().await.unwrap();
    db.close().await.unwrap();

    let again = dim_app_server::storage::migrate_store(database.0.clone()).unwrap();
    assert_eq!(again.from, STORE_FORMAT);
    assert_eq!(again.to, STORE_FORMAT);
    assert!(again.backup.is_none());
}
