use super::*;
use dim_agent_runtime::{
    QueryComparison, QueryFilter, QueryOperand, QueryOrder, QueryOrderKey, QueryOutput, QueryPage,
    QuerySelect, QuerySpec, TimelineQueryDirection, TimelineReadScope, TimelineReadSegment,
    testing::{store_events, store_records},
};
use dim_app_server::storage::{
    backup_store, export_timeline, migrate_store, migrate_store_with_fault, restore_store,
};
use serde_json::{Value, json};
use std::num::NonZeroU64;

fn single_scope(session: &str, branch: &str, through: u64) -> TimelineReadScope {
    TimelineReadScope {
        key: key(session, branch),
        through,
        segments: vec![TimelineReadSegment {
            branch_id: branch.into(),
            from: 1,
            through,
            stored_through: through,
            tail: vec![],
        }],
    }
}

fn page(limit: u64) -> QueryPage {
    QueryPage {
        limit: NonZeroU64::new(limit).unwrap(),
        after: None,
    }
}

fn eq(path: &str, value: Value) -> QueryFilter {
    QueryFilter::Compare {
        left: QueryOperand::Field { path: path.into() },
        comparison: QueryComparison::Eq,
        right: QueryOperand::Value { value },
    }
}

fn output_end(seq: u64, turn_id: &str, request_id: &str) -> StoredEvent {
    record(
        seq,
        EventKind::ModelOutputEnd(ModelOutputEndData {
            turn_id: turn_id.into(),
            request_id: request_id.into(),
            outcome: ModelOutputOutcome::Completed {
                finish_reason: FinishReason::EndTurn,
            },
        }),
    )
}

fn text_delta(seq: u64, turn_id: &str, request_id: &str, delta: &str, id: &str) -> StoredEvent {
    let mut item = record(
        seq,
        EventKind::Text(DeltaData {
            turn_id: turn_id.into(),
            request_id: request_id.into(),
            delta: delta.into(),
        }),
    );
    Arc::make_mut(&mut item.event).id = id.into();
    item
}

#[tokio::test]
async fn v62_lossless_round_trip_binary_ids_tagged_columns_and_batch_end() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("roundtrip", &SessionConfig::default())
            .await
            .unwrap();
    }

    let uuid_v4 = uuid::Uuid::new_v4().to_string();
    let uuid_v7 = "01961234-5678-7abc-8def-0123456789ab".to_owned();
    let upper_uuid = uuid_v4.to_uppercase();
    let braced_uuid = format!("{{{uuid_v7}}}");
    let req_uuid = uuid::Uuid::new_v4().to_string();
    let turn_uuid = uuid::Uuid::new_v4().to_string();
    let sub_uuid = uuid::Uuid::new_v4().to_string();

    let mut input_uuid = record(
        1,
        EventKind::InputMessage(InputMessageData {
            submission_id: Some(sub_uuid.clone()),
            user: Some(UserInput {
                content: vec![ContentBlock::Text {
                    text: "canonical uuid input".into(),
                }],
            }),
            web_search: Some(true),
            ..Default::default()
        }),
    );
    Arc::make_mut(&mut input_uuid.event).id = uuid_v4.clone();

    let mut input_upper = record(
        2,
        EventKind::InputMessage(InputMessageData {
            submission_id: Some("legacy-sub-2".into()),
            user: Some(UserInput {
                content: vec![ContentBlock::Text {
                    text: "non-canonical uppercase uuid".into(),
                }],
            }),
            ..Default::default()
        }),
    );
    Arc::make_mut(&mut input_upper.event).id = upper_uuid.clone();
    input_upper.trace = Some(TimelineTrace {
        event_id: upper_uuid.clone(),
        original: EventDraft::new(EventKind::InputMessage(InputMessageData::text(
            "before draft",
            None,
        ))),
        steps: vec![TraceStep {
            handler: "trace-test".into(),
            result: Some(EventDraft::new(EventKind::InputMessage(
                InputMessageData::text("step draft", None),
            ))),
        }],
    });

    let mut input_null_user = record(
        3,
        EventKind::Extension(
            ExtensionEvent::new(
                "custom",
                "weird",
                json!({"user": null, "request_id": 12345, "turn_id": true}),
            )
            .unwrap(),
        ),
    );
    Arc::make_mut(&mut input_null_user.event).id = braced_uuid.clone();

    let mut provider_tool = record(
        4,
        EventKind::ProviderTool(ProviderToolData {
            turn_id: turn_uuid.clone(),
            request_id: req_uuid.clone(),
            call: ProviderToolOutput {
                call_id: "call-1".into(),
                name: "web_search".into(),
                input: json!({"query": "sqlite v62"}).as_object().unwrap().clone(),
                output: json!({"ok": true}).as_object().unwrap().clone(),
                is_error: false,
            },
        }),
    );
    Arc::make_mut(&mut provider_tool.event).id = uuid_v7.clone();
    provider_tool.batch_end = 5;

    let mut source_evt = record(
        5,
        EventKind::Source(SourceData {
            turn_id: turn_uuid.clone(),
            request_id: req_uuid.clone(),
            source: SourceReference {
                id: "src-1".into(),
                url: "https://example.invalid/doc".into(),
                title: Some("Doc".into()),
                provider_metadata: None,
            },
        }),
    );
    Arc::make_mut(&mut source_evt.event).id = "event-legacy-5".into();
    source_evt.batch_end = 5;

    let d1 = text_delta(
        6,
        &turn_uuid,
        &req_uuid,
        "alpha ",
        &uuid::Uuid::new_v4().to_string(),
    );
    let d2 = text_delta(7, &turn_uuid, &req_uuid, "beta", "LEGACY-DELTA-7");
    let end = output_end(8, &turn_uuid, &req_uuid);

    let batch = vec![
        input_uuid.clone(),
        input_upper.clone(),
        input_null_user.clone(),
        provider_tool.clone(),
        source_evt.clone(),
        d1.clone(),
        d2.clone(),
        end.clone(),
    ];
    append(&store, key("roundtrip", "main"), batch.clone())
        .await
        .unwrap();
    memory
        .append(
            key("roundtrip", "main"),
            batch.clone(),
            Box::new(|r| r.unwrap()),
        )
        .unwrap();

    let restored = store_records(store.as_ref(), &key("roundtrip", "main"), 1..=8)
        .await
        .unwrap();
    for (actual, expected) in restored.iter().zip(&batch) {
        assert_eq!(actual.event, expected.event);
        assert_eq!(actual.batch_end, expected.batch_end);
        assert_eq!(
            serde_json::to_value(&actual.trace).unwrap(),
            serde_json::to_value(&expected.trace).unwrap()
        );
    }

    assert_eq!(
        store
            .batch_end_at(&key("roundtrip", "main"), 4)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        store
            .batch_end_at(&key("roundtrip", "main"), 5)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        store
            .batch_end_at(&key("roundtrip", "main"), 6)
            .await
            .unwrap(),
        6
    );
    assert_eq!(
        store
            .batch_end_at(&key("roundtrip", "main"), 7)
            .await
            .unwrap(),
        7
    );

    let connection = Connection::open(&database.0).unwrap();
    let id_shape = |seq: i64| -> (i64, usize) {
        connection
            .query_row(
                "SELECT uuid_id, length(event_id) FROM timeline_events WHERE session_id='roundtrip' AND sequence=?1",
                [seq],
                |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as usize)),
            )
            .unwrap()
    };
    assert_eq!(id_shape(1), (1, 16), "canonical UUIDv4 stored as 16B BLOB");
    assert_eq!(
        id_shape(2),
        (0, upper_uuid.len()),
        "uppercase UUID stays raw UTF-8 BLOB"
    );
    assert_eq!(
        id_shape(3),
        (0, braced_uuid.len()),
        "braced UUID stays raw UTF-8 BLOB"
    );
    assert_eq!(id_shape(4), (1, 16), "canonical UUIDv7 stored as 16B BLOB");
    assert_eq!(
        id_shape(5),
        (0, "event-legacy-5".len()),
        "legacy ID stays raw UTF-8 BLOB"
    );

    let (sub1_blob, sub2_blob): (Vec<u8>, Vec<u8>) = (
        connection
            .query_row(
                "SELECT submission_id FROM timeline_events WHERE session_id='roundtrip' AND sequence=1",
                [],
                |row| row.get(0),
            )
            .unwrap(),
        connection
            .query_row(
                "SELECT submission_id FROM timeline_events WHERE session_id='roundtrip' AND sequence=2",
                [],
                |row| row.get(0),
            )
            .unwrap(),
    );
    assert_eq!(sub1_blob.len(), 17);
    assert_eq!(sub1_blob[0], 0x01);
    assert_eq!(sub2_blob[0], 0x00);
    assert_eq!(&sub2_blob[1..], b"legacy-sub-2");

    let (seq3_req, seq3_turn, seq3_has_user): (Option<Vec<u8>>, Option<Vec<u8>>, i64) = connection
        .query_row(
            "SELECT request_id, turn_id, has_user FROM timeline_events WHERE session_id='roundtrip' AND sequence=3",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        seq3_req, None,
        "non-string data.request_id stays NULL in hot column"
    );
    assert_eq!(
        seq3_turn, None,
        "non-string data.turn_id stays NULL in hot column"
    );
    assert_eq!(
        seq3_has_user, 1,
        "explicit JSON null in data.user sets has_user = 1"
    );

    let present_user = QuerySpec {
        filter: Some(QueryFilter::Present {
            value: QueryOperand::Field {
                path: "data.user".into(),
            },
        }),
        select: QuerySelect::Fields {
            fields: vec!["id".into()],
        },
        group_by: vec![],
        pick: None,
        order_by: vec![],
    };
    let scope = single_scope("roundtrip", "main", 8);
    assert_eq!(
        serde_json::to_value(
            store
                .query(&scope, &present_user, Some(&page(16)))
                .await
                .unwrap()
        )
        .unwrap(),
        serde_json::to_value(
            memory
                .query(&scope, &present_user, Some(&page(16)))
                .await
                .unwrap()
        )
        .unwrap()
    );

    for target_id in [
        &uuid_v4,
        &upper_uuid,
        &braced_uuid,
        &d1.event.id,
        &d2.event.id,
    ] {
        let lookup = QuerySpec {
            filter: Some(eq("id", json!(target_id))),
            select: QuerySelect::Fields {
                fields: vec!["id".into(), "position.sequence".into()],
            },
            group_by: vec![],
            pick: None,
            order_by: vec![],
        };
        assert_eq!(
            serde_json::to_value(store.query(&scope, &lookup, Some(&page(4))).await.unwrap())
                .unwrap(),
            serde_json::to_value(memory.query(&scope, &lookup, Some(&page(4))).await.unwrap())
                .unwrap(),
            "id lookup parity failed for {target_id}"
        );
    }

    drop(connection);
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn v62_schema_drops_all_legacy_json_expression_indexes_and_hits_all_eight_hot_indexes() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("idx", &SessionConfig::default())
            .await
            .unwrap();
    }

    {
        let connection = Connection::open(&database.0).unwrap();
        let indexes: Vec<(String, String)> = connection
            .prepare("SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for (name, sql) in &indexes {
            assert!(
                !matches!(
                    name.as_str(),
                    "timeline_tool_use_starts"
                        | "timeline_events_positions"
                        | "timeline_history_anchors"
                        | "timeline_policy_turns"
                ),
                "retired index {name} must not exist in v62"
            );
            assert!(
                !sql.contains("json_extract(") && !sql.contains("json_type("),
                "v62 must not contain any JSON expression index: {name} -> {sql}"
            );
        }
        for expected in [
            "timeline_events_branch_interrupts",
            "timeline_events_requests",
            "timeline_events_inputs",
            "timeline_events_users",
            "timeline_input_submissions",
            "timeline_events_turns",
            "timeline_events_scopes",
            "timeline_events_source_positions",
        ] {
            assert!(
                indexes.iter().any(|(name, _)| name == expected),
                "missing hot-column index {expected}"
            );
        }
    }

    let mut records = Vec::new();
    let mut seq = 1u64;
    for i in 0..40u64 {
        let turn = format!("turn-{i}");
        let req = format!("req-{i}");
        let sub = format!("sub-{i}");
        let input_id = format!("input-{i}");
        let mut msg = record(
            seq,
            EventKind::InputMessage(InputMessageData {
                submission_id: Some(sub),
                user: Some(UserInput {
                    content: vec![ContentBlock::Text {
                        text: format!("msg {i}"),
                    }],
                }),
                ..Default::default()
            }),
        );
        Arc::make_mut(&mut msg.event).id = input_id.clone();
        records.push(msg);
        seq += 1;
        records.push(record(
            seq,
            EventKind::InputConsumed(InputConsumedData { input_id }),
        ));
        seq += 1;
        records.push(record(
            seq,
            EventKind::ModelStart(ModelStartData {
                turn_id: turn.clone(),
                request_id: req.clone(),
            }),
        ));
        seq += 1;
        records.push(record(
            seq,
            EventKind::ContextScope(ContextScopeData {
                scope: PromptScope::Turn {
                    timeline: "main".into(),
                    id: format!("scope-{i}"),
                },
                status: ContextScopeStatus::Started,
            }),
        ));
        seq += 1;
        records.push(record(
            seq,
            EventKind::Extension(
                ExtensionEvent::new(
                    "context-usage",
                    "recovered",
                    json!({
                        "epoch": "e1",
                        "current": {"at": {"branch": 0, "sequence": i + 1}}
                    }),
                )
                .unwrap(),
            ),
        ));
        seq += 1;
        if i % 10 == 0 {
            records.push(record(
                seq,
                EventKind::StopInterrupt(StopInterruptData {
                    reason: format!("stop-{i}"),
                    scope: InterruptScope::Branch,
                }),
            ));
            seq += 1;
        }
    }
    let head = seq - 1;
    append(&store, key("idx", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(key("idx", "main"), records, Box::new(|r| r.unwrap()))
        .unwrap();

    let scope = single_scope("idx", "main", head);
    let checks: Vec<(&str, QuerySpec)> = vec![
        (
            "timeline_events_requests",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("step/model-start")),
                        eq("data.request_id", json!("req-25")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_events_inputs",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/consumed")),
                        eq("data.input_id", json!("input-25")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_events_users",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/message")),
                        QueryFilter::Present {
                            value: QueryOperand::Field {
                                path: "data.user".into(),
                            },
                        },
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_input_submissions",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/message")),
                        eq("data.submission_id", json!("sub-25")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_events_turns",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("step/model-start")),
                        eq("data.turn_id", json!("turn-25")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_events_scopes",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("context/scope")),
                        eq("data.scope.kind", json!("turn")),
                        eq("data.scope.timeline", json!("main")),
                        eq("data.scope.id", json!("scope-25")),
                        eq("data.status", json!("started")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
        (
            "timeline_events_source_positions",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("context-usage/recovered")),
                        eq("data.epoch", json!("e1")),
                        eq("data.current.at.branch", json!(0)),
                        QueryFilter::Compare {
                            left: QueryOperand::Field {
                                path: "data.current.at.sequence".into(),
                            },
                            comparison: QueryComparison::Lt,
                            right: QueryOperand::Value { value: json!(20) },
                        },
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![
                    QueryOrder {
                        key: QueryOrderKey::Field {
                            path: "data.current.at.sequence".into(),
                        },
                        direction: TimelineQueryDirection::Descending,
                    },
                    QueryOrder {
                        key: QueryOrderKey::Position,
                        direction: TimelineQueryDirection::Descending,
                    },
                ],
            },
        ),
        (
            "timeline_events_branch_interrupts",
            QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("stop/interrupt")),
                        eq("data.scope", json!("branch")),
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
        ),
    ];

    for (expected_index, query) in checks {
        store.record_query_statistics();
        let actual = store.query(&scope, &query, Some(&page(10))).await.unwrap();
        let stats = store.take_query_statistics();
        let expected = memory.query(&scope, &query, Some(&page(10))).await.unwrap();
        assert_eq!(
            serde_json::to_value(&actual).unwrap(),
            serde_json::to_value(&expected).unwrap(),
            "backend mismatch for {expected_index}"
        );
        assert!(
            stats
                .iter()
                .flat_map(|s| &s.plan)
                .any(|line| line.contains(expected_index)),
            "{expected_index} not hit in query plan: {stats:#?}"
        );
        assert!(
            stats.iter().all(|s| s.full_scan_steps == 0),
            "{expected_index} had full_scan_steps > 0: {stats:#?}"
        );
    }

    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn v62_fts_watermarks_partition_completeness_bounded_catchup_and_two_phase_delete() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("fts", &SessionConfig::default())
            .await
            .unwrap();
    }

    let stream1 = vec![
        record(
            1,
            EventKind::ModelStart(ModelStartData {
                turn_id: "t1".into(),
                request_id: "req-shared".into(),
            }),
        ),
        text_delta(2, "t1", "req-shared", "crosspart-", "d-2"),
        text_delta(3, "t1", "req-shared", "prefix ", "d-3"),
    ];
    append(&store, key("fts", "main"), vec![stream1[0].clone()])
        .await
        .unwrap();
    append(&store, key("fts", "main"), stream1[1..].to_vec())
        .await
        .unwrap();
    memory
        .append(
            key("fts", "main"),
            stream1.clone(),
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='fts' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w, 1,
            "streaming-only append must not advance watermark past closed prefix"
        );
        let delta_docs: i64 = conn
            .query_row(
                "SELECT count(*) FROM timeline_text WHERE session_id='fts' AND property=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            delta_docs, 0,
            "streaming-only append must write zero delta FTS docs"
        );
    }

    let close1 = vec![output_end(4, "t1", "req-shared")];
    let stream2 = vec![text_delta(5, "t1", "req-shared", "suffixbridge", "d-5")];
    let tail_event = text_delta(6, "t1", "req-shared", "inmemoryonly", "d-6");
    append(&store, key("fts", "main"), close1.clone())
        .await
        .unwrap();
    append(&store, key("fts", "main"), stream2.clone())
        .await
        .unwrap();
    memory
        .append(key("fts", "main"), close1, Box::new(|r| r.unwrap()))
        .unwrap();
    memory
        .append(key("fts", "main"), stream2, Box::new(|r| r.unwrap()))
        .unwrap();

    let scope_with_tail = TimelineReadScope {
        key: key("fts", "main"),
        through: 6,
        segments: vec![TimelineReadSegment {
            branch_id: "main".into(),
            from: 1,
            through: 6,
            stored_through: 5,
            tail: vec![tail_event.event.clone()],
        }],
    };
    for term in ["prefix suffixbridge", "suffixbridge", "inmemoryonly"] {
        let top_level = QuerySpec {
            filter: Some(QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("step/text")),
                    QueryFilter::TextCandidate {
                        field: "data.delta".into(),
                        partition_by: vec!["kind".into(), "data.request_id".into()],
                        terms: vec![term.into()],
                    },
                ],
            }),
            select: QuerySelect::Fields {
                fields: vec!["id".into()],
            },
            group_by: vec![],
            pick: None,
            order_by: vec![],
        };
        let QueryOutput::Rows { rows: sql_rows } = store
            .query(&scope_with_tail, &top_level, Some(&page(16)))
            .await
            .unwrap()
            .result
        else {
            panic!("expected rows");
        };
        let QueryOutput::Rows { rows: mem_rows } = memory
            .query(&scope_with_tail, &top_level, Some(&page(16)))
            .await
            .unwrap()
            .result
        else {
            panic!("expected rows");
        };
        assert_eq!(
            sql_rows, mem_rows,
            "top-level partition-complete candidates must include all <= W_eff and tail members for {term:?}"
        );
        assert_eq!(
            sql_rows.len(),
            4,
            "all 4 members (seq 2,3,5,6) of req-shared must be returned"
        );

        let correlated = QuerySpec {
            filter: Some(QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("step/model-start")),
                    QueryFilter::Exists {
                        condition: Box::new(QueryFilter::And {
                            conditions: vec![
                                eq("kind", json!("step/text")),
                                QueryFilter::Compare {
                                    left: QueryOperand::Field {
                                        path: "data.request_id".into(),
                                    },
                                    comparison: QueryComparison::Eq,
                                    right: QueryOperand::Outer {
                                        path: "data.request_id".into(),
                                    },
                                },
                                QueryFilter::TextCandidate {
                                    field: "data.delta".into(),
                                    partition_by: vec!["kind".into(), "data.request_id".into()],
                                    terms: vec![term.into()],
                                },
                            ],
                        }),
                    },
                ],
            }),
            select: QuerySelect::Fields {
                fields: vec!["data.request_id".into()],
            },
            group_by: vec![],
            pick: None,
            order_by: vec![],
        };
        assert_eq!(
            serde_json::to_value(
                store
                    .query(&scope_with_tail, &correlated, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_value(
                memory
                    .query(&scope_with_tail, &correlated, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            "correlated Exists inline_text must match MemoryTimelineStore for {term:?}"
        );
    }

    append(
        &store,
        key("fts", "main"),
        vec![tail_event.clone(), output_end(7, "t1", "req-shared")],
    )
    .await
    .unwrap();
    memory
        .append(
            key("fts", "main"),
            vec![tail_event, output_end(7, "t1", "req-shared")],
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    let closed_scope = single_scope("fts", "main", 7);
    let cross_query = QuerySpec {
        filter: Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("step/text")),
                QueryFilter::TextCandidate {
                    field: "data.delta".into(),
                    partition_by: vec!["kind".into(), "data.request_id".into()],
                    terms: vec!["prefix suffixbridge".into()],
                },
            ],
        }),
        select: QuerySelect::Fields {
            fields: vec!["id".into()],
        },
        group_by: vec![],
        pick: None,
        order_by: vec![],
    };
    let QueryOutput::Rows { rows } = store
        .query(&closed_scope, &cross_query, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("expected rows");
    };
    assert_eq!(
        rows.len(),
        4,
        "reused request_id across two closed outputs retains cross-output recall"
    );

    {
        let conn = Connection::open(&database.0).unwrap();
        conn.execute(
            "DELETE FROM timeline_text_watermarks WHERE session_id='fts'",
            [],
        )
        .unwrap();
    }
    let QueryOutput::Rows { rows } = store
        .query(&closed_scope, &cross_query, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("expected rows");
    };
    assert_eq!(
        rows.len(),
        4,
        "missing watermark row must fall back to W_eff=0"
    );

    store
        .create_session("bigout", &SessionConfig::default())
        .await
        .unwrap();
    for seq in 1..=300u64 {
        let word = if seq == 150 { "middlemarker" } else { "chunk " };
        append(
            &store,
            key("bigout", "main"),
            vec![text_delta(seq, "t1", "req-big", word, &format!("b-{seq}"))],
        )
        .await
        .unwrap();
    }
    append(
        &store,
        key("bigout", "main"),
        vec![output_end(301, "t1", "req-big")],
    )
    .await
    .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='bigout' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w, 301,
            ">256-delta single closed output must still close and advance watermark"
        );
    }

    let create_child = record(
        8,
        EventKind::BranchCreate(BranchCreateData {
            at: BranchCreateAt::Sequence { sequence: 7 },
            source: BranchSource::Host {
                operation_id: "child".into(),
            },
            branch: "child".into(),
            prompt: String::new(),
            title: None,
        }),
    );
    append(&store, key("fts", "main"), vec![create_child.clone()])
        .await
        .unwrap();
    memory
        .append(
            key("fts", "main"),
            vec![create_child],
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    let child_tail = text_delta(2, "t1", "req-shared", "childtailonly", "d-child-2");
    let child_persisted = text_delta(1, "t1", "req-shared", "childpersisted ", "d-child-1");
    append(&store, key("fts", "child"), vec![child_persisted.clone()])
        .await
        .unwrap();
    memory
        .append(
            key("fts", "child"),
            vec![child_persisted],
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    let chain_scope = TimelineReadScope {
        key: key("fts", "child"),
        through: 2,
        segments: vec![
            TimelineReadSegment {
                branch_id: "main".into(),
                from: 1,
                through: 7,
                stored_through: 7,
                tail: vec![],
            },
            TimelineReadSegment {
                branch_id: "child".into(),
                from: 1,
                through: 2,
                stored_through: 1,
                tail: vec![child_tail.event.clone()],
            },
        ],
    };
    for term in ["childpersisted", "childtailonly", "suffixbridge"] {
        let chain_top = QuerySpec {
            filter: Some(QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("step/text")),
                    QueryFilter::TextCandidate {
                        field: "data.delta".into(),
                        partition_by: vec!["kind".into(), "data.request_id".into()],
                        terms: vec![term.into()],
                    },
                ],
            }),
            select: QuerySelect::Fields {
                fields: vec!["id".into()],
            },
            group_by: vec![],
            pick: None,
            order_by: vec![],
        };
        assert_eq!(
            serde_json::to_value(
                store
                    .query(&chain_scope, &chain_top, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_value(
                memory
                    .query(&chain_scope, &chain_top, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            "multi-segment Chain top-level partition completeness failed for {term:?}"
        );
        let chain_corr = QuerySpec {
            filter: Some(QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("step/model-start")),
                    QueryFilter::Exists {
                        condition: Box::new(QueryFilter::And {
                            conditions: vec![
                                eq("kind", json!("step/text")),
                                QueryFilter::Compare {
                                    left: QueryOperand::Field {
                                        path: "data.request_id".into(),
                                    },
                                    comparison: QueryComparison::Eq,
                                    right: QueryOperand::Outer {
                                        path: "data.request_id".into(),
                                    },
                                },
                                QueryFilter::TextCandidate {
                                    field: "data.delta".into(),
                                    partition_by: vec!["kind".into(), "data.request_id".into()],
                                    terms: vec![term.into()],
                                },
                            ],
                        }),
                    },
                ],
            }),
            select: QuerySelect::Fields {
                fields: vec!["data.request_id".into()],
            },
            group_by: vec![],
            pick: None,
            order_by: vec![],
        };
        assert_eq!(
            serde_json::to_value(
                store
                    .query(&chain_scope, &chain_corr, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_value(
                memory
                    .query(&chain_scope, &chain_corr, Some(&page(16)))
                    .await
                    .unwrap()
            )
            .unwrap(),
            "multi-segment Chain correlated Exists failed for {term:?}"
        );
    }

    store
        .create_session("backlog-src", &SessionConfig::default())
        .await
        .unwrap();
    let mut backlog_events = Vec::new();
    let mut seq = 1u64;
    for i in 0..120u64 {
        let req = format!("b-req-{i}");
        backlog_events.push(text_delta(
            seq,
            "t1",
            &req,
            "backlog word ",
            &format!("bl-{seq}"),
        ));
        seq += 1;
        backlog_events.push(output_end(seq, "t1", &req));
        seq += 1;
    }
    let backlog_head = seq - 1;
    append(&store, key("backlog-src", "main"), backlog_events)
        .await
        .unwrap();
    let backlog_cfg = store
        .session_config_text("backlog-src")
        .await
        .unwrap()
        .unwrap();
    store
        .fork_session("backlog-src", "backlog-fork", backlog_head, &backlog_cfg)
        .await
        .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let (w, docs): (i64, i64) = (
            conn.query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='backlog-fork' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap(),
            conn.query_row(
                "SELECT count(*) FROM timeline_text WHERE session_id='backlog-fork'",
                [],
                |row| row.get(0),
            )
            .unwrap(),
        );
        assert_eq!(w, 0, "fork seeds watermark at 0");
        assert_eq!(docs, 0, "fork does not rebuild FTS");
    }
    store
        .create_session("bigbacklog", &SessionConfig::default())
        .await
        .unwrap();
    let mut big_events = Vec::new();
    let mut bseq = 1u64;
    for i in 0..200u64 {
        let req = format!("bb-req-{i}");
        big_events.push(text_delta(
            bseq,
            "t1",
            &req,
            "segment ",
            &format!("bb-{bseq}"),
        ));
        bseq += 1;
        big_events.push(output_end(bseq, "t1", &req));
        bseq += 1;
    }
    let big_head = bseq - 1;
    append(&store, key("bigbacklog", "main"), big_events)
        .await
        .unwrap();
    let big_cfg = store
        .session_config_text("bigbacklog")
        .await
        .unwrap()
        .unwrap();
    store
        .fork_session("bigbacklog", "bigbacklog-fork", big_head, &big_cfg)
        .await
        .unwrap();
    append(
        &store,
        key("bigbacklog-fork", "main"),
        vec![record(
            big_head + 2,
            EventKind::InputMessage(InputMessageData::text("trigger catchup 1", None)),
        )],
    )
    .await
    .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w1: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='bigbacklog-fork' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            w1 > 0 && w1 <= 256,
            "single-event catch-up must be bounded <= 256, got {w1}"
        );
    }
    append(
        &store,
        key("bigbacklog-fork", "main"),
        vec![record(
            big_head + 3,
            EventKind::InputMessage(InputMessageData::text("trigger catchup 2", None)),
        )],
    )
    .await
    .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w2: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='bigbacklog-fork' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w2,
            (big_head + 3) as i64,
            "second single-event write finishes bounded catch-up"
        );
    }

    {
        let conn = Connection::open(&database.0).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=OFF;
             DELETE FROM timeline_branches WHERE session_id='bigout';
             PRAGMA foreign_keys=ON;",
        )
        .unwrap();
        let wm_fk: i64 = conn
            .query_row(
                "SELECT count(*) FROM pragma_foreign_key_check WHERE \"table\"='timeline_text_watermarks'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(wm_fk, 0, "watermarks table has no FK to timeline_branches");
    }
    store.rollback_session("bigout").await.unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let left_wm: i64 = conn
            .query_row(
                "SELECT count(*) FROM timeline_text_watermarks WHERE session_id='bigout'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let left_text: i64 = conn
            .query_row(
                "SELECT count(*) FROM timeline_text WHERE session_id='bigout'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(left_wm, 0);
        assert_eq!(left_text, 0);
    }

    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn v62_offline_migration_fault_recovery_checkpoint_hit_and_backup_restore() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::with_content_budget(db.clone(), 0);
    store
        .create_session("mig", &SessionConfig::default())
        .await
        .unwrap();
    let uuid_id = uuid::Uuid::new_v4().to_string();
    let mut msg1 = record(
        1,
        EventKind::InputMessage(InputMessageData {
            user: Some(UserInput {
                content: vec![
                    ContentBlock::Text {
                        text: "before checkpoint ".repeat(12),
                    },
                    ContentBlock::Text {
                        text: "second externalized block ".repeat(12),
                    },
                ],
            }),
            ..Default::default()
        }),
    );
    Arc::make_mut(&mut msg1.event).id = uuid_id.clone();
    let mut req = ModelRequest::new(
        "deepseek",
        "deepseek-chat",
        vec![
            Message::text(Role::User, "first externalized message ".repeat(12)),
            Message::text(Role::Assistant, "second externalized message ".repeat(12)),
        ],
    );
    req.system = Some(Arc::new(SystemPrompt::Text(
        "system prompt payload ".repeat(12),
    )));
    let call = record(
        2,
        EventKind::ModelCall(ModelCallData {
            turn_id: "t1".into(),
            request_id: "req-1".into(),
            request: Arc::new(req),
            configuration: None,
            prompt: None,
            failure_chain: None,
        }),
    );
    let big_changes = record(
        3,
        EventKind::Extension(
            ExtensionEvent::new(
                "workspace",
                "changes",
                json!({
                    "changes": [
                        {"path": "a.rs", "diff": "x".repeat(2500)},
                        {"path": "b.rs", "diff": "y".repeat(2500)}
                    ]
                }),
            )
            .unwrap(),
        ),
    );
    let mut d1 = text_delta(4, "t1", "req-1", "closed ", "delta-closed-4");
    Arc::make_mut(&mut d1.event).create_at = 2_000;
    let end1 = output_end(5, "t1", "req-1");
    let mut compact = record(
        6,
        EventKind::ContextCompaction(completed(&end1.event.id, "migrated summary", 5)),
    );
    Arc::make_mut(&mut compact.event).id = uuid::Uuid::new_v4().to_string();
    let open_delta = text_delta(7, "t2", "req-open", "unclosed tail needle", "delta-open-7");
    append(
        &store,
        key("mig", "main"),
        vec![
            msg1.clone(),
            call.clone(),
            big_changes.clone(),
            d1.clone(),
            end1.clone(),
            compact.clone(),
            open_delta.clone(),
        ],
    )
    .await
    .unwrap();
    let renderer = HistoryRenderer::default();
    let pre_timeline = Timeline::restore(
        rutis::Ctx::root().unwrap(),
        key("mig", "main"),
        vec![],
        store.clone(),
    )
    .await
    .unwrap();
    let checkpoint = renderer
        .stream_checkpoint(&pre_timeline, 5, &end1.event.id, 1)
        .await
        .unwrap();
    let snap = renderer
        .snapshot_from_checkpoint(&checkpoint, &compact.event)
        .unwrap();
    store
        .save_snapshot(&key("mig", "main"), snap)
        .await
        .unwrap();
    let original = store_records(store.as_ref(), &key("mig", "main"), 1..=7)
        .await
        .unwrap();
    store.close().await.unwrap();
    db.close().await.unwrap();

    {
        let conn = Connection::open(&database.0).unwrap();
        downgrade_v62_to_v61(&conn);
        assert_eq!(marker(&conn), [61]);
    }
    let v61_bytes = std::fs::read(&database.0).unwrap();
    let mut exported_v61 = Vec::new();
    export_timeline(database.0.clone(), "mig", &mut exported_v61)
        .await
        .unwrap();

    assert!(SqliteStorage::open(database.0.clone()).is_err());
    assert_eq!(std::fs::read(&database.0).unwrap(), v61_bytes);
    let note = read_startup_note(&database.0);
    assert!(note.contains("Store format: v61"), "{note}");
    assert!(note.contains("dimcode daemon migrate"), "{note}");

    fn fail_after_copy(stage: &str) -> dim_agent_runtime::Result<()> {
        if stage == "after_copy" {
            return Err(AgentError::Storage("injected after_copy fault".into()));
        }
        Ok(())
    }
    fn fail_before_swap(stage: &str) -> dim_agent_runtime::Result<()> {
        if stage == "before_swap" {
            return Err(AgentError::Storage("injected before_swap fault".into()));
        }
        Ok(())
    }
    for fault in [
        fail_after_copy as fn(&str) -> dim_agent_runtime::Result<()>,
        fail_before_swap,
    ] {
        assert!(migrate_store_with_fault(database.0.clone(), Some(fault)).is_err());
        assert_eq!(
            std::fs::read(&database.0).unwrap(),
            v61_bytes,
            "failed staging must leave source database byte-for-byte intact"
        );
        assert!(
            !PathBuf::from(format!("{}.migrate-staging", database.0.display())).exists(),
            "staging file must be cleaned up after fault"
        );
    }

    let migrated = migrate_store(database.0.clone()).unwrap();
    assert_eq!(migrated.from, 61);
    assert_eq!(migrated.to, STORE_FORMAT);
    let backup = migrated.backup.expect("v61 migration creates a backup");
    assert!(backup.exists());

    let again = migrate_store(database.0.clone()).unwrap();
    assert_eq!(again.from, STORE_FORMAT);
    assert_eq!(again.to, STORE_FORMAT);
    assert_eq!(again.backup, None);

    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='mig' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w, 6,
            "migrated branch watermark must stop before unclosed streaming tail"
        );
        let (content_rows, bad_content): (i64, i64) = conn
            .query_row(
                "SELECT count(*), count(CASE WHEN typeof(hash)!='blob' OR length(hash)!=32 THEN 1 END) FROM timeline_content WHERE session_id='mig'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert!(content_rows > 0, "expected externalized content rows");
        assert_eq!(
            bad_content, 0,
            "all timeline_content.hash rows must be 32-byte BLOBs"
        );
        let (array_rows, bad_arrays): (i64, i64) = conn
            .query_row(
                "SELECT count(*), count(CASE WHEN typeof(array_id)!='blob' OR length(array_id)!=32 OR (content_ref IS NOT NULL AND (typeof(content_ref)!='blob' OR length(content_ref)!=32)) THEN 1 END) FROM timeline_array_elements WHERE session_id='mig'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert!(array_rows > 0, "expected externalized array elements");
        assert_eq!(
            bad_arrays, 0,
            "all timeline_array_elements hashes must be 32-byte BLOBs"
        );
    }

    let mut exported_v62 = Vec::new();
    export_timeline(database.0.clone(), "mig", &mut exported_v62)
        .await
        .unwrap();
    assert_eq!(
        exported_v61
            .split(|b| *b == b'\n')
            .skip(1)
            .collect::<Vec<_>>(),
        exported_v62
            .split(|b| *b == b'\n')
            .skip(1)
            .collect::<Vec<_>>()
    );

    assert_eq!(vacuum_store(database.0.clone()).unwrap().reclaimed.rows, 0);
    {
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        let cfg = store.session_config_text("mig").await.unwrap().unwrap();
        store
            .fork_session("mig", "mig-fork-a", 7, &cfg)
            .await
            .unwrap();
        store
            .fork_session("mig", "mig-fork-b", 7, &cfg)
            .await
            .unwrap();
        store.rollback_session("mig-fork-b").await.unwrap();
        assert_eq!(
            store_events(store.as_ref(), &key("mig", "main"), 1..=7)
                .await
                .unwrap(),
            original.iter().map(|r| r.event.clone()).collect::<Vec<_>>()
        );
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    assert_eq!(vacuum_store(database.0.clone()).unwrap().reclaimed.rows, 0);

    let backup_dir = database.0.parent().unwrap().join("backup-archive");
    let restore_dir = database.0.parent().unwrap().join("restored-store");
    backup_store(database.0.clone(), backup_dir.clone()).unwrap();
    restore_store(backup_dir.clone(), restore_dir.clone()).unwrap();
    let restored_db = SqliteStorage::open(restore_dir.join("dimcode.sqlite")).unwrap();
    let restored_store = SqliteTimelineStore::new(restored_db.clone());
    assert_eq!(
        store_events(restored_store.as_ref(), &key("mig", "main"), 1..=7)
            .await
            .unwrap(),
        original.iter().map(|r| r.event.clone()).collect::<Vec<_>>()
    );
    restored_store.rollback_session("mig").await.unwrap();
    assert_eq!(
        store_events(restored_store.as_ref(), &key("mig-fork-a", "main"), 1..=7)
            .await
            .unwrap(),
        original.iter().map(|r| r.event.clone()).collect::<Vec<_>>()
    );
    restored_store.close().await.unwrap();
    restored_db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(&backup_dir);
    let _ = std::fs::remove_dir_all(&restore_dir);

    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let snap = store
        .latest_snapshot(&key("mig", "main"), 7, INTERPRETER)
        .await
        .unwrap()
        .expect("migrated snapshot must be readable via (uuid_id, event_id BLOB)");
    assert_eq!(snap.sequence, 6);
    assert_eq!(snap.event_id, compact.event.id);
    {
        let conn = Connection::open(&database.0).unwrap();
        conn.execute(
            "UPDATE timeline_events SET body='{\"corrupted\":true}' WHERE session_id='mig' AND sequence=1",
            [],
        )
        .unwrap();
    }
    let timeline = Timeline::restore(
        rutis::Ctx::root().unwrap(),
        key("mig", "main"),
        vec![],
        store.clone(),
    )
    .await
    .unwrap();
    let rendered = HistoryRenderer::default()
        .context(&timeline, 7)
        .await
        .expect("checkpoint hit must not read tampered pre-resume event 1");
    assert_eq!(
        rendered.checkpoint.as_ref().map(|c| c.resume.sequence),
        Some(5)
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn v62_cutover_crash_recovery_preserves_committed_wal_across_rename_and_sidecar_boundaries() {
    let base_dir = Database::new();
    {
        let db = SqliteStorage::open(base_dir.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("base", &SessionConfig::default())
            .await
            .unwrap();
        append(
            &store,
            key("base", "main"),
            vec![record(
                1,
                EventKind::InputMessage(InputMessageData::text("in-base", None)),
            )],
        )
        .await
        .unwrap();
        store.close().await.unwrap();
        db.close().await.unwrap();
    }

    let base_wal = PathBuf::from(format!("{}-wal", base_dir.0.display()));
    let (base_db_bytes, wal_bytes) = {
        let conn = Connection::open(&base_dir.0).unwrap();
        downgrade_v62_to_v61(&conn);
        let template_body: String = conn
            .query_row(
                "SELECT body FROM timeline_events WHERE session_id='base' AND sequence=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let wal_event_id = "01961234-5678-7abc-8def-0123456789cd";
        let mut wal_wire: Value = serde_json::from_str(&template_body).unwrap();
        wal_wire["record"]["event"]["id"] = json!(wal_event_id);
        wal_wire["record"]["event"]["data"]["user"]["content"][0]["text"] =
            json!("committed-in-wal");
        let wal_body = wal_wire.to_string();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA wal_autocheckpoint=0;
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        conn.execute(
            "INSERT INTO agent_sessions(session_id, config, created_at_ms) VALUES ('wal-only', '{}', 42)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO timeline_branches VALUES ('wal-only', 'main', '{}', 1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO timeline_events(session_id, branch_id, sequence, last_sequence, kind, body, event_id) \
             VALUES ('wal-only', 'main', 1, 1, 'input/message', ?1, ?2)",
            params![wal_body, wal_event_id],
        )
        .unwrap();
        conn.execute_batch("COMMIT;").unwrap();
        let db_bytes = std::fs::read(&base_dir.0).unwrap();
        let wal = std::fs::read(&base_wal).expect("v61 source must have a non-empty WAL");
        (db_bytes, wal)
    };
    assert!(
        !wal_bytes.is_empty(),
        "source WAL must carry committed frames"
    );
    assert!(
        !base_db_bytes
            .windows(b"committed-in-wal".len())
            .any(|w| w == b"committed-in-wal"),
        "committed-in-wal must reside only in the source WAL before cutover"
    );

    let clone_source = |name: &str| -> PathBuf {
        let dir = base_dir.0.parent().unwrap().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("dimcode.sqlite");
        std::fs::write(&db, &base_db_bytes).unwrap();
        std::fs::write(PathBuf::from(format!("{}-wal", db.display())), &wal_bytes).unwrap();
        db
    };

    fn fail_after_commit_marker(stage: &str) -> dim_agent_runtime::Result<()> {
        if stage == "after_commit_marker" {
            return Err(AgentError::Storage("injected after_commit_marker".into()));
        }
        Ok(())
    }
    fn fail_after_remove_wal(stage: &str) -> dim_agent_runtime::Result<()> {
        if stage == "after_remove_wal" {
            return Err(AgentError::Storage("injected after_remove_wal".into()));
        }
        Ok(())
    }
    fn fail_after_rename(stage: &str) -> dim_agent_runtime::Result<()> {
        if stage == "after_rename" {
            return Err(AgentError::Storage("injected after_rename".into()));
        }
        Ok(())
    }

    for (label, fault, post_fault) in [
        (
            "after-commit-marker",
            fail_after_commit_marker as fn(&str) -> dim_agent_runtime::Result<()>,
            "none",
        ),
        ("after-remove-wal", fail_after_remove_wal, "none"),
        (
            "after-rename-stale-wal",
            fail_after_rename,
            "inject_stale_wal",
        ),
        (
            "windows-missing-canonical",
            fail_after_commit_marker,
            "move_canonical_to_old",
        ),
        (
            "legacy-v62-journal",
            fail_after_commit_marker,
            "resume_legacy_v62",
        ),
    ] {
        let target = clone_source(label);
        assert!(
            migrate_store_with_fault(target.clone(), Some(fault)).is_err(),
            "{label}: fault must abort mid-cutover"
        );
        let commit_marker = PathBuf::from(format!("{}.migrate-commit", target.display()));
        assert!(
            commit_marker.is_file(),
            "{label}: cutover journal must remain on disk until recovery completes"
        );

        match post_fault {
            "resume_legacy_v62" => {
                use sha2::{Digest, Sha256};

                let staging = PathBuf::from(format!("{}.migrate-staging", target.display()));
                let conn = Connection::open(&staging).unwrap();
                content_encoding::without_content_encoding(&conn);
                conn.execute_batch(
                    "DROP TABLE agent_store_format;
                     CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = 62));
                     INSERT INTO agent_store_format VALUES (62);",
                )
                .unwrap();
                conn.close().unwrap();
                let mut journal: Value =
                    serde_json::from_slice(&std::fs::read(&commit_marker).unwrap()).unwrap();
                journal["to"] = json!(62);
                journal["staging_sha256"] = json!(format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(staging).unwrap())
                ));
                std::fs::write(&commit_marker, serde_json::to_vec(&journal).unwrap()).unwrap();
            }
            "inject_stale_wal" => {
                let stale_wal = PathBuf::from(format!("{}-wal", target.display()));
                std::fs::write(&stale_wal, &wal_bytes).unwrap();
            }
            "move_canonical_to_old" => {
                let old = PathBuf::from(format!("{}.migrate-old", target.display()));
                std::fs::rename(&target, &old).unwrap();
                let _ = std::fs::remove_file(format!("{}-wal", target.display()));
                assert!(
                    !target.exists(),
                    "canonical path must be absent before retry"
                );
            }
            _ => {}
        }

        assert!(
            SqliteStorage::open(target.clone()).is_err(),
            "{label}: runtime open must refuse an interrupted cutover"
        );
        assert!(
            SqliteStorage::open_read_only(target.clone()).is_err(),
            "{label}: read-only open must refuse an interrupted cutover"
        );
        if post_fault == "move_canonical_to_old" {
            assert!(
                !target.exists(),
                "{label}: refused open must not create an empty database over a missing canonical path"
            );
        }

        let recovered = migrate_store(target.clone()).expect("retry must recover cleanly");
        assert_eq!(recovered.from, 61, "{label}");
        assert_eq!(recovered.to, STORE_FORMAT, "{label}");
        assert!(!commit_marker.exists(), "{label}: journal must be cleaned");
        assert!(
            recovered.backup.as_ref().is_some_and(|p| p.is_file()),
            "{label}: backup must remain preserved"
        );

        let conn = Connection::open(&target).unwrap();
        let quick: String = conn
            .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(quick, "ok", "{label}: quick_check");
        assert_eq!(marker(&conn), [i64::from(STORE_FORMAT)], "{label}");
        drop(conn);

        let db = SqliteStorage::open(target.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        let wal_events = store_events(store.as_ref(), &key("wal-only", "main"), 1..=1)
            .await
            .unwrap();
        assert_eq!(
            wal_events.len(),
            1,
            "{label}: committed WAL record must survive"
        );
        assert!(
            serde_json::to_string(&wal_events[0])
                .unwrap()
                .contains("committed-in-wal"),
            "{label}: WAL payload must match"
        );
        let base_events = store_events(store.as_ref(), &key("base", "main"), 1..=1)
            .await
            .unwrap();
        assert_eq!(base_events.len(), 1, "{label}: base record must survive");
        store.close().await.unwrap();
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(target.parent().unwrap());
    }
}

#[tokio::test]
async fn v62_fts_interleaved_outputs_and_multipage_backfill_keep_full_prefix_searchable() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("interleave", &SessionConfig::default())
            .await
            .unwrap();
    }

    let delta_query = |term: &str| QuerySpec {
        filter: Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("step/text")),
                QueryFilter::TextCandidate {
                    field: "data.delta".into(),
                    partition_by: vec!["kind".into(), "data.request_id".into()],
                    terms: vec![term.into()],
                },
            ],
        }),
        select: QuerySelect::Fields {
            fields: vec!["id".into()],
        },
        group_by: vec![],
        pick: None,
        order_by: vec![QueryOrder {
            key: QueryOrderKey::Position,
            direction: TimelineQueryDirection::Ascending,
        }],
    };
    let ids_of = |output: QueryOutput| -> Vec<String> {
        let QueryOutput::Rows { rows } = output else {
            panic!("expected rows");
        };
        rows.into_iter()
            .map(|row| match &row.values[0] {
                dim_agent_runtime::QueryValue::Value { value } => {
                    value.as_str().unwrap().to_owned()
                }
                other => panic!("expected string event id, got {other:?}"),
            })
            .collect()
    };

    let phase1 = vec![
        text_delta(1, "t1", "req-a", "apricot prefix ", "out-a-1"),
        text_delta(2, "t1", "req-b", "banana middle ", "out-b-1"),
        text_delta(3, "t1", "req-a", "cherry suffix", "out-a-2"),
        output_end(4, "t1", "req-a"),
    ];
    append(&store, key("interleave", "main"), phase1.clone())
        .await
        .unwrap();
    memory
        .append(key("interleave", "main"), phase1, Box::new(|r| r.unwrap()))
        .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks \
                 WHERE session_id='interleave' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w, 0,
            "watermark must not advance past an unindexed crossing output's first_seq"
        );
    }
    let scope4 = single_scope("interleave", "main", 4);
    let q_apricot = delta_query("apricot");
    let before_close_sql = ids_of(
        store
            .query(&scope4, &q_apricot, Some(&page(10)))
            .await
            .unwrap()
            .result,
    );
    let before_close_mem = ids_of(
        memory
            .query(&scope4, &q_apricot, Some(&page(10)))
            .await
            .unwrap()
            .result,
    );
    for id in &before_close_mem {
        assert!(
            before_close_sql.contains(id),
            "unindexed superset before B closes must contain {id}: got {before_close_sql:?}"
        );
    }

    let phase2 = vec![output_end(5, "t1", "req-b")];
    append(&store, key("interleave", "main"), phase2.clone())
        .await
        .unwrap();
    memory
        .append(key("interleave", "main"), phase2, Box::new(|r| r.unwrap()))
        .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks \
                 WHERE session_id='interleave' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(w, 5);
    }
    let scope5 = single_scope("interleave", "main", 5);
    for (term, want) in [
        ("apricot", vec!["out-a-1", "out-a-2"]),
        ("cherry", vec!["out-a-1", "out-a-2"]),
        ("banana", vec!["out-b-1"]),
    ] {
        let q = delta_query(term);
        let got = ids_of(
            store
                .query(&scope5, &q, Some(&page(10)))
                .await
                .unwrap()
                .result,
        );
        let mem = ids_of(
            memory
                .query(&scope5, &q, Some(&page(10)))
                .await
                .unwrap()
                .result,
        );
        assert_eq!(got, want, "immediate recall for {term}");
        assert_eq!(got, mem, "parity for {term}");
    }

    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("interleave2", &SessionConfig::default())
            .await
            .unwrap();
    }
    let case2_part1 = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("prefix-note", None)),
        ),
        text_delta(2, "t2", "req-x", "kumquat alpha ", "out-x-1"),
        text_delta(3, "t2", "req-y", "papaya beta ", "out-y-1"),
        text_delta(4, "t2", "req-x", "quince gamma ", "out-x-2"),
        text_delta(5, "t2", "req-x", "fig delta", "out-x-3"),
        output_end(6, "t2", "req-x"),
    ];
    append(&store, key("interleave2", "main"), case2_part1.clone())
        .await
        .unwrap();
    memory
        .append(
            key("interleave2", "main"),
            case2_part1,
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    {
        let conn = Connection::open(&database.0).unwrap();
        let w: i64 = conn
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks \
                 WHERE session_id='interleave2' AND branch_id='main'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            w, 1,
            "watermark may advance over seq 1 but must stop before A's first_seq (2)"
        );
    }
    let case2_part2 = vec![
        record(
            7,
            EventKind::InputMessage(InputMessageData::text("mid-note", None)),
        ),
        output_end(8, "t2", "req-y"),
    ];
    append(&store, key("interleave2", "main"), case2_part2.clone())
        .await
        .unwrap();
    memory
        .append(
            key("interleave2", "main"),
            case2_part2,
            Box::new(|r| r.unwrap()),
        )
        .unwrap();
    let scope8 = single_scope("interleave2", "main", 8);
    let q_kumquat = delta_query("kumquat");
    assert_eq!(
        ids_of(
            store
                .query(&scope8, &q_kumquat, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["out-x-1", "out-x-2", "out-x-3"]
    );
    assert_eq!(
        ids_of(
            memory
                .query(&scope8, &q_kumquat, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["out-x-1", "out-x-2", "out-x-3"]
    );

    for backend in [&*store as &dyn TimelineStore, &memory] {
        backend
            .create_session("multipage", &SessionConfig::default())
            .await
            .unwrap();
    }
    let mut seq = 1u64;
    let mut batch = Vec::new();
    batch.push(text_delta(
        seq,
        "tm",
        "reused-cross-page",
        "crosspage_left_",
        "mp-cross-1",
    ));
    seq += 1;
    batch.push(output_end(seq, "tm", "reused-cross-page"));
    seq += 1;
    for i in 0..160u64 {
        batch.push(record(
            seq,
            EventKind::InputMessage(InputMessageData::text(format!("filler-input-{i}"), None)),
        ));
        seq += 1;
        batch.push(text_delta(
            seq,
            "tm",
            &format!("req-mp-{i}"),
            &format!("delta-body-{i}"),
            &format!("mp-out-{i}"),
        ));
        seq += 1;
        batch.push(output_end(seq, "tm", &format!("req-mp-{i}")));
        seq += 1;
    }
    batch.push(text_delta(
        seq,
        "tm",
        "reused-cross-page",
        "right_token",
        "mp-cross-2",
    ));
    seq += 1;
    batch.push(output_end(seq, "tm", "reused-cross-page"));
    let mp_head = seq;
    append(&store, key("multipage", "main"), batch.clone())
        .await
        .unwrap();
    memory
        .append(key("multipage", "main"), batch, Box::new(|r| r.unwrap()))
        .unwrap();
    store.close().await.unwrap();
    db.close().await.unwrap();

    {
        let conn = Connection::open(&database.0).unwrap();
        downgrade_v62_to_v61(&conn);
    }
    migrate_store(database.0.clone()).unwrap();

    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    assert_eq!(
        ids_of(
            store
                .query(&scope5, &q_apricot, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["out-a-1", "out-a-2"],
        "interleaved term must remain searchable after reopen and backfill"
    );
    assert_eq!(
        ids_of(
            store
                .query(&scope8, &q_kumquat, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["out-x-1", "out-x-2", "out-x-3"],
        "case 2 term must remain searchable after reopen and backfill"
    );
    let mp_scope = single_scope("multipage", "main", mp_head);
    let q_cross = delta_query("left_right");
    assert_eq!(
        ids_of(
            store
                .query(&mp_scope, &q_cross, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["mp-cross-1", "mp-cross-2"],
        "reused request_id overlap across backfill pages must recall both outputs"
    );
    assert_eq!(
        ids_of(
            memory
                .query(&mp_scope, &q_cross, Some(&page(10)))
                .await
                .unwrap()
                .result
        ),
        vec!["mp-cross-1", "mp-cross-2"]
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn v62_save_snapshot_rejects_packed_output_anchor_matching_latest_snapshot() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("snap-anchor", &SessionConfig::default())
        .await
        .unwrap();
    let out1 = text_delta(1, "t1", "req-s", "packed delta", "packed-out-1");
    let end2 = output_end(2, "t1", "req-s");
    append(
        &store,
        key("snap-anchor", "main"),
        vec![out1.clone(), end2.clone()],
    )
    .await
    .unwrap();

    assert!(
        store
            .save_snapshot(
                &key("snap-anchor", "main"),
                RecoverySnapshot {
                    sequence: 1,
                    event_id: out1.event.id.clone(),
                    interpreter: INTERPRETER.into(),
                    state: "{}".into(),
                },
            )
            .await
            .is_err(),
        "save_snapshot must reject a packed output anchor that latest_snapshot cannot read"
    );

    let valid = RecoverySnapshot {
        sequence: 2,
        event_id: end2.event.id.clone(),
        interpreter: INTERPRETER.into(),
        state: "{}".into(),
    };
    store
        .save_snapshot(&key("snap-anchor", "main"), valid.clone())
        .await
        .unwrap();
    assert_eq!(
        store
            .latest_snapshot(&key("snap-anchor", "main"), 2, INTERPRETER)
            .await
            .unwrap(),
        Some(valid)
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}
