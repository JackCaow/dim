use super::*;
use dim_agent_runtime::{
    QueryComparison, QueryFilter, QueryOperand, QueryOrder, QueryOrderKey, QueryPage, QueryPick,
    QuerySelect, QuerySpec, TimelineQueryDirection, TimelineReadScope, TimelineReadSegment,
};
use serde_json::{Value, json};
use std::num::NonZeroU64;

#[tokio::test]
async fn frozen_query_rows_keep_branch_order_and_the_legacy_output_default() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let parent = vec![
        record(
            1,
            EventKind::Extension(
                ExtensionEvent::new("property", "value", json!({"label":"parent"})).unwrap(),
            ),
        ),
        record(
            2,
            EventKind::BranchCreate(BranchCreateData {
                at: BranchCreateAt::Sequence { sequence: 1 },
                source: BranchSource::Host {
                    operation_id: "make-child".into(),
                },
                branch: "child".into(),
                prompt: "child".into(),
                title: None,
            }),
        ),
    ];
    let child = vec![
        text_with_id(1, "left", "child-1"),
        text_with_id(2, "right", "child-2"),
    ];
    for (branch, records) in [("main", parent), ("child", child)] {
        append(&store, key("properties", branch), records.clone())
            .await
            .unwrap();
        memory
            .append(
                key("properties", branch),
                records,
                Box::new(|reply| reply.unwrap()),
            )
            .unwrap();
    }
    let physical = Connection::open(&database.0).unwrap();
    for (branch, body) in [
        (
            "main",
            r#"{"encoding":"event","record":{"event":{"id":"event-1","sequence":1,"create_at":1001,"tags":["stored"],"type":"property","name":"value","data":{"label":"parent"}},"trace":null,"refs":null,"batch_end":1}}"#,
        ),
        (
            "child",
            r#"{"turn_id":"turn","request_id":"request","started_at":1001,"records":[
          {"event":{"id":"child-1","sequence":1,"create_at":1001,"tags":["stored"],"type":"step","name":"text","data":{"delta":"left"}},"refs":null,"batch_end":1},
          {"event":{"id":"child-2","sequence":2,"create_at":1002,"tags":["stored"],"type":"step","name":"text","data":{"delta":"right"}},"refs":null,"batch_end":2}],"encoding":"output"}"#,
        ),
    ] {
        assert_eq!(physical.execute("UPDATE timeline_events SET body=?1 WHERE session_id='properties' AND branch_id=?2 AND sequence=1", params![body, branch]).unwrap(), 1);
    }
    let mut chain = scope(2);
    chain.key.branch_id = "child".into();
    chain.segments[0].through = 1;
    chain.segments.push(TimelineReadSegment {
        branch_id: "child".into(),
        from: 1,
        through: 2,
        stored_through: 2,
        tail: vec![],
    });
    let mut query = fields(&["position", "data"]);
    query.order_by = vec![QueryOrder {
        key: QueryOrderKey::Position,
        direction: TimelineQueryDirection::Descending,
    }];
    parity(&store, &memory, &chain, &query).await;
    query.select = QuerySelect::Events;
    parity(&store, &memory, &chain, &query).await;

    assert_eq!(physical.execute("UPDATE timeline_events SET body=json_remove(body,'$.encoding') WHERE session_id='properties' AND branch_id='child' AND sequence=1", []).unwrap(), 1);
    chain.segments.remove(0);
    query.order_by.clear();
    query.filter = Some(QueryFilter::In {
        value: QueryOperand::Field {
            path: "position.sequence".into(),
        },
        values: vec![json!(1), json!(2)],
    });
    parity(&store, &memory, &chain, &query).await;
    drop(physical);
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn position_projection_returns_inline_and_packed_coordinates_without_a_second_body_query() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let records = vec![
        record(
            1,
            EventKind::Extension(
                ExtensionEvent::new(
                    "summary",
                    "saved",
                    json!({"payload": "x".repeat(64 * 1024)}),
                )
                .unwrap(),
            ),
        ),
        text(2, "first"),
        text(3, "second"),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let query = fields(&["position", "position.sequence", "position.branch_id"]);
    parity(&store, &memory, &scope(3), &query).await;
    store.record_query_statistics();
    let result = store
        .query(&scope(3), &query, Some(&page(3)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
        panic!("position rows")
    };
    assert_eq!(rows.len(), 3);
    assert!(
        store
            .take_query_statistics()
            .iter()
            .all(|statement| statement.stage != "selected_properties")
    );
    let mut selected = fields(&[]);
    selected.select = QuerySelect::Events;
    selected.filter = Some(QueryFilter::In {
        value: QueryOperand::Field {
            path: "position.sequence".into(),
        },
        values: vec![json!(3), json!(1), json!(3)],
    });
    parity(&store, &memory, &scope(3), &selected).await;
    store.record_query_statistics();
    let result = store
        .query(&scope(3), &selected, Some(&page(3)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Events { events } = result.result else {
        panic!("point events")
    };
    assert_eq!(
        events
            .iter()
            .map(|row| row.position.sequence)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    let statistics = store.take_query_statistics();
    assert_eq!(
        statistics
            .iter()
            .filter(|statement| statement.stage == "selected_events")
            .count(),
        1
    );
    assert!(
        statistics
            .iter()
            .all(|statement| statement.stage != "selection")
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn packed_output_query_reads_each_physical_row_once_and_restores_its_fields() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let mut records = Vec::new();
    for sequence in 1..=60u64 {
        let mut item = text(
            sequence,
            &format!("chunk-{sequence:02}-{} ", "a".repeat(80)),
        );
        Arc::make_mut(&mut item.event).create_at = 1_000;
        if sequence == 7 {
            item.trace = Some(TimelineTrace {
                event_id: item.event.id.clone(),
                original: EventDraft::new(EventKind::Text(DeltaData {
                    turn_id: "turn".into(),
                    request_id: "request".into(),
                    delta: "before".into(),
                })),
                steps: vec![TraceStep {
                    handler: "transform".into(),
                    result: Some(EventDraft::new(item.event.kind.clone())),
                }],
            });
        }
        records.push(item);
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let positions = (1..=60).map(|sequence| json!(sequence)).collect::<Vec<_>>();
    let selected_events_rows = |store: &SqliteTimelineStore| {
        let statistics = store.take_query_statistics();
        let rows = statistics
            .iter()
            .filter(|statement| statement.stage == "selected_events")
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1, "one event read per query: {statistics:?}");
        rows[0].rows
    };
    let physical = Connection::open(&database.0).unwrap();
    let covering = |sequence: u64| {
        physical
            .query_row(
                "SELECT count(*) FROM timeline_events WHERE session_id='properties' \
                 AND branch_id='main' AND sequence<=?1 AND last_sequence>=1",
                params![sequence as i64],
                |row| row.get::<_, i64>(0).map(|count| count as usize),
            )
            .unwrap()
    };

    let mut events_query = fields(&[]);
    events_query.select = QuerySelect::Events;
    events_query.filter = Some(QueryFilter::In {
        value: QueryOperand::Field {
            path: "position.sequence".into(),
        },
        values: positions.clone(),
    });
    store.record_query_statistics();
    let actual = store
        .query(&scope(60), &events_query, Some(&page(20)))
        .await
        .unwrap();
    let expected = memory
        .query(&scope(60), &events_query, Some(&page(20)))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(
        selected_events_rows(&store),
        covering(20),
        "one row fetch covers each packed row in the page"
    );

    let mut data_query = fields(&["position.sequence", "data"]);
    data_query.filter = Some(QueryFilter::In {
        value: QueryOperand::Field {
            path: "position.sequence".into(),
        },
        values: positions,
    });
    data_query.order_by = vec![QueryOrder {
        key: QueryOrderKey::Position,
        direction: TimelineQueryDirection::Descending,
    }];
    store.record_query_statistics();
    let actual = store
        .query(&scope(60), &data_query, Some(&page(60)))
        .await
        .unwrap();
    let expected = memory
        .query(&scope(60), &data_query, Some(&page(60)))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(
        selected_events_rows(&store),
        covering(60),
        "one row fetch covers every selected packed position"
    );
    assert!(
        covering(60) < 60,
        "the fixture must pack several records per row"
    );
    drop(physical);
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn indexed_input_controls_do_not_compare_every_selected_identity_against_every_row() {
    let mut costs = Vec::new();
    for size in [16u64, 128] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        let memory = MemoryTimelineStore::default();
        for storage in [&*store as &dyn TimelineStore, &memory] {
            storage
                .create_session("properties", &SessionConfig::default())
                .await
                .unwrap();
        }
        let mut records = Vec::new();
        let mut ids = Vec::new();
        for i in 0..size {
            let id = format!("input-{i}");
            records.push(query_record(
                2 * i + 1,
                2 * i + 1,
                &id,
                EventKind::InputMessage(InputMessageData::text("input", Some(InputMode::Append))),
            ));
            records.push(query_record(
                2 * i + 2,
                2 * i + 2,
                &format!("applied-{i}"),
                EventKind::InputApplied(InputAppliedData {
                    ios_execution: None,
                    input_id: id.clone(),
                    mode: Some(InputMode::Append),
                }),
            ));
            ids.push(json!(id));
        }
        append(&store, key("properties", "main"), records.clone())
            .await
            .unwrap();
        memory
            .append(
                key("properties", "main"),
                records,
                Box::new(|result| result.unwrap()),
            )
            .unwrap();
        let mut query = fields(&["position.sequence"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("input/applied")),
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "data.input_id".into(),
                    },
                    values: ids,
                },
            ],
        });
        query.group_by = vec!["kind".into(), "data.input_id".into()];
        query.pick = Some(QueryPick::Last);
        parity(&store, &memory, &scope(size * 2), &query).await;
        store.record_query_statistics();
        let result = store
            .query(&scope(size * 2), &query, Some(&page(128)))
            .await
            .unwrap();
        let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
            panic!("input controls")
        };
        assert_eq!(rows.len(), size as usize);
        let statistics = store.take_query_statistics();
        assert!(statistics.iter().any(|statement| {
            statement
                .plan
                .iter()
                .any(|step| step.contains("timeline_events_inputs"))
        }));
        costs.push(
            statistics
                .iter()
                .map(|statement| statement.vm_steps as u64)
                .sum::<u64>(),
        );
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    assert!(
        costs[1] < costs[0] * 14,
        "identity-list growth must not cause pairwise comparison: {costs:?}"
    );
}

#[tokio::test]
async fn scalar_projection_of_non_output_events_keeps_missing_and_null_without_output_expansion() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    let records = vec![record(
        1,
        EventKind::Extension(
            ExtensionEvent::new(
                "summary",
                "saved",
                json!({"status":"completed","optional":null,"payload":"x".repeat(64 * 1024)}),
            )
            .unwrap(),
        ),
    )];
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id", "data.status", "data.optional", "data.absent"]);
    query.filter = Some(eq("kind", json!("summary/saved")));
    parity(&store, &memory, &scope(1), &query).await;
    store.record_query_statistics();
    let result = store
        .query(&scope(1), &query, Some(&page(1)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
        panic!("selected fields")
    };
    assert_eq!(
        rows[0].values[2],
        dim_agent_runtime::QueryValue::Value { value: Value::Null }
    );
    assert_eq!(rows[0].values[3], dim_agent_runtime::QueryValue::Missing);
    let statistics = store.take_query_statistics();
    let projection = statistics
        .iter()
        .find(|statement| statement.stage == "selected_properties")
        .unwrap();
    assert!(
        !projection.plan.iter().any(|step| step.contains("UNION")),
        "a proven non-output kind must not open packed output rows: {statistics:?}"
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn alternative_text_candidates_seek_positions_without_scanning_unrelated_inputs() {
    let mut costs = Vec::new();
    for inputs in [100u64, 1_000] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        let memory = MemoryTimelineStore::default();
        for storage in [&*store as &dyn TimelineStore, &memory] {
            storage
                .create_session("properties", &SessionConfig::default())
                .await
                .unwrap();
        }
        let records: Vec<_> = (1..=inputs)
            .map(|sequence| {
                record(
                    sequence,
                    EventKind::InputMessage(InputMessageData::text(
                        if sequence == 1 {
                            "foundwordx foundwordy".into()
                        } else {
                            format!("Ordinary message {sequence}: {}", "content ".repeat(128))
                        },
                        None,
                    )),
                )
            })
            .collect();
        append(&store, key("properties", "main"), records.clone())
            .await
            .unwrap();
        memory
            .append(
                key("properties", "main"),
                records,
                Box::new(|result| result.unwrap()),
            )
            .unwrap();
        let mut measured = Vec::new();
        for (terms, expected) in [
            (["absentwordx", "absentwordy"], false),
            (["foundwordx", "foundwordy"], true),
        ] {
            let alternatives = QueryFilter::Or {
                conditions: terms
                    .into_iter()
                    .map(|term| QueryFilter::TextCandidate {
                        field: "data".into(),
                        partition_by: vec![],
                        terms: vec![term.into()],
                    })
                    .collect(),
            };
            let mut query = fields(&["id"]);
            query.select = QuerySelect::Exists;
            query.filter = Some(QueryFilter::And {
                conditions: vec![eq("kind", json!("input/message")), alternatives],
            });
            store.record_query_statistics();
            let result = store.query(&scope(inputs), &query, None).await.unwrap();
            assert!(
                matches!(result.result, dim_agent_runtime::QueryOutput::Exists { exists } if exists == expected)
            );
            let statistics = store.take_query_statistics();
            measured.push(statistics.iter().map(|stat| stat.vm_steps).sum::<i32>());
            parity(&store, &memory, &scope(inputs), &query).await;
            query.select = QuerySelect::Fields {
                fields: vec!["id".into()],
            };
            parity(&store, &memory, &scope(inputs), &query).await;
            let Some(QueryFilter::And { conditions }) = &mut query.filter else {
                unreachable!()
            };
            let QueryFilter::Or { conditions } = &mut conditions[1] else {
                unreachable!()
            };
            conditions.push(eq("id", json!(format!("event-{inputs}"))));
            parity(&store, &memory, &scope(inputs), &query).await;
        }
        println!("Alternative text candidates inputs={inputs} VM={measured:?}");
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    assert!(
        costs[1]
            .iter()
            .zip(&costs[0])
            .all(|(large, small)| large < &(small * 2)),
        "10x more unrelated inputs must not cause a history scan: {costs:?}"
    );
}

#[tokio::test]
async fn recovery_relations_bound_all_physical_roles_before_projection() {
    let mut costs = Vec::new();
    for unrelated in [100, 5_000] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        let memory = MemoryTimelineStore::default();
        for storage in [&*store as &dyn TimelineStore, &memory] {
            storage
                .create_session("properties", &SessionConfig::default())
                .await
                .unwrap();
        }
        let mut records: Vec<_> = (1..=unrelated)
            .map(|sequence| {
                record(
                    sequence,
                    EventKind::Extension(
                        ExtensionEvent::new("other", "saved", json!({"payload":"x".repeat(1024)}))
                            .unwrap(),
                    ),
                )
            })
            .collect();
        for (offset, (kind, turn, request)) in [
            ("start", "turn-a", "request-a"),
            ("start", "turn-a", "request-b"),
            ("start", "turn-b", "request-a"),
            ("end", "turn-a", "request-a"),
            ("failed", "turn-a", "request-b"),
        ]
        .into_iter()
        .enumerate()
        {
            records.push(record(
                unrelated + offset as u64 + 1,
                EventKind::Extension(
                    ExtensionEvent::new("work", kind, json!({"turn_id":turn,"request_id":request}))
                        .unwrap(),
                ),
            ));
        }
        append(&store, key("properties", "main"), records.clone())
            .await
            .unwrap();
        memory
            .append(
                key("properties", "main"),
                records,
                Box::new(|result| result.unwrap()),
            )
            .unwrap();
        let mut query = fields(&["data.turn_id", "data.request_id"]);
        let terminal = QueryFilter::And {
            conditions: vec![
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec![json!("work/end"), json!("work/failed")],
                },
                QueryFilter::Compare {
                    left: QueryOperand::Field {
                        path: "data.turn_id".into(),
                    },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Outer {
                        path: "data.turn_id".into(),
                    },
                },
                QueryFilter::Compare {
                    left: QueryOperand::Field {
                        path: "data.request_id".into(),
                    },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Outer {
                        path: "data.request_id".into(),
                    },
                },
            ],
        };
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("work/start")),
                QueryFilter::Not {
                    condition: Box::new(QueryFilter::Exists {
                        condition: Box::new(terminal),
                    }),
                },
            ],
        });
        let range = scope(unrelated + 5);
        let mut measured = Vec::new();
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction,
            }];
            store.record_query_statistics();
            parity(&store, &memory, &range, &query).await;
            let stats = store.take_query_statistics();
            assert!(
                stats
                    .iter()
                    .flat_map(|stat| &stat.plan)
                    .any(|line| line.contains("timeline_events_by_kind")),
                "all recovery roles should use bounded kinds: {stats:?}"
            );
            measured.push(
                stats
                    .iter()
                    .map(|stat| i64::from(stat.vm_steps))
                    .sum::<i64>(),
            );
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    assert!(
        costs[1]
            .iter()
            .zip(&costs[0])
            .all(|(large, small)| large < &(small * 2)),
        "50x unrelated history must not enter the recovery role set: {costs:?}"
    );
    println!("recovery physical role VM steps: {costs:?}");
}

#[tokio::test]
async fn mixed_kind_identity_queries_seek_the_association_index() {
    let mut costs = Vec::new();
    for size in [100u64, 5_000] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let records = (0..size)
            .flat_map(|n| {
                ["a", "b"]
                    .into_iter()
                    .enumerate()
                    .map(move |(offset, kind)| {
                        record(
                            n * 2 + offset as u64 + 1,
                            EventKind::Extension(
                                ExtensionEvent::new(
                                    "owner",
                                    kind,
                                    json!({"request_id":format!("request-{n}"),
                                    "input_id":format!("input-{n}")}),
                                )
                                .unwrap(),
                            ),
                        )
                    })
            })
            .collect();
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut measured = Vec::new();
        for single_kind in [true, false] {
            for (field, index, prefix) in [
                ("data.request_id", "timeline_events_requests", "request"),
                ("data.input_id", "timeline_events_inputs", "input"),
            ] {
                for present in [true, false] {
                    let mut query = fields(&["position.sequence"]);
                    query.filter = Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: if single_kind {
                                    vec![json!("owner/a")]
                                } else {
                                    vec![json!("owner/a"), json!("owner/b")]
                                },
                            },
                            QueryFilter::In {
                                value: QueryOperand::Field { path: field.into() },
                                values: vec![json!(format!(
                                    "{prefix}-{}",
                                    if present { 0 } else { size }
                                ))],
                            },
                        ],
                    });
                    for pick in [None, Some(QueryPick::First), Some(QueryPick::Last)] {
                        query.pick = pick;
                        store.record_query_statistics();
                        let reply = store
                            .query(&scope(size * 2), &query, Some(&page(3)))
                            .await
                            .unwrap();
                        let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                            panic!("selected identity positions")
                        };
                        assert_eq!(
                            rows.len(),
                            if present {
                                if pick.is_some() || single_kind { 1 } else { 2 }
                            } else {
                                0
                            }
                        );
                        let stats = store.take_query_statistics();
                        assert!(
                            stats.iter().flat_map(|stat| &stat.plan).any(|line| line
                                .contains(index)
                                && (line.contains("request_id=?") || line.contains("input_id=?"))),
                            "identity constraints must select the association, not just kind: {stats:?}"
                        );
                        measured.push(
                            stats
                                .iter()
                                .map(|stat| i64::from(stat.vm_steps))
                                .sum::<i64>(),
                        );
                    }
                }
            }
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large < *small * 2,
            "50x unrelated identity history must not be scanned: {costs:?}"
        );
    }
    println!("mixed-kind association VM steps: {costs:?}");
}

#[tokio::test]
async fn mixed_kind_pages_seek_each_type_before_merging() {
    let mut costs = Vec::new();
    for unrelated in [100, 5_000] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let mut records = (1..=16)
            .map(|sequence| {
                record(
                    sequence,
                    EventKind::Extension(
                        ExtensionEvent::new(
                            "owner",
                            if sequence % 2 == 0 { "a" } else { "b" },
                            json!({}),
                        )
                        .unwrap(),
                    ),
                )
            })
            .collect::<Vec<_>>();
        records.extend((17..=unrelated + 16).map(|sequence| {
            record(
                sequence,
                EventKind::InputMessage(InputMessageData::text("unrelated history", None)),
            )
        }));
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut query = fields(&["position.sequence"]);
        query.filter = Some(QueryFilter::In {
            value: QueryOperand::Field {
                path: "kind".into(),
            },
            values: vec![json!("owner/a"), json!("owner/b"), json!("owner/a")],
        });
        let mut measured = Vec::new();
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction,
            }];
            for pick in [None, Some(QueryPick::First), Some(QueryPick::Last)] {
                query.pick = pick;
                let mut p = page(3);
                let mut found = Vec::new();
                let mut steps = 0i64;
                loop {
                    store.record_query_statistics();
                    let reply = store
                        .query(&scope(unrelated + 16), &query, Some(&p))
                        .await
                        .unwrap();
                    steps += store
                        .take_query_statistics()
                        .iter()
                        .map(|stat| i64::from(stat.vm_steps))
                        .sum::<i64>();
                    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                        panic!("selected positions");
                    };
                    for row in rows {
                        let dim_agent_runtime::QueryValue::Value { value } = &row.values[0] else {
                            panic!("position value");
                        };
                        found.push(value.as_u64().unwrap());
                    }
                    let Some(next) = reply.next else { break };
                    p.after = Some(next);
                }
                let mut expected: Vec<_> = match pick {
                    Some(QueryPick::First) => vec![1],
                    Some(QueryPick::Last) => vec![16],
                    None => (1..=16).collect(),
                };
                if pick.is_none() && direction == TimelineQueryDirection::Descending {
                    expected.reverse();
                }
                assert_eq!(found, expected);
                measured.push(steps);
            }
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large < *small * 2,
            "unrelated history must not be scanned: {costs:?}"
        );
    }
}

#[tokio::test]
async fn v37_text_upgrade_removes_opaque_documents_without_losing_query_candidates() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    append(
        &store,
        key("properties", "main"),
        vec![
            record(
                1,
                EventKind::InputMessage(InputMessageData::text("coreword", None)),
            ),
            record(
                2,
                EventKind::Extension(
                    ExtensionEvent::new("private", "state", json!({"text":"opaqueword"})).unwrap(),
                ),
            ),
            text(3, "streamword"),
            text(4, "suffix"),
            record(
                5,
                EventKind::ModelOutputEnd(ModelOutputEndData {
                    turn_id: "turn".into(),
                    request_id: "request".into(),
                    outcome: ModelOutputOutcome::Completed {
                        finish_reason: FinishReason::EndTurn,
                    },
                }),
            ),
        ],
    )
    .await
    .unwrap();
    store.close().await.unwrap();
    db.close().await.unwrap();
    drop(store);
    drop(db);
    let connection = Connection::open(&database.0).unwrap();
    drop_v40(&connection);
    without_automation_origin(&connection);
    connection.execute_batch("DROP TABLE timeline_array_elements; DROP TABLE IF EXISTS session_launch_keys; DROP TABLE agent_store_format; CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = 37)); INSERT INTO agent_store_format VALUES(37);").unwrap();
    for sql in V36_ADDITIONS
        .iter()
        .filter(|sql| sql.starts_with("CREATE INDEX "))
    {
        let name = sql.split_whitespace().nth(2).unwrap();
        connection
            .execute_batch(&format!("DROP INDEX {name}; {sql}"))
            .unwrap();
    }
    let opaque: i64 = connection.query_row("INSERT INTO timeline_text(session_id,branch_id,sequence,physical_sequence,property,partition_key) VALUES('properties','main',2,2,'data','event:2') RETURNING id", [], |row| row.get(0)).unwrap();
    connection
        .execute(
            "INSERT INTO timeline_text_fts(rowid,text) VALUES(?1,'opaqueword')",
            [opaque],
        )
        .unwrap();
    assert_eq!(schema(&connection), schema_of(37));
    let facts = rows(&connection, "timeline_events");
    drop(connection);

    assert!(SqliteStorage::open(database.0.clone()).is_err());
    let migrated = dim_app_server::storage::migrate_store(database.0.clone()).unwrap();
    assert_eq!(migrated.from, 37);
    assert_eq!(migrated.to, STORE_FORMAT);
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let connection = Connection::open(&database.0).unwrap();
    assert_eq!(marker(&connection), [i64::from(STORE_FORMAT)]);
    assert_eq!(rows(&connection, "timeline_events"), facts);
    assert_eq!(
        connection
            .query_row(
                "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='properties' AND branch_id='main'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        5
    );
    assert_eq!(
        connection
            .query_row(
                "SELECT count(*) FROM timeline_text WHERE first_sequence=2",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(
        connection
            .query_row(
                "SELECT count(*) FROM timeline_text WHERE property=1",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    drop(connection);
    for (kinds, term, expected) in [
        (vec!["input/message"], "coreword", vec!["event-1"]),
        (vec!["input/message"], "absentword", vec![]),
        (vec!["private/state"], "opaqueword", vec!["event-2"]),
        (vec!["private/state"], "absentword", vec!["event-2"]),
        (
            vec!["input/message", "private/state"],
            "absentword",
            vec!["event-2"],
        ),
    ] {
        let mut query = fields(&["id"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: kinds.into_iter().map(Value::from).collect(),
                },
                QueryFilter::TextCandidate {
                    field: "data".into(),
                    partition_by: vec![],
                    terms: vec![term.into()],
                },
            ],
        });
        let dim_agent_runtime::QueryOutput::Rows { rows } = store
            .query(&scope(5), &query, Some(&page(8)))
            .await
            .unwrap()
            .result
        else {
            panic!("candidate rows")
        };
        assert_eq!(
            rows.into_iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            expected
                .into_iter()
                .map(|id| dim_agent_runtime::QueryValue::Value { value: json!(id) })
                .collect::<Vec<_>>(),
            "term={term}"
        );
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
    drop(store);
    drop(db);
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    db.close().await.unwrap();
}

fn fields(names: &[&str]) -> QuerySpec {
    QuerySpec {
        filter: None,
        select: QuerySelect::Fields {
            fields: names.iter().map(|name| (*name).into()).collect(),
        },
        group_by: vec![],
        pick: None,
        order_by: vec![],
    }
}

fn eq(path: &str, value: Value) -> QueryFilter {
    QueryFilter::Compare {
        left: QueryOperand::Field { path: path.into() },
        comparison: QueryComparison::Eq,
        right: QueryOperand::Value { value },
    }
}

fn scope(through: u64) -> TimelineReadScope {
    TimelineReadScope {
        key: key("properties", "main"),
        through,
        segments: vec![TimelineReadSegment {
            branch_id: "main".into(),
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

async fn parity(
    store: &SqliteTimelineStore,
    memory: &MemoryTimelineStore,
    scope: &TimelineReadScope,
    query: &QuerySpec,
) {
    let scalar = query.group_by.is_empty()
        && matches!(query.select, QuerySelect::Count | QuerySelect::Exists);
    let mut page = (!scalar).then(|| page(2));
    loop {
        let expected = memory.query(scope, query, page.as_ref()).await.unwrap();
        let actual = store.query(scope, query, page.as_ref()).await.unwrap();
        assert_eq!(
            serde_json::to_value(&actual).unwrap(),
            serde_json::to_value(&expected).unwrap(),
            "query: {query:?}"
        );
        let Some(after) = actual.next else {
            break;
        };
        page.as_mut().unwrap().after = Some(after);
    }
}

#[tokio::test]
async fn property_queries_match_memory_for_grouping_relations_arrays_and_keyset_pages() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    memory
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let data = [
        json!({"group":1,"number":1,"key":"a","items":[{"id":"yes","ok":false},{"id":"no","ok":true}],"empty":null,"submission_id":"1"}),
        json!({"group":1.0,"number":1.0,"key":"b","items":[{"id":"yes","ok":true},{},null],"submission_id":null}),
        json!({"group":true,"number":u64::MAX,"key":"c","allowed_tools":["tool",null,17,true,{},[]],"submission_id":true}),
        json!({"group":null,"number":u64::MAX-1,"key":"d","items":{"id":"yes","ok":true},"submission_id":1}),
        json!({"number":-1,"key":"a","done":true,"allowed_tools":"tool"}),
        json!({"number":-0.5,"key":"b","done":true}),
        json!({"number":1e-300,"key":"e","text":"中\u{0000}文"}),
        json!({"number":-9e200,"key":"f","items":[],"nested":[{"items":[{"id":"nested"}]}],"object":{"0":"wrong","":["wrong"]}}),
    ];
    let records: Vec<_> = data
        .into_iter()
        .enumerate()
        .map(|(i, data)| {
            record(
                i as u64 + 1,
                EventKind::Extension(ExtensionEvent::new("property", "value", data).unwrap()),
            )
        })
        .collect();
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let scope = scope(8);
    let mut query = fields(&[
        "position",
        "id",
        "kind",
        "tags",
        "context.render",
        "data.empty",
        "data.absent",
        "data.items[].id",
        "data.items[0].id",
        "data.items[1].id",
        "data.items[2]",
        "data.items[2].id",
        "data.items[2147483647]",
        "data.nested[0].items[0].id",
        "data.nested[].items[0].id",
        "data.nested[0].items[].id",
        "data.object[0]",
    ]);
    parity(&store, &memory, &scope, &query).await;
    for filter in [
        eq("data.items[0].id", json!("yes")),
        eq("data.items[2]", Value::Null),
        QueryFilter::Present {
            value: QueryOperand::Field {
                path: "data.items[2]".into(),
            },
        },
        QueryFilter::Present {
            value: QueryOperand::Field {
                path: "data.items[2].id".into(),
            },
        },
        eq("data.submission_id", json!("1")),
        QueryFilter::Not {
            condition: Box::new(eq("data.submission_id", json!("1"))),
        },
        QueryFilter::Prefix {
            value: QueryOperand::Field {
                path: "data.text".into(),
            },
            prefix: "中\0文".into(),
        },
        QueryFilter::Prefix {
            value: QueryOperand::Field {
                path: "data.text".into(),
            },
            prefix: "中\0wrong".into(),
        },
        QueryFilter::Contains {
            value: QueryOperand::Field {
                path: "data.text".into(),
            },
            text: "\0文".into(),
        },
    ] {
        query.filter = Some(filter);
        parity(&store, &memory, &scope, &query).await;
    }
    query = fields(&["position.sequence", "data.number"]);
    for direction in [
        TimelineQueryDirection::Ascending,
        TimelineQueryDirection::Descending,
    ] {
        query.order_by = vec![QueryOrder {
            key: QueryOrderKey::Field {
                path: "data.number".into(),
            },
            direction,
        }];
        parity(&store, &memory, &scope, &query).await;
    }
    query.order_by.clear();
    query.filter = Some(QueryFilter::Any {
        field: "data.items".into(),
        condition: Box::new(QueryFilter::And {
            conditions: vec![
                QueryFilter::Compare {
                    left: QueryOperand::Element { path: "id".into() },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Value {
                        value: json!("yes"),
                    },
                },
                QueryFilter::Compare {
                    left: QueryOperand::Element { path: "ok".into() },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Value { value: json!(true) },
                },
            ],
        }),
    });
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(QueryFilter::Not {
        condition: Box::new(query.filter.take().unwrap()),
    });
    parity(&store, &memory, &scope, &query).await;
    for value in [json!("tool"), json!(null), json!(17), json!(true)] {
        for condition in [
            QueryFilter::Compare {
                left: QueryOperand::Element {
                    path: String::new(),
                },
                comparison: QueryComparison::Eq,
                right: QueryOperand::Value {
                    value: value.clone(),
                },
            },
            QueryFilter::In {
                value: QueryOperand::Element {
                    path: String::new(),
                },
                values: vec![value],
            },
        ] {
            query.filter = Some(QueryFilter::Any {
                field: "data.allowed_tools".into(),
                condition: Box::new(condition),
            });
            parity(&store, &memory, &scope, &query).await;
        }
    }
    query.filter = Some(QueryFilter::Not {
        condition: Box::new(QueryFilter::Exists {
            condition: Box::new(QueryFilter::And {
                conditions: vec![
                    eq("data.done", json!(true)),
                    QueryFilter::Compare {
                        left: QueryOperand::Field {
                            path: "data.key".into(),
                        },
                        comparison: QueryComparison::Eq,
                        right: QueryOperand::Outer {
                            path: "data.key".into(),
                        },
                    },
                ],
            }),
        }),
    });
    parity(&store, &memory, &scope, &query).await;
    let relation = query.filter.clone().unwrap();
    for local in [
        eq("data.done", json!(true)),
        QueryFilter::Contains {
            value: QueryOperand::Field {
                path: "data.text".into(),
            },
            text: "文".into(),
        },
        QueryFilter::Any {
            field: "data.items".into(),
            condition: Box::new(QueryFilter::Compare {
                left: QueryOperand::Element { path: "id".into() },
                comparison: QueryComparison::Eq,
                right: QueryOperand::Value {
                    value: json!("yes"),
                },
            }),
        },
    ] {
        for filter in [
            QueryFilter::And {
                conditions: vec![local.clone(), relation.clone()],
            },
            QueryFilter::Or {
                conditions: vec![local.clone(), relation.clone()],
            },
            QueryFilter::Not {
                condition: Box::new(QueryFilter::Or {
                    conditions: vec![local, relation.clone()],
                }),
            },
        ] {
            query.filter = Some(filter);
            parity(&store, &memory, &scope, &query).await;
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Field {
                    path: "data.done".into(),
                },
                direction: TimelineQueryDirection::Descending,
            }];
            parity(&store, &memory, &scope, &query).await;
            query.order_by.clear();
            query.group_by = vec!["data.done".into()];
            query.pick = Some(QueryPick::Last);
            parity(&store, &memory, &scope, &query).await;
            query.pick = None;
            query.group_by.clear();
        }
    }
    query.filter = Some(QueryFilter::Exists {
        condition: Box::new(QueryFilter::Any {
            field: "data.items".into(),
            condition: Box::new(QueryFilter::Compare {
                left: QueryOperand::Element { path: "id".into() },
                comparison: QueryComparison::Ne,
                right: QueryOperand::Outer {
                    path: "data.key".into(),
                },
            }),
        }),
    });
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(relation);
    query.select = QuerySelect::Count;
    parity(&store, &memory, &scope, &query).await;
    query.select = QuerySelect::Exists;
    parity(&store, &memory, &scope, &query).await;
    query.filter = None;
    query.select = QuerySelect::Count;
    query.group_by = vec!["data.group".into()];
    parity(&store, &memory, &scope, &query).await;
    query.order_by = vec![QueryOrder {
        key: QueryOrderKey::Count,
        direction: TimelineQueryDirection::Descending,
    }];
    parity(&store, &memory, &scope, &query).await;
    query.select = QuerySelect::Fields {
        fields: vec!["data.number".into(), "position.sequence".into()],
    };
    query.order_by.clear();
    for pick in [QueryPick::First, QueryPick::Last] {
        query.pick = Some(pick);
        parity(&store, &memory, &scope, &query).await;
    }
    query.group_by.clear();
    parity(&store, &memory, &scope, &query).await;
    query.pick = None;
    query.select = QuerySelect::Events;
    parity(&store, &memory, &scope, &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn property_queries_clip_merged_records_and_keep_the_same_tail_after_commit() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    memory
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let mut records = vec![text(1, "a"), text(2, "b"), text(3, "c")];
    for record in &mut records {
        Arc::make_mut(&mut record.event).tags =
            Some(vec!["one".into(), "two".into(), "three".into()]);
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let tail = text(4, "d");
    let mut scope = scope(4);
    scope.segments[0].from = 2;
    scope.segments[0].stored_through = 3;
    scope.segments[0].tail = vec![tail.event.clone()];
    let mut query = fields(&["data", "data.turn_id", "data.request_id", "position"]);
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("data.request_id", json!("request")),
            QueryFilter::Exists {
                condition: Box::new(QueryFilter::And {
                    conditions: vec![
                        eq("data.delta", json!("d")),
                        QueryFilter::Compare {
                            left: QueryOperand::Field {
                                path: "data.request_id".into(),
                            },
                            comparison: QueryComparison::Eq,
                            right: QueryOperand::Outer {
                                path: "data.request_id".into(),
                            },
                        },
                    ],
                }),
            },
        ],
    });
    query.order_by = vec![QueryOrder {
        key: QueryOrderKey::Position,
        direction: TimelineQueryDirection::Descending,
    }];
    parity(&store, &memory, &scope, &query).await;
    let first = store.query(&scope, &query, Some(&page(1))).await.unwrap();
    append(
        &store,
        key("properties", "main"),
        vec![tail.clone(), text(5, "excluded")],
    )
    .await
    .unwrap();
    memory
        .append(
            key("properties", "main"),
            vec![tail, text(5, "excluded")],
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    parity(&store, &memory, &scope, &query).await;
    let continued = QueryPage {
        after: first.next,
        ..page(2)
    };
    let expected = store.query(&scope, &query, Some(&continued)).await.unwrap();
    scope.segments[0].stored_through = 4;
    scope.segments[0].tail.clear();
    assert_eq!(
        serde_json::to_value(store.query(&scope, &query, Some(&continued)).await.unwrap()).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    query.select = QuerySelect::Events;
    parity(&store, &memory, &scope, &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn property_queries_load_only_selected_request_components_and_filter_bodies_before_limit() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::with_content_budget(db.clone(), 1);
    let memory = MemoryTimelineStore::default();
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    memory
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let mut records = vec![
        model_call(1, vec![Message::text(Role::User, "first")]),
        model_call(2, vec![Message::text(Role::User, "second")]),
    ];
    let EventKind::ModelCall(call) = &mut Arc::make_mut(&mut records[1].event).kind else {
        unreachable!()
    };
    call.failure_chain = Some(dim_agent_types::FailureChain {
        from_request_id: "earlier-request".into(),
        attempts: 5,
        waited_ms: 70_000,
    });
    Arc::make_mut(&mut call.request).system =
        Some(Arc::new(SystemPrompt::Text("selected system".into())));
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let scope = scope(2);
    let mut query = fields(&[
        "data.request.providerId",
        "data.request.tools",
        "data.request.system",
        "data.turn_id",
        "data.failure_chain",
    ]);
    store.take_node_loads();
    parity(&store, &memory, &scope, &query).await;
    assert_eq!(
        store.take_node_loads().loads,
        0,
        "request headers and absent optional components do not read message nodes"
    );
    query = fields(&["data.request.messages[].role"]);
    parity(&store, &memory, &scope, &query).await;
    query = fields(&[
        "data.request.messages[0].role",
        "data.request.messages[1].role",
    ]);
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(eq("data.request.messages[0].role", json!("user")));
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(QueryFilter::Present {
        value: QueryOperand::Field {
            path: "data.request.messages[0].role".into(),
        },
    });
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(QueryFilter::Compare {
        left: QueryOperand::Field {
            path: "data.turn_id".into(),
        },
        comparison: QueryComparison::Eq,
        right: QueryOperand::Value {
            value: json!("turn-2"),
        },
    });
    query.select = QuerySelect::Fields {
        fields: vec!["data.request".into()],
    };
    parity(&store, &memory, &scope, &query).await;
    query.filter = Some(QueryFilter::Any {
        field: "data.request.messages".into(),
        condition: Box::new(QueryFilter::Compare {
            left: QueryOperand::Element {
                path: "role".into(),
            },
            comparison: QueryComparison::Eq,
            right: QueryOperand::Value {
                value: json!("user"),
            },
        }),
    });
    query.select = QuerySelect::Count;
    parity(&store, &memory, &scope, &query).await;
    query = fields(&["position.sequence"]);
    query.filter = Some(eq("data.request.system", json!("selected system")));
    store.take_node_loads();
    let selected = store.query(&scope, &query, Some(&page(1))).await.unwrap();
    assert_eq!(
        serde_json::to_value(selected.result).unwrap(),
        json!({
            "kind":"rows","rows":[{"group":[],"values":[{"kind":"value","value":2}]}]
        })
    );
    assert_eq!(
        store.take_node_loads().loads,
        0,
        "system filtering does not load message nodes"
    );
    parity(&store, &memory, &scope, &query).await;
    let selection = query.clone();
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("data.request.messages[0].role", json!("user")),
            QueryFilter::Exists {
                condition: Box::new(QueryFilter::And {
                    conditions: vec![
                        eq("data.request.system", json!("selected system")),
                        QueryFilter::Compare {
                            left: QueryOperand::Field {
                                path: "position.sequence".into(),
                            },
                            comparison: QueryComparison::Gt,
                            right: QueryOperand::Outer {
                                path: "position.sequence".into(),
                            },
                        },
                    ],
                }),
            },
        ],
    });
    parity(&store, &memory, &scope, &query).await;
    query = selection;
    let connection = Connection::open(&database.0).unwrap();
    connection
        .execute(
            "UPDATE timeline_content SET body='{}' WHERE kind='node'",
            [],
        )
        .unwrap();
    drop(connection);
    store.query(&scope, &query, Some(&page(1))).await.unwrap();
    query = fields(&["data.request.messages"]);
    assert!(
        store.query(&scope, &query, Some(&page(1))).await.is_err(),
        "reading a selected corrupted message must fail instead of returning an empty request"
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn property_position_pages_bound_sql_work_before_decoding() {
    let mut costs = Vec::new();
    for size in [128, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let records = (1..=size)
            .map(|sequence| {
                record(
                    sequence,
                    EventKind::Extension(
                        ExtensionEvent::new(
                            "property",
                            "value",
                            json!({"sequence":sequence,"text":"selected"}),
                        )
                        .unwrap(),
                    ),
                )
            })
            .collect();
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut query = fields(&["position.sequence"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("property/value")),
                QueryFilter::Prefix {
                    value: QueryOperand::Field {
                        path: "data.text".into(),
                    },
                    prefix: "select".into(),
                },
            ],
        });
        let mut measured = Vec::new();
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction,
            }];
            let mut paging = page(16);
            for number in 0..size / 16 {
                store.record_query_statistics();
                let reply = store
                    .query(&scope(size), &query, Some(&paging))
                    .await
                    .unwrap();
                let stats = store.take_query_statistics();
                let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                    panic!("field rows")
                };
                let expected = if direction == TimelineQueryDirection::Ascending {
                    number * 16 + 1
                } else {
                    size - number * 16
                };
                assert_eq!(
                    rows[0].values[0],
                    dim_agent_runtime::QueryValue::Value {
                        value: expected.into()
                    }
                );
                assert_eq!(rows.len(), 16);
                assert!(
                    stats
                        .iter()
                        .flat_map(|s| &s.plan)
                        .any(|line| line.contains("SEARCH") && line.contains("timeline_events")),
                    "position pages use a stored index: {stats:?}"
                );
                if number < 3 || reply.next.is_none() {
                    measured.push(stats.iter().map(|s| s.vm_steps).sum::<i32>());
                }
                if number + 1 == size / 16 {
                    assert!(
                        reply.next.is_none(),
                        "the last page exhausts the fixed range"
                    );
                } else {
                    paging.after = Some(reply.next.expect("more positions remain"));
                }
            }
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large < small * 2,
            "a fixed position page must not sort the growing history: small={small}, large={large}"
        );
    }
}

#[tokio::test]
async fn submission_identity_queries_use_the_index_for_hits_and_misses() {
    let mut costs = Vec::new();
    for size in [128, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let records = (1..=size)
            .map(|sequence| {
                let mut input = InputMessageData::text("input", None);
                input.submission_id = Some(format!("submission-{sequence}"));
                record(sequence, EventKind::InputMessage(input))
            })
            .collect();
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut measured = Vec::new();
        for (id_filter, limit, count) in [
            (
                eq("data.submission_id", json!(format!("submission-{size}"))),
                2,
                1,
            ),
            (eq("data.submission_id", json!("missing")), 2, 0),
            (
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "data.submission_id".into(),
                    },
                    values: vec![
                        json!("submission-1"),
                        json!(format!("submission-{size}")),
                        json!("missing"),
                    ],
                },
                4,
                2,
            ),
        ] {
            let mut query = fields(&["id"]);
            query.filter = Some(QueryFilter::And {
                conditions: vec![eq("kind", json!("input/message")), id_filter],
            });
            store.record_query_statistics();
            let result = store
                .query(&scope(size), &query, Some(&page(limit)))
                .await
                .unwrap();
            let stats = store.take_query_statistics();
            let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
                panic!("field rows")
            };
            assert_eq!(rows.len(), count);
            assert!(result.next.is_none());
            assert!(
                stats
                    .iter()
                    .flat_map(|s| &s.plan)
                    .any(|line| line.contains("SEARCH")
                        && line.contains("timeline_input_submissions")
                        && line.contains("submission_id")),
                "submission identity must constrain the hot-column index: {stats:?}"
            );
            assert!(
                stats.iter().all(|s| s.full_scan_steps == 0),
                "submission identity lookup must not full-scan: {stats:?}"
            );
            measured.push(stats.iter().map(|s| s.vm_steps).sum::<i32>());
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large <= small + 100,
            "fixed identity lookup grew with input history: {costs:?}"
        );
    }
}

#[tokio::test]
async fn a_v34_submission_index_upgrade_preserves_duplicate_identities_and_reopens() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let records = (1..=2)
        .map(|sequence| {
            let mut input = InputMessageData::text("duplicate", None);
            input.submission_id = Some("duplicate".into());
            record(sequence, EventKind::InputMessage(input))
        })
        .collect();
    append(&store, key("properties", "main"), records)
        .await
        .unwrap();
    store.close().await.unwrap();
    db.close().await.unwrap();
    let connection = Connection::open(&database.0).unwrap();
    drop_v40(&connection);
    connection
        .execute_batch(
            "PRAGMA foreign_keys=OFF;
        BEGIN; DROP TABLE timeline_array_elements; DROP TABLE timeline_member_roots; DROP TABLE timeline_member_origins; DROP TABLE timeline_member_terminals; DROP TABLE timeline_member_nodes; DROP INDEX timeline_events_requests; DROP INDEX timeline_events_inputs; DROP INDEX timeline_events_users; DROP TRIGGER timeline_text_delete; DROP TABLE timeline_text; DROP TABLE timeline_text_fts; DROP TABLE timeline_text_tails; DROP INDEX timeline_input_submissions;
        DROP TABLE session_owners;
        CREATE TABLE session_owners(session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id), agent_id TEXT NOT NULL REFERENCES agents(agent_id), protocol_version INTEGER NOT NULL CHECK(protocol_version IN (1, 2, 3)));
        CREATE INDEX session_owners_by_agent ON session_owners(agent_id, protocol_version, session_id);
        CREATE TEMP TABLE sessions_rows AS SELECT session_id, config, created_at_ms, leader_session_id, origin FROM agent_sessions;
        DROP INDEX agent_sessions_by_leader;
        DROP TABLE agent_sessions;
        CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0), leader_session_id TEXT REFERENCES agent_sessions(session_id), origin TEXT NOT NULL DEFAULT 'unknown' CHECK (origin IN ('client', 'acp', 'internal', 'unknown')));
        CREATE INDEX agent_sessions_by_leader ON agent_sessions(leader_session_id);
        INSERT INTO agent_sessions(session_id, config, created_at_ms, leader_session_id, origin) SELECT session_id, config, created_at_ms, leader_session_id, origin FROM sessions_rows;
        DROP TABLE sessions_rows;
        DROP TABLE IF EXISTS session_launch_keys; DROP TABLE agent_store_format;
        CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = 34));
        INSERT INTO agent_store_format VALUES (34); COMMIT;
        PRAGMA foreign_keys=ON;",
        )
        .unwrap();
    assert_eq!(schema(&connection), schema_of(34));
    let original = rows(&connection, "timeline_events");
    drop(connection);
    assert!(SqliteStorage::open(database.0.clone()).is_err());
    let migrated = dim_app_server::storage::migrate_store(database.0.clone()).unwrap();
    assert_eq!(migrated.from, 34);
    assert_eq!(migrated.to, STORE_FORMAT);
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let connection = Connection::open(&database.0).unwrap();
    assert_eq!(schema(&connection), schema_of(STORE_FORMAT));
    assert_eq!(marker(&connection), [i64::from(STORE_FORMAT)]);
    assert_eq!(rows(&connection, "timeline_events"), original);
    drop(connection);
    let store = SqliteTimelineStore::new(db.clone());
    let mut query = fields(&["id"]);
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("input/message")),
            eq("data.submission_id", json!("duplicate")),
        ],
    });
    let result = store
        .query(&scope(2), &query, Some(&page(2)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
        panic!("field rows")
    };
    assert_eq!(
        rows.len(),
        2,
        "ambiguous historical submissions stay detectable"
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    db.close().await.unwrap();
}

#[test]
fn a_malformed_v34_input_rolls_back_the_submission_index_upgrade() {
    let database = Database::new();
    let connection = Connection::open(&database.0).unwrap();
    let mut statements = schema_of(34);
    statements.sort_by_key(|sql| !sql.starts_with("CREATE TABLE"));
    for sql in statements {
        connection.execute_batch(&sql).unwrap();
    }
    connection
        .execute("INSERT INTO agent_store_format VALUES (34)", [])
        .unwrap();
    insert_documented_records(&connection, BUSINESS_TABLES);
    connection
        .execute(
            "UPDATE timeline_events SET body='not json' WHERE kind='input/message'",
            [],
        )
        .unwrap();
    let original = rows(&connection, "timeline_events");
    drop(connection);
    let bytes = std::fs::read(&database.0).unwrap();
    assert!(SqliteStorage::open(database.0.clone()).is_err());
    assert!(dim_app_server::storage::migrate_store(database.0.clone()).is_err());
    assert_eq!(
        std::fs::read(&database.0).unwrap(),
        bytes,
        "failed index creation leaves the file intact"
    );
    let connection = Connection::open(&database.0).unwrap();
    assert_eq!(schema(&connection), schema_of(34));
    assert_eq!(marker(&connection), [34]);
    assert_eq!(rows(&connection, "timeline_events"), original);
}

#[tokio::test]
async fn text_candidates_survive_output_merging_reopen_fork_and_session_deletion() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let mut records: Vec<_> = (1..=1000)
        .map(|sequence| {
            record(
                sequence,
                EventKind::Extension(
                    ExtensionEvent::new(
                        "property",
                        "value",
                        json!({"text":format!("ordinary text {sequence}")}),
                    )
                    .unwrap(),
                ),
            )
        })
        .collect();
    records.push(text(1001, "the UNIQUE"));
    records.push(text(1002, "NEEDLE is here"));
    records.push(text(1003, "uniqueneedle again\0afterzero 中文 İ"));
    records.push(record(
        1004,
        EventKind::ModelOutputEnd(ModelOutputEndData {
            turn_id: "turn".into(),
            request_id: "request".into(),
            outcome: ModelOutputOutcome::Completed {
                finish_reason: FinishReason::EndTurn,
            },
        }),
    ));
    append(&store, key("properties", "main"), records)
        .await
        .unwrap();
    let query = QuerySpec {
        filter: Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("step/text")),
                QueryFilter::TextCandidate {
                    field: "data.delta".into(),
                    partition_by: vec!["kind".into(), "data.request_id".into()],
                    terms: vec!["uniqueneedle".into()],
                },
            ],
        }),
        select: QuerySelect::Fields {
            fields: vec!["data.request_id".into()],
        },
        group_by: vec!["data.request_id".into()],
        pick: Some(QueryPick::First),
        order_by: vec![],
    };
    store.record_query_statistics();
    let reply = store
        .query(&scope(1004), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("request identities")
    };
    assert_eq!(
        rows.len(),
        1,
        "a word crossing two logical deltas must be a candidate"
    );
    assert!(
        statistics
            .iter()
            .any(|statement| statement.stage == "text_candidates"
                && statement
                    .plan
                    .iter()
                    .any(|line| line.contains("VIRTUAL TABLE INDEX"))),
        "{statistics:?}"
    );
    assert_eq!(
        store.take_node_loads().loads,
        0,
        "identity candidates do not load model context"
    );
    let mut fragments = query.clone();
    fragments.group_by.clear();
    fragments.pick = None;
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&scope(1004), &fragments, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("logical fragments")
    };
    assert_eq!(
        rows.len(),
        3,
        "multiple matching logical fragments in one physical row must not duplicate that row"
    );
    fragments.select = QuerySelect::Count;
    let dim_agent_runtime::QueryOutput::Count { count } = store
        .query(&scope(1004), &fragments, None)
        .await
        .unwrap()
        .result
    else {
        panic!("logical fragment count")
    };
    assert_eq!(count, 3);
    let mut single = fields(&["id"]);
    single.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("step/text")),
            QueryFilter::TextCandidate {
                field: "data".into(),
                partition_by: vec![],
                terms: vec!["here".into()],
            },
        ],
    });
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&scope(1004), &single, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("closed-output data candidates");
    };
    assert_eq!(rows.len(), 3);
    for (select, expected) in [
        (QuerySelect::Count, json!({"kind":"count","count":3})),
        (QuerySelect::Exists, json!({"kind":"exists","exists":true})),
    ] {
        single.select = select;
        let reply = store.query(&scope(1004), &single, None).await.unwrap();
        assert_eq!(serde_json::to_value(reply.result).unwrap(), expected);
    }
    for term in ["中文", "İ", "again\0afterzero", "un", "afterzero"] {
        let mut fallback = query.clone();
        let Some(QueryFilter::And { conditions }) = &mut fallback.filter else {
            unreachable!()
        };
        let QueryFilter::TextCandidate { terms, .. } = &mut conditions[1] else {
            unreachable!()
        };
        *terms = vec![term.into()];
        let dim_agent_runtime::QueryOutput::Rows { rows } = store
            .query(&scope(1004), &fallback, Some(&page(16)))
            .await
            .unwrap()
            .result
        else {
            panic!("fallback candidates")
        };
        assert_eq!(
            rows.len(),
            1,
            "fallback terms cannot remove the matching stream: {term:?}"
        );
    }
    let mut missing = query.clone();
    let Some(QueryFilter::And { conditions }) = &mut missing.filter else {
        unreachable!()
    };
    let QueryFilter::TextCandidate { terms, .. } = &mut conditions[1] else {
        unreachable!()
    };
    *terms = vec!["absentwordxyz".into()];
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&scope(1004), &missing, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("request identities")
    };
    assert!(
        rows.is_empty(),
        "a missing indexed word does not enumerate all requests"
    );
    let config = store
        .session_config_text("properties")
        .await
        .unwrap()
        .unwrap();
    store
        .fork_session("properties", "copy", 1004, &config)
        .await
        .unwrap();
    let mut copied = scope(1005);
    copied.key.session_id = "copy".into();
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&copied, &query, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("copied identities")
    };
    assert_eq!(rows.len(), 1);
    store.rollback_session("copy").await.unwrap();
    assert!(
        store.query(&copied, &query, Some(&page(16))).await.is_err(),
        "the deleted copy is not queryable"
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
    drop(store);
    drop(db);
    let connection = Connection::open(&database.0).unwrap();
    assert_eq!(
        connection
            .query_row(
                "SELECT count(*) FROM timeline_text WHERE session_id='copy'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    drop_v40(&connection);
    without_automation_origin(&connection);
    connection.execute_batch("DROP TABLE timeline_array_elements; DROP TABLE timeline_member_roots; DROP TABLE timeline_member_origins; DROP TABLE timeline_member_terminals; DROP TABLE timeline_member_nodes; DROP INDEX timeline_events_requests; DROP INDEX timeline_events_inputs; DROP INDEX timeline_events_users; DROP TRIGGER timeline_text_delete; DROP TABLE timeline_text; DROP TABLE timeline_text_fts; DROP TABLE timeline_text_tails; DROP TABLE session_owners; CREATE TABLE session_owners(session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id), agent_id TEXT NOT NULL REFERENCES agents(agent_id), protocol_version INTEGER NOT NULL CHECK(protocol_version IN (1, 2, 3))); CREATE INDEX session_owners_by_agent ON session_owners(agent_id, protocol_version, session_id); DROP TABLE IF EXISTS session_launch_keys; DROP TABLE agent_store_format; CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = 35)); INSERT INTO agent_store_format VALUES(35);").unwrap();
    drop(connection);
    assert!(SqliteStorage::open(database.0.clone()).is_err());
    let migrated = dim_app_server::storage::migrate_store(database.0.clone()).unwrap();
    assert_eq!(
        migrated.from, 35,
        "the index is backfilled in the format migration"
    );
    assert_eq!(migrated.to, STORE_FORMAT);
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&scope(1004), &query, Some(&page(16)))
        .await
        .unwrap()
        .result
    else {
        panic!("reopened identities")
    };
    assert_eq!(rows.len(), 1);
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[test]
fn a_malformed_v35_row_rolls_back_text_index_creation_and_backfill() {
    let database = Database::new();
    let connection = Connection::open(&database.0).unwrap();
    let mut statements = schema_of(35);
    statements.sort_by_key(|sql| !sql.starts_with("CREATE TABLE"));
    for sql in statements {
        connection.execute_batch(&sql).unwrap();
    }
    connection
        .execute("INSERT INTO agent_store_format VALUES (35)", [])
        .unwrap();
    insert_documented_records(&connection, BUSINESS_TABLES);
    connection.execute("UPDATE timeline_events SET body=json_set(body,'$.encoding','invalid') WHERE kind='input/message'", []).unwrap();
    let original = rows(&connection, "timeline_events");
    drop(connection);
    assert!(SqliteStorage::open(database.0.clone()).is_err());
    assert!(dim_app_server::storage::migrate_store(database.0.clone()).is_err());
    let connection = Connection::open(&database.0).unwrap();
    assert_eq!(schema(&connection), schema_of(35));
    assert_eq!(marker(&connection), [35]);
    assert_eq!(rows(&connection, "timeline_events"), original);
}

#[tokio::test]
async fn indexed_text_hits_and_misses_do_not_scan_the_growing_history() {
    let mut costs = Vec::new();
    for size in [128, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let records = (1..=size)
            .map(|sequence| {
                record(
                    sequence,
                    EventKind::InputMessage(InputMessageData::text(
                        if sequence == size {
                            "uniqueneedle op=\"set\""
                        } else {
                            "ordinary content"
                        },
                        None,
                    )),
                )
            })
            .collect();
        let begin = std::time::Instant::now();
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let append_ms = begin.elapsed().as_secs_f64() * 1000.;
        append(
            &store,
            key("properties", "main"),
            vec![record(
                size + 1,
                EventKind::InputDeleted(InputDeletedData {
                    reason: None,
                    input_id: format!("event-{size}"),
                }),
            )],
        )
        .await
        .unwrap();
        let mut measured = Vec::new();
        for (term, expected) in [
            ("uniqueneedle", 1),
            ("absentwordxyz", 0),
            ("op=", 1),
            ("absent=", 0),
        ] {
            for (related, through, expected) in [
                (false, size, expected),
                (true, size, expected),
                (true, size + 1, 0),
            ] {
                let mut query = fields(&["id"]);
                query.filter = Some(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/message")),
                        QueryFilter::TextCandidate {
                            field: "data".into(),
                            partition_by: vec![],
                            terms: vec![term.into()],
                        },
                    ],
                });
                if related {
                    let QueryFilter::And { conditions } = query.filter.as_mut().unwrap() else {
                        unreachable!()
                    };
                    conditions.push(QueryFilter::Not {
                        condition: Box::new(QueryFilter::Exists {
                            condition: Box::new(QueryFilter::And {
                                conditions: vec![
                                    eq("kind", json!("input/deleted")),
                                    QueryFilter::Compare {
                                        left: QueryOperand::Field {
                                            path: "data.input_id".into(),
                                        },
                                        comparison: QueryComparison::Eq,
                                        right: QueryOperand::Outer { path: "id".into() },
                                    },
                                ],
                            }),
                        }),
                    });
                }
                store.record_query_statistics();
                let result = store
                    .query(&scope(through), &query, Some(&page(2)))
                    .await
                    .unwrap();
                let stats = store.take_query_statistics();
                let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
                    panic!("candidate rows")
                };
                assert_eq!(rows.len(), expected);
                println!("candidate size={size} term={term} stats={stats:?}");
                assert!(
                    stats
                        .iter()
                        .any(|statement| statement.stage == "text_candidates"
                            && statement
                                .plan
                                .iter()
                                .any(|line| line.contains("VIRTUAL TABLE INDEX"))),
                    "{stats:?}"
                );
                assert!(
                    stats
                        .iter()
                        .map(|statement| statement.full_scan_steps)
                        .sum::<i32>()
                        < 100,
                    "a selective word must not scan event or metadata history: {stats:?}"
                );
                measured.push(
                    stats
                        .iter()
                        .map(|statement| statement.vm_steps)
                        .sum::<i32>(),
                );
                query.select = QuerySelect::Count;
                let dim_agent_runtime::QueryOutput::Count { count } = store
                    .query(&scope(through), &query, None)
                    .await
                    .unwrap()
                    .result
                else {
                    panic!("candidate count")
                };
                assert_eq!(count, expected as u64);
            }
        }
        store.close().await.unwrap();
        db.close().await.unwrap();
        let connection = Connection::open(&database.0).unwrap();
        let disk: Vec<(String, i64)> = connection
            .prepare("SELECT name,sum(pgsize) FROM dbstat GROUP BY name ORDER BY name")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        println!(
            "text index size={size} appendMs={append_ms:.3} vmSteps={measured:?} disk={disk:?}"
        );
        costs.push(measured);
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large <= small + 200,
            "indexed word lookup grew with history: {costs:?}"
        );
    }
}

#[tokio::test]
async fn input_identity_relations_keep_the_full_ancestor_range_across_pages_and_tails() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    input_relation_pages(store.clone()).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
    input_relation_pages(Arc::new(MemoryTimelineStore::default())).await;
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL Session database"]
async fn postgres_input_identity_relations_keep_the_full_ancestor_range_across_pages_and_tails() {
    use dim_app_server::storage::{PostgresStorage, PostgresTimelineStore};
    let url = std::path::PathBuf::from(std::env::var_os("DIM_TEST_POSTGRES_URL_FILE").unwrap());
    let store = PostgresTimelineStore::new(PostgresStorage::open_url_file(&url).await.unwrap());
    input_relation_pages(store.clone()).await;
    store.shutdown().await.unwrap();
}

async fn input_relation_pages(store: Arc<dyn TimelineStore>) {
    let session = uuid::Uuid::new_v4().to_string();
    store
        .create_session(&session, &SessionConfig::default())
        .await
        .unwrap();
    let parent = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("parent one", None)),
        ),
        record(
            2,
            EventKind::InputMessage(InputMessageData::text("parent two", None)),
        ),
        record(
            3,
            EventKind::BranchCreate(BranchCreateData {
                at: BranchCreateAt::Sequence { sequence: 2 },
                source: BranchSource::Host {
                    operation_id: "op".into(),
                },
                branch: "child".into(),
                prompt: "child".into(),
                title: None,
            }),
        ),
    ];
    publish_records(&store, key(&session, "main"), parent).await;
    let mut child = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("child one", None)),
        ),
        record(
            2,
            EventKind::InputDeleted(InputDeletedData {
                reason: None,
                input_id: "event-1".into(),
            }),
        ),
        record(
            3,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "child-1".into(),
            }),
        ),
    ];
    for item in &mut child {
        Arc::make_mut(&mut item.event).id = format!("child-{}", item.event.sequence);
    }
    publish_records(&store, key(&session, "child"), child).await;
    let mut range = TimelineReadScope {
        key: key(&session, "child"),
        through: 3,
        segments: vec![
            TimelineReadSegment {
                branch_id: "main".into(),
                from: 1,
                through: 2,
                stored_through: 3,
                tail: vec![],
            },
            TimelineReadSegment {
                branch_id: "child".into(),
                from: 1,
                through: 3,
                stored_through: 3,
                tail: vec![],
            },
        ],
    };
    let live_inputs = |deletion: QueryFilter| {
        let condition = QueryFilter::And {
            conditions: vec![
                deletion,
                QueryFilter::Present {
                    value: QueryOperand::Field {
                        path: "data".into(),
                    },
                },
                QueryFilter::Compare {
                    left: QueryOperand::Field {
                        path: "data.input_id".into(),
                    },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Outer { path: "id".into() },
                },
            ],
        };
        let mut query = fields(&["id", "position"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("input/message")),
                QueryFilter::Not {
                    condition: Box::new(QueryFilter::Exists {
                        condition: Box::new(condition),
                    }),
                },
            ],
        });
        query
    };
    let deletion = eq("kind", json!("input/deleted"));
    let nested = live_inputs(QueryFilter::And {
        conditions: vec![deletion.clone(), eq("data.status", json!("absent"))],
    });
    let query = live_inputs(deletion);
    async fn ids(
        store: &dyn TimelineStore,
        scope: &TimelineReadScope,
        query: &QuerySpec,
    ) -> Vec<Value> {
        let mut paging = page(1);
        let mut ids = Vec::new();
        loop {
            let reply = store.query(scope, query, Some(&paging)).await.unwrap();
            let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                panic!("input identities")
            };
            assert!(rows.len() <= 1);
            for row in rows {
                let dim_agent_runtime::QueryValue::Value { value } = &row.values[0] else {
                    panic!("input ID")
                };
                ids.push(value.clone());
            }
            let Some(next) = reply.next else { break };
            paging.after = Some(next);
        }
        ids
    }
    assert_eq!(
        ids(&*store, &range, &nested).await,
        ["event-1", "event-2", "child-1"]
    );
    async fn verify(
        store: &dyn TimelineStore,
        scope: &TimelineReadScope,
        mut query: QuerySpec,
        mut expected: Vec<&str>,
    ) {
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction,
            }];
            assert_eq!(ids(store, scope, &query).await, expected);
            expected.reverse();
        }
        query.select = QuerySelect::Count;
        query.order_by.clear();
        assert!(
            matches!(store.query(scope, &query, None).await.unwrap().result,
            dim_agent_runtime::QueryOutput::Count { count } if count == expected.len() as u64)
        );
    }
    verify(&*store, &range, query.clone(), vec!["event-2", "child-1"]).await;
    let mut tail = record(
        4,
        EventKind::InputDeleted(InputDeletedData {
            reason: None,
            input_id: "child-1".into(),
        }),
    );
    Arc::make_mut(&mut tail.event).id = "child-4".into();
    range.through = 4;
    range.segments[1].through = 4;
    range.segments[1].tail.push(tail.event.clone());
    verify(&*store, &range, query.clone(), vec!["event-2"]).await;
    publish_records(&store, key(&session, "child"), vec![tail]).await;
    range.segments[1].stored_through = 4;
    range.segments[1].tail.clear();
    verify(&*store, &range, query, vec!["event-2"]).await;
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL Session database"]
async fn postgres_recovered_positions_rank_numeric_and_extension_values_before_paging() {
    use dim_app_server::storage::{PostgresStorage, PostgresTimelineStore};
    let url = std::path::PathBuf::from(std::env::var_os("DIM_TEST_POSTGRES_URL_FILE").unwrap());
    let pg = PostgresTimelineStore::new(PostgresStorage::open_url_file(&url).await.unwrap());
    let memory = Arc::new(MemoryTimelineStore::default());
    let session = uuid::Uuid::new_v4().to_string();
    let mut range = scope(7);
    range.key.session_id = session;
    let positions = [
        json!(1),
        json!(9007199254740993u64),
        json!(1.5),
        json!(9007199254740992.0),
        json!(u64::MAX),
        Value::Null,
        json!("custom"),
    ];
    let records: Vec<_> = positions
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            record(
                index as u64 + 1,
                EventKind::Extension(
                    ExtensionEvent::new(
                        "context-usage",
                        "recovered",
                        json!({"epoch":"epoch", "current":{"at":{"branch":0, "sequence":value}}}),
                    )
                    .unwrap(),
                ),
            )
        })
        .collect();
    for store in [pg.clone() as Arc<dyn TimelineStore>, memory.clone()] {
        store
            .create_session(&range.key.session_id, &SessionConfig::default())
            .await
            .unwrap();
        publish_records(&store, range.key.clone(), records.clone()).await;
    }
    let mut query = fields(&["id", "data.current.at.sequence"]);
    query.order_by = vec![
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
    ];
    let conditions = vec![
        eq("kind", json!("context-usage/recovered")),
        eq("data.epoch", json!("epoch")),
        eq("data.current.at.branch", json!(0)),
    ];
    for ceiling in [None, Some(json!(9007199254740993u64)), Some(json!(1.5))] {
        let mut predicates = conditions.clone();
        if let Some(value) = ceiling {
            predicates.push(QueryFilter::Compare {
                left: QueryOperand::Field {
                    path: "data.current.at.sequence".into(),
                },
                comparison: QueryComparison::Le,
                right: QueryOperand::Value { value },
            });
        }
        query.filter = Some(QueryFilter::And {
            conditions: predicates,
        });
        let mut pg_page = page(1);
        let mut memory_page = page(1);
        loop {
            let result = pg.query(&range, &query, Some(&pg_page)).await.unwrap();
            let expected = memory
                .query(&range, &query, Some(&memory_page))
                .await
                .unwrap();
            assert_eq!(json!(result), json!(expected));
            pg_page.after = result.next;
            memory_page.after = expected.next;
            if pg_page.after.is_none() {
                break;
            }
        }
    }
    pg.shutdown().await.unwrap();
}

#[tokio::test]
async fn input_anti_joins_seek_the_full_identity_index_as_history_grows() {
    let mut costs = Vec::new();
    for size in [128, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let mut records = Vec::new();
        for n in 0..size {
            records.push(record(
                n * 2 + 1,
                EventKind::InputMessage(InputMessageData::text("input", None)),
            ));
            if n + 1 < size {
                records.push(record(
                    n * 2 + 2,
                    EventKind::InputConsumed(InputConsumedData {
                        input_id: format!("event-{}", n * 2 + 1),
                    }),
                ));
            }
        }
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut query = fields(&["id"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("input/message")),
                QueryFilter::Not {
                    condition: Box::new(QueryFilter::Exists {
                        condition: Box::new(QueryFilter::And {
                            conditions: vec![
                                eq("kind", json!("input/consumed")),
                                QueryFilter::Compare {
                                    left: QueryOperand::Field {
                                        path: "data.input_id".into(),
                                    },
                                    comparison: QueryComparison::Eq,
                                    right: QueryOperand::Outer { path: "id".into() },
                                },
                            ],
                        }),
                    }),
                },
            ],
        });
        let mut bounded = query.clone();
        let Some(QueryFilter::And { conditions }) = &mut bounded.filter else {
            unreachable!()
        };
        let QueryFilter::Not { condition } = &mut conditions[1] else {
            unreachable!()
        };
        let QueryFilter::Exists { condition } = condition.as_mut() else {
            unreachable!()
        };
        let QueryFilter::And { conditions } = condition.as_mut() else {
            unreachable!()
        };
        conditions.push(QueryFilter::Compare {
            left: QueryOperand::Field {
                path: "position.sequence".into(),
            },
            comparison: QueryComparison::Lt,
            right: QueryOperand::Value {
                value: json!(size * 2),
            },
        });
        let dim_agent_runtime::QueryOutput::Rows { rows } = store
            .query(&scope(size * 2 - 1), &bounded, Some(&page(2)))
            .await
            .unwrap()
            .result
        else {
            panic!("pending identities before a turn")
        };
        assert_eq!(rows.len(), 1);
        store.record_query_statistics();
        let result = store
            .query(&scope(size * 2 - 1), &query, Some(&page(2)))
            .await
            .unwrap();
        let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
            panic!("pending identities")
        };
        assert_eq!(rows.len(), 1);
        let stats = store.take_query_statistics();
        assert!(
            stats
                .iter()
                .flat_map(|statement| &statement.plan)
                .any(|line| line.contains("timeline_events_inputs") && line.contains("input_id=?")),
            "a prefix-only index lookup still scans every terminal: {stats:?}"
        );
        costs.push(
            stats
                .iter()
                .map(|statement| statement.vm_steps)
                .sum::<i32>(),
        );
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    assert!(
        costs[1] < costs[0] * 20,
        "a 16x larger terminal history must not become a quadratic anti-join: {costs:?}"
    );
    println!("input anti-join VM steps: {costs:?}");
}

#[tokio::test]
async fn recall_text_relations_seek_candidates_across_position_pages() {
    let mut costs = Vec::new();
    for size in [128u64, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let mut records = Vec::new();
        for n in 0..size {
            let at = 1 + n * 2;
            records.push(record(
                at,
                EventKind::InputMessage(InputMessageData::text("uniqueneedle", None)),
            ));
            records.push(record(
                at + 1,
                EventKind::InputConsumed(InputConsumedData {
                    input_id: format!("event-{at}"),
                }),
            ));
        }
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut query = fields(&["id"]);
        query.filter = Some(QueryFilter::And {
            conditions: vec![
                eq("kind", json!("input/consumed")),
                QueryFilter::Exists {
                    condition: Box::new(QueryFilter::And {
                        conditions: vec![
                            eq("kind", json!("input/message")),
                            QueryFilter::Compare {
                                left: QueryOperand::Field { path: "id".into() },
                                comparison: QueryComparison::Eq,
                                right: QueryOperand::Outer {
                                    path: "data.input_id".into(),
                                },
                            },
                            QueryFilter::TextCandidate {
                                field: "data".into(),
                                partition_by: vec![],
                                terms: vec!["uniqueneedle".into()],
                            },
                        ],
                    }),
                },
            ],
        });
        let mut measured = Vec::new();
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction,
            }];
            let mut p = page(128);
            let mut all = 0i64;
            let mut first = 0;
            let mut pages = 0;
            loop {
                store.record_query_statistics();
                let r = store
                    .query(&scope(size * 2), &query, Some(&p))
                    .await
                    .unwrap();
                let stats = store.take_query_statistics();
                let steps = stats.iter().map(|s| i64::from(s.vm_steps)).sum::<i64>();
                all += steps;
                if pages == 0 {
                    first = steps;
                }
                let dim_agent_runtime::QueryOutput::Rows { rows } = &r.result else {
                    panic!("Recall candidates")
                };
                assert_eq!(rows.len(), 128);
                assert_eq!(
                    rows[0].values[0],
                    dim_agent_runtime::QueryValue::Value {
                        value: json!(format!(
                            "event-{}",
                            if direction == TimelineQueryDirection::Descending {
                                size * 2 - pages * 256
                            } else {
                                pages * 256 + 2
                            }
                        ))
                    }
                );
                pages += 1;
                let Some(next) = r.next else {
                    break;
                };
                p.after = Some(next);
            }
            println!(
                "Recall relation size={size} direction={direction:?} pages={pages} firstVM={first} totalVM={all}"
            );
            measured.push(first);
            measured.push(all);
        }
        let Some(QueryFilter::And { conditions }) = &mut query.filter else {
            unreachable!()
        };
        let QueryFilter::Exists { condition } = &mut conditions[1] else {
            unreachable!()
        };
        let QueryFilter::And { conditions } = condition.as_mut() else {
            unreachable!()
        };
        let QueryFilter::TextCandidate { terms, .. } = &mut conditions[2] else {
            unreachable!()
        };
        *terms = vec!["absentwordxyz".into()];
        store.record_query_statistics();
        let result = store
            .query(&scope(size * 2), &query, Some(&page(128)))
            .await
            .unwrap();
        let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
            panic!("Recall candidates")
        };
        assert!(rows.is_empty());
        assert!(result.next.is_none());
        measured.push(
            store
                .take_query_statistics()
                .iter()
                .map(|s| i64::from(s.vm_steps))
                .sum(),
        );
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large < *small * 20,
            "16x more candidates must not produce quadratic first-page or full-pagination work: {costs:?}"
        );
    }
}

#[tokio::test]
async fn mixed_recall_relations_page_inputs_outputs_and_tools_without_rebuilding_the_prefix() {
    let and = |conditions| QueryFilter::And { conditions };
    let or = |conditions| QueryFilter::Or { conditions };
    let kinds = |names: &[&str]| QueryFilter::In {
        value: QueryOperand::Field {
            path: "kind".into(),
        },
        values: names.iter().map(|name| json!(name)).collect(),
    };
    let joined = |inner: &str, outer: &str| QueryFilter::Compare {
        left: QueryOperand::Field { path: inner.into() },
        comparison: QueryComparison::Eq,
        right: QueryOperand::Outer { path: outer.into() },
    };
    let exists = |condition| QueryFilter::Exists {
        condition: Box::new(condition),
    };
    let mut costs = Vec::new();
    for size in [128u64, 2048] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db.clone());
        store
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
        let mut records = Vec::new();
        for n in 0..size {
            let at = 1 + n * 8;
            let request = format!("request-{n}");
            let turn = format!("turn-{n}");
            records.extend([
                record(
                    at,
                    EventKind::InputMessage(InputMessageData::text("uniqueneedle", None)),
                ),
                record(
                    at + 1,
                    EventKind::InputConsumed(InputConsumedData {
                        input_id: format!("event-{at}"),
                    }),
                ),
                record(
                    at + 2,
                    EventKind::ModelStart(ModelStartData {
                        turn_id: turn.clone(),
                        request_id: request.clone(),
                    }),
                ),
                record(
                    at + 3,
                    EventKind::Text(DeltaData {
                        turn_id: turn.clone(),
                        request_id: request.clone(),
                        delta: "uniqueneedle".into(),
                    }),
                ),
                record(
                    at + 4,
                    EventKind::ToolUseStart(ToolUseStartData {
                        turn_id: turn.clone(),
                        request_id: request.clone(),
                        call_id: format!("call-{n}"),
                        name: "echo".into(),
                    }),
                ),
                record(
                    at + 5,
                    EventKind::ToolUse(ToolUseData {
                        turn_id: turn.clone(),
                        request_id: request.clone(),
                        call: ToolCall {
                            id: format!("call-{n}"),
                            name: "echo".into(),
                            input: json!({"text":"uniqueneedle"}).as_object().unwrap().clone(),
                        },
                    }),
                ),
                record(
                    at + 6,
                    EventKind::ModelOutputEnd(ModelOutputEndData {
                        turn_id: turn.clone(),
                        request_id: request.clone(),
                        outcome: ModelOutputOutcome::Completed {
                            finish_reason: FinishReason::ToolUse,
                        },
                    }),
                ),
                record(
                    at + 7,
                    EventKind::ToolResult(ToolResultData {
                        turn_id: turn,
                        request_id: request,
                        call_event_id: None,
                        results: vec![ToolCallResult {
                            call_id: format!("call-{n}"),
                            result: ToolResult::text("uniqueneedle"),
                        }],
                    }),
                ),
            ]);
        }
        append(&store, key("properties", "main"), records)
            .await
            .unwrap();
        let mut measured = Vec::new();
        for word in ["uniqueneedle", "absentwordxyz"] {
            let text = |field: &str, partition: &[&str]| QueryFilter::TextCandidate {
                field: field.into(),
                partition_by: partition.iter().map(|p| (*p).into()).collect(),
                terms: vec![word.into()],
            };
            let mut query = fields(&[
                "id",
                "kind",
                "position",
                "data.input_id",
                "data.request_id",
                "data.call_id",
            ]);
            query.filter = Some(or(vec![
                and(vec![
                    kinds(&["input/consumed"]),
                    exists(and(vec![
                        kinds(&["input/message"]),
                        joined("id", "data.input_id"),
                        text("data", &[]),
                    ])),
                ]),
                and(vec![
                    kinds(&["step/model-start"]),
                    exists(and(vec![
                        joined("data.request_id", "data.request_id"),
                        or(vec![
                            and(vec![
                                kinds(&["step/text"]),
                                text("data.delta", &["kind", "data.request_id"]),
                            ]),
                            and(vec![kinds(&["step/model-content"]), text("data", &[])]),
                        ]),
                    ])),
                ]),
                and(vec![
                    kinds(&["step/tool-use-start"]),
                    or(vec![
                        exists(and(vec![
                            kinds(&["step/tool-use-start", "step/tool-use", "step/tool-result"]),
                            joined("data.request_id", "data.request_id"),
                            text("data", &[]),
                        ])),
                        exists(and(vec![
                            kinds(&[
                                "exec/started",
                                "collaboration/request",
                                "collaboration/message",
                            ]),
                            joined("data.request_id", "data.request_id"),
                        ])),
                        exists(and(vec![
                            kinds(&["approval/request", "branch/create"]),
                            joined("data.source.request_id", "data.request_id"),
                        ])),
                    ]),
                ]),
                kinds(&[
                    "stop/interrupt",
                    "permission/changed",
                    "context/compaction",
                    "session/forked",
                    "branch/start",
                ]),
            ]));
            query.order_by = vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction: TimelineQueryDirection::Descending,
            }];
            let mut p = page(128);
            let mut seen = std::collections::BTreeSet::new();
            let mut steps = 0i64;
            let mut plans = Vec::new();
            loop {
                store.record_query_statistics();
                let result = store
                    .query(&scope(size * 8), &query, Some(&p))
                    .await
                    .unwrap();
                let stats = store.take_query_statistics();
                steps += stats.iter().map(|s| i64::from(s.vm_steps)).sum::<i64>();
                if plans.is_empty() {
                    plans = stats.iter().flat_map(|s| s.plan.clone()).collect();
                }
                let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
                    panic!("mixed Recall candidates")
                };
                for row in rows {
                    assert!(
                        seen.insert(serde_json::to_string(&row.values[0]).unwrap()),
                        "each origin occurs once across pages"
                    );
                }
                let Some(next) = result.next else {
                    break;
                };
                p.after = Some(next);
            }
            assert_eq!(
                seen.len(),
                if word == "uniqueneedle" {
                    size as usize * 3
                } else {
                    0
                }
            );
            assert!(
                plans
                    .iter()
                    .any(|line| line.contains("timeline_events_requests")),
                "request joins must use the existing identity index: {plans:?}"
            );
            println!("Mixed Recall size={size} word={word} totalVM={steps}");
            measured.push(steps);
        }
        costs.push(measured);
        store.close().await.unwrap();
        db.close().await.unwrap();
    }
    for (small, large) in costs[0].iter().zip(&costs[1]) {
        assert!(
            *large < *small * 20,
            "16x more mixed candidates must not become quadratic: {costs:?}"
        );
    }
}

#[tokio::test]
async fn related_text_candidates_keep_unindexed_kinds_when_the_same_filter_is_indexed_elsewhere() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    append(
        &store,
        key("properties", "main"),
        vec![
            model_call(1, vec![Message::text(Role::User, "ordinary content")]),
            record(
                2,
                EventKind::ModelStart(ModelStartData {
                    turn_id: "turn-1".into(),
                    request_id: "request-1".into(),
                }),
            ),
            record(
                3,
                EventKind::InputMessage(InputMessageData::text("ordinary content", None)),
            ),
            record(
                4,
                EventKind::InputConsumed(InputConsumedData {
                    input_id: "event-3".into(),
                }),
            ),
        ],
    )
    .await
    .unwrap();
    let text = QueryFilter::TextCandidate {
        field: "data".into(),
        partition_by: vec![],
        terms: vec!["absentwordxyz".into()],
    };
    let relation = |kind: &str, inner: &str, outer: &str| QueryFilter::Exists {
        condition: Box::new(QueryFilter::And {
            conditions: vec![
                eq("kind", json!(kind)),
                QueryFilter::Compare {
                    left: QueryOperand::Field { path: inner.into() },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Outer { path: outer.into() },
                },
                text.clone(),
            ],
        }),
    };
    let mut query = fields(&["id"]);
    query.filter = Some(QueryFilter::Or {
        conditions: vec![
            QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("input/consumed")),
                    relation("input/message", "id", "data.input_id"),
                ],
            },
            QueryFilter::And {
                conditions: vec![
                    eq("kind", json!("step/model-start")),
                    relation("model/call", "data.request_id", "data.request_id"),
                ],
            },
        ],
    });
    let result = store
        .query(&scope(4), &query, Some(&page(2)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Rows { rows } = result.result else {
        panic!("candidate identities")
    };
    assert_eq!(
        rows.len(),
        1,
        "an unindexed request remains a candidate even for an absent word"
    );
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-2")
        }
    );
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn optional_physical_properties_keep_typed_boolean_semantics() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let paths = [
        "data.status",
        "data.epoch",
        "data.request_id",
        "data.input_id",
        "data.turn_id",
        "data.scope.kind",
        "data.scope.id",
        "data.scope.timeline",
        "data.current.at.branch",
        "data.current.at.sequence",
    ];
    let values = [
        None,
        Some(Value::Null),
        Some(json!(false)),
        Some(json!(true)),
        Some(json!(1)),
        Some(json!(1.5)),
        Some(json!("completed")),
        Some(json!("other")),
        Some(json!([])),
        Some(json!({})),
    ];
    let records: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(i, value)| {
            let mut data = json!({});
            if let Some(value) = value {
                for path in paths {
                    let mut object = &mut data;
                    let mut parts = path.strip_prefix("data.").unwrap().split('.').peekable();
                    while let Some(part) = parts.next() {
                        if parts.peek().is_none() {
                            object[part] = value.clone();
                        } else {
                            object = object
                                .as_object_mut()
                                .unwrap()
                                .entry(part)
                                .or_insert_with(|| json!({}));
                        }
                    }
                }
            }
            record(
                i as u64 + 1,
                EventKind::Extension(ExtensionEvent::new("properties", "saved", data).unwrap()),
            )
        })
        .collect();
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    for path in paths {
        let value = if path.starts_with("data.current.") {
            json!(1)
        } else {
            json!("completed")
        };
        let field = QueryOperand::Field { path: path.into() };
        let constant = QueryOperand::Value {
            value: value.clone(),
        };
        let mut filters = vec![QueryFilter::In {
            value: field.clone(),
            values: vec![value],
        }];
        for comparison in [
            QueryComparison::Eq,
            QueryComparison::Ne,
            QueryComparison::Lt,
            QueryComparison::Le,
            QueryComparison::Gt,
            QueryComparison::Ge,
        ] {
            filters.push(QueryFilter::Compare {
                left: field.clone(),
                comparison,
                right: constant.clone(),
            });
            filters.push(QueryFilter::Compare {
                left: constant.clone(),
                comparison,
                right: field.clone(),
            });
        }
        for filter in filters {
            for negated in [false, true] {
                for select in [
                    QuerySelect::Fields {
                        fields: vec!["id".into()],
                    },
                    QuerySelect::Events,
                    QuerySelect::Count,
                    QuerySelect::Exists,
                ] {
                    let mut query = fields(&["id"]);
                    query.filter = Some(if negated {
                        QueryFilter::Not {
                            condition: Box::new(filter.clone()),
                        }
                    } else {
                        filter.clone()
                    });
                    query.select = select;
                    parity(&store, &memory, &scope(10), &query).await;
                }
            }
        }
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn kind_pages_bound_index_work_and_preserve_packed_output_cursors() {
    let mut costs = Vec::new();
    for size in [100, 1000] {
        let database = Database::new();
        let db = SqliteStorage::open(database.0.clone()).unwrap();
        let store = SqliteTimelineStore::new(db);
        let memory = MemoryTimelineStore::default();
        for storage in [&*store as &dyn TimelineStore, &memory] {
            storage
                .create_session("properties", &SessionConfig::default())
                .await
                .unwrap();
        }
        let mut records = Vec::new();
        for sequence in 1..=size {
            records.push(record(
                sequence,
                EventKind::Extension(
                    ExtensionEvent::new("hidden", "saved", json!({"payload":"x".repeat(2048)}))
                        .unwrap(),
                ),
            ));
        }
        for sequence in size + 1..=size * 2 {
            records.push(text(sequence, &"y".repeat(512)));
        }
        append(&store, key("properties", "main"), records.clone())
            .await
            .unwrap();
        memory
            .append(
                key("properties", "main"),
                records,
                Box::new(|result| result.unwrap()),
            )
            .unwrap();
        let mut query = fields(&["position.sequence"]);
        query.filter = Some(QueryFilter::In {
            value: QueryOperand::Field {
                path: "kind".into(),
            },
            values: vec![
                "input/message".into(),
                "step/text".into(),
                "step/thinking".into(),
            ],
        });
        query.order_by = vec![QueryOrder {
            key: QueryOrderKey::Position,
            direction: TimelineQueryDirection::Descending,
        }];
        let scope = scope(size * 2);
        let mut page = page(16);
        let mut steps = 0;
        for _ in 0..2 {
            store.record_query_statistics();
            let native = store.query(&scope, &query, Some(&page)).await.unwrap();
            let stats = store.take_query_statistics();
            steps += stats.iter().map(|s| i64::from(s.vm_steps)).sum::<i64>();
            let expected = memory.query(&scope, &query, Some(&page)).await.unwrap();
            assert_eq!(
                serde_json::to_value(&native).unwrap(),
                serde_json::to_value(&expected).unwrap()
            );
            assert!(
                stats.iter().any(|s| s
                    .plan
                    .iter()
                    .any(|line| line.contains("timeline_events_by_kind"))),
                "{stats:?}"
            );
            assert!(
                stats
                    .iter()
                    .all(|s| s.full_scan_steps == 0 && s.sorts == 0 && s.automatic_index_rows == 0),
                "{stats:?}"
            );
            page.after = native.next;
        }
        eprintln!("kind page history={size} steps={steps}");
        costs.push(steps);
        let mut clipped = scope.clone();
        clipped.segments[0].from = size + 7;
        clipped.segments[0].through = size + 39;
        query.select = QuerySelect::Fields {
            fields: vec![
                "position".into(),
                "position.sequence".into(),
                "position.branch_id".into(),
            ],
        };
        for direction in [
            TimelineQueryDirection::Ascending,
            TimelineQueryDirection::Descending,
        ] {
            query.order_by[0].direction = direction;
            parity(&store, &memory, &clipped, &query).await;
        }
        query.order_by.clear();
        parity(&store, &memory, &clipped, &query).await;
        store.close().await.unwrap();
    }
    assert!(
        costs[1] < costs[0] * 3,
        "fixed pages must not scan growing packed output: {costs:?}"
    );
}

#[tokio::test]
async fn a_discarded_physical_check_leaves_no_parameter_behind() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    let members = 996;
    let values: Vec<Value> = (0..members)
        .map(|index| json!(format!("probe/absent-{index}")))
        .collect();
    let mut records = Vec::new();
    for sequence in 1..=3 {
        records.push(record(
            sequence,
            EventKind::Extension(
                ExtensionEvent::new("probe", "saved", json!({"tag": "alpha"})).unwrap(),
            ),
        ));
    }
    append(&store, key("properties", "main"), records)
        .await
        .unwrap();
    let mut query = fields(&["position.sequence"]);
    query.filter = Some(QueryFilter::In {
        value: QueryOperand::Field {
            path: "kind".into(),
        },
        values,
    });
    let mut count = query.clone();
    count.select = QuerySelect::Count;
    for (label, query, page, expected) in [
        ("selection", query.clone(), Some(page(2)), members + 7),
        ("count", count, None, members + 5),
    ] {
        store.record_query_statistics();
        store.query(&scope(3), &query, page.as_ref()).await.unwrap();
        let statements = store.take_query_statistics();
        let statement = statements
            .iter()
            .find(|statement| {
                statement.stage == label || (label == "count" && statement.stage == "scalar")
            })
            .unwrap_or_else(|| panic!("{label} prepares a statement"));
        assert_eq!(
            statement.parameters, expected,
            "{label} binds {expected} parameters for {members} members"
        );
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn membership_lists_match_the_memory_store_for_every_value_type_and_size() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("membership", &SessionConfig::default())
            .await
            .unwrap();
    }
    let mixed: Vec<Value> = vec![
        json!("alpha"),
        json!(1),
        json!(1.0),
        json!(true),
        json!(null),
        json!("beta"),
        json!(2),
        json!(-1),
        json!(1.5),
        json!(false),
        json!(""),
        json!("ünïcode"),
        json!([1, 2]),
        json!({"a": 1}),
        json!(9007199254740993i64),
        json!(9007199254740992.0),
        json!(0),
        json!(-0.0),
    ];
    let mut records = Vec::new();
    for value in &mixed {
        let sequence = records.len() as u64 + 1;
        records.push(record(
            sequence,
            EventKind::Extension(
                ExtensionEvent::new("probe", "saved", json!({"tag": value})).unwrap(),
            ),
        ));
    }
    for data in [
        json!({"tag": null}),
        json!({"tag": ["alpha", "beta"]}),
        json!({}),
    ] {
        records.push(record(
            records.len() as u64 + 1,
            EventKind::Extension(ExtensionEvent::new("probe", "saved", data).unwrap()),
        ));
    }
    for (offset, kind) in ["probe/saved", "probe/other", "input/message"]
        .into_iter()
        .enumerate()
    {
        records.push(record(
            records.len() as u64 + 1,
            if kind == "input/message" {
                EventKind::InputMessage(InputMessageData::text(format!("m{offset}"), None))
            } else {
                let name = kind.split('/').nth(1).unwrap();
                EventKind::Extension(ExtensionEvent::new("probe", name, json!({})).unwrap())
            },
        ));
    }
    records.push(record(
        records.len() as u64 + 1,
        EventKind::Extension(
            ExtensionEvent::new(
                "probe",
                "saved",
                json!({"items": [{"id": "yes", "ok": true}, {"id": 1}], "tag": "alpha"}),
            )
            .unwrap(),
        ),
    ));
    let through = records.len() as u64;
    append(&store, key("membership", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("membership", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    let range = TimelineReadScope {
        key: key("membership", "main"),
        through,
        segments: vec![TimelineReadSegment {
            branch_id: "main".into(),
            from: 1,
            through,
            stored_through: through,
            tail: vec![],
        }],
    };
    let in_list = |path: &str, values: Vec<Value>| QueryFilter::In {
        value: QueryOperand::Field { path: path.into() },
        values,
    };
    let eq = |path: &str, value: Value| QueryFilter::Compare {
        left: QueryOperand::Field { path: path.into() },
        comparison: QueryComparison::Eq,
        right: QueryOperand::Value { value },
    };

    let mut cases: Vec<QueryFilter> = vec![
        in_list("data.tag", vec![json!(1), json!(1.0)]),
        in_list("data.tag", vec![json!(9007199254740993i64)]),
        in_list("data.tag", vec![json!(9007199254740992.0)]),
        in_list("data.tag", vec![json!(0)]),
        in_list("data.tag", vec![json!(-0.0)]),
        in_list("data.tag", vec![json!(true)]),
        in_list("data.tag", vec![json!("1")]),
        in_list("data.tag", vec![json!(null)]),
        in_list("data.tag", mixed.clone()),
        in_list("data.tag", vec![json!("alpha"), json!("alpha")]),
        in_list("data.tag", Vec::new()),
        in_list("data.tag", vec![json!(null), json!("alpha")]),
        in_list("kind", vec![json!("probe/saved"), json!("probe/absent")]),
        in_list("kind", vec![json!("probe/saved"), json!("probe/other")]),
        QueryFilter::Or {
            conditions: vec![
                in_list("data.tag", vec![json!("alpha"), json!(1)]),
                in_list("data.tag", vec![json!(true), json!("beta")]),
            ],
        },
        QueryFilter::Or {
            conditions: mixed.iter().map(|v| eq("data.tag", v.clone())).collect(),
        },
        in_list("data.tag", vec![json!([1, 2])]),
        in_list("data.tag", vec![json!({"a": 1})]),
        in_list("data.tag", vec![json!([1, 2]), json!({"a": 1})]),
        QueryFilter::Not {
            condition: Box::new(in_list("data.tag", vec![json!("alpha"), json!(1)])),
        },
        QueryFilter::Not {
            condition: Box::new(in_list("data.tag", vec![json!(null)])),
        },
        QueryFilter::Not {
            condition: Box::new(in_list("data.tag", vec![json!([1, 2])])),
        },
        QueryFilter::Not {
            condition: Box::new(in_list("kind", vec![json!("probe/saved")])),
        },
        QueryFilter::And {
            conditions: vec![
                in_list("data.tag", vec![json!("alpha"), json!(1), json!("beta")]),
                QueryFilter::Not {
                    condition: Box::new(in_list("data.tag", vec![json!(1)])),
                },
            ],
        },
        in_list("data.tag", vec![json!("alpha"), json!(1)]),
        QueryFilter::Any {
            field: "data.items".into(),
            condition: Box::new(QueryFilter::In {
                value: QueryOperand::Element { path: "id".into() },
                values: vec![json!("yes"), json!(1), json!(null), json!(true)],
            }),
        },
        QueryFilter::Exists {
            condition: Box::new(QueryFilter::In {
                value: QueryOperand::Outer {
                    path: "data.tag".into(),
                },
                values: vec![json!("alpha"), json!(1)],
            }),
        },
        QueryFilter::In {
            value: QueryOperand::Value { value: json!(1) },
            values: vec![json!(1), json!(1.0), json!("1")],
        },
    ];
    for path in ["data.tag", "kind"] {
        cases.push(QueryFilter::Or {
            conditions: (0..997)
                .map(|index| eq(path, json!(format!("absent-{index}"))))
                .collect(),
        });
    }
    let wide = 12_000;
    let capped = 20_000;
    for (path, list) in [
        (
            "data.tag",
            Vec::from_fn(wide, |i| json!(format!("absent-{i}"))),
        ),
        (
            "position.sequence",
            Vec::from_fn(wide, |i| json!(9_000_000u64 + i as u64)),
        ),
        ("id", Vec::from_fn(wide, |i| json!(format!("absent-{i}")))),
        (
            "kind",
            Vec::from_fn(capped, |i| json!(format!("probe/absent-{i}"))),
        ),
        ("id", Vec::from_fn(capped, |i| json!(format!("absent-{i}")))),
    ] {
        cases.push(in_list(path, list));
    }
    for size in [997, 5_000] {
        for path in ["data.tag", "kind", "position.sequence"] {
            let member = |index: usize| match path {
                "kind" => json!(format!("probe/absent-{index}")),
                "position.sequence" => json!(9_000_000u64 + index as u64),
                _ => json!(format!("absent-{index}")),
            };
            cases.push(in_list(path, Vec::from_fn(size, member)));
        }
        cases.push(QueryFilter::And {
            conditions: vec![
                in_list("kind", vec![json!("probe/saved")]),
                in_list(
                    "position.sequence",
                    Vec::from_fn(size, |index| json!(9_000_000u64 + index as u64)),
                ),
            ],
        });
    }
    for filter in cases {
        for select in [
            QuerySelect::Fields {
                fields: vec!["position.sequence".into(), "data.tag".into()],
            },
            QuerySelect::Events,
            QuerySelect::Count,
            QuerySelect::Exists,
        ] {
            let query = QuerySpec {
                filter: Some(filter.clone()),
                select,
                group_by: vec![],
                pick: None,
                order_by: vec![],
            };
            let scalar = query.group_by.is_empty()
                && matches!(query.select, QuerySelect::Count | QuerySelect::Exists);
            let mut paging = (!scalar).then(|| page(50));
            loop {
                let actual = store.query(&range, &query, paging.as_ref()).await.unwrap();
                let expected = memory.query(&range, &query, paging.as_ref()).await.unwrap();
                assert_eq!(
                    serde_json::to_value(&actual).unwrap(),
                    serde_json::to_value(&expected).unwrap(),
                    "filter {query:?}"
                );
                let Some(after) = actual.next else { break };
                paging.as_mut().unwrap().after = Some(after);
            }
        }
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn query_cursors_reject_changed_logical_scope_and_queries_in_both_stores() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let sqlite = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for session in ["properties", "other"] {
        let records = vec![
            text(1, "a"),
            text(2, "b"),
            text(3, "c"),
            record(
                4,
                EventKind::BranchCreate(BranchCreateData {
                    at: BranchCreateAt::Sequence { sequence: 3 },
                    source: BranchSource::Host {
                        operation_id: "cursor-scope".into(),
                    },
                    branch: "child".into(),
                    prompt: String::new(),
                    title: None,
                }),
            ),
        ];
        for store in [&*sqlite as &dyn TimelineStore, &memory] {
            store
                .create_session(session, &SessionConfig::default())
                .await
                .unwrap();
        }
        append(&sqlite, key(session, "main"), records.clone())
            .await
            .unwrap();
        memory
            .append(key(session, "main"), records, Box::new(|r| r.unwrap()))
            .unwrap();
        let records = (1..=3)
            .map(|n| text_with_id(n, &format!("child-{n}"), &format!("child-{n}")))
            .collect::<Vec<_>>();
        append(&sqlite, key(session, "child"), records.clone())
            .await
            .unwrap();
        memory
            .append(key(session, "child"), records, Box::new(|r| r.unwrap()))
            .unwrap();
    }
    let mut original_scope = scope(3);
    original_scope.key.branch_id = "child".into();
    original_scope.segments.push(TimelineReadSegment {
        branch_id: "child".into(),
        from: 1,
        through: 3,
        stored_through: 3,
        tail: vec![],
    });
    let mut original_query = fields(&["position"]);
    original_query.group_by = vec!["data.delta".into()];
    original_query.pick = Some(QueryPick::First);
    let mut cases = Vec::new();
    let mut changed = original_scope.clone();
    changed.key.session_id = "other".into();
    cases.push(("session", changed, original_query.clone()));
    let mut changed = scope(3);
    changed.key.branch_id = "main".into();
    cases.push((
        "branch and branch-only range",
        changed,
        original_query.clone(),
    ));
    let mut changed = original_scope.clone();
    changed.through = 2;
    changed.segments[1].through = 2;
    cases.push(("current cut", changed, original_query.clone()));
    let mut changed = original_scope.clone();
    changed.segments[0].through = 2;
    cases.push(("ancestor interval", changed, original_query.clone()));
    let mut changed = original_scope.clone();
    changed.segments[0].from = 2;
    cases.push(("inclusive from", changed, original_query.clone()));
    let mut changed = original_query.clone();
    changed.filter = Some(eq("data.request_id", json!("request")));
    cases.push(("filter", original_scope.clone(), changed));
    let mut changed = original_query.clone();
    changed.select = QuerySelect::Events;
    cases.push(("selection", original_scope.clone(), changed));
    let mut changed = original_query.clone();
    changed.group_by = vec!["id".into()];
    cases.push(("grouping", original_scope.clone(), changed));
    let mut changed = original_query.clone();
    changed.pick = Some(QueryPick::Last);
    cases.push(("pick", original_scope.clone(), changed));
    let mut changed = original_query.clone();
    changed.order_by = vec![QueryOrder {
        key: QueryOrderKey::Position,
        direction: TimelineQueryDirection::Descending,
    }];
    cases.push(("order", original_scope.clone(), changed));
    for (backend, store) in [
        ("sqlite", &*sqlite as &dyn TimelineStore),
        ("memory", &memory as &dyn TimelineStore),
    ] {
        let first = store
            .query(&original_scope, &original_query, Some(&page(1)))
            .await
            .unwrap();
        let complete = store
            .query(&original_scope, &original_query, Some(&page(10)))
            .await
            .unwrap();
        assert!(
            complete.next.is_none(),
            "the reference page contains every group"
        );
        let dim_agent_runtime::QueryOutput::Rows { rows: expected } = complete.result else {
            panic!("grouped field rows");
        };
        let dim_agent_runtime::QueryOutput::Rows { rows: first_rows } = &first.result else {
            panic!("grouped field rows");
        };
        assert_eq!(first_rows.as_slice(), &expected[..1]);
        let cursor = first.next.expect("multiple groups require a continuation");
        let continuation = QueryPage {
            after: Some(cursor),
            ..page(2)
        };
        let resumed = store
            .query(&original_scope, &original_query, Some(&continuation))
            .await
            .unwrap();
        let dim_agent_runtime::QueryOutput::Rows { rows } = resumed.result else {
            panic!("grouped field rows");
        };
        assert_eq!(
            rows.len(),
            2,
            "{backend}: changing page size preserves the binding and advances the page"
        );
        assert_eq!(
            rows.as_slice(),
            &expected[1..3],
            "{backend}: continuation preserves group and row identity after the first page"
        );
        for (name, scope, query) in &cases {
            store
                .query(scope, query, Some(&page(1)))
                .await
                .unwrap_or_else(|error| {
                    panic!("{backend} {name}: standalone query must be valid: {error}")
                });
            let error = store
                .query(scope, query, Some(&continuation))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, AgentError::InvalidInput(message) if message.contains("cursor belongs to another query or scope")),
                "{backend} {name}: expected cursor binding rejection, got {error}"
            );
        }
    }
    sqlite.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn incomplete_query_tails_are_rejected_in_sqlite_and_memory() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let sqlite = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    let records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("a", None)),
        ),
        record(
            2,
            EventKind::InputMessage(InputMessageData::text("b", None)),
        ),
    ];
    sqlite
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    append(&sqlite, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    memory
        .append(key("properties", "main"), records, Box::new(|r| r.unwrap()))
        .unwrap();

    let mut missing_tail = scope(3);
    missing_tail.segments[0].stored_through = 2;
    let mut gapped_tail = scope(4);
    gapped_tail.segments[0].stored_through = 2;
    gapped_tail.segments[0].tail = vec![Arc::new(AgentEvent {
        id: "tail-4".into(),
        sequence: 4,
        create_at: 4,
        tags: None,
        parent_call_id: None,
        kind: EventKind::InputMessage(InputMessageData::text("d", None)),
    })];

    let backends: [(&str, &dyn TimelineStore); 2] =
        [("sqlite", sqlite.as_ref()), ("memory", &memory)];
    for (name, store) in backends {
        for bad_scope in [&missing_tail, &gapped_tail] {
            let error = store
                .query(bad_scope, &fields(&["id"]), Some(&page(10)))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, AgentError::Storage(message) if message == "incomplete Timeline query tail"),
                "{name}: expected incomplete tail error, got {error}"
            );
        }
    }
    sqlite.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn coalesced_same_round_output_deltas_preserve_splits_identities_tails_and_fts() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("coalesce", &SessionConfig::default())
        .await
        .unwrap();
    let mut records = Vec::new();
    for seq in 1..=60u64 {
        let delta = match seq {
            10 => "prefix-cross".to_owned(),
            11 => "boundary-token ".to_owned(),
            59 => "中文".repeat(120),
            60 => "结尾marker".to_owned(),
            _ => format!("chunk-{seq:02}-{} ", "a".repeat(90)),
        };
        let mut item = record(
            seq,
            EventKind::Text(TextData {
                turn_id: "turn-1".into(),
                request_id: "req-1".into(),
                delta,
            }),
        );
        Arc::make_mut(&mut item.event).create_at = 1_000;
        records.push(item);
    }
    append(&store, key("coalesce", "main"), records)
        .await
        .unwrap();

    let mut query = fields(&["position.sequence", "id"]);
    query.filter = Some(QueryFilter::TextCandidate {
        field: "data.delta".into(),
        partition_by: vec!["kind".into(), "data.request_id".into()],
        terms: vec!["crossboundary".into()],
    });
    let mut read_scope = scope(60);
    read_scope.key = key("coalesce", "main");
    let reply = store
        .query(&read_scope, &query, Some(&page(100)))
        .await
        .unwrap();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("expected rows");
    };
    assert_eq!(rows.len(), 60);

    let all =
        dim_agent_runtime::testing::store_events(store.as_ref(), &key("coalesce", "main"), 1..=60)
            .await
            .unwrap();
    assert_eq!(all.len(), 60);
    for (idx, event) in all.iter().enumerate() {
        assert_eq!(event.sequence, (idx + 1) as u64);
    }

    append(
        &store,
        key("coalesce", "main"),
        vec![record(
            61,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-1".into(),
                request_id: "req-1".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        )],
    )
    .await
    .unwrap();
    let mut tail_query = fields(&["position.sequence"]);
    tail_query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("step/text")),
            QueryFilter::TextCandidate {
                field: "data.delta".into(),
                partition_by: vec!["kind".into(), "data.request_id".into()],
                terms: vec!["结尾marker".into()],
            },
        ],
    });
    let mut closed_scope = scope(61);
    closed_scope.key = key("coalesce", "main");
    let dim_agent_runtime::QueryOutput::Rows { rows } = store
        .query(&closed_scope, &tail_query, Some(&page(100)))
        .await
        .unwrap()
        .result
    else {
        panic!("expected rows");
    };
    assert_eq!(rows.len(), 60);

    store.close().await.unwrap();
    db.close().await.unwrap();

    let connection = Connection::open(&database.0).unwrap();
    let physical_rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM timeline_events WHERE session_id='coalesce' AND kind='step/text'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        physical_rows > 1 && physical_rows < 10,
        "60 ~100B deltas must coalesce into a few ~4KB physical rows, got {physical_rows}"
    );
    let output_ids: i64 = connection
        .query_row(
            "SELECT count(*) FROM timeline_output_ids WHERE session_id='coalesce'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(output_ids, 60);
    let watermark: i64 = connection
        .query_row(
            "SELECT indexed_through FROM timeline_text_watermarks WHERE session_id='coalesce' AND branch_id='main'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(watermark, 61);
    let text_docs: i64 = connection
        .query_row(
            "SELECT count(*) FROM timeline_text WHERE session_id='coalesce' AND branch_id='main'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(text_docs, 3);
}

#[tokio::test]
async fn text_candidate_terms_match_across_stores_for_alphanumeric_punctuation_and_fallback() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let sqlite = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    let records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("match foo_bar and v2-alpha", None)),
        ),
        record(
            2,
            EventKind::InputMessage(InputMessageData::text("endpoint http:8080 k=val123", None)),
        ),
        record(
            3,
            EventKind::InputMessage(InputMessageData::text("中文内容与短词 go", None)),
        ),
    ];
    sqlite
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    append(&sqlite, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .create_session("properties", &SessionConfig::default())
        .await
        .unwrap();
    memory
        .append(key("properties", "main"), records, Box::new(|r| r.unwrap()))
        .unwrap();

    for (terms, expected_ids, expect_fts) in [
        (vec!["foo_bar"], vec!["event-1"], true),
        (vec!["v2-alpha"], vec!["event-1"], true),
        (vec!["http:8080", "k=val123"], vec!["event-2"], true),
        (vec!["中文"], vec!["event-1", "event-2", "event-3"], false),
        (vec!["go"], vec!["event-1", "event-2", "event-3"], false),
    ] {
        let mut query = fields(&["id"]);
        query.filter = Some(QueryFilter::TextCandidate {
            field: "data".into(),
            partition_by: vec![],
            terms: terms.iter().map(|t| (*t).into()).collect(),
        });
        sqlite.record_query_statistics();
        let sql_reply = sqlite
            .query(&scope(3), &query, Some(&page(10)))
            .await
            .unwrap();
        let stats = sqlite.take_query_statistics();
        let mem_reply = memory
            .query(&scope(3), &query, Some(&page(10)))
            .await
            .unwrap();
        let extract = |reply: dim_agent_runtime::QueryResult| {
            let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                panic!("expected rows");
            };
            rows.into_iter()
                .map(|row| match row.values.as_slice() {
                    [dim_agent_runtime::QueryValue::Value { value }] => {
                        value.as_str().unwrap().to_owned()
                    }
                    _ => panic!("expected id string"),
                })
                .collect::<Vec<_>>()
        };
        let expected: Vec<String> = expected_ids.into_iter().map(str::to_owned).collect();
        assert_eq!(extract(sql_reply), expected, "sqlite terms={terms:?}");
        assert_eq!(extract(mem_reply), expected, "memory terms={terms:?}");
        if expect_fts {
            assert!(
                stats
                    .iter()
                    .flat_map(|s| &s.plan)
                    .any(|line| line.contains("timeline_text_fts")),
                "indexed terms {terms:?} must hit FTS: {stats:?}"
            );
        }
    }
    sqlite.close().await.unwrap();
    db.close().await.unwrap();
}

async fn unicode_candidate_counts(
    store: &SqliteTimelineStore,
    memory: &MemoryTimelineStore,
    through: u64,
    terms: &[String],
) -> (u64, u64, Vec<dim_app_server::storage::QueryStatementStats>) {
    let mut query = fields(&["id"]);
    query.select = QuerySelect::Count;
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("input/message")),
            QueryFilter::TextCandidate {
                field: "data".into(),
                partition_by: vec![],
                terms: terms.to_vec(),
            },
        ],
    });
    store.record_query_statistics();
    let dim_agent_runtime::QueryOutput::Count { count } = store
        .query(&scope(through), &query, None)
        .await
        .unwrap()
        .result
    else {
        panic!("candidate count")
    };
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Count {
        count: memory_count,
    } = memory
        .query(&scope(through), &query, None)
        .await
        .unwrap()
        .result
    else {
        panic!("candidate count")
    };
    (count, memory_count, statistics)
}

#[tokio::test]
async fn three_character_unicode_terms_reach_the_trigram_index_across_stores() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let mut records = Vec::new();
    for sequence in 1..=1_298 {
        records.push(record(
            sequence,
            EventKind::InputMessage(InputMessageData::text(
                format!("ordinary message {sequence}"),
                None,
            )),
        ));
    }
    for (sequence, text) in [(1_299, "中文词 needle here"), (1_300, "another 中文词")] {
        records.push(record(
            sequence,
            EventKind::InputMessage(InputMessageData::text(text, None)),
        ));
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    for (terms, expected) in [
        (vec!["中文词".to_owned()], 2),
        (vec!["absentword".to_owned()], 0),
    ] {
        let (count, memory_count, statistics) =
            unicode_candidate_counts(&store, &memory, 1_300, &terms).await;
        assert_eq!(count, expected, "terms={terms:?}");
        assert_eq!(memory_count, expected, "memory terms={terms:?}");
        if expected == 2 {
            assert!(
                statistics
                    .iter()
                    .filter(|statement| statement.stage == "text_candidates")
                    .flat_map(|statement| &statement.plan)
                    .any(|line| line.contains("VIRTUAL TABLE INDEX")),
                "three-character non-ASCII terms must search the trigram index: {statistics:?}"
            );
        }
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn short_or_case_bearing_unicode_terms_keep_the_unrestricted_candidates() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let mut records = Vec::new();
    for sequence in 1..=1_298 {
        records.push(record(
            sequence,
            EventKind::InputMessage(InputMessageData::text(
                format!("ordinary message {sequence}"),
                None,
            )),
        ));
    }
    for (sequence, text) in [
        (1_299, "中文词 needle here"),
        (1_300, "another 中a文 ΟΔΟΣ かな 中文"),
    ] {
        records.push(record(
            sequence,
            EventKind::InputMessage(InputMessageData::text(text, None)),
        ));
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    for terms in [
        vec!["中文".to_owned()],
        vec!["中a文".to_owned()],
        vec!["かな".to_owned()],
        vec!["ΟΔΟΣ".to_owned()],
    ] {
        let (count, memory_count, statistics) =
            unicode_candidate_counts(&store, &memory, 1_300, &terms).await;
        assert_eq!(count, 1_300, "terms={terms:?} stay out of candidates");
        assert_eq!(memory_count, 1_300, "memory terms={terms:?}");
        assert!(
            statistics
                .iter()
                .all(|statement| statement.stage != "text_candidates"),
            "term {terms:?} must not build a candidate set: {statistics:?}"
        );
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn unicode_candidate_slicing_counts_characters_not_bytes() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("ordinary content", None)),
        ),
        record(
            2,
            EventKind::InputMessage(InputMessageData::text("first 𠀀𠀀𠀀 here", None)),
        ),
        record(
            3,
            EventKind::InputMessage(InputMessageData::text("second 𠀀𠀀 here", None)),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|result| result.unwrap()),
        )
        .unwrap();
    for (terms, expected) in [(vec!["𠀀𠀀𠀀".to_owned()], 1), (vec!["𠀀𠀀".to_owned()], 3)]
    {
        let (count, memory_count, statistics) =
            unicode_candidate_counts(&store, &memory, 3, &terms).await;
        assert_eq!(count, expected, "terms={terms:?}");
        assert_eq!(memory_count, expected, "memory terms={terms:?}");
        if expected == 1 {
            assert!(
                statistics
                    .iter()
                    .filter(|statement| statement.stage == "text_candidates")
                    .flat_map(|statement| &statement.plan)
                    .any(|line| line.contains("VIRTUAL TABLE INDEX")),
                "four-byte characters slice by codepoint: {statistics:?}"
            );
        } else {
            assert!(
                statistics
                    .iter()
                    .all(|statement| statement.stage != "text_candidates"),
                "a two-character term produces no gram and no error: {statistics:?}"
            );
        }
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

async fn library_text_documents(store: &SqliteTimelineStore, word: &str, count: u64) {
    store
        .create_session("library", &SessionConfig::default())
        .await
        .unwrap();
    let records = (1..=count)
        .map(|sequence| {
            record(
                sequence,
                EventKind::InputMessage(InputMessageData::text(
                    format!("library {word} {sequence}"),
                    None,
                )),
            )
        })
        .collect();
    append(store, key("library", "main"), records)
        .await
        .unwrap();
}

fn text_condition(field: &str, partition: &[&str], word: &str) -> QueryFilter {
    QueryFilter::TextCandidate {
        field: field.into(),
        partition_by: partition.iter().map(|field| (*field).into()).collect(),
        terms: vec![word.into()],
    }
}

fn related_input_inputs(word: &str) -> QueryFilter {
    QueryFilter::And {
        conditions: vec![
            eq("kind", json!("input/consumed")),
            QueryFilter::Exists {
                condition: Box::new(QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/message")),
                        QueryFilter::Compare {
                            left: QueryOperand::Field { path: "id".into() },
                            comparison: QueryComparison::Eq,
                            right: QueryOperand::Outer {
                                path: "data.input_id".into(),
                            },
                        },
                        text_condition("data", &[], word),
                    ],
                }),
            },
        ],
    }
}

fn candidate_plan(statistics: &[dim_app_server::storage::QueryStatementStats]) -> Vec<String> {
    statistics
        .iter()
        .filter(|statement| statement.stage == "text_candidates")
        .flat_map(|statement| statement.plan.clone())
        .collect()
}

#[tokio::test]
async fn text_candidates_probe_below_the_document_limit_and_scan_the_range_above_it() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "commonword", 300).await;
    let records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("commonword target", None)),
        ),
        record(
            2,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-1".into(),
            }),
        ),
        record(
            3,
            EventKind::InputMessage(InputMessageData::text("rareword target", None)),
        ),
        record(
            4,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-3".into(),
            }),
        ),
        record(
            5,
            EventKind::InputMessage(InputMessageData::text("ordinary five", None)),
        ),
        record(
            6,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-5".into(),
            }),
        ),
        record(
            7,
            EventKind::InputMessage(InputMessageData::text("ordinary seven", None)),
        ),
        record(
            8,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-7".into(),
            }),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    for (word, top_level, related_expected) in [
        ("rareword", "event-3", "event-4"),
        ("commonword", "event-1", "event-2"),
    ] {
        for related in [false, true] {
            let mut query = fields(&["id"]);
            query.filter = Some(if related {
                related_input_inputs(word)
            } else {
                QueryFilter::And {
                    conditions: vec![
                        eq("kind", json!("input/message")),
                        text_condition("data", &[], word),
                    ],
                }
            });
            store.record_query_statistics();
            let reply = store
                .query(&scope(8), &query, Some(&page(16)))
                .await
                .unwrap();
            let statistics = store.take_query_statistics();
            let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
                panic!("text candidate rows")
            };
            let ids = rows
                .iter()
                .map(|row| match row.values.as_slice() {
                    [dim_agent_runtime::QueryValue::Value { value }] => {
                        value.as_str().unwrap().to_owned()
                    }
                    _ => panic!("expected id"),
                })
                .collect::<Vec<_>>();
            assert_eq!(
                ids,
                vec![if related {
                    related_expected.to_owned()
                } else {
                    top_level.to_owned()
                }],
                "{word} related={related}"
            );
            parity(&store, &memory, &scope(8), &query).await;
            let plan = candidate_plan(&statistics);
            if word == "rareword" {
                assert!(
                    plan.iter().any(|line| line.contains("timeline_text_fts")),
                    "a word below the probe limit must use the fetched documents: {plan:?}"
                );
            } else {
                assert!(
                    !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
                    "a common word in a short range must scan the range: {plan:?}"
                );
            }
        }
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_range_keeps_unindexed_kinds() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "unindexedword", 300).await;
    let records = vec![
        record(
            1,
            EventKind::Extension(
                ExtensionEvent::new("probe", "saved", json!({"text":"unindexedword"})).unwrap(),
            ),
        ),
        record(
            2,
            EventKind::InputMessage(InputMessageData::text("ordinary content", None)),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id"]);
    query.filter = Some(text_condition("data", &[], "unindexedword"));
    store.record_query_statistics();
    let reply = store
        .query(&scope(2), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("unindexed text candidates")
    };
    assert_eq!(rows.len(), 1, "an unindexed kind stays a candidate");
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-1")
        }
    );
    let plan = candidate_plan(&statistics);
    assert!(
        !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
        "a common word in a short range must scan the range: {plan:?}"
    );
    parity(&store, &memory, &scope(2), &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_range_keeps_published_tail() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "tailword", 300).await;
    let records: Vec<_> = (1..=4)
        .map(|sequence| {
            record(
                sequence,
                EventKind::InputMessage(InputMessageData::text(
                    format!("ordinary {sequence}"),
                    None,
                )),
            )
        })
        .collect();
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let tail = record(
        5,
        EventKind::InputMessage(InputMessageData::text("tailword in memory", None)),
    );
    let mut with_tail = scope(4);
    with_tail.through = 5;
    with_tail.segments[0].through = 5;
    with_tail.segments[0].tail = vec![tail.event.clone()];
    let mut query = fields(&["id"]);
    query.filter = Some(text_condition("data", &[], "tailword"));
    store.record_query_statistics();
    let reply = store
        .query(&with_tail, &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("tail text candidates")
    };
    assert_eq!(rows.len(), 1, "a published tail event stays a candidate");
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-5")
        }
    );
    let plan = candidate_plan(&statistics);
    assert!(
        !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
        "a common word in a short range must scan the range: {plan:?}"
    );
    parity(&store, &memory, &with_tail, &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_probe_keeps_cross_delta_partitions() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    let records = vec![
        record(
            1,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn".into(),
                request_id: "request-1".into(),
            }),
        ),
        record(
            2,
            EventKind::Text(DeltaData {
                turn_id: "turn".into(),
                request_id: "request-1".into(),
                delta: "alpha".into(),
            }),
        ),
        record(
            3,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn".into(),
                request_id: "request-1".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
        record(
            4,
            EventKind::Text(DeltaData {
                turn_id: "turn".into(),
                request_id: "request-1".into(),
                delta: "omega".into(),
            }),
        ),
        record(
            5,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn".into(),
                request_id: "request-1".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id"]);
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("step/text")),
            QueryFilter::TextCandidate {
                field: "data.delta".into(),
                partition_by: vec!["kind".into(), "data.request_id".into()],
                terms: vec!["alpha".into(), "omega".into()],
            },
        ],
    });
    store.record_query_statistics();
    let reply = store
        .query(&scope(5), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("cross-delta candidates")
    };
    let ids = rows
        .iter()
        .map(|row| match row.values.as_slice() {
            [dim_agent_runtime::QueryValue::Value { value }] => value.as_str().unwrap().to_owned(),
            _ => panic!("expected id"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec!["event-2".to_owned(), "event-4".to_owned()],
        "every partition member stays a candidate when the terms split across deltas"
    );
    let plan = candidate_plan(&statistics);
    assert!(
        plan.iter().any(|line| line.contains("timeline_text_fts")),
        "a word below the probe limit must use the fetched documents: {plan:?}"
    );
    parity(&store, &memory, &scope(5), &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_range_decodes_external_bodies() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "externalword", 300).await;
    let mut item = serde_json::Map::new();
    item.insert("type".into(), json!("message"));
    item.insert(
        "payload".into(),
        json!(format!("externalword {}", "x".repeat(2_000))),
    );
    let records = vec![record(
        1,
        EventKind::ModelContent(ModelContentData {
            turn_id: "turn".into(),
            request_id: "request".into(),
            content: vec![MessagePart::Text {
                text: "ordinary content".into(),
                start_time: None,
                end_time: None,
                provider_metadata: None,
            }],
            response_output: Some(ProviderResponseOutput {
                model_id: "model".into(),
                endpoint: "endpoint".into(),
                items: vec![item],
            }),
        }),
    )];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id"]);
    query.filter = Some(QueryFilter::And {
        conditions: vec![
            eq("kind", json!("step/model-content")),
            text_condition("data", &[], "externalword"),
        ],
    });
    store.record_query_statistics();
    let reply = store
        .query(&scope(1), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("external body candidates")
    };
    assert_eq!(
        rows.len(),
        1,
        "a range scan decodes an externalized body before comparing"
    );
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-1")
        }
    );
    let plan = candidate_plan(&statistics);
    assert!(
        !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
        "a common word in a short range must scan the range: {plan:?}"
    );
    parity(&store, &memory, &scope(1), &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_candidates_keep_the_inline_probe_between_the_document_and_range_bounds() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "middleword", 300).await;
    let mut records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("middleword target", None)),
        ),
        record(
            2,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-1".into(),
            }),
        ),
    ];
    for sequence in 3..=400 {
        records.push(record(
            sequence,
            EventKind::InputMessage(InputMessageData::text(format!("ordinary {sequence}"), None)),
        ));
    }
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id"]);
    query.filter = Some(related_input_inputs("middleword"));
    store.record_query_statistics();
    let reply = store
        .query(&scope(400), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("bounded inline candidates")
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-2")
        }
    );
    assert!(
        statistics
            .iter()
            .all(|statement| statement.stage != "text_candidates"),
        "a probe between the document and range bounds keeps the inline predicate: {statistics:?}"
    );
    assert!(
        statistics
            .iter()
            .flat_map(|statement| &statement.plan)
            .any(|line| line.contains("timeline_text_fts")),
        "the inline predicate probes the index: {statistics:?}"
    );
    parity(&store, &memory, &scope(400), &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_candidates_keep_the_inline_probe_when_the_hits_reach_half_the_range() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "marginword", 3).await;
    let records = vec![
        record(
            1,
            EventKind::InputMessage(InputMessageData::text("marginword target", None)),
        ),
        record(
            2,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-1".into(),
            }),
        ),
        record(
            3,
            EventKind::InputMessage(InputMessageData::text("ordinary three", None)),
        ),
        record(
            4,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-3".into(),
            }),
        ),
        record(
            5,
            EventKind::InputMessage(InputMessageData::text("ordinary five", None)),
        ),
        record(
            6,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-5".into(),
            }),
        ),
        record(
            7,
            EventKind::InputMessage(InputMessageData::text("ordinary seven", None)),
        ),
        record(
            8,
            EventKind::InputConsumed(InputConsumedData {
                input_id: "event-7".into(),
            }),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut query = fields(&["id"]);
    query.filter = Some(related_input_inputs("marginword"));
    store.record_query_statistics();
    let reply = store
        .query(&scope(8), &query, Some(&page(16)))
        .await
        .unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("half-range text candidates")
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].values[0],
        dim_agent_runtime::QueryValue::Value {
            value: json!("event-2")
        }
    );
    assert!(
        statistics
            .iter()
            .all(|statement| statement.stage != "text_candidates"),
        "two hits per range event keep the inline predicate: {statistics:?}"
    );
    assert!(
        statistics
            .iter()
            .flat_map(|statement| &statement.plan)
            .any(|line| line.contains("timeline_text_fts")),
        "the inline predicate probes the index: {statistics:?}"
    );
    parity(&store, &memory, &scope(8), &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_range_keeps_step_text_and_thinking_rows() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(
        &store,
        "crossword needleword thinkword outsideword plainword",
        300,
    )
    .await;
    let records = vec![
        record(
            1,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
            }),
        ),
        record(
            2,
            EventKind::Text(DeltaData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                delta: "outsideword prefix".into(),
            }),
        ),
        record(
            3,
            EventKind::Text(DeltaData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                delta: "crossword inside".into(),
            }),
        ),
        record(
            4,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
        record(
            5,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
            }),
        ),
        record(
            6,
            EventKind::Text(DeltaData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
                delta: "needleword here".into(),
            }),
        ),
        record(
            7,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
        record(
            8,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn-3".into(),
                request_id: "request-3".into(),
            }),
        ),
        record(
            9,
            EventKind::Thinking(DeltaData {
                turn_id: "turn-3".into(),
                request_id: "request-3".into(),
                delta: "thinkword".into(),
            }),
        ),
        record(
            10,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-3".into(),
                request_id: "request-3".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut ranged = scope(10);
    ranged.segments[0].from = 3;
    for (term, expected) in [
        ("crossword", vec!["event-3"]),
        ("outsideword", vec![]),
        ("plainword", vec![]),
        ("thinkword", vec!["event-9"]),
    ] {
        let mut query = fields(&["id"]);
        query.filter = Some(text_condition("data", &[], term));
        store.record_query_statistics();
        let reply = store.query(&ranged, &query, Some(&page(16))).await.unwrap();
        let statistics = store.take_query_statistics();
        let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
            panic!("range rows for {term}")
        };
        let ids = rows
            .iter()
            .map(|row| match row.values.as_slice() {
                [dim_agent_runtime::QueryValue::Value { value }] => {
                    value.as_str().unwrap().to_owned()
                }
                _ => panic!("expected id"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, expected, "{term}");
        let plan = candidate_plan(&statistics);
        assert!(
            !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
            "{term} must take the range scan: {plan:?}"
        );
        parity(&store, &memory, &ranged, &query).await;
    }
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn text_range_keeps_step_text_rows_behind_an_exists() {
    let database = Database::new();
    let db = SqliteStorage::open(database.0.clone()).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    let memory = MemoryTimelineStore::default();
    for storage in [&*store as &dyn TimelineStore, &memory] {
        storage
            .create_session("properties", &SessionConfig::default())
            .await
            .unwrap();
    }
    library_text_documents(&store, "needleword", 300).await;
    let records = vec![
        record(
            1,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
            }),
        ),
        record(
            2,
            EventKind::Text(DeltaData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                delta: "ordinary prefix".into(),
            }),
        ),
        record(
            3,
            EventKind::Text(DeltaData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                delta: "ordinary prefix".into(),
            }),
        ),
        record(
            4,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-1".into(),
                request_id: "request-1".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
        record(
            5,
            EventKind::ModelStart(ModelStartData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
            }),
        ),
        record(
            6,
            EventKind::Text(DeltaData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
                delta: "needleword here".into(),
            }),
        ),
        record(
            7,
            EventKind::ModelOutputEnd(ModelOutputEndData {
                turn_id: "turn-2".into(),
                request_id: "request-2".into(),
                outcome: ModelOutputOutcome::Completed {
                    finish_reason: FinishReason::EndTurn,
                },
            }),
        ),
    ];
    append(&store, key("properties", "main"), records.clone())
        .await
        .unwrap();
    memory
        .append(
            key("properties", "main"),
            records,
            Box::new(|reply| reply.unwrap()),
        )
        .unwrap();
    let mut ranged = scope(7);
    ranged.segments[0].from = 3;
    let mut query = fields(&["id"]);
    query.filter = Some(QueryFilter::And {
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
                        text_condition("data", &[], "needleword"),
                    ],
                }),
            },
        ],
    });
    store.record_query_statistics();
    let reply = store.query(&ranged, &query, Some(&page(16))).await.unwrap();
    let statistics = store.take_query_statistics();
    let dim_agent_runtime::QueryOutput::Rows { rows } = reply.result else {
        panic!("range exists rows")
    };
    let ids = rows
        .iter()
        .map(|row| match row.values.as_slice() {
            [dim_agent_runtime::QueryValue::Value { value }] => value.as_str().unwrap().to_owned(),
            _ => panic!("expected id"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec!["event-5"],
        "the related step/text row must stay a candidate"
    );
    let plan = candidate_plan(&statistics);
    assert!(
        !plan.is_empty() && plan.iter().all(|line| !line.contains("timeline_text_fts")),
        "the exists text filter must take the range scan: {plan:?}"
    );
    parity(&store, &memory, &ranged, &query).await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}
