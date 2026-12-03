use super::reclaim::Reclaimed;
use dim_agent_runtime::{AgentError, Result, panic_message};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use rutis::host::{CtxHost, ErrorKind};
use rutis::{Ctx, Plugin};
use rutis_bridge::session::{
    Error as BridgeError, HostDispatch, Reply, Value as BridgeValue, host_key,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Write,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, PoisonError},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

/// The native store format this daemon creates and opens.
pub const FORMAT: u32 = 59;
/// The oldest schema the startup transaction upgrades: the first step of
/// `UPGRADES`, which is ordered oldest first.
const MIN_FORMAT: u32 = UPGRADES[0].0;
/// WAL bytes after which the writer checkpoints, outside its commit. This is
/// SQLite's own automatic threshold (1000 pages of 4 KiB) moved off the
/// commit path.
const CHECKPOINT_BYTES: u64 = 4 * 1024 * 1024;
/// The WAL file is truncated to this size when a checkpoint restarts it.
const WAL_LIMIT_BYTES: i64 = 64 * 1024 * 1024;
// #1673
const WRITER_CACHE_KIB: i64 = 512;
const READER_CACHE_KIB: i64 = 256;
/// Indexes a format range had and the current schema no longer creates, with
/// the first and last format that had them.
const LEGACY_INDEXES: &[(&str, &str, u32, u32)] = &[
    (
        "timeline_events_by_end",
        "CREATE INDEX timeline_events_by_end ON timeline_events(session_id, branch_id, last_sequence, sequence)",
        13,
        24,
    ),
    (
        "timeline_events_render",
        "CREATE INDEX timeline_events_render ON timeline_events(session_id, branch_id, sequence) WHERE context_render = 1",
        31,
        31,
    ),
    (
        "timeline_events_state",
        "CREATE INDEX timeline_events_state ON timeline_events(session_id, branch_id, sequence) WHERE context_state = 1",
        31,
        31,
    ),
];
const PROVIDER_V51: &[(&str, &str)] = &[
    (
        "provider_bundle",
        "CREATE TABLE provider_bundle (provider_id TEXT PRIMARY KEY, fingerprint TEXT, definition_fingerprint TEXT, pending INTEGER NOT NULL CHECK(pending IN (0,1)))",
    ),
    (
        "provider_catalog_revision",
        "CREATE TABLE provider_catalog_revision (id INTEGER PRIMARY KEY CHECK(id=1), revision TEXT NOT NULL)",
    ),
    (
        "provider_query_records",
        "CREATE TABLE provider_query_records (provider_id TEXT PRIMARY KEY REFERENCES providers(provider_id) ON DELETE CASCADE, enabled INTEGER NOT NULL, kind TEXT, credential_configured INTEGER NOT NULL, record TEXT NOT NULL)",
    ),
    (
        "provider_query_records_by_state",
        "CREATE INDEX provider_query_records_by_state ON provider_query_records(enabled,credential_configured,provider_id)",
    ),
    (
        "provider_query_records_by_kind",
        "CREATE INDEX provider_query_records_by_kind ON provider_query_records(kind,provider_id)",
    ),
    (
        "provider_models",
        "CREATE TABLE provider_models (provider_id TEXT NOT NULL REFERENCES providers(provider_id) ON DELETE CASCADE, model_id TEXT NOT NULL, source TEXT NOT NULL, entry TEXT NOT NULL, PRIMARY KEY(provider_id,model_id,source))",
    ),
    (
        "provider_models_by_model",
        "CREATE INDEX provider_models_by_model ON provider_models(model_id,provider_id)",
    ),
    (
        "provider_models_insert",
        "CREATE TRIGGER provider_models_insert AFTER INSERT ON providers BEGIN DELETE FROM provider_query_records WHERE provider_id=NEW.provider_id; INSERT INTO provider_query_records SELECT NEW.provider_id,coalesce(json_extract(record,'$.enabled'),0),json_extract(record,'$.kind'),coalesce(json_extract(record,'$.credential') IS NOT NULL OR json_extract(record,'$.auth.type')='anonymous' OR coalesce(json_extract(record,'$.credentialAuthority'),'static')!='static',0),json_remove(record,'$.models','$.userModels','$.modelConfigOverrides') FROM (SELECT CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END AS record); DELETE FROM provider_models WHERE provider_id=NEW.provider_id; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,coalesce(json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.entry.modelId')),'default',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.models') WHERE coalesce(json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.entry.modelId')) IS NOT NULL; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),'user',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.userModels') WHERE json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId') IS NOT NULL; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),'override',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.modelConfigOverrides') WHERE json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId') IS NOT NULL; END",
    ),
    (
        "provider_models_update",
        "CREATE TRIGGER provider_models_update AFTER UPDATE ON providers BEGIN DELETE FROM provider_query_records WHERE provider_id=NEW.provider_id; INSERT INTO provider_query_records SELECT NEW.provider_id,coalesce(json_extract(record,'$.enabled'),0),json_extract(record,'$.kind'),coalesce(json_extract(record,'$.credential') IS NOT NULL OR json_extract(record,'$.auth.type')='anonymous' OR coalesce(json_extract(record,'$.credentialAuthority'),'static')!='static',0),json_remove(record,'$.models','$.userModels','$.modelConfigOverrides') FROM (SELECT CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END AS record); DELETE FROM provider_models WHERE provider_id=NEW.provider_id; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,coalesce(json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.entry.modelId')),'default',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.models') WHERE coalesce(json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.entry.modelId')) IS NOT NULL; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),'user',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.userModels') WHERE json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId') IS NOT NULL; INSERT OR IGNORE INTO provider_models SELECT NEW.provider_id,json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId'),'override',value FROM json_each(CASE WHEN json_valid(NEW.record) THEN NEW.record ELSE '{}' END,'$.modelConfigOverrides') WHERE json_extract(CASE WHEN type='object' THEN value ELSE '{}' END,'$.modelId') IS NOT NULL; END",
    ),
];
pub(super) const SCHEMA: &[(&str, &str)] = &[
    (
        "agent_store_format",
        "CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = 59))",
    ),
    (
        "settings_documents",
        "CREATE TABLE settings_documents (source TEXT NOT NULL PRIMARY KEY, version INTEGER NOT NULL CHECK(version > 0), document TEXT NOT NULL, imported_revision TEXT NOT NULL)",
    ),
    (
        "provider_imports",
        "CREATE TABLE provider_imports (kind TEXT NOT NULL, id TEXT NOT NULL, source_schema TEXT NOT NULL, source_version INTEGER NOT NULL, source_digest TEXT NOT NULL, PRIMARY KEY (kind, id))",
    ),
    (
        "providers",
        "CREATE TABLE providers (provider_id TEXT NOT NULL PRIMARY KEY, version INTEGER NOT NULL CHECK(version > 0), record TEXT NOT NULL)",
    ),
    (
        "provider_bundle",
        "CREATE TABLE provider_bundle (provider_id TEXT PRIMARY KEY, fingerprint TEXT, definition_fingerprint TEXT, pending INTEGER NOT NULL CHECK(pending IN (0,1)), attempted INTEGER NOT NULL, naming_revision TEXT NOT NULL)",
    ),
    (
        "provider_catalog_revision",
        "CREATE TABLE provider_catalog_revision (id INTEGER PRIMARY KEY CHECK(id=1), revision TEXT NOT NULL, activation INTEGER NOT NULL)",
    ),
    (
        "provider_sources",
        "CREATE TABLE provider_sources (revision TEXT NOT NULL UNIQUE, image BLOB NOT NULL)",
    ),
    (
        "provider_bases",
        "CREATE TABLE provider_bases (provider_id TEXT PRIMARY KEY REFERENCES providers(provider_id) ON DELETE CASCADE, revision TEXT NOT NULL REFERENCES provider_sources(revision))",
    ),
    (
        "provider_models",
        "CREATE TABLE provider_models (provider_id TEXT NOT NULL REFERENCES providers(provider_id) ON DELETE CASCADE, model_id TEXT NOT NULL, source TEXT NOT NULL, position INTEGER NOT NULL, entry TEXT NOT NULL, PRIMARY KEY(provider_id,model_id,source))",
    ),
    (
        "provider_models_by_model",
        "CREATE INDEX provider_models_by_model ON provider_models(model_id,provider_id)",
    ),
    (
        "provider_models_by_position",
        "CREATE INDEX provider_models_by_position ON provider_models(provider_id,source,position)",
    ),
    (
        "provider_names",
        "CREATE TABLE provider_names (provider_id TEXT NOT NULL REFERENCES providers(provider_id) ON DELETE CASCADE, model_id TEXT NOT NULL, display_name TEXT NOT NULL, label TEXT, zdr INTEGER NOT NULL, PRIMARY KEY(provider_id,model_id))",
    ),
    (
        "provider_model_state",
        "CREATE TABLE provider_model_state (provider_id TEXT NOT NULL REFERENCES providers(provider_id) ON DELETE CASCADE, model_id TEXT NOT NULL, field TEXT NOT NULL, position INTEGER NOT NULL, value TEXT NOT NULL, PRIMARY KEY(provider_id,model_id,field))",
    ),
    (
        "provider_name_keys",
        "CREATE TABLE provider_name_keys (provider_id TEXT NOT NULL, key TEXT NOT NULL, model_id TEXT NOT NULL, PRIMARY KEY(provider_id,key,model_id), FOREIGN KEY(provider_id,model_id) REFERENCES provider_names(provider_id,model_id) ON DELETE CASCADE)",
    ),
    (
        "provider_selections",
        "CREATE TABLE provider_selections (scope TEXT NOT NULL PRIMARY KEY, version INTEGER NOT NULL CHECK(version > 0), provider_id TEXT NOT NULL, model_id TEXT NOT NULL)",
    ),
    (
        "agent_sessions",
        "CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0), leader_session_id TEXT REFERENCES agent_sessions(session_id), origin TEXT NOT NULL DEFAULT 'unknown' CHECK (origin IN ('client', 'acp', 'internal', 'unknown', 'automation')))",
    ),
    (
        "agent_sessions_by_leader",
        "CREATE INDEX agent_sessions_by_leader ON agent_sessions(leader_session_id)",
    ),
    (
        "agents",
        "CREATE TABLE agents(agent_id TEXT PRIMARY KEY, profile TEXT NOT NULL, is_default INTEGER NOT NULL CHECK(is_default IN (0, 1)), owner_session_id TEXT REFERENCES agent_sessions(session_id))",
    ),
    (
        "agents_default_unique",
        "CREATE UNIQUE INDEX agents_default_unique ON agents(is_default) WHERE is_default = 1",
    ),
    (
        "agents_by_owner",
        "CREATE INDEX agents_by_owner ON agents(owner_session_id)",
    ),
    (
        "session_owners",
        "CREATE TABLE session_owners(session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id), agent_id TEXT NOT NULL REFERENCES agents(agent_id), protocol_version INTEGER NOT NULL CHECK(protocol_version IN (1, 2, 3, 4)))",
    ),
    (
        "session_launch_keys",
        "CREATE TABLE session_launch_keys (launch_id TEXT NOT NULL PRIMARY KEY, fingerprint TEXT NOT NULL, session_id TEXT, policy TEXT, worktree TEXT, published INTEGER NOT NULL DEFAULT 0 CHECK(published IN (0, 1)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0))",
    ),
    (
        "timeline_branches",
        "CREATE TABLE timeline_branches (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, info TEXT NOT NULL, sequence INTEGER NOT NULL CHECK (sequence >= 0), PRIMARY KEY (session_id, branch_id), FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id))",
    ),
    (
        "timeline_content",
        "CREATE TABLE timeline_content (session_id TEXT NOT NULL, hash TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY (session_id, hash), FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id))",
    ),
    (
        "timeline_events",
        "CREATE TABLE timeline_events (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK (sequence > 0), last_sequence INTEGER NOT NULL CHECK (last_sequence >= sequence), kind TEXT NOT NULL, body TEXT NOT NULL, event_id TEXT, context_render INTEGER NOT NULL DEFAULT 0, context_state INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (session_id, branch_id, sequence), FOREIGN KEY (session_id, branch_id) REFERENCES timeline_branches(session_id, branch_id))",
    ),
    (
        "timeline_snapshots",
        "CREATE TABLE timeline_snapshots (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK (sequence > 0), interpreter TEXT NOT NULL, event_id TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY (session_id, branch_id, interpreter, sequence), FOREIGN KEY (session_id, branch_id, sequence) REFERENCES timeline_events(session_id, branch_id, sequence))",
    ),
    (
        "session_owners_by_agent",
        "CREATE INDEX session_owners_by_agent ON session_owners(agent_id, protocol_version, session_id)",
    ),
    (
        "timeline_events_by_id",
        "CREATE INDEX timeline_events_by_id ON timeline_events(session_id, event_id) WHERE event_id IS NOT NULL",
    ),
    (
        "timeline_events_branch_interrupts",
        "CREATE INDEX timeline_events_branch_interrupts ON timeline_events(session_id, branch_id, sequence) WHERE kind = 'stop/interrupt' AND json_extract(body, '$.record.event.data.scope') = 'branch'",
    ),
    (
        "timeline_events_requests",
        "CREATE INDEX timeline_events_requests ON timeline_events(session_id, branch_id, kind, coalesce(json_extract(body,'$.record.event.data.request_id'),json_extract(body,'$.request_id')), sequence) WHERE coalesce(json_extract(body,'$.record.event.data.request_id'),json_extract(body,'$.request_id')) IS NOT NULL",
    ),
    (
        "timeline_events_inputs",
        "CREATE INDEX timeline_events_inputs ON timeline_events(session_id, branch_id, kind, json_extract(body,'$.record.event.data.input_id'), sequence) WHERE json_extract(body,'$.record.event.data.input_id') IS NOT NULL",
    ),
    (
        "timeline_events_users",
        "CREATE INDEX timeline_events_users ON timeline_events(session_id, branch_id, kind, json_type(body,'$.record.event.data.user'), sequence) WHERE json_type(body,'$.record.event.data.user') IS NOT NULL",
    ),
    (
        "timeline_input_submissions",
        "CREATE INDEX timeline_input_submissions ON timeline_events(session_id, branch_id, json_extract(body, '$.record.event.data.submission_id'), sequence) WHERE kind = 'input/message'",
    ),
    (
        "timeline_events_turns",
        "CREATE INDEX timeline_events_turns ON timeline_events(session_id,branch_id,kind,coalesce(json_extract(body,'$.record.event.data.turn_id'),json_extract(body,'$.turn_id')),sequence) WHERE coalesce(json_extract(body,'$.record.event.data.turn_id'),json_extract(body,'$.turn_id')) IS NOT NULL",
    ),
    (
        "timeline_events_scopes",
        "CREATE INDEX timeline_events_scopes ON timeline_events(session_id,branch_id,kind,json_extract(body,'$.record.event.data.scope.kind'),json_extract(body,'$.record.event.data.scope.timeline'),json_extract(body,'$.record.event.data.scope.id'),json_extract(body,'$.record.event.data.status'),sequence) WHERE kind='context/scope'",
    ),
    (
        "timeline_events_source_positions",
        "CREATE INDEX timeline_events_source_positions ON timeline_events(session_id,branch_id,kind,json_extract(body,'$.record.event.data.epoch'),json_extract(body,'$.record.event.data.current.at.branch'),json_extract(body,'$.record.event.data.current.at.sequence'),sequence) WHERE kind='context-usage/recovered'",
    ),
    (
        "timeline_events_context",
        "CREATE INDEX timeline_events_context ON timeline_events(session_id, branch_id, sequence) WHERE context_render = 1 OR context_state = 1",
    ),
    (
        "timeline_events_positions",
        "CREATE INDEX timeline_events_positions ON timeline_events(session_id, branch_id, kind, sequence) WHERE kind IN ('turn/start', 'context/compaction-start', 'context/compaction')",
    ),
    (
        "timeline_tool_use_starts",
        "CREATE INDEX timeline_tool_use_starts ON timeline_events(session_id, json_extract(body, '$.record.event.data.request_id'), json_extract(body, '$.record.event.data.call_id')) WHERE branch_id = 'main' AND kind = 'step/tool-use-start'",
    ),
    (
        "session_files",
        "CREATE TABLE session_files (file_id TEXT NOT NULL PRIMARY KEY, node TEXT, writer TEXT)",
    ),
    (
        "session_file_owners",
        "CREATE TABLE session_file_owners (session_id TEXT NOT NULL REFERENCES agent_sessions(session_id), file_id TEXT NOT NULL REFERENCES session_files(file_id), PRIMARY KEY (session_id, file_id))",
    ),
    (
        "session_file_owners_by_file",
        "CREATE INDEX session_file_owners_by_file ON session_file_owners(file_id)",
    ),
    (
        "session_grants",
        "CREATE TABLE session_grants (session_id TEXT NOT NULL REFERENCES agent_sessions(session_id), path TEXT NOT NULL, kind TEXT NOT NULL CHECK (kind IN ('file', 'dir')), mode TEXT NOT NULL CHECK (mode IN ('read', 'write')), PRIMARY KEY (session_id, path))",
    ),
    (
        "session_output_owners",
        "CREATE TABLE session_output_owners (session_id TEXT NOT NULL REFERENCES agent_sessions(session_id), path TEXT NOT NULL, PRIMARY KEY (session_id, path))",
    ),
    (
        "session_output_owners_by_path",
        "CREATE INDEX session_output_owners_by_path ON session_output_owners(path)",
    ),
    (
        "worktree_directories",
        "CREATE TABLE worktree_directories (repository TEXT NOT NULL, root TEXT NOT NULL, last_used_at_ms INTEGER, PRIMARY KEY (repository, root))",
    ),
    (
        "session_worktrees",
        "CREATE TABLE session_worktrees (session_id TEXT NOT NULL REFERENCES agent_sessions(session_id), repository TEXT NOT NULL, root TEXT NOT NULL, subtree TEXT NOT NULL, source_cwd TEXT, PRIMARY KEY (session_id, repository, root), FOREIGN KEY (repository, root) REFERENCES worktree_directories(repository, root))",
    ),
    (
        "session_worktrees_by_directory",
        "CREATE INDEX session_worktrees_by_directory ON session_worktrees(repository, root, session_id)",
    ),
    (
        "session_worktrees_origins",
        "CREATE INDEX session_worktrees_origins ON session_worktrees(session_id, repository, root) WHERE source_cwd IS NOT NULL",
    ),
    (
        "session_metadata",
        "CREATE TABLE session_metadata (session_id TEXT NOT NULL PRIMARY KEY REFERENCES agent_sessions(session_id), revision INTEGER NOT NULL CHECK (revision > 0), title TEXT, title_source TEXT CHECK (title_source IN ('auto', 'manual')), CHECK ((title IS NULL) = (title_source IS NULL)))",
    ),
    (
        "session_catalog",
        "CREATE TABLE session_catalog (session_id TEXT NOT NULL PRIMARY KEY REFERENCES agent_sessions(session_id), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= 0), preview TEXT, cwd TEXT NOT NULL)",
    ),
    (
        "session_catalog_by_activity",
        "CREATE INDEX session_catalog_by_activity ON session_catalog(updated_at_ms DESC, session_id)",
    ),
    (
        "session_catalog_with_preview",
        "CREATE INDEX session_catalog_with_preview ON session_catalog(updated_at_ms DESC, session_id) WHERE preview IS NOT NULL",
    ),
    (
        "session_catalog_by_workspace",
        "CREATE INDEX session_catalog_by_workspace ON session_catalog(cwd, updated_at_ms DESC, session_id)",
    ),
];
/// The text of a table before v27 adds a column to it; `schema_of` uses it
/// to recognize a store older than v27.
const AGENT_SESSIONS_BEFORE_V27: &str = "CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0))";
const AGENTS_BEFORE_V27: &str = "CREATE TABLE agents(agent_id TEXT PRIMARY KEY, profile TEXT NOT NULL, is_default INTEGER NOT NULL CHECK(is_default IN (0, 1)))";
const SESSION_OWNERS_BEFORE_V38: &str = "CREATE TABLE session_owners(session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id), agent_id TEXT NOT NULL REFERENCES agents(agent_id), protocol_version INTEGER NOT NULL CHECK(protocol_version IN (1, 2, 3)))";
const V38_SESSION_OWNERS: &str = "DROP INDEX session_owners_by_agent;\nALTER TABLE session_owners RENAME TO session_owners_v37;\nCREATE TABLE session_owners(session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id), agent_id TEXT NOT NULL REFERENCES agents(agent_id), protocol_version INTEGER NOT NULL CHECK(protocol_version IN (1, 2, 3, 4)));\nINSERT INTO session_owners SELECT session_id, agent_id, protocol_version FROM session_owners_v37;\nDROP TABLE session_owners_v37;\nCREATE INDEX session_owners_by_agent ON session_owners(agent_id, protocol_version, session_id);";
/// The text of `agent_sessions` from v27 through v29; `schema_of` uses it to
/// recognize a store older than v30.
const AGENT_SESSIONS_BEFORE_V30: &str = "CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0), leader_session_id TEXT REFERENCES agent_sessions(session_id))";
/// The text of `agent_sessions` from v30 through v41; `schema_of` uses it to
/// recognize a store older than v42.
const AGENT_SESSIONS_BEFORE_V42: &str = "CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0), leader_session_id TEXT REFERENCES agent_sessions(session_id), origin TEXT NOT NULL DEFAULT 'unknown' CHECK (origin IN ('client', 'acp', 'internal', 'unknown')))";
/// v42 rebuilds `agent_sessions` so its `CHECK` accepts `automation`, the
/// origin of a Session a saved configuration launched (#1421). A `CHECK` set
/// cannot be widened in place, so the table is recreated, with the one index
/// `SCHEMA` places on it. Unlike v38's rebuild of `session_owners`, other
/// tables reference `agent_sessions`, and a rename rewrites those references
/// unless the connection runs with `legacy_alter_table` on and foreign keys
/// off; the startup transaction does both. Creating the table under its final
/// name, rather than renaming it in, keeps its statement free of the quotes a
/// rename adds.
const V42_AGENT_SESSIONS: &str = "DROP INDEX agent_sessions_by_leader;
PRAGMA legacy_alter_table=ON;
ALTER TABLE agent_sessions RENAME TO agent_sessions_v41;
CREATE TABLE agent_sessions (session_id TEXT NOT NULL PRIMARY KEY, config TEXT NOT NULL, created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0), leader_session_id TEXT REFERENCES agent_sessions(session_id), origin TEXT NOT NULL DEFAULT 'unknown' CHECK (origin IN ('client', 'acp', 'internal', 'unknown', 'automation')));
INSERT INTO agent_sessions SELECT session_id, config, created_at_ms, leader_session_id, origin FROM agent_sessions_v41;
DROP TABLE agent_sessions_v41;
CREATE INDEX agent_sessions_by_leader ON agent_sessions(leader_session_id);
PRAGMA legacy_alter_table=OFF;";
/// The text of `timeline_events` before v31 adds the two reading switches.
const TIMELINE_EVENTS_BEFORE_V31: &str = "CREATE TABLE timeline_events (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK (sequence > 0), last_sequence INTEGER NOT NULL CHECK (last_sequence >= sequence), kind TEXT NOT NULL, body TEXT NOT NULL, event_id TEXT, PRIMARY KEY (session_id, branch_id, sequence), FOREIGN KEY (session_id, branch_id) REFERENCES timeline_branches(session_id, branch_id))";
/// v27 adds a column to two tables, which `SCHEMA` cannot express as a new
/// entry: the upgrade alters them before it creates the indexes on them.
const V27_COLUMNS: &str = "ALTER TABLE agent_sessions ADD COLUMN leader_session_id TEXT REFERENCES agent_sessions(session_id);
ALTER TABLE agents ADD COLUMN owner_session_id TEXT REFERENCES agent_sessions(session_id);";
/// v30 adds one column to `agent_sessions` and backfills the rows whose leader
/// link already records an internal Session. The `ALTER` text must reproduce
/// `SCHEMA`'s column definition exactly: the startup gate compares the stored
/// statement character by character.
const V30_COLUMNS: &str = "ALTER TABLE agent_sessions ADD COLUMN origin TEXT NOT NULL DEFAULT 'unknown' CHECK (origin IN ('client', 'acp', 'internal', 'unknown'));
UPDATE agent_sessions SET origin='internal' WHERE leader_session_id IS NOT NULL;";
/// v31 adds the two reading switches; the upgrade alters the table before it
/// creates the partial indexes on them.
const V31_COLUMNS: &str =
    "ALTER TABLE timeline_events ADD COLUMN context_render INTEGER NOT NULL DEFAULT 0;
ALTER TABLE timeline_events ADD COLUMN context_state INTEGER NOT NULL DEFAULT 0;";
/// The text of `worktree_directories` before v45 adds the last-used time;
/// `schema_of` uses it to recognize a store older than v45.
const WORKTREE_DIRECTORIES_BEFORE_V45: &str = "CREATE TABLE worktree_directories (repository TEXT NOT NULL, root TEXT NOT NULL, PRIMARY KEY (repository, root))";
/// v45 adds the directory's last-used time, written by the association's
/// write and removal: an upgrade cannot fill the rows it never recorded, so
/// the column is nullable and a `NULL` time is unknown.
const V45_COLUMNS: &str = "ALTER TABLE worktree_directories ADD COLUMN last_used_at_ms INTEGER";
/// The text of `session_worktrees` before v55 records the source workspace;
/// `schema_of` uses it to recognize a store older than v55.
const SESSION_WORKTREES_BEFORE_V55: &str = "CREATE TABLE session_worktrees (session_id TEXT NOT NULL REFERENCES agent_sessions(session_id), repository TEXT NOT NULL, root TEXT NOT NULL, subtree TEXT NOT NULL, PRIMARY KEY (session_id, repository, root), FOREIGN KEY (repository, root) REFERENCES worktree_directories(repository, root))";
/// v55 adds the canonical source workspace a managed creation started from.
/// Only creation writes it; an upgrade cannot recover it for the rows it never
/// recorded, so the column is nullable and `NULL` means no recorded source.
const V55_COLUMNS: &str = "ALTER TABLE session_worktrees ADD COLUMN source_cwd TEXT";
/// The one-way upgrade steps, oldest first: the format a step starts from
/// and the `SCHEMA` entries it adds, which are created in `SCHEMA` order,
/// tables before their indexes. An upgrade also replaces the marker table.
const UPGRADES: [(u32, &[&str]); 45] = [
    (
        13,
        &[
            "session_files",
            "session_file_owners",
            "session_file_owners_by_file",
        ],
    ),
    (15, &["session_metadata"]),
    // #193: request messages as lists of `node` content rows; the marker
    // only.
    (16, &[]),
    // #2: extension event rows, which a v17 daemon cannot decode; the
    // marker only.
    (17, &[]),
    // #364: Session configurations and Agent profiles without a mount list
    // omit `tools`, which a v18 daemon cannot decode; the marker only.
    (18, &[]),
    (19, &[]),
    // #527: a tool result's `effects` and a completed compaction's
    // `digest_entries`, which a v20 daemon cannot decode; the marker only.
    (20, &[]),
    // #580: typeless tool schemas, unreadable by v21.
    (21, &[]),
    (
        22,
        &[
            "session_catalog",
            "session_catalog_by_activity",
            "session_catalog_with_preview",
        ],
    ),
    // #555: a configuration's `system_source`, which a v23 daemon cannot
    // decode; the marker only.
    (23, &[]),
    (24, &[]),
    // #522: model limits that only a declaration writes, which a v25
    // daemon cannot decode; the marker only, and the Provider-owned
    // rewriter runs at this step.
    (25, &[]),
    // #593: a delegation's owner and a member Session's leader.
    (26, &["agents_by_owner", "agent_sessions_by_leader"]),
    (27, &["session_grants"]),
    // ADR 013: output ownership, copied by a fork and read by the
    // `session-owned` fact.
    (
        28,
        &["session_output_owners", "session_output_owners_by_path"],
    ),
    // #557: a Session's creation origin; the column only, and the step fills
    // in the rows whose leader link already records one.
    (29, &[]),
    // #708: the two reading switches on timeline events; v32 keeps the
    // switch columns and the position index, and replaces the two
    // reading-switch indexes with one.
    (30, &["timeline_events_positions"]),
    // #605: one partial index over both reading switches replaces the two.
    (31, &["timeline_events_context"]),
    (
        32,
        &[
            "worktree_directories",
            "session_worktrees",
            "session_worktrees_by_directory",
        ],
    ),
    // #1099: a Session's activity time is the newest activity event on
    // `main`, and the step recomputes the derived `session_catalog`
    // column; the marker only.
    (33, &[]),
    (34, &["timeline_input_submissions"]),
    (
        35,
        &[
            "timeline_events_requests",
            "timeline_events_inputs",
            "timeline_events_users",
            "timeline_text",
            "timeline_text_partition",
            "timeline_text_fts",
            "timeline_text_delete",
            "timeline_text_tails",
        ],
    ),
    (
        36,
        &[
            "timeline_member_nodes",
            "timeline_member_roots",
            "timeline_member_origins",
            "timeline_member_terminals",
        ],
    ),
    (37, &[]),
    (38, &["timeline_array_elements"]),
    (
        39,
        &[
            "timeline_output_ids",
            "timeline_output_ids_by_position",
            "timeline_events_turns",
            "timeline_events_scopes",
            "timeline_events_source_positions",
        ],
    ),
    (40, &[]),
    (41, &[]),
    // #1413: checked withdrawal candidates, unreadable by v42.
    (42, &[]),
    // v44: one optional field on one event kind (`prompt/changed` names its
    // delivery inputs); the marker only. A daemon from before this format does
    // not decode stored events at startup, so it would accept a store holding
    // the field and fail on the first `prompt/changed` it decodes; the marker
    // makes it refuse the store at open instead.
    (43, &[]),
    // #1451: the managed worktree's last-used time; the column only, and a
    // store this daemon rewrites keeps `NULL` for rows it never recorded.
    (44, &[]),
    // #1477: one optional field on one event (`model/usage` counts its
    // reasoning tokens); the marker only. `Usage` denies unknown fields and
    // startup does not decode stored events, so a daemon from before this
    // format would accept a store holding the field and fail on the first
    // `model/usage` it decodes; the marker makes it refuse the store at open
    // instead.
    (45, &[]),
    (46, &["timeline_events_branch_interrupts"]),
    // #1496: task titles in strict exec/started and collaboration/request payloads.
    (47, &[]),
    (48, &[]),
    (49, &[]),
    (
        50,
        &[
            "provider_query_records",
            "provider_query_records_by_state",
            "provider_query_records_by_kind",
            "provider_bundle",
            "provider_catalog_revision",
            "provider_models",
            "provider_models_by_model",
        ],
    ),
    (
        51,
        &[
            "provider_model_state",
            "provider_sources",
            "provider_bases",
            "provider_names",
            "provider_name_keys",
            "provider_models_by_position",
        ],
    ),
    // #427: the `branch/default` event kind and the `BranchSource` variant a
    // line the user opened records, which a v52 daemon cannot decode; the
    // marker only. Startup decodes no stored event, so without this a v52
    // daemon would accept the store and fail on the first row of either.
    (52, &[]),
    // #2235 PR 1b: the `auto_compact_window_explicit` startup marker a
    // `context/configured` event carries for an explicit `--autocompact
    // auto`, which a v53 daemon cannot decode; the marker only. The same
    // field enters `agent_sessions.config` and the strict `context/prepare`
    // and `model/call` records, so without this a v53 daemon accepts the
    // store and fails on the first decode of either.
    (53, &[]),
    // #1956: the source workspace a managed worktree creation started from.
    // Only creation records it; a store from before this format keeps `NULL`
    // because the source cannot be recovered, and the index covers the rows
    // that recorded one.
    (54, &["session_worktrees_origins"]),
    // #2245: the workspace aggregate reads one workspace's catalog rows at a
    // time; the index only, no row is rewritten.
    (55, &["session_catalog_by_workspace"]),
    // #2417: durable idempotency keys for sessions.launch.
    (56, &["session_launch_keys"]),
    // #2446: persisted iOS execution policy and input deletion reason.
    (57, &[]),
    // #2446: the authorized configuration on a protected input handoff.
    (58, &[]),
];

fn format_table(version: u32) -> String {
    format!(
        "CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY CHECK (version = {version}))"
    )
}
/// The exact schema of a format this daemon opens or upgrades: `SCHEMA`
/// without later additions, with its marker and the index removed after v24.
fn schema_of(version: u32) -> Vec<(&'static str, String)> {
    SCHEMA
        .iter()
        .chain(PROVIDER_V51.iter().filter(|(name, _)| {
            version == 51 && !SCHEMA.iter().any(|(current, _)| current == name)
        }))
        .chain(super::text::SCHEMA)
        .chain(super::members::SCHEMA)
        .chain(super::arrays::SCHEMA)
        .chain(super::identities::SCHEMA)
        .copied()
        .chain(
            LEGACY_INDEXES
                .iter()
                .filter(|(_, _, from, through)| *from <= version && version <= *through)
                .map(|&(name, sql, _, _)| (name, sql)),
        )
        .filter(|(name, _)| {
            !UPGRADES
                .iter()
                .any(|(from, added)| *from >= version && added.contains(name))
        })
        .map(|(name, sql)| {
            let sql = match name {
                "agent_store_format" => format_table(version),
                "agent_sessions" if version < 27 => AGENT_SESSIONS_BEFORE_V27.to_owned(),
                "agent_sessions" if version < 30 => AGENT_SESSIONS_BEFORE_V30.to_owned(),
                "agent_sessions" if version < 42 => AGENT_SESSIONS_BEFORE_V42.to_owned(),
                "worktree_directories" if version < 45 => {
                    WORKTREE_DIRECTORIES_BEFORE_V45.to_owned()
                }
                "session_worktrees" if version < 55 => SESSION_WORKTREES_BEFORE_V55.to_owned(),
                "session_owners" if version < 41 => SESSION_OWNERS_BEFORE_V38.to_owned(),
                "agents" if version < 27 => AGENTS_BEFORE_V27.to_owned(),
                "timeline_events" if version < 31 => TIMELINE_EVENTS_BEFORE_V31.to_owned(),
                "timeline_events_requests" | "timeline_events_inputs" | "timeline_events_users"
                    if version < 38 =>
                {
                    sql.split(" WHERE ")
                        .next()
                        .expect("index definition")
                        .to_owned()
                }
                _ if version == 51 && name.starts_with("provider_") => PROVIDER_V51
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map_or(sql, |(_, sql)| *sql)
                    .to_owned(),
                _ => sql.to_owned(),
            };
            (name, sql)
        })
        .collect()
}

fn main_schema(version: u32) -> Vec<(&'static str, String)> {
    schema_of(36)
        .into_iter()
        .map(|(name, sql)| {
            let sql = match name {
                "agent_store_format" => format_table(version),
                "session_owners" if version == 38 => SCHEMA
                    .iter()
                    .find(|(name, _)| *name == "session_owners")
                    .expect("owner schema")
                    .1
                    .to_owned(),
                _ => sql,
            };
            (name, sql)
        })
        .collect()
}

fn resume_schema(version: u32) -> Vec<(&'static str, String)> {
    schema_of(44)
        .into_iter()
        .chain(
            SCHEMA
                .iter()
                .filter(|(name, _)| *name == "timeline_events_branch_interrupts")
                .map(|(name, sql)| (*name, (*sql).to_owned())),
        )
        .map(|(name, sql)| {
            let sql = match name {
                "agent_store_format" => format_table(version),
                "agent_sessions" if version == 42 => AGENT_SESSIONS_BEFORE_V42.to_owned(),
                _ => sql,
            };
            (name, sql)
        })
        .collect()
}

/// Whether `actual`, sorted by name, is exactly `expected`.
fn same_schema(actual: &[(String, String)], mut expected: Vec<(&str, String)>) -> bool {
    expected.sort_unstable();
    actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|((name, sql), (expected_name, expected_sql))| {
                name == expected_name && *sql == expected_sql
            })
}
/// The read indexes the daemon creates at open: the latest-turn window's
/// ([session-history-window §5.1](../../../../docs/design/appserver/session-history-window.md#51-the-derived-index)),
/// the policy window's turn starts, the event query's by kind, which carries
/// the event id so a kind read needs no table body for it (ADR 019 D4), the
/// case-insensitive Session id lookup the creation collision checks run, and
/// the stored ids outside the newly admitted alphabet, which the
/// output-directory conflict lookup reads (#2204). They carry no data and no
/// decode rule, so they are not part of the format: `schema` and the format
/// gate ignore them, and every open recreates them.
const DERIVED_INDEXES: &[(&str, &str)] = &[
    (
        "timeline_history_anchors",
        "CREATE INDEX IF NOT EXISTS timeline_history_anchors ON timeline_events(session_id, branch_id, kind, sequence) WHERE kind IN ('turn/start', 'input/message')",
    ),
    (
        "timeline_events_by_kind",
        "CREATE INDEX IF NOT EXISTS timeline_events_by_kind ON timeline_events(session_id, branch_id, kind, sequence, event_id)",
    ),
    (
        "timeline_policy_turns",
        "CREATE INDEX IF NOT EXISTS timeline_policy_turns ON timeline_events(session_id, branch_id, kind, sequence, event_id) WHERE kind = 'turn/start'",
    ),
    (
        "agent_sessions_session_id_nocase",
        "CREATE INDEX IF NOT EXISTS agent_sessions_session_id_nocase ON agent_sessions(session_id COLLATE NOCASE)",
    ),
    (
        "agent_sessions_session_id_non_ascii_word",
        "CREATE INDEX IF NOT EXISTS agent_sessions_session_id_non_ascii_word ON agent_sessions(session_id) WHERE session_id GLOB '*[^0-9A-Za-z_-]*'",
    ),
];
/// The schema objects of `connection`'s database that belong to the format,
/// sorted by name.
fn schema(connection: &Connection) -> Result<Vec<(String, String)>> {
    let derived = DERIVED_INDEXES
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>();
    let placeholders = vec!["?"; derived.len()].join(",");
    let mut query = connection
        .prepare(&format!(
            "SELECT name, sql FROM sqlite_master \
             WHERE name NOT LIKE 'sqlite_%' AND name NOT IN ({placeholders})
               AND name NOT IN (SELECT name FROM pragma_table_list WHERE type='shadow' AND name LIKE 'timeline_text_fts_%') ORDER BY name"
        ))
        .map_err(storage)?;
    let objects = query
        .query_map(rusqlite::params_from_iter(derived), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(storage)?;
    Ok(objects
        .into_iter()
        .filter(|(name, _): &(String, String)| {
            !DERIVED_INDEXES.iter().any(|(derived, _)| derived == name)
        })
        .collect())
}
/// The format whose exact schema `actual` is: the current format, or one an
/// upgrade step starts from.
fn known_format(actual: &[(String, String)], marker: Option<i64>) -> Option<u32> {
    let matches = |version: u32| same_schema(actual, schema_of(version));
    // A marker-only step shares the schema of the step before it (v42 and
    // v43 differ only in the event encoding). The marker decides the version
    // the schema cannot.
    if let Some(marker) = marker
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value <= FORMAT)
        && matches(marker)
    {
        return Some(marker);
    }
    std::iter::once(FORMAT)
        .chain(UPGRADES.iter().map(|(from, _)| *from))
        .find(|version| matches(*version))
        .or_else(|| {
            [42, 43, 44]
                .into_iter()
                .find(|version| same_schema(actual, resume_schema(*version)))
        })
        .or_else(|| {
            [37, 38]
                .into_iter()
                .find(|version| same_schema(actual, main_schema(*version)))
        })
}
/// The rows of the format marker table.
fn markers(connection: &Connection) -> Result<Vec<i64>> {
    connection
        .prepare("SELECT version FROM agent_store_format")
        .map_err(storage)?
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(storage)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(storage)
}

pub(super) fn storage(error: impl std::fmt::Display + 'static) -> AgentError {
    let sqlite = (&error as &dyn std::any::Any).downcast_ref::<rusqlite::Error>();
    match sqlite.and_then(rusqlite::Error::sqlite_error_code) {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            AgentError::StorageBusy(error.to_string())
        }
        _ => AgentError::Storage(error.to_string()),
    }
}

/// The rows `PRAGMA foreign_key_check` reports, counted by `(table, parent)`.
/// It returns one row per offending row, so the count needs no ordering and no
/// second pass: the reference counts are what an upgrade compares.
fn violations(connection: &Connection) -> Result<BTreeMap<(String, String), i64>> {
    let mut counts = BTreeMap::new();
    let mut check = connection
        .prepare("SELECT * FROM pragma_foreign_key_check")
        .map_err(storage)?;
    let mut rows = check.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let table: String = row.get(0).map_err(storage)?;
        let parent: String = row.get(2).map_err(storage)?;
        *counts.entry((table, parent)).or_insert(0) += 1;
    }
    Ok(counts)
}

/// The first `(table, parent)` pair an upgrade left with more violations than
/// it found, with both counts. A pair that is unchanged or smaller is a state
/// the store already documented, which a retry converges.
fn grew(
    after: BTreeMap<(String, String), i64>,
    before: &BTreeMap<(String, String), i64>,
) -> Option<(String, String, i64, i64)> {
    after.into_iter().find_map(|(pair, count)| {
        let found = before.get(&pair).copied().unwrap_or(0);
        (count > found).then_some((pair.0, pair.1, found, count))
    })
}

/// The store upgrade a running daemon reports beside the store, when the note
/// there is that kind: the process to wait for and the formats it moves
/// between.
struct UpgradeNote {
    pid: u32,
    from: u32,
    to: u32,
}

enum StartupFailure {
    Newer {
        marker: i64,
    },
    Mismatched {
        schema: u32,
        marker: Option<i64>,
    },
    Unrecognized {
        marker: Option<i64>,
    },
    TooOld {
        marker: i64,
    },
    /// Another process holds the store's admission lease.
    Owned {
        upgrade: Option<UpgradeNote>,
    },
}
impl StartupFailure {
    /// The note a CLI-started daemon leaves for its client; the first line
    /// binds it to the process that wrote it.
    fn note(&self, path: &std::path::Path) -> String {
        let path = path.display();
        let body = match self {
            Self::Newer { marker } => format!(
                "Cannot open native store {path}.\n  Store format: v{marker}\n  Daemon format: v{FORMAT}\n  This daemon cannot read the store. Existing data was preserved.\n  Run a build supporting v{marker}, or use --home PATH for a separate environment."
            ),
            Self::Mismatched { schema, marker } => {
                let store = match marker {
                    Some(marker) => format!("v{marker} (schema is v{schema})"),
                    None => format!("v{schema} (format marker is missing or ambiguous)"),
                };
                format!(
                    "Cannot open native store {path}.\n  Store format: {store}\n  Daemon format: v{FORMAT}\n  The store's format marker and schema disagree. Existing data was preserved.\n  Use the build that wrote this store, or use --home PATH for a separate environment."
                )
            }
            Self::Unrecognized { marker } => {
                let store = match marker {
                    Some(marker) => format!("v{marker} (unrecognized schema)"),
                    None => "unrecognized".to_owned(),
                };
                format!(
                    "Cannot open native store {path}.\n  Store format: {store}\n  Daemon format: v{FORMAT}\n  The store is not a format this daemon recognizes. Existing data was preserved.\n  Use the build that wrote this store, or use --home PATH for a separate environment."
                )
            }
            Self::TooOld { marker } => format!(
                "Cannot open native store {path}.\n  Store format: v{marker} (no longer read by this daemon)\n  Daemon format: v{FORMAT}\n  This daemon cannot read the store. Existing data was preserved.\n  Use a build that reads v{marker}, or use --home PATH for a separate environment."
            ),
            Self::Owned {
                upgrade: Some(upgrade),
            } => format!(
                "Cannot open native store {path}.\n  Another dimcode-server (pid {}) is upgrading it from format v{} to v{}.\n  The store stays with that process until the upgrade finishes; wait for it, then run the command again.",
                upgrade.pid, upgrade.from, upgrade.to
            ),
            Self::Owned { upgrade: None } => format!(
                "Cannot open native store {path}.\n  Another dimcode-server is using the store.\n  Wait for it to finish, then run the command again."
            ),
        };
        let mut note = format!(
            "dimcode-startup-failure v1 pid={}\n{body}",
            std::process::id()
        );
        if let Self::Newer { marker } = self {
            use std::fmt::Write as _;
            let _ = write!(note, "\nstore-newer found={marker} supported={FORMAT}");
        }
        note
    }
}

fn startup_note_path(path: &std::path::Path) -> PathBuf {
    let mut note = path.as_os_str().to_os_string();
    note.push(".startup");
    PathBuf::from(note)
}

fn single_marker(markers: &[i64]) -> Option<i64> {
    (markers.len() == 1).then(|| markers[0])
}

/// The note's body is written beside it and renamed over it, so a reader sees
/// one complete note, or none while Windows replaces it. Best effort: the
/// caller's error does not depend on it.
fn write_note(target: &Path, note: &str) {
    let temp = target.with_file_name(format!(
        "{}.{}.tmp",
        target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("dimcode.sqlite.startup"),
        uuid::Uuid::new_v4()
    ));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = options.open(&temp).and_then(|mut file| {
        file.write_all(note.as_bytes())?;
        drop(file);
        // Unix replaces the target in the rename itself, so a reader never
        // sees the note missing. Windows removes it first, as this writer
        // always has, so the replace does not depend on how another process
        // opened the note.
        #[cfg(windows)]
        let _ = std::fs::remove_file(target);
        std::fs::rename(&temp, target)
    });
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
}

/// Best effort: the rejection and its error text do not depend on the note.
fn write_startup_failure(path: &std::path::Path, failure: StartupFailure) {
    write_note(&startup_note_path(path), &failure.note(path));
}

/// The stage of a store format upgrade a progress note reports, so a waiting
/// client shows what is running and not only that something is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum UpgradeStage {
    /// Converting retained inline images into Session files.
    Images,
    /// Deriving the text index of the rows the conversion rewrote.
    Index,
    /// Checking the upgraded store's references and committing.
    Verify,
}
impl UpgradeStage {
    fn as_str(self) -> &'static str {
        match self {
            Self::Images => "images",
            Self::Index => "index",
            Self::Verify => "verify",
        }
    }
}

/// The note a running store upgrade leaves for the CLI waiting on its daemon:
/// the phase, the formats, a counter that rises with each rewrite, and the
/// stage the upgrade is in. The first line binds it to the process that wrote
/// it, like the failure note.
fn write_startup_progress(
    path: &std::path::Path,
    from: u32,
    to: u32,
    counter: u64,
    stage: UpgradeStage,
) {
    write_note(
        &startup_note_path(path),
        &format!(
            "dimcode-startup-progress v1 pid={}\nstore-upgrade from={from} to={to} progress={counter} stage={}\n",
            std::process::id(),
            stage.as_str()
        ),
    );
}

/// Reports a normal daemon assembly to the CLI waiting on it. From the store's
/// opening until the listeners open, the App Server owns the startup note and
/// rewrites this body whenever the opening records progress; the store removes
/// its own upgrade note before [`Self::store_opened`], so the two writers never
/// share the note.
pub(crate) struct AssemblyProgress {
    note: PathBuf,
    /// The runtime that owns the trailing writes; the progress handler is
    /// synchronous and runs in it.
    handle: tokio::runtime::Handle,
    state: Mutex<AssemblyNote>,
}

struct AssemblyNote {
    opened: bool,
    finished: bool,
    counter: u64,
    /// The counter the note carries, which is at most `counter`.
    written: u64,
    last_write: Option<Instant>,
    /// A trailing write waits for the interval to end.
    trailing: bool,
}

/// At most one assembly note per this interval, plus the first one at once.
const ASSEMBLY_REPORT_INTERVAL: Duration = Duration::from_millis(500);

/// The coalescing interval an assembly note observes. Feature `testing` only.
#[cfg(feature = "testing")]
pub fn assembly_report_interval() -> Duration {
    ASSEMBLY_REPORT_INTERVAL
}

impl AssemblyProgress {
    pub(crate) fn new(database: &Path, handle: tokio::runtime::Handle) -> Self {
        Self {
            note: startup_note_path(database),
            handle,
            state: Mutex::new(AssemblyNote {
                opened: false,
                finished: false,
                counter: 0,
                written: 0,
                last_write: None,
                trailing: false,
            }),
        }
    }

    /// The store is open: progress recorded from now on is the assembly's.
    pub(crate) fn store_opened(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .opened = true;
    }

    /// Records one progress. The first note after the store opens writes at
    /// once; a later one writes at once only when the interval has passed, and
    /// otherwise schedules one write for when it does, so the note is never
    /// more than one interval behind the recorded progress. Best effort, like
    /// the store's own progress note.
    pub(crate) fn progress(self: &Arc<Self>) {
        let now = Instant::now();
        // Held across the write so `finish` cannot remove the note between
        // deciding to write and writing it, and only one write runs at a time.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.opened || state.finished {
            return;
        }
        state.counter += 1;
        let due = state
            .last_write
            .is_none_or(|last| now.duration_since(last) >= ASSEMBLY_REPORT_INTERVAL);
        if due {
            state.written = state.counter;
            state.last_write = Some(now);
            write_assembly_note(&self.note, state.written);
        } else if !state.trailing {
            state.trailing = true;
            let wake =
                state.last_write.expect("not due only after a write") + ASSEMBLY_REPORT_INTERVAL;
            let this = self.clone();
            self.handle
                .spawn(async move { this.trailing_write(wake).await });
        }
    }

    /// Writes the counter recorded after the last note once the interval ends,
    /// and never after [`Self::finish`] or [`Self::stop`].
    async fn trailing_write(self: Arc<Self>, mut wake: Instant) {
        loop {
            tokio::time::sleep_until(wake.into()).await;
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !state.opened || state.finished {
                state.trailing = false;
                return;
            }
            let Some(last) = state.last_write else {
                state.trailing = false;
                return;
            };
            let due = last + ASSEMBLY_REPORT_INTERVAL;
            if Instant::now() < due {
                // An immediate write moved the interval forward.
                wake = due;
                drop(state);
                continue;
            }
            if state.counter > state.written {
                state.written = state.counter;
                state.last_write = Some(Instant::now());
                write_assembly_note(&self.note, state.written);
            }
            state.trailing = false;
            return;
        }
    }

    /// Stops writing and removes the note when the listeners open.
    pub(crate) fn finish(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.finished = true;
        let _ = std::fs::remove_file(&self.note);
    }

    /// Stops writing without removing the note. A client waiting on this pid
    /// keeps waiting while the failing process is alive, instead of spawning
    /// a daemon that would find the store owned. Once the process exits, the
    /// pid is dead and the note is stale; the next start's store removes it.
    pub(crate) fn stop(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .finished = true;
    }
}

fn write_assembly_note(path: &Path, counter: u64) {
    write_note(
        path,
        &format!(
            "dimcode-startup-progress v1 pid={}\nassembly progress={counter}\n",
            std::process::id()
        ),
    );
}

/// The text of a note written as this program writes it: a regular file of a
/// bounded size, owned by the current user and private on Unix, like the CLI
/// reads it (`crates/dim-cli/src/client.rs`).
fn read_note(path: &std::path::Path) -> Option<String> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() > 16 * 1024 {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o077 != 0 || metadata.uid() != unsafe { libc::geteuid() } {
            return None;
        }
    }
    String::from_utf8(std::fs::read(path).ok()?).ok()
}

/// The upgrade a running daemon reports beside `path`, when the note there is
/// a progress note: the process that owns the store and the formats it moves
/// between. That note is the only channel that names a live owner (#1335); a
/// body that does not parse is no note.
fn upgrade_note(path: &std::path::Path) -> Option<UpgradeNote> {
    let text = read_note(&startup_note_path(path))?;
    let (header, body) = text.split_once('\n')?;
    let pid = header
        .strip_prefix("dimcode-startup-progress v1 pid=")?
        .parse()
        .ok()?;
    let mut fields = body.lines().next()?.split_whitespace();
    if fields.next()? != "store-upgrade" {
        return None;
    }
    let (mut from, mut to) = (None, None);
    for field in fields {
        let (name, value) = field.split_once('=')?;
        match name {
            "from" => from = Some(value.parse().ok()?),
            "to" => to = Some(value.parse().ok()?),
            // `progress` and any field a later kind adds do not matter here.
            _ => {}
        }
    }
    Some(UpgradeNote {
        pid,
        from: from?,
        to: to?,
    })
}

/// How often the SQLite progress handler reports a running store upgrade: it
/// renews the opening's inactivity interval and rewrites the note. Each
/// upgrade step reports again as it finishes, so a step made of short
/// statements still advances.
const UPGRADE_REPORT_INTERVAL: Duration = Duration::from_secs(1);
/// Virtual-machine instructions between progress callbacks.
const UPGRADE_PROGRESS_OPS: std::ffi::c_int = 1000;

/// Reports one store format upgrade while its transaction runs. Only an
/// upgrade registers it: a fresh store and a store at the current format run
/// no progress callback at all.
pub(super) struct UpgradeProgress {
    ctx: Ctx,
    database: PathBuf,
    /// The format this upgrade started from.
    from: u32,
    state: Mutex<UpgradeState>,
}
struct UpgradeState {
    counter: u64,
    last: Option<std::time::Instant>,
    stage: UpgradeStage,
}
impl UpgradeProgress {
    fn new(ctx: &Ctx, database: &Path, from: u32) -> Self {
        Self {
            ctx: ctx.clone(),
            database: database.to_path_buf(),
            from,
            state: Mutex::new(UpgradeState {
                counter: 0,
                last: None,
                stage: UpgradeStage::Images,
            }),
        }
    }
    /// Reports the stage this upgrade entered, at once: a stage boundary is
    /// news even when the last report was a moment ago.
    pub(super) fn enter(&self, stage: UpgradeStage) {
        let changed = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let changed = state.stage != stage;
            state.stage = stage;
            changed
        };
        if changed {
            let _ = self.report(true);
        }
    }
    /// Reports real progress when a second passed since the last report or
    /// when `force`d at a step boundary, and returns the counter it wrote.
    fn report(&self, force: bool) -> Option<u64> {
        let now = std::time::Instant::now();
        let (counter, stage) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !force
                && state
                    .last
                    .is_some_and(|last| now.duration_since(last) < UPGRADE_REPORT_INTERVAL)
            {
                return None;
            }
            state.counter += 1;
            state.last = Some(now);
            (state.counter, state.stage)
        };
        #[cfg(feature = "testing")]
        slow_upgrade_report();
        // Reporting is best effort; the opening's own outcome does not
        // depend on it.
        dim_agent_runtime::opening_advanced(&self.ctx);
        write_startup_progress(&self.database, self.from, FORMAT, counter, stage);
        Some(counter)
    }
}

/// Slows each upgrade progress report by this delay, so a flow test can make
/// an upgrade outlast a short `startup_timeout`. Feature `testing` only.
#[cfg(feature = "testing")]
static UPGRADE_REPORT_DELAY: Mutex<Option<Duration>> = Mutex::new(None);

/// Sets the delay added to every upgrade progress report; `None` clears it.
/// Feature `testing` only.
#[cfg(feature = "testing")]
pub fn set_upgrade_report_delay(delay: Option<Duration>) {
    *UPGRADE_REPORT_DELAY
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = delay;
}

#[cfg(feature = "testing")]
fn slow_upgrade_report() {
    let delay = *UPGRADE_REPORT_DELAY
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(delay) = delay {
        std::thread::sleep(delay);
    }
}

/// Reports that this opening finished `step` when it upgrades a store. The
/// upgrade's own steps are the last ones its report covers on their own: the
/// commit clears the progress callback, and the steps after it run with none.
fn advance(progress: Option<&Arc<UpgradeProgress>>, step: &'static str) {
    let Some(progress) = progress else {
        return;
    };
    let Some(counter) = progress.report(true) else {
        return;
    };
    record_upgrade_step(&progress.database, step, counter);
}

/// The steps after the upgrade's own that reported progress, by database, with
/// the counter each report wrote: a flow test pins that every one of them
/// reports. Feature `testing` only.
#[cfg(feature = "testing")]
static UPGRADE_STEPS: Mutex<Vec<(PathBuf, &'static str, u64)>> = Mutex::new(Vec::new());

#[cfg(feature = "testing")]
fn record_upgrade_step(database: &Path, step: &'static str, counter: u64) {
    UPGRADE_STEPS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((database.to_path_buf(), step, counter));
}

#[cfg(not(feature = "testing"))]
fn record_upgrade_step(_database: &Path, _step: &'static str, _counter: u64) {}

/// Takes the steps that reported progress while the opening upgraded
/// `database`, in order, with the counter each report wrote. Feature `testing`
/// only.
#[cfg(feature = "testing")]
pub fn take_upgrade_steps(database: &Path) -> Vec<(&'static str, u64)> {
    let mut recorded = UPGRADE_STEPS.lock().unwrap_or_else(PoisonError::into_inner);
    let mut steps = Vec::new();
    recorded.retain(|(path, step, counter)| {
        let this = path == database;
        if this {
            steps.push((*step, *counter));
        }
        !this
    });
    steps
}

/// One durable `sessions.launch` idempotency record. `session_id` is absent
/// while a launch owns the reservation but has not committed its Session.
#[derive(Clone)]
pub(crate) struct LaunchKeyInput {
    pub launch_id: String,
    pub fingerprint: String,
    pub policy: String,
    pub worktree: Option<String>,
    pub reserved_at_ms: i64,
}

pub(crate) struct LaunchKeyRecord {
    pub launch_id: String,
    pub fingerprint: String,
    pub session_id: Option<String>,
    pub policy: Option<String>,
    pub worktree: Option<String>,
    pub published: bool,
    pub created_at_ms: i64,
}

#[expect(
    clippy::too_many_arguments,
    reason = "the record carries the creation transaction fields"
)]
pub(super) fn record_launch_key(
    connection: &Connection,
    launch_id: &str,
    fingerprint: &str,
    session_id: &str,
    policy: &str,
    worktree: Option<&str>,
    reserved_at_ms: i64,
    now_ms: i64,
) -> Result<()> {
    let changed = connection
        .execute(
            "INSERT INTO session_launch_keys \
             (launch_id, fingerprint, session_id, policy, worktree, created_at_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT(launch_id) DO UPDATE SET session_id=excluded.session_id, \
             fingerprint=excluded.fingerprint, policy=excluded.policy, worktree=excluded.worktree \
             WHERE session_launch_keys.session_id IS NULL \
             AND session_launch_keys.created_at_ms=?7",
            rusqlite::params![
                launch_id,
                fingerprint,
                session_id,
                policy,
                worktree,
                now_ms,
                reserved_at_ms
            ],
        )
        .map_err(error)?;
    if changed != 1 {
        return Err(AgentError::Reloading("launch creation".into()));
    }
    Ok(())
}

/// The process connection and maintenance admission. Business modules never
/// open a second connection to this database.
pub struct SqliteStorage {
    pub(super) defaults: Mutex<std::collections::BTreeMap<String, String>>,
    pub(super) timeline_memo: Mutex<super::timeline::Memo>,
    pub(super) connection: Mutex<Option<Connection>>,
    pub(super) readers: Readers,
    admission: Mutex<Admission>,
    idle: tokio::sync::Notify,
    pub(super) path: PathBuf,
    pub(super) launch_flights: Arc<Mutex<HashMap<String, u64>>>,
    /// The root Session output directories join under (session files §3.1):
    /// `<database directory>/command-output`, or the root an embedding host
    /// names through [`SqliteStorage::open_with_output_root`] when its
    /// command-output layout differs. The Session-id admission compares a
    /// stored id's resolved output directory against this root (#2204).
    pub(super) output_root: PathBuf,
    upgraded_from: Option<u32>,
    /// What the v50 image conversion measured about its own work, kept for a
    /// flow test that bounds it; feature `testing` only.
    #[cfg(feature = "testing")]
    converted: Option<super::image_upgrade::Converted>,
}
/// The read-only connections that serve reads while the writer keeps its own
/// (#599). Up to four let a catalog scan, a history page and the settings,
/// provider and Session-file reads run together. A reader is opened by the read
/// that needs it, never at open, and idle holds at most one (#1673).
const READ_CONNECTIONS: usize = 4;
pub(super) struct Readers {
    state: Mutex<ReaderState>,
    available: Condvar,
    demand: bool,
}
struct ReaderState {
    idle: Vec<Connection>,
    open: usize,
    running: usize,
}
struct ReaderLease<'a> {
    readers: &'a Readers,
    connection: Option<Connection>,
}
impl Drop for ReaderLease<'_> {
    fn drop(&mut self) {
        let mut state = self
            .readers
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.running -= 1;
        if let Some(connection) = self.connection.take() {
            state.idle.push(connection);
        }
        if state.running == 0 {
            while state.idle.len() > 1 {
                close_reader(state.idle.pop().unwrap());
                state.open -= 1;
            }
        }
        self.readers.available.notify_one();
    }
}
impl Readers {
    /// Readers for the daemon store, created on demand.
    fn demand() -> Self {
        Self {
            state: Mutex::new(ReaderState {
                idle: Vec::new(),
                open: 0,
                running: 0,
            }),
            available: Condvar::new(),
            demand: true,
        }
    }
    /// The read-only export opens one connection that serves its reads.
    fn none() -> Self {
        Self {
            state: Mutex::new(ReaderState {
                idle: Vec::new(),
                open: 0,
                running: 0,
            }),
            available: Condvar::new(),
            demand: false,
        }
    }
    /// Runs `operation` on a reader.
    fn run<T>(
        &self,
        path: &Path,
        operation: impl FnOnce(&mut Connection) -> Result<T>,
    ) -> Result<T> {
        let mut lease = ReaderLease {
            readers: self,
            connection: None,
        };
        lease.connection = Some(self.acquire(path)?);
        operation(
            lease
                .connection
                .as_mut()
                .expect("a reader was acquired above"),
        )
    }
    /// An idle reader, a new one while below `READ_CONNECTIONS`, or a sleeping
    /// wait for one to return.
    fn acquire(&self, path: &Path) -> Result<Connection> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.running += 1;
        loop {
            if let Some(connection) = state.idle.pop() {
                return Ok(connection);
            }
            if state.open < READ_CONNECTIONS {
                state.open += 1;
                drop(state);
                return match reader_connection(path) {
                    Ok(connection) => Ok(connection),
                    Err(error) => {
                        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                        state.open -= 1;
                        Err(error)
                    }
                };
            }
            state = self
                .available
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
    /// Read-only connections currently open. Feature `testing` only.
    #[cfg(feature = "testing")]
    fn live(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.open
    }
}
/// Opens one read-only reader (#599). It sets only the read path's pragmas and
/// the query functions, not the writer's journal, sync or WAL settings.
fn reader_connection(path: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(storage)?;
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(storage)?;
    connection
        .pragma_update(None, "cache_size", -READER_CACHE_KIB)
        .map_err(storage)?;
    functions(&connection)?;
    Ok(connection)
}
fn close_reader(connection: Connection) {
    if let Err((_, failure)) = connection.close() {
        tracing::error!(phase = "reader", %failure, "storage.transaction");
    }
}
/// SQLite's busy handler for the writer and a copy connection (#599): retry
/// once a millisecond for about five seconds, so one lock holder never waits
/// out the other's backoff while the two take turns on the write lock.
fn busy(retries: i32) -> bool {
    if retries >= 5000 {
        return false;
    }
    std::thread::sleep(Duration::from_millis(1));
    true
}
fn functions(connection: &Connection) -> Result<()> {
    connection
        .create_scalar_function(
            "catalog_fold",
            1,
            rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC
                | rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |ctx| {
                Ok(ctx
                    .get::<Option<String>>(0)?
                    .map(|text| text.to_lowercase()))
            },
        )
        .map_err(storage)?;
    super::query::register(connection)
}
struct Admission {
    closed: bool,
    running: usize,
    lease: Option<DatabaseLease>,
}
struct DatabaseLease(File);
impl Drop for DatabaseLease {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}
struct Operation(Arc<SqliteStorage>);
impl Drop for Operation {
    fn drop(&mut self) {
        let mut admission = self.0.admission.lock().unwrap();
        admission.running -= 1;
        if admission.running == 0 {
            self.0.idle.notify_waiters();
        }
    }
}
impl SqliteStorage {
    pub fn open(path: PathBuf) -> Result<Arc<Self>> {
        Self::open_reporting(path, None, None)
    }
    /// Opens the store with the output root its Sessions write under, when
    /// the host's command-output layout is not `<database directory>/command-output`.
    /// The admission boundary compares resolved output directories against
    /// this root (#2204); every write path of the store shares it.
    pub fn open_with_output_root(path: PathBuf, output_root: PathBuf) -> Result<Arc<Self>> {
        Self::open_reporting(path, None, Some(output_root))
    }

    pub(crate) fn launch_flights(&self) -> Arc<Mutex<HashMap<String, u64>>> {
        self.launch_flights.clone()
    }
    /// Opens the store; with `ctx`, a format upgrade reports its progress to
    /// that plugin's opening and keeps the CLI's progress note current.
    pub(crate) fn open_reporting(
        path: PathBuf,
        ctx: Option<&Ctx>,
        output_root: Option<PathBuf>,
    ) -> Result<Arc<Self>> {
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        std::fs::create_dir_all(parent).map_err(storage)?;
        let path = if path.exists() {
            path.canonicalize().map_err(storage)?
        } else {
            parent.canonicalize().map_err(storage)?.join(
                path.file_name()
                    .ok_or_else(|| storage("database path has no file name"))?,
            )
        };
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let admission = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(storage)?;
        admission.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => {
                // The store belongs to a process that is serving it or is
                // starting it; either way this launch cannot have it. Its
                // progress note names the owner while an upgrade runs, and
                // the note is the client's only report of what to wait for
                // (#1335).
                write_startup_failure(
                    &path,
                    StartupFailure::Owned {
                        upgrade: upgrade_note(&path),
                    },
                );
                storage(format!(
                    "another process owns the SQLite database: {}",
                    path.display()
                ))
            }
            std::fs::TryLockError::Error(error) => storage(error),
        })?;
        let admission = DatabaseLease(admission);
        let mut connection = Connection::open(&path).map_err(storage)?;
        functions(&connection)?;
        connection.busy_handler(Some(busy)).map_err(storage)?;
        // The bundled SQLite enables foreign keys on a new connection, and the
        // pragma cannot change inside a transaction. The upgrade step that
        // rebuilds `agent_sessions` (#1421) renames a table other tables
        // reference, and an enforced rename makes SQLite rewrite their stored
        // SQL to the temporary name. The transaction therefore runs unenforced
        // and the commit checks every reference instead.
        connection
            .pragma_update(None, "foreign_keys", false)
            .map_err(storage)?;
        // This opening owns the connection, so dropping it before COMMIT rolls back the transaction.
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(storage)?;
        let actual = schema(&connection)?;
        let unsupported_version = || {
            storage(format!(
                "unsupported Timeline storage format version at {}; the database was preserved. Use a compatible daemon to access it, or choose a new database path for a fresh start.",
                path.display()
            ))
        };
        let mut upgraded_from = None;
        // What the v50 image conversion measured about its own work, which a
        // flow test bounds; feature `testing` only.
        #[cfg(feature = "testing")]
        let mut converted = None;
        // What the store left dangling before any upgrade step ran, by
        // `(table, parent)`; read only on the upgrade path.
        let mut violations_before: BTreeMap<(String, String), i64> = BTreeMap::new();
        // The report an upgrade keeps for every step of the opening; an
        // ordinary open registers none.
        let mut progress: Option<Arc<UpgradeProgress>> = None;
        if actual.is_empty() {
            for (_, sql) in SCHEMA
                .iter()
                .chain(super::text::SCHEMA)
                .chain(super::members::SCHEMA)
                .chain(super::arrays::SCHEMA)
                .chain(super::identities::SCHEMA)
            {
                connection.execute_batch(sql).map_err(storage)?;
            }
            connection
                .execute("INSERT INTO agent_store_format VALUES (?1)", [FORMAT])
                .map_err(storage)?;
        } else if let Some(version) = {
            let markers = markers(&connection).unwrap_or_default();
            known_format(&actual, single_marker(&markers))
        } {
            let markers = markers(&connection).unwrap_or_default();
            if markers != [i64::from(version)] {
                write_startup_failure(
                    &path,
                    StartupFailure::Mismatched {
                        schema: version,
                        marker: single_marker(&markers),
                    },
                );
                return Err(unsupported_version());
            }
            if version != FORMAT {
                connection
                    .execute_batch("DROP TABLE agent_store_format")
                    .map_err(storage)?;
                connection
                    .execute_batch(&format_table(FORMAT))
                    .map_err(storage)?;
                // Only an upgrade registers the report, and it clears it
                // again after the commit: an ordinary open runs no progress
                // callback.
                progress = ctx.map(|ctx| Arc::new(UpgradeProgress::new(ctx, &path, version)));
                if let Some(progress) = &progress {
                    let reports = Arc::clone(progress);
                    connection
                        .progress_handler(
                            UPGRADE_PROGRESS_OPS,
                            Some(move || {
                                let _ = reports.report(false);
                                false
                            }),
                        )
                        .map_err(storage)?;
                    let _ = progress.report(true);
                }
                let resume =
                    matches!(version, 42..=44) && same_schema(&actual, resume_schema(version));
                let upgrade_from = if version >= 37
                    && !actual
                        .iter()
                        .any(|(name, _)| name == "timeline_member_nodes")
                {
                    36
                } else {
                    version
                };
                // What the store already leaves dangling, before any step runs:
                // an interrupted `drop_session` or `copy_fork_rows` is a state
                // the store documents, not damage.
                violations_before = violations(&connection).map_err(storage)?;
                for (from, added) in UPGRADES.iter().filter(|(from, _)| *from >= upgrade_from) {
                    if *from == 49 {
                        let stage = progress.as_deref();
                        #[cfg(feature = "testing")]
                        {
                            converted =
                                Some(super::image_upgrade::upgrade(&connection, &path, stage)?);
                        }
                        #[cfg(not(feature = "testing"))]
                        {
                            super::image_upgrade::upgrade(&connection, &path, stage)?;
                        }
                    }
                    if *from == 26 {
                        connection.execute_batch(V27_COLUMNS).map_err(storage)?;
                    }
                    if *from == 29 {
                        connection.execute_batch(V30_COLUMNS).map_err(storage)?;
                    }
                    if *from == 44
                        && actual.iter().any(|(name, sql)| {
                            name == "worktree_directories" && sql == WORKTREE_DIRECTORIES_BEFORE_V45
                        })
                    {
                        connection.execute_batch(V45_COLUMNS).map_err(storage)?;
                    }
                    if *from == 54
                        && actual.iter().any(|(name, sql)| {
                            name == "session_worktrees" && sql == SESSION_WORKTREES_BEFORE_V55
                        })
                    {
                        connection.execute_batch(V55_COLUMNS).map_err(storage)?;
                    }
                    if *from == 30 {
                        connection.execute_batch(V31_COLUMNS).map_err(storage)?;
                        let keys = |list: &[&str]| {
                            list.iter()
                                .map(|key| format!("'{key}'"))
                                .collect::<Vec<_>>()
                                .join(",")
                        };
                        connection
                            .execute_batch(&format!(
                                "UPDATE timeline_events SET context_render=1 WHERE kind IN ({});",
                                keys(dim_agent_types::CONTEXT_RENDER_KEYS)
                            ))
                            .map_err(storage)?;
                        connection
                            .execute_batch(&format!(
                                "UPDATE timeline_events SET context_state=1 WHERE kind IN ({});",
                                keys(dim_agent_types::CONTEXT_STATE_KEYS)
                            ))
                            .map_err(storage)?;
                    }
                    if *from == 31 && version == 31 {
                        connection.execute_batch(
                            "DROP INDEX timeline_events_render; DROP INDEX timeline_events_state",
                        )
                        .map_err(storage)?;
                    }
                    for (_, sql) in SCHEMA
                        .iter()
                        .chain(super::text::SCHEMA)
                        .chain(super::members::SCHEMA)
                        .chain(super::arrays::SCHEMA)
                        .chain(super::identities::SCHEMA)
                        .filter(|(name, _)| added.contains(name))
                        .filter(|(name, _)| {
                            !(*from == 51 && *name == "provider_models_by_position")
                        })
                        .filter(|(name, _)| {
                            !(resume && *name == "timeline_events_branch_interrupts")
                        })
                    {
                        connection.execute_batch(sql).map_err(storage)?;
                    }
                    if *from == 22 {
                        super::catalog::backfill(&connection)?;
                    }
                    if *from == 35 {
                        super::text::backfill(&connection)?;
                    }
                    if *from == 40
                        && actual.iter().any(|(name, sql)| {
                            name == "session_owners" && sql == SESSION_OWNERS_BEFORE_V38
                        })
                    {
                        connection
                            .execute_batch(V38_SESSION_OWNERS)
                            .map_err(storage)?;
                    }
                    if *from == 36 {
                        super::members::backfill(&connection)?;
                    }
                    if *from == 37 && upgrade_from >= 36 {
                        super::text::restrict_coverage(&connection)?;
                        for (name, sql) in SCHEMA.iter().filter(|(name, _)| {
                            matches!(
                                *name,
                                "timeline_events_requests"
                                    | "timeline_events_inputs"
                                    | "timeline_events_users"
                            )
                        }) {
                            connection
                                .execute_batch(&format!("DROP INDEX {name}; {sql}"))
                                .map_err(storage)?;
                        }
                    }
                    if *from == 39 {
                        super::identities::backfill(&connection)?;
                        if upgrade_from >= 37 {
                            super::members::backfill_v40(&connection)?;
                        }
                    }
                    if *from == 46 && !resume {
                        for (_, sql) in DERIVED_INDEXES {
                            connection.execute_batch(sql).map_err(storage)?;
                        }
                        super::members::backfill_v42(&connection)?;
                    }
                    if *from == 51 {
                        if upgrade_from == 51 {
                            connection.execute_batch("DROP TRIGGER provider_models_insert; DROP TRIGGER provider_models_update; DROP TABLE provider_query_records; DROP TABLE provider_models; ALTER TABLE provider_bundle ADD COLUMN attempted INTEGER NOT NULL DEFAULT 0; ALTER TABLE provider_bundle ADD COLUMN naming_revision TEXT NOT NULL DEFAULT '';  ALTER TABLE provider_catalog_revision ADD COLUMN activation INTEGER NOT NULL DEFAULT 0;").map_err(storage)?;
                            for (_, sql) in SCHEMA.iter().filter(|(name, _)| {
                                matches!(*name, "provider_models" | "provider_models_by_model")
                            }) {
                                connection.execute_batch(sql).map_err(storage)?;
                            }
                            for table in ["provider_bundle", "provider_catalog_revision"] {
                                connection
                                    .execute_batch(&format!(
                                        "ALTER TABLE {table} RENAME TO {table}_old"
                                    ))
                                    .map_err(storage)?;
                                connection
                                    .execute_batch(
                                        SCHEMA.iter().find(|(name, _)| *name == table).unwrap().1,
                                    )
                                    .map_err(storage)?;
                                connection.execute_batch(&format!("INSERT INTO {table} SELECT * FROM {table}_old; DROP TABLE {table}_old")).map_err(storage)?;
                            }
                        }
                        connection
                            .execute_batch(
                                SCHEMA
                                    .iter()
                                    .find(|(name, _)| *name == "provider_models_by_position")
                                    .unwrap()
                                    .1,
                            )
                            .map_err(storage)?;
                        crate::provider::persistence::migrate(&connection)?;
                    }
                    if *from == 38 {
                        super::arrays::backfill(&connection)?;
                    }
                    if *from == 41 || *from == 42 && version == 42 && resume {
                        connection
                            .execute_batch(V42_AGENT_SESSIONS)
                            .map_err(storage)?;
                    }
                    if *from == 24 {
                        connection
                            .execute_batch("DROP INDEX timeline_events_by_end")
                            .map_err(storage)?;
                    }
                    if *from == 25 {
                        crate::provider::rewrite_stored_limits(&connection)?;
                    }
                    // #1099: only the derived `updated_at_ms` column is
                    // rewritten, by the same backfill the catalog's own
                    // upgrade used.
                    if *from == 33 {
                        super::catalog::backfill(&connection)?;
                    }
                    if let Some(progress) = &progress {
                        let _ = progress.report(true);
                    }
                }
                if let Some(progress) = &progress {
                    progress.enter(UpgradeStage::Verify);
                }
                connection
                    .execute("INSERT INTO agent_store_format VALUES (?1)", [FORMAT])
                    .map_err(storage)?;
                if known_format(&schema(&connection)?, Some(i64::from(FORMAT))) != Some(FORMAT) {
                    return Err(storage("upgraded native store has an unexpected schema"));
                }
                upgraded_from = Some(version);
            }
        } else {
            let marker = markers(&connection)
                .ok()
                .and_then(|markers| single_marker(&markers));
            let failure = match marker {
                Some(marker) if marker > i64::from(FORMAT) => StartupFailure::Newer { marker },
                Some(marker) if marker == 14 || marker < i64::from(MIN_FORMAT) => {
                    StartupFailure::TooOld { marker }
                }
                Some(marker) => StartupFailure::Unrecognized {
                    marker: Some(marker),
                },
                None => StartupFailure::Unrecognized { marker: None },
            };
            write_startup_failure(&path, failure);
            return Err(storage(format!(
                "unsupported SQLite schema at {}; the database was preserved. Use a compatible daemon to access it, or choose a new database path for a fresh start.",
                path.display()
            )));
        }
        for (_, sql) in DERIVED_INDEXES {
            connection.execute_batch(sql).map_err(storage)?;
        }
        advance(progress.as_ref(), "derived-indexes");
        // The transaction ran with foreign keys off (see its opening), so an
        // upgrade compares the violations it found with the ones it leaves: a
        // pair whose count grew refuses the store, and one that is unchanged or
        // shrank passes. The upgrade must not hide a violation it created, not
        // repair one — `drop_session` and `copy_fork_rows` leave deliberate
        // interrupted states that a retry converges, and they name pairs such as
        // `timeline_events → timeline_branches` that no rebuild of
        // `agent_sessions` can change. An ordinary open writes nothing, so it
        // needs no pass.
        if upgraded_from.is_some()
            && let Some((table, parent, before, after)) = grew(
                violations(&connection).map_err(storage)?,
                &violations_before,
            )
        {
            return Err(storage(format!(
                "the upgraded store at {} holds {after} rows of {table} that name no {parent}, against {before} before the upgrade; the database was preserved",
                path.display()
            )));
        }
        advance(progress.as_ref(), "references");
        connection.execute_batch("COMMIT").map_err(storage)?;
        advance(progress.as_ref(), "commit");
        if upgraded_from.is_some() {
            connection
                .progress_handler(0, None::<fn() -> bool>)
                .map_err(storage)?;
        }
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(storage)?;
        advance(progress.as_ref(), "journal-mode");
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(storage)?;
        advance(progress.as_ref(), "synchronous");
        connection
            .pragma_update(None, "wal_autocheckpoint", 0)
            .map_err(storage)?;
        advance(progress.as_ref(), "wal-autocheckpoint");
        connection
            .pragma_update(None, "journal_size_limit", WAL_LIMIT_BYTES)
            .map_err(storage)?;
        advance(progress.as_ref(), "journal-size-limit");
        connection
            .pragma_update(None, "cache_size", -WRITER_CACHE_KIB)
            .map_err(storage)?;
        advance(progress.as_ref(), "cache-size");
        connection
            .pragma_update(None, "foreign_keys", true)
            .map_err(storage)?;
        advance(progress.as_ref(), "foreign-keys");
        #[cfg(target_os = "macos")]
        connection
            .pragma_update(None, "fullfsync", true)
            .map_err(storage)?;
        #[cfg(target_os = "macos")]
        advance(progress.as_ref(), "fullfsync");
        let _ = std::fs::remove_file(startup_note_path(&path));
        let readers = Readers::demand();
        Ok(Arc::new(Self {
            defaults: Mutex::default(),
            timeline_memo: Mutex::default(),
            connection: Mutex::new(Some(connection)),
            readers,
            admission: Mutex::new(Admission {
                closed: false,
                running: 0,
                lease: Some(admission),
            }),
            idle: tokio::sync::Notify::new(),
            output_root: output_root.unwrap_or_else(|| {
                path.parent()
                    .map(|directory| directory.join(super::COMMAND_OUTPUT_DIRECTORY))
                    .unwrap_or_else(|| PathBuf::from(super::COMMAND_OUTPUT_DIRECTORY))
            }),
            path,
            launch_flights: Arc::new(Mutex::new(HashMap::new())),
            upgraded_from,
            #[cfg(feature = "testing")]
            converted,
        }))
    }
    /// Opens an existing database for one read pass of the Timeline export
    /// (ADR 005 D3), with the format it is in. It takes no lease and runs no
    /// schema statement or upgrade: a daemon may own the database meanwhile.
    /// The pass is one read transaction, so it reads one snapshot; closing
    /// the connection ends it.
    pub fn open_read_only(path: PathBuf) -> Result<(Arc<Self>, u32)> {
        if !path.is_file() {
            return Err(storage(format!(
                "No dimcode database at {}",
                path.display()
            )));
        }
        let connection = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(storage)?;
        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(storage)?;
        connection.execute_batch("BEGIN").map_err(storage)?;
        let unsupported = || {
            storage(format!(
                "unsupported Timeline storage format at {}; the database was not changed",
                path.display()
            ))
        };
        let stored_markers = markers(&connection).unwrap_or_default();
        let format = known_format(&schema(&connection)?, single_marker(&stored_markers))
            .ok_or_else(unsupported)?;
        if stored_markers != [i64::from(format)] {
            return Err(unsupported());
        }
        Ok((
            Arc::new(Self {
                defaults: Mutex::default(),
                timeline_memo: Mutex::default(),
                connection: Mutex::new(Some(connection)),
                readers: Readers::none(),
                admission: Mutex::new(Admission {
                    closed: false,
                    running: 0,
                    lease: None,
                }),
                idle: tokio::sync::Notify::new(),
                output_root: path
                    .parent()
                    .map(|directory| directory.join(super::COMMAND_OUTPUT_DIRECTORY))
                    .unwrap_or_else(|| PathBuf::from(super::COMMAND_OUTPUT_DIRECTORY)),
                path,
                launch_flights: Arc::new(Mutex::new(HashMap::new())),
                upgraded_from: None,
                #[cfg(feature = "testing")]
                converted: None,
            }),
            format,
        ))
    }
    /// The format this open upgraded the store from, once that upgrade has
    /// committed; `None` when the store was created or already current.
    pub fn upgraded_from(&self) -> Option<u32> {
        self.upgraded_from
    }
    /// How many rows the image conversion derived text candidates for while
    /// this store opened, `None` when this open ran no conversion; feature
    /// `testing` only.
    #[cfg(feature = "testing")]
    pub fn converted_indexed(&self) -> Option<usize> {
        self.converted.as_ref().map(|converted| converted.indexed)
    }
    /// Runs `operation` on the writer's connection. Only writes, checkpoints
    /// and reads that must follow them run here; business reads use
    /// [`Self::run_read`].
    pub(crate) async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let admitted = self.admit()?;
        tokio::task::spawn_blocking(move || {
            let mut guard = admitted
                .0
                .connection
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let connection = guard
                .as_mut()
                .ok_or_else(|| storage("SQLite storage is closed"))?;
            guarded(connection, operation)
        })
        .await
        .map_err(storage)?
    }
    /// Runs a read on a read-only connection (#599), opening a reader when the
    /// read needs one. A read sees the last commit when its statement starts
    /// and does not wait for the writer's transaction or fsync. An available
    /// reader is reused before waiting for a busy reader; sequential reads
    /// reuse its page cache. The read-only export store reads on its one
    /// connection.
    pub(crate) async fn run_read<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let admitted = self.admit()?;
        tokio::task::spawn_blocking(move || {
            if admitted.0.readers.demand {
                return admitted.0.readers.run(&admitted.0.path, |connection| {
                    guarded(connection, operation)
                });
            }
            let mut guard = admitted
                .0
                .connection
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let connection = guard
                .as_mut()
                .ok_or_else(|| storage("SQLite storage is closed"))?;
            guarded(connection, operation)
        })
        .await
        .map_err(storage)?
    }
    /// Read-only connections currently open. Feature `testing` only.
    #[cfg(feature = "testing")]
    pub fn reader_connections(&self) -> usize {
        self.readers.live()
    }
    fn admit(self: &Arc<Self>) -> Result<Operation> {
        let mut admission = self.admission.lock().unwrap();
        if admission.closed {
            return Err(storage("SQLite storage is closed"));
        }
        admission.running += 1;
        Ok(Operation(self.clone()))
    }
    pub(crate) async fn launch_key(
        self: &Arc<Self>,
        launch_id: String,
    ) -> Result<Option<LaunchKeyRecord>> {
        self.run_read(move |connection| {
            connection
                .query_row(
                    "SELECT launch_id, fingerprint, session_id, policy, worktree, published, created_at_ms \
                     FROM session_launch_keys WHERE launch_id=?1",
                    [launch_id],
                    |row| {
                        Ok(LaunchKeyRecord {
                            launch_id: row.get(0)?,
                            fingerprint: row.get(1)?,
                            session_id: row.get(2)?,
                            policy: row.get(3)?,
                            worktree: row.get(4)?,
                            published: row.get(5)?,
                            created_at_ms: row.get(6)?,
                        })
                    },
                )
                .optional()
                .map_err(storage)
        })
        .await
    }

    pub(crate) async fn reserve_launch_key(
        self: &Arc<Self>,
        launch_id: String,
        fingerprint: String,
        now_ms: i64,
    ) -> Result<Option<LaunchKeyRecord>> {
        self.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(storage)?;
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO session_launch_keys \
                     (launch_id, fingerprint, session_id, policy, worktree, created_at_ms) \
                     VALUES (?1, ?2, NULL, NULL, NULL, ?3)",
                    rusqlite::params![launch_id, fingerprint, now_ms],
                )
                .map_err(storage)?;
            let row = if inserted == 0 {
                tx.query_row(
                    "SELECT launch_id, fingerprint, session_id, policy, worktree, published, created_at_ms \
                     FROM session_launch_keys WHERE launch_id=?1",
                    [&launch_id],
                    |row| {
                        Ok(LaunchKeyRecord {
                            launch_id: row.get(0)?,
                            fingerprint: row.get(1)?,
                            session_id: row.get(2)?,
                            policy: row.get(3)?,
                            worktree: row.get(4)?,
                            published: row.get(5)?,
                            created_at_ms: row.get(6)?,
                        })
                    },
                )
                .optional()
                .map_err(storage)?
            } else {
                None
            };
            tx.commit().map_err(storage)?;
            Ok(row)
        })
        .await
    }

    pub(crate) async fn reclaim_launch_key(
        self: &Arc<Self>,
        launch_id: String,
        fingerprint: String,
        expected_created_at_ms: i64,
        now_ms: i64,
        lease_ms: i64,
    ) -> Result<Option<LaunchKeyRecord>> {
        self.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(storage)?;
            tx.execute(
                "DELETE FROM session_launch_keys WHERE launch_id=?1 AND session_id IS NULL \
                 AND fingerprint=?2 AND created_at_ms=?3 AND created_at_ms<?4",
                rusqlite::params![
                    launch_id,
                    fingerprint,
                    expected_created_at_ms,
                    now_ms.saturating_sub(lease_ms)
                ],
            )
            .map_err(storage)?;
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO session_launch_keys \
                     (launch_id, fingerprint, session_id, policy, worktree, created_at_ms) \
                     VALUES (?1, ?2, NULL, NULL, NULL, ?3)",
                    rusqlite::params![launch_id, fingerprint, now_ms],
                )
                .map_err(storage)?;
            let row = if inserted == 0 {
                tx.query_row(
                    "SELECT launch_id, fingerprint, session_id, policy, worktree, published, created_at_ms \
                     FROM session_launch_keys WHERE launch_id=?1",
                    [&launch_id],
                    |row| {
                        Ok(LaunchKeyRecord {
                            launch_id: row.get(0)?,
                            fingerprint: row.get(1)?,
                            session_id: row.get(2)?,
                            policy: row.get(3)?,
                            worktree: row.get(4)?,
                            published: row.get(5)?,
                            created_at_ms: row.get(6)?,
                        })
                    },
                )
                .optional()
                .map_err(storage)?
            } else {
                None
            };
            tx.commit().map_err(storage)?;
            Ok(row)
        })
        .await
    }

    pub(crate) async fn delete_launch_key(
        self: &Arc<Self>,
        launch_id: String,
        session_id: String,
        created_at_ms: i64,
    ) -> Result<()> {
        self.run(move |connection| {
            connection
                .execute(
                    "DELETE FROM session_launch_keys WHERE launch_id=?1 AND session_id=?2 \
                     AND created_at_ms=?3 AND published=0",
                    rusqlite::params![launch_id, session_id, created_at_ms],
                )
                .map_err(storage)?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn set_launch_published(
        self: &Arc<Self>,
        launch_id: String,
        session_id: String,
    ) -> Result<()> {
        self.run(move |connection| {
            let changed = connection
                .execute(
                    "UPDATE session_launch_keys SET published=1 WHERE launch_id=?1 AND session_id=?2",
                    rusqlite::params![launch_id, session_id],
                )
                .map_err(storage)?;
            if changed != 1 {
                return Err(AgentError::PublicationUnknown(
                    "the launch mapping was discarded before publication".into(),
                ));
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn release_launch_key(
        self: &Arc<Self>,
        launch_id: String,
        reserved_at_ms: i64,
    ) -> Result<()> {
        self.run(move |connection| {
            connection
                .execute(
                    "DELETE FROM session_launch_keys WHERE launch_id=?1 AND session_id IS NULL \
                     AND created_at_ms=?2",
                    rusqlite::params![launch_id, reserved_at_ms],
                )
                .map_err(storage)?;
            Ok(())
        })
        .await
    }

    /// Runs a copy or cleanup on its own write connection (#599). The chunks
    /// of such an operation commit one transaction at a time, so the writer's
    /// commits and publications run between them, and foreign keys stay off
    /// because a fork writes a Session's rows before its session row. The
    /// connection is not the writer's: it waits for SQLite's write lock, like
    /// any second connection, and never holds the process connection mutex.
    pub(crate) async fn run_copy<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let admitted = self.admit()?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _admitted = admitted;
            let mut connection = Connection::open(&path).map_err(storage)?;
            connection.busy_handler(Some(busy)).map_err(storage)?;
            connection
                .pragma_update(None, "wal_autocheckpoint", 0)
                .map_err(storage)?;
            connection
                .pragma_update(None, "journal_size_limit", WAL_LIMIT_BYTES)
                .map_err(storage)?;
            connection
                .pragma_update(None, "cache_size", -WRITER_CACHE_KIB)
                .map_err(storage)?;
            connection
                .pragma_update(None, "foreign_keys", false)
                .map_err(storage)?;
            #[cfg(target_os = "macos")]
            connection
                .pragma_update(None, "fullfsync", true)
                .map_err(storage)?;
            let result = catch_unwind(AssertUnwindSafe(|| operation(&mut connection)));
            outcome(&connection, result)
        })
        .await
        .map_err(storage)?
    }
    pub(crate) async fn run_read_cancellable<T: Send + 'static>(
        self: &Arc<Self>,
        cancel: tokio_util::sync::CancellationToken,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run_read(move |connection| {
            if cancel.is_cancelled() {
                return Err(AgentError::Cancelled("storage read".into()));
            }
            let interrupt = cancel.clone();
            connection
                .progress_handler(1000, Some(move || interrupt.is_cancelled()))
                .map_err(storage)?;
            let result = catch_unwind(AssertUnwindSafe(|| operation(connection)));
            connection
                .progress_handler(0, None::<fn() -> bool>)
                .map_err(storage)?;
            match result {
                Err(panic) => std::panic::resume_unwind(panic),
                Ok(_) if cancel.is_cancelled() => Err(AgentError::Cancelled("storage read".into())),
                Ok(result) => result,
            }
        })
        .await
    }

    /// Checkpoints the WAL once it passes `CHECKPOINT_BYTES`. The writer
    /// calls this after a round committed and published, so the copy runs
    /// outside the commit path (#600). A passive checkpoint leaves readers
    /// alone: a read snapshot, such as an export's, keeps the WAL growing
    /// until it ends, and the next call then copies and restarts it.
    pub(super) fn checkpoint(&self) {
        if self.wal_bytes() < CHECKPOINT_BYTES {
            return;
        }
        let mut guard = self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(connection) = guard.as_mut() else {
            return;
        };
        if let Err(error) = connection.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(())) {
            tracing::error!(db_path = %self.path.display(), phase = "checkpoint", pid = std::process::id(), %error, "storage.transaction");
        }
    }
    fn wal_bytes(&self) -> u64 {
        file_bytes(&wal_path(&self.path))
    }

    /// The bytes of the store's own files, and the space an offline `VACUUM`
    /// returns: the free pages of the database as it was last committed.
    pub async fn storage_report(self: &Arc<Self>) -> Result<StorageReport> {
        let (page_size, free_pages) = self
            .run_read(|connection| {
                let page_size: i64 = connection
                    .query_row("PRAGMA page_size", [], |row| row.get(0))
                    .map_err(storage)?;
                let free_pages: i64 = connection
                    .query_row("PRAGMA freelist_count", [], |row| row.get(0))
                    .map_err(storage)?;
                Ok((page_size, free_pages))
            })
            .await?;
        Ok(StorageReport {
            database_bytes: file_bytes(&self.path),
            wal_bytes: self.wal_bytes(),
            reclaimable_bytes: u64::try_from(page_size)
                .unwrap_or(0)
                .saturating_mul(u64::try_from(free_pages).unwrap_or(0)),
        })
    }

    pub async fn close(self: &Arc<Self>) -> Result<()> {
        self.admission.lock().unwrap().closed = true;
        let db = self.clone();
        tokio::spawn(async move {
            loop {
                let idle = db.idle.notified();
                tokio::pin!(idle);
                idle.as_mut().enable();
                if db.admission.lock().unwrap().running == 0 {
                    break;
                }
                idle.await;
            }
            tokio::task::spawn_blocking(move || {
                let mut readers = db
                    .readers
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                while let Some(connection) = readers.idle.pop() {
                    if let Err((connection, failure)) = connection.close() {
                        readers.idle.push(connection);
                        return Err(storage(failure));
                    }
                    readers.open -= 1;
                }
                drop(readers);
                let mut guard = db
                    .connection
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(connection) = guard.take() {
                    if let Ok(false) = connection.is_readonly("main")
                        && let Err(error) =
                            connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                    {
                        tracing::error!(db_path = %db.path.display(), phase = "close", pid = std::process::id(), %error, "storage.transaction");
                    }
                    if let Err((connection, failure)) = connection.close() {
                        *guard = Some(connection);
                        return Err(storage(failure));
                    }
                }
                let mut admission = db.admission.lock().unwrap();
                if let Some(lease) = &admission.lease {
                    lease.0.unlock().map_err(storage)?;
                }
                admission.lease.take();
                Ok(())
            })
            .await
            .map_err(storage)?
        })
        .await
        .map_err(storage)?
    }
}

/// Runs `operation` on a connection and rolls back a panic so the connection
/// returns to the writer or the reader pool usable.
fn guarded<T>(
    connection: &mut Connection,
    operation: impl FnOnce(&mut Connection) -> Result<T>,
) -> Result<T> {
    let result = catch_unwind(AssertUnwindSafe(|| operation(connection)));
    outcome(connection, result)
}
/// The result of a connection call, with a panic rolled back so the
/// connection stays usable.
fn outcome<T>(connection: &Connection, result: std::thread::Result<Result<T>>) -> Result<T> {
    match result {
        Ok(result) => result,
        Err(panic) => {
            let failure = storage(format!(
                "SQLite operation panicked: {}",
                panic_message(panic)
            ));
            if !connection.is_autocommit()
                && let Err(cleanup) = connection.execute_batch("ROLLBACK")
            {
                return Err(failure.with_cleanup(storage(cleanup)));
            }
            Err(failure)
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn saturated_reads_drain_errors_panics_and_cancellation_before_close() {
    use std::{future::Future, task::Poll};

    let directory = std::env::temp_dir().join(format!("dim-reader-close-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    db.run(|connection| {
        connection
            .execute(
                "INSERT INTO settings_documents (source, version, document, imported_revision) \
                 VALUES ('user/test', 1, 'committed', 'revision')",
                [],
            )
            .map_err(storage)?;
        Ok(())
    })
    .await
    .unwrap();

    let (entered, mut ready) = tokio::sync::mpsc::unbounded_channel();
    let mut releases = Vec::new();
    let mut holders = Vec::new();
    for index in 0..READ_CONNECTIONS {
        let db = db.clone();
        let entered = entered.clone();
        let (release, blocked) = std::sync::mpsc::channel();
        releases.push(release);
        holders.push(tokio::spawn(async move {
            db.run_read(move |connection| {
                entered.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                match index {
                    0 => {
                        connection.execute_batch("BEGIN").map_err(storage)?;
                        panic!("reader flow panic")
                    }
                    1 => Err(storage("reader flow error")),
                    _ => Ok(()),
                }
            })
            .await
        }));
    }
    for _ in 0..READ_CONNECTIONS {
        ready.recv().await.unwrap();
    }
    let mut reads = Vec::new();
    for _ in 0..24 {
        let db = db.clone();
        reads.push(tokio::spawn(async move {
            db.run_read(|connection| {
                assert!(
                    connection.is_autocommit(),
                    "a panic must roll back its read transaction"
                );
                connection
                    .query_row(
                        "SELECT document FROM settings_documents WHERE source='user/test'",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(storage)
            })
            .await
        }));
    }
    let cancel = tokio_util::sync::CancellationToken::new();
    let cancelled = {
        let db = db.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            db.run_read_cancellable(cancel, |_| -> Result<()> {
                panic!("cancelled queued reads must not start SQL")
            })
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if db.readers.state.lock().unwrap().running == READ_CONNECTIONS + 25 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the reader pool must saturate before shutdown");
    assert_eq!(db.reader_connections(), READ_CONNECTIONS);
    cancel.cancel();
    let mut close = Box::pin(db.close());
    assert!(std::future::poll_fn(|cx| Poll::Ready(close.as_mut().poll(cx).is_pending())).await);
    assert!(db.run_read(|_| Ok(())).await.is_err());
    for release in releases {
        release.send(()).unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        for (index, holder) in holders.into_iter().enumerate() {
            assert_eq!(holder.await.unwrap().is_err(), index < 2);
        }
        for read in reads {
            assert_eq!(read.await.unwrap().unwrap(), "committed");
        }
        assert!(matches!(
            cancelled.await.unwrap(),
            Err(AgentError::Cancelled(_))
        ));
        close.await.unwrap();
    })
    .await
    .expect("every accepted read and shutdown must finish after the pool is released");
    assert_eq!(db.reader_connections(), 0);
    let reopened = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

/// What `vacuum_store` reclaimed, as bytes on disk before and after, and the
/// obsolete content rows it removed before rewriting.
#[derive(Debug)]
pub struct Vacuumed {
    pub before: u64,
    pub after: u64,
    pub reclaimed: Reclaimed,
}

/// What `storage.report` answers (`native-storage-format.md`): the store's own
/// files and the space an offline `VACUUM` returns.
#[derive(Serialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StorageReport {
    pub database_bytes: u64,
    pub wal_bytes: u64,
    pub reclaimable_bytes: u64,
}

pub(super) fn validate_backup_schema(connection: &Connection) -> Result<()> {
    if known_format(&schema(connection)?, Some(i64::from(FORMAT))) != Some(FORMAT)
        || markers(connection)? != [i64::from(FORMAT)]
    {
        return Err(storage("Backup requires the current native storage schema"));
    }
    Ok(())
}

/// Whether `connection`'s database is exactly the current [`FORMAT`]'s schema
/// with its marker: what an offline tool requires before it touches a store it
/// did not create.
pub(super) fn is_current_format(connection: &Connection) -> Result<bool> {
    Ok(
        known_format(&schema(connection)?, Some(i64::from(FORMAT))) == Some(FORMAT)
            && markers(connection)? == [i64::from(FORMAT)],
    )
}

/// Reclaims free pages in an existing store by rewriting it with `VACUUM`
/// (#600), after removing the content rows no reference reaches (#1697). Those
/// rows are what an already-upgraded store still holds: the v50 conversion
/// removes them in its own transaction from now on, but a store that committed
/// it earlier keeps the base64 payload of every image it externalized, and only
/// `VACUUM` returns the pages the removal frees. It takes the same lease as
/// `open`, so a running daemon makes it fail, and it requires the current
/// format's exact schema: it never creates a store, upgrades one or touches an
/// unsupported format. `VACUUM` rewrites the whole database, so it needs free
/// space about the store's size.
pub fn vacuum_store(path: PathBuf) -> Result<Vacuumed> {
    if !path.is_file() {
        return Err(storage(format!(
            "No dimcode database at {}",
            path.display()
        )));
    }
    let path = path.canonicalize().map_err(storage)?;
    let mut lock_path = path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let admission = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(storage)?;
    admission.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => storage(format!(
            "another process owns the SQLite database: {}",
            path.display()
        )),
        std::fs::TryLockError::Error(error) => storage(error),
    })?;
    let _lease = DatabaseLease(admission);
    let mut connection = Connection::open(&path).map_err(storage)?;
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(storage)?;
    let unsupported = || {
        storage(format!(
            "unsupported Timeline storage format at {}; the database was not changed",
            path.display()
        ))
    };
    if known_format(&schema(&connection)?, Some(i64::from(FORMAT))) != Some(FORMAT)
        || markers(&connection)? != [i64::from(FORMAT)]
    {
        return Err(unsupported());
    }
    let before = store_bytes(&path);
    connection
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .map_err(storage)?;
    let reclaimed = super::reclaim::obsolete_content(&mut connection)?;
    connection.execute_batch("VACUUM").map_err(storage)?;
    connection
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .map_err(storage)?;
    connection
        .close()
        .map_err(|(_, failure)| storage(failure))?;
    Ok(Vacuumed {
        before,
        after: store_bytes(&path),
        reclaimed,
    })
}

fn wal_path(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    PathBuf::from(wal)
}

fn file_bytes(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |meta| meta.len())
}

fn store_bytes(path: &Path) -> u64 {
    file_bytes(path) + file_bytes(&wal_path(path))
}

#[derive(Serialize)]
pub(crate) struct UserDocument {
    pub(crate) version: i64,
    pub(crate) document: String,
}

impl UserDocument {
    fn read(connection: &Connection, source: &str) -> Result<Option<Self>> {
        connection
            .query_row(
                "SELECT version, document FROM settings_documents WHERE source = ?1",
                [format!("user/{source}")],
                |row| {
                    Ok(Self {
                        version: row.get(0)?,
                        document: row.get(1)?,
                    })
                },
            )
            .optional()
            .map_err(storage)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ImportUser {
    pub(crate) source: String,
    pub(crate) document: String,
    pub(crate) imported_revision: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReplaceUser {
    pub(crate) source: String,
    pub(crate) expected_version: i64,
    pub(crate) decision: UserDecision,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub(crate) enum UserDecision {
    Write { document: String },
    Reject { field: String },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum UserWriteError {
    #[error("persisted settings source is missing")]
    Missing,
    #[error("settings revision conflict")]
    Conflict,
    #[error("settings revision overflow")]
    Overflow,
    #[error("settings field {0} is changed only by the user")]
    Rejected(String),
}

fn check_user_write(cancel: &CancellationToken, closing: &CancellationToken) -> Result<()> {
    if closing.is_cancelled() {
        return Err(AgentError::Closed("settings caller".into()));
    }
    if cancel.is_cancelled() {
        return Err(AgentError::Cancelled("settings write".into()));
    }
    Ok(())
}

impl SqliteStorage {
    pub(crate) async fn read_user(
        self: &Arc<Self>,
        source: String,
    ) -> Result<Option<UserDocument>> {
        self.run_read(move |connection| UserDocument::read(connection, &source))
            .await
    }

    pub(crate) async fn import_user_if_absent(
        self: &Arc<Self>,
        request: ImportUser,
        cancel: CancellationToken,
        closing: CancellationToken,
    ) -> Result<UserDocument> {
        self.run(move |connection| {
            check_user_write(&cancel, &closing)?;
            let tx = connection.transaction().map_err(storage)?;
            tx.execute(
                "INSERT INTO settings_documents(source, version, document, imported_revision) VALUES (?1, 1, ?2, ?3) ON CONFLICT(source) DO NOTHING",
                rusqlite::params![format!("user/{}", request.source), request.document, request.imported_revision],
            ).map_err(storage)?;
            let row = UserDocument::read(&tx, &request.source)?.ok_or_else(|| storage("missing imported settings row"))?;
            tx.commit().map_err(storage)?;
            Ok(row)
        }).await
    }

    pub(crate) async fn replace_user(
        self: &Arc<Self>,
        request: ReplaceUser,
        cancel: CancellationToken,
        closing: CancellationToken,
    ) -> Result<std::result::Result<i64, UserWriteError>> {
        self.run(move |connection| {
            check_user_write(&cancel, &closing)?;
            let tx = connection.transaction().map_err(storage)?;
            let key = format!("user/{}", request.source);
            let version: Option<i64> = tx
                .query_row(
                    "SELECT version FROM settings_documents WHERE source = ?1",
                    [&key],
                    |row| row.get(0),
                )
                .optional()
                .map_err(storage)?;
            let Some(version) = version else {
                return Ok(Err(UserWriteError::Missing));
            };
            if version != request.expected_version {
                return Ok(Err(UserWriteError::Conflict));
            }
            let document = match request.decision {
                UserDecision::Write { document } => document,
                UserDecision::Reject { field } => return Ok(Err(UserWriteError::Rejected(field))),
            };
            let Some(version) = version.checked_add(1) else {
                return Ok(Err(UserWriteError::Overflow));
            };
            tx.execute(
                "UPDATE settings_documents SET version = ?1, document = ?2 WHERE source = ?3",
                rusqlite::params![version, document, key],
            )
            .map_err(storage)?;
            tx.commit().map_err(storage)?;
            Ok(Ok(version))
        })
        .await
    }
}

struct SqliteDispatch(Arc<SqliteStorage>);

impl HostDispatch for SqliteDispatch {
    fn methods(&self) -> Option<serde_json::Value> {
        Some(
            serde_json::json!({"batchEnd":"async","batchEndAt":"async","createSession":"async","sessionConfig":"async","branches":"async","head":"async","commitTimelineRound":"async","storageReport":"async","readUser":"async","importUserIfAbsent":"async","replaceUser":"async","agents":"async","owners":"async","save":"async","delete":"async","members":"async","ledMembers":"async","ownedAgents":"async","memberSessions":"async","agentOwner":"async","unfinishedOwned":"async","readSelection":"async","writeSelection":"async","readPreferences":"async","reserveFile":"async","commitFile":"async","abandonFile":"async","ownsFile":"async","ownsOutput":"async","ownedPaths":"async","registerOutput":"async"}),
        )
    }

    fn invoke(&self, method: &str, args: BridgeValue) -> Reply {
        let [request]: [serde_json::Value; 1] = serde_json::from_value(args.json()?)
            .map_err(|error| BridgeError::value(error.to_string()))?;
        if !request.is_object() {
            return Err(BridgeError::value(
                "sqliteStorage request must be an object",
            ));
        }
        #[derive(Deserialize)]
        #[serde(
            tag = "method",
            content = "request",
            rename_all = "camelCase",
            deny_unknown_fields
        )]
        enum Request {
            BatchEnd(dim_agent_runtime::TimelinePositionRequest),
            BatchEndAt(dim_agent_runtime::TimelinePositionRequest),
            CreateSession(Box<dim_agent_runtime::TimelineCreateRequest>),
            SessionConfig(dim_agent_runtime::TimelineSessionRequest),
            Branches(dim_agent_runtime::TimelineSessionRequest),
            Head(dim_agent_runtime::TimelineKey),
            CommitTimelineRound {
                batches: Vec<dim_agent_runtime::TimelineAppend>,
            },
            #[serde(rename_all = "camelCase")]
            AbandonFile {
                file_id: String,
                generation: String,
            },
            #[serde(rename_all = "camelCase")]
            CommitFile {
                session_id: String,
                file_id: String,
                generation: String,
            },
            #[serde(rename_all = "camelCase")]
            ReserveFile {
                session_id: String,
                file_id: String,
                generation: String,
            },
            #[serde(rename_all = "camelCase")]
            OwnsFile {
                session_id: String,
                file_id: String,
            },
            #[serde(rename_all = "camelCase")]
            OwnsOutput {
                session_id: String,
                path: String,
            },
            #[serde(rename_all = "camelCase")]
            OwnedPaths {
                session_id: String,
            },
            #[serde(rename_all = "camelCase")]
            RegisterOutput {
                session_id: String,
                path: String,
            },

            ReadSelection {
                scope: String,
            },
            #[serde(rename_all = "camelCase")]
            WriteSelection {
                scope: String,
                expected_version: Option<u32>,
                selection: dim_agent_types::ModelId,
            },
            #[serde(rename_all = "camelCase")]
            ReadPreferences {
                provider_id: String,
                model_id: String,
            },
            Agents {},
            Owners {},
            Save {
                id: String,
                profile: dim_agent_types::AgentProfile,
                default: bool,
                owner: Option<String>,
            },
            Delete {
                id: String,
            },
            Members {},
            LedMembers {
                leader: String,
            },
            OwnedAgents {
                owner: String,
            },
            MemberSessions {
                agent: String,
            },
            AgentOwner {
                agent: String,
            },
            UnfinishedOwned {},
            StorageReport {},
            ReadUser {
                source: String,
            },
            ImportUserIfAbsent(ImportUser),
            ReplaceUser(ReplaceUser),
        }
        let request =
            serde_json::from_value(serde_json::json!({"method":method,"request":request}))
                .map_err(|error| BridgeError::value(error.to_string()))?;
        let db = self.0.clone();
        Ok(BridgeValue::cancellable_future(async move {
            let value = match request {
                Request::BatchEnd(p) => {
                    db.batch_end(
                        dim_agent_runtime::TimelineKey {
                            session_id: p.session_id,
                            branch_id: p.branch_id,
                        },
                        p.sequence,
                    )
                    .await
                    .map_err(dim_agent_runtime::timeline_store_failure)?;
                    serde_json::json!({})
                }
                Request::BatchEndAt(p) => {
                    let sequence = db
                        .batch_end_at(
                            dim_agent_runtime::TimelineKey {
                                session_id: p.session_id,
                                branch_id: p.branch_id,
                            },
                            p.sequence,
                        )
                        .await
                        .map_err(dim_agent_runtime::timeline_store_failure)?;
                    serde_json::json!({"sequence":sequence})
                }
                Request::CreateSession(p) => {
                    db.create_session(p.session_id, p.config)
                        .await
                        .map_err(dim_agent_runtime::timeline_store_failure)?;
                    serde_json::json!({})
                }
                Request::SessionConfig(p) => {
                    serde_json::json!({"config":db.session_config(p.session_id).await.map_err(dim_agent_runtime::timeline_store_failure)?})
                }
                Request::Branches(p) => {
                    serde_json::json!({"branches":db.branches(p.session_id).await.map_err(dim_agent_runtime::timeline_store_failure)?})
                }
                Request::Head(key) => {
                    serde_json::json!({"sequence":db.head(key).await.map_err(dim_agent_runtime::timeline_store_failure)?})
                }
                Request::CommitTimelineRound { batches } => {
                    let operation = db.admit().map_err(storage_failure)?;
                    let sessions = tokio::task::spawn_blocking(move || {
                        let batches: Vec<super::timeline::TimelineBatch> =
                            batches.into_iter().map(Into::into).collect();
                        let outcomes = operation.0.commit_timeline_round(
                            batches.iter(),
                            super::codec::CONTENT_BUDGET,
                            true,
                            #[cfg(feature = "testing")]
                            None,
                        );
                        operation.0.checkpoint();
                        outcomes
                            .into_iter()
                            .map(|(session, result)| {
                                let result = result.map_err(dim_agent_runtime::CommitFailure::from);
                                serde_json::json!({"sessionId":session,"result":result})
                            })
                            .collect::<Vec<_>>()
                    })
                    .await
                    .map_err(|failure| storage_failure(storage(failure)))?;
                    serde_json::json!({"sessions":sessions})
                }
                Request::AbandonFile {
                    file_id,
                    generation,
                } => serde_json::json!(
                    db.abandon_file(file_id, generation)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::CommitFile {
                    session_id,
                    file_id,
                    generation,
                } => serde_json::json!(
                    db.commit_file(session_id, file_id, generation)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::ReserveFile {
                    session_id,
                    file_id,
                    generation,
                } => serde_json::json!(
                    db.reserve_file(session_id, file_id, generation)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::ReadSelection { scope } => {
                    serde_json::json!(db.read_selection(scope).await.map_err(storage_failure)?)
                }
                Request::OwnsFile {
                    session_id,
                    file_id,
                } => serde_json::json!(
                    db.owns_file(session_id, file_id)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::OwnsOutput { session_id, path } => serde_json::json!(
                    db.owns_output(session_id, path)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::OwnedPaths { session_id } => {
                    serde_json::json!(db.owned_paths(session_id).await.map_err(storage_failure)?)
                }
                Request::RegisterOutput { session_id, path } => serde_json::json!(
                    db.register_output(session_id, path)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::ReadPreferences {
                    provider_id,
                    model_id,
                } => serde_json::json!(
                    db.read_preferences(provider_id, model_id)
                        .await
                        .map_err(storage_failure)?
                ),
                Request::WriteSelection {
                    scope,
                    expected_version,
                    selection,
                } => {
                    let saved = db
                        .write_selection(scope, expected_version, selection)
                        .await
                        .map_err(|error| {
                            let code =
                                if matches!(error, crate::provider::ProviderError::Conflict(_)) {
                                    "conflict"
                                } else {
                                    "storage_unavailable"
                                };
                            rutis_bridge::exports::failure(
                                "StorageError",
                                code,
                                error.to_string(),
                                None,
                            )
                        })?;
                    serde_json::json!(saved)
                }
                Request::Agents {} => {
                    serde_json::json!(db.agents().await.map_err(storage_failure)?)
                }
                Request::Owners {} => {
                    serde_json::json!(db.owners().await.map_err(storage_failure)?)
                }
                Request::Save {
                    id,
                    profile,
                    default,
                    owner,
                } => {
                    db.save(&id, &profile, default, owner.as_deref())
                        .await
                        .map_err(storage_failure)?;
                    return Ok(BridgeValue::Undefined);
                }
                Request::Delete { id } => {
                    db.delete(&id).await.map_err(storage_failure)?;
                    return Ok(BridgeValue::Undefined);
                }
                Request::Members {} => {
                    serde_json::json!(db.members().await.map_err(storage_failure)?)
                }
                Request::LedMembers { leader } => {
                    serde_json::json!(db.led_members(&leader).await.map_err(storage_failure)?)
                }
                Request::OwnedAgents { owner } => {
                    serde_json::json!(db.owned_agents(&owner).await.map_err(storage_failure)?)
                }
                Request::MemberSessions { agent } => {
                    serde_json::json!(db.member_sessions(&agent).await.map_err(storage_failure)?)
                }
                Request::AgentOwner { agent } => {
                    serde_json::json!(db.agent_owner(&agent).await.map_err(storage_failure)?)
                }
                Request::UnfinishedOwned {} => {
                    serde_json::json!(db.unfinished_owned().await.map_err(storage_failure)?)
                }
                Request::StorageReport {} => {
                    serde_json::json!(db.storage_report().await.map_err(storage_failure)?)
                }
                Request::ReadUser { source } => {
                    serde_json::json!(db.read_user(source).await.map_err(storage_failure)?)
                }
                Request::ReplaceUser(request) => {
                    let cancel = CancellationToken::new();
                    let _guard = cancel.clone().drop_guard();
                    let version = db
                        .replace_user(request, cancel.clone(), cancel)
                        .await
                        .map_err(storage_failure)?
                        .map_err(|error| {
                            let code = match &error {
                                UserWriteError::Missing => "missing",
                                UserWriteError::Conflict => "conflict",
                                UserWriteError::Overflow => "overflow",
                                UserWriteError::Rejected(_) => "user_only_field",
                            };
                            rutis_bridge::exports::failure(
                                "StorageError",
                                code,
                                error.to_string(),
                                None,
                            )
                        })?;
                    serde_json::json!({"version":version})
                }
                Request::ImportUserIfAbsent(request) => {
                    let cancel = CancellationToken::new();
                    let _guard = cancel.clone().drop_guard();
                    serde_json::json!(
                        db.import_user_if_absent(request, cancel.clone(), cancel)
                            .await
                            .map_err(storage_failure)?
                    )
                }
            };
            Ok(value.into())
        }))
    }
}

fn storage_failure(error: AgentError) -> BridgeError {
    let code = match error {
        AgentError::Cancelled(_) | AgentError::Closed(_) => "cancelled",
        _ => "storage_unavailable",
    };
    rutis_bridge::exports::failure("StorageError", code, error.to_string(), None)
}

pub struct SqliteStoragePlugin {
    path: PathBuf,
    output_root: Option<PathBuf>,
    assembly: Option<Arc<AssemblyProgress>>,
}
impl SqliteStoragePlugin {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            output_root: None,
            assembly: None,
        }
    }
    /// The output root the host's Sessions write under, when it is not
    /// `<database directory>/command-output` (#2204): the admission boundary
    /// compares resolved output directories against the root the writing
    /// side actually uses.
    pub fn with_output_root(mut self, output_root: PathBuf) -> Self {
        self.output_root = Some(output_root);
        self
    }
    /// Reports the opening's progress in the startup note after this store's
    /// own note is gone; the host removes it when its listeners open.
    pub(crate) fn with_assembly_progress(mut self, assembly: Arc<AssemblyProgress>) -> Self {
        self.assembly = Some(assembly);
        self
    }
}
impl Plugin for SqliteStoragePlugin {
    type Deps = ();
    fn name(&self) -> &str {
        "SqliteStorage"
    }
    async fn apply(&self, ctx: &Ctx, (): Self::Deps) -> rutis::Result {
        let path = self.path.clone();
        let reports = ctx.clone();
        let output_root = self.output_root.clone();
        let storage = tokio::task::spawn_blocking(move || {
            SqliteStorage::open_reporting(path, Some(&reports), output_root)
        })
        .await
        .map_err(|error| rutis::Error::from(ErrorKind::PluginFailed(error.into())))??;
        // The store removed its own startup note before returning; every
        // note this opening writes from here on is the assembly's.
        if let Some(assembly) = &self.assembly {
            assembly.store_opened();
        }
        if let Some(from) = storage.upgraded_from() {
            eprintln!(
                "Upgraded native store {} from format v{from} to v{FORMAT}; earlier dimcode versions cannot open it.",
                storage.path.display()
            );
        }
        let owned = storage.clone();
        if let Err(error) =
            ctx.effect(move || async move { owned.close().await.map_err(Into::into) })
        {
            storage.close().await?;
            return Err(error);
        }
        ctx.provide_at(
            host_key("sqliteStorage"),
            Arc::new(SqliteDispatch(storage.clone())) as Arc<dyn HostDispatch>,
        )?;
        ctx.provide_as::<SqliteStorage>(storage)?;
        Ok(())
    }
}

pub(super) use storage as error;
