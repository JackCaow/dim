use super::{
    arrays,
    compact::{EventColumns, decode_hex32, encode_event_id},
    identities, members, reclaim,
    sqlite::{
        DERIVED_INDEXES, FORMAT, FORMAT_BEFORE_CONTENT_COMPRESSION, FORMAT_BEFORE_PROTECTED_INPUTS,
        LEGACY_V61_FORMAT, SCHEMA, UpgradeStage, WAL_LIMIT_BYTES, error, functions, grew,
        known_format, markers, schema, single_marker, startup_note_path, store_bytes,
        try_lock_database, upgrade_additive_format_in_place, upgrade_legacy_to_v61, violations,
        wal_path, write_startup_progress,
    },
    text,
    timeline::{Row, insert_timeline_event_row, output_row, read_sequence, sql_sequence},
};
use dim_agent_runtime::Result;
use rusqlite::{Connection, OpenFlags, params, params_from_iter, types::Value as SqlValue};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigratedStore {
    pub from: u32,
    pub to: u32,
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub backup: Option<PathBuf>,
}

const TRANSFORMED_TABLES: &[&str] = &[
    "agent_store_format",
    "timeline_events",
    "timeline_snapshots",
    "timeline_content",
    "timeline_array_elements",
    "timeline_output_ids",
    "timeline_text",
    "timeline_text_fts",
    "timeline_text_tails",
    "timeline_text_watermarks",
];

fn sibling_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

fn shm_path(path: &Path) -> PathBuf {
    sibling_with_suffix(path, "-shm")
}

pub(super) fn commit_path(path: &Path) -> PathBuf {
    sibling_with_suffix(path, ".migrate-commit")
}

pub(super) fn has_pending_cutover(path: &Path) -> bool {
    commit_path(path).is_file()
}

fn remove_sqlite_files(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(wal_path(path));
    let _ = std::fs::remove_file(shm_path(path));
}

fn remove_sidecars(path: &Path) -> Result<()> {
    for sidecar in [wal_path(path), shm_path(path)] {
        if let Err(failure) = std::fs::remove_file(&sidecar)
            && failure.kind() != std::io::ErrorKind::NotFound
        {
            return Err(error(failure));
        }
    }
    sync_parent_dir(path)
}

fn file_sha256(path: &Path) -> Result<String> {
    let mut file = File::open(path).map_err(error)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).map_err(error)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[derive(Serialize, Deserialize)]
struct PendingCutover {
    from: u32,
    to: u32,
    before_bytes: u64,
    backup: PathBuf,
    staging_sha256: String,
}

fn write_pending_cutover(path: &Path, cutover: &PendingCutover) -> Result<()> {
    let target = commit_path(path);
    let temp = sibling_with_suffix(path, ".migrate-commit.tmp");
    let encoded = serde_json::to_vec(cutover).map_err(error)?;
    {
        let mut file = File::create(&temp).map_err(error)?;
        file.write_all(&encoded).map_err(error)?;
        file.sync_all().map_err(error)?;
    }
    #[cfg(windows)]
    let _ = std::fs::remove_file(&target);
    std::fs::rename(&temp, &target).map_err(error)?;
    sync_parent_dir(&target)
}

fn read_pending_cutover(path: &Path) -> Result<Option<PendingCutover>> {
    let target = commit_path(path);
    if !target.is_file() {
        return Ok(None);
    }
    let bytes = std::fs::read(&target).map_err(error)?;
    let parsed: PendingCutover = serde_json::from_slice(&bytes).map_err(|failure| {
        error(format!(
            "corrupted migration cutover journal at {}: {failure}",
            target.display()
        ))
    })?;
    Ok(Some(parsed))
}

fn resolve_database_path(path: PathBuf) -> Result<PathBuf> {
    if path.exists() {
        return path.canonicalize().map_err(error);
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.is_dir() {
        return Err(error(format!("No dimcode database at {}", path.display())));
    }
    let file_name = path
        .file_name()
        .ok_or_else(|| error(format!("No dimcode database at {}", path.display())))?;
    Ok(parent.canonicalize().map_err(error)?.join(file_name))
}

fn verify_installed_database(path: &Path, version: u32) -> Result<()> {
    let check = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(error)?;
    check.busy_timeout(Duration::from_secs(5)).map_err(error)?;
    functions(&check)?;
    check.execute_batch("BEGIN").map_err(error)?;
    let schema_ok = known_format(&schema(&check)?, Some(i64::from(version))) == Some(version)
        && markers(&check)? == [i64::from(version)];
    let quick: String = check
        .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
        .map_err(error)?;
    let _ = check.execute_batch("COMMIT");
    check.close().map_err(|(_, failure)| error(failure))?;
    if !schema_ok || quick != "ok" {
        return Err(error(format!(
            "installed v{version} database at {} failed verification ({quick})",
            path.display()
        )));
    }
    Ok(())
}

fn finish_cutover(
    path: &Path,
    cutover: &PendingCutover,
    fault: Option<fn(&str) -> Result<()>>,
) -> Result<MigratedStore> {
    if !matches!(
        cutover.to,
        FORMAT_BEFORE_CONTENT_COMPRESSION | FORMAT_BEFORE_PROTECTED_INPUTS | FORMAT
    ) {
        return Err(error(format!("unsupported cutover target v{}", cutover.to)));
    }
    let staging_v61 = sibling_with_suffix(path, ".migrate-v61");
    let staging_v62 = sibling_with_suffix(path, ".migrate-staging");
    let old_path = sibling_with_suffix(path, ".migrate-old");
    let commit_file = commit_path(path);

    remove_sidecars(path)?;
    if let Some(fault) = fault {
        fault("after_remove_wal")?;
    }

    if staging_v62.is_file() {
        let staging_digest = file_sha256(&staging_v62)?;
        if staging_digest != cutover.staging_sha256 {
            return Err(error(format!(
                "staged v{} database at {} does not match cutover journal; source backup is preserved at {}",
                cutover.to,
                staging_v62.display(),
                cutover.backup.display()
            )));
        }
        #[cfg(windows)]
        {
            if path.is_file() {
                let _ = std::fs::remove_file(&old_path);
                std::fs::rename(path, &old_path).map_err(error)?;
                sync_parent_dir(path)?;
            }
            if let Some(fault) = fault {
                fault("between_renames")?;
            }
            std::fs::rename(&staging_v62, path).map_err(error)?;
            sync_parent_dir(path)?;
            let _ = std::fs::remove_file(&old_path);
            sync_parent_dir(path)?;
        }
        #[cfg(not(windows))]
        {
            std::fs::rename(&staging_v62, path).map_err(error)?;
            sync_parent_dir(path)?;
            let _ = std::fs::remove_file(&old_path);
        }
    } else if path.is_file() {
        let installed_digest = file_sha256(path)?;
        if installed_digest != cutover.staging_sha256 {
            return Err(error(format!(
                "interrupted migration at {} cannot verify installed database; source backup is preserved at {}",
                path.display(),
                cutover.backup.display()
            )));
        }
        let _ = std::fs::remove_file(&old_path);
    } else {
        return Err(error(format!(
            "interrupted migration at {} is missing both staged and canonical files; source backup is preserved at {}",
            path.display(),
            cutover.backup.display()
        )));
    }

    if let Some(fault) = fault {
        fault("after_rename")?;
    }

    remove_sidecars(path)?;
    verify_installed_database(path, cutover.to)?;
    remove_sqlite_files(&staging_v61);
    let _ = std::fs::remove_file(&old_path);
    let _ = std::fs::remove_file(startup_note_path(path));
    if let Err(failure) = std::fs::remove_file(&commit_file)
        && failure.kind() != std::io::ErrorKind::NotFound
    {
        return Err(error(failure));
    }
    sync_parent_dir(path)?;

    Ok(MigratedStore {
        from: cutover.from,
        to: cutover.to,
        before_bytes: cutover.before_bytes,
        after_bytes: store_bytes(path),
        backup: Some(cutover.backup.clone()),
    })
}

fn copy_and_sync(source: &Path, destination: &Path) -> Result<()> {
    std::fs::copy(source, destination).map_err(error)?;
    File::open(destination)
        .map_err(error)?
        .sync_all()
        .map_err(error)?;
    Ok(())
}

fn choose_backup_path(path: &Path, from: u32) -> PathBuf {
    let default = sibling_with_suffix(path, &format!(".v{from}.bak"));
    if !default.exists() {
        return default;
    }
    sibling_with_suffix(
        path,
        &format!(".v{from}.{}.bak", dim_agent_runtime::core::unix_millis()),
    )
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        File::open(parent)
            .map_err(error)?
            .sync_all()
            .map_err(error)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) -> Result<()> {
    Ok(())
}

struct StagingCleanup {
    staging_v61: PathBuf,
    staging_v62: PathBuf,
    commit_file: PathBuf,
    startup_note: PathBuf,
}

impl Drop for StagingCleanup {
    fn drop(&mut self) {
        remove_sqlite_files(&self.staging_v61);
        if !self.commit_file.exists() {
            remove_sqlite_files(&self.staging_v62);
            let _ = std::fs::remove_file(&self.startup_note);
        }
    }
}

fn copy_table_verbatim(src: &Connection, dest: &Connection, table: &str) -> Result<u64> {
    let mut select = src
        .prepare(&format!("SELECT * FROM \"{table}\""))
        .map_err(error)?;
    let columns = select.column_count();
    let placeholders = vec!["?"; columns].join(",");
    let mut insert = dest
        .prepare(&format!("INSERT INTO \"{table}\" VALUES ({placeholders})"))
        .map_err(error)?;
    let mut rows = select.query([]).map_err(error)?;
    let mut copied = 0u64;
    while let Some(row) = rows.next().map_err(error)? {
        let mut values = Vec::with_capacity(columns);
        for index in 0..columns {
            values.push(row.get::<_, SqlValue>(index).map_err(error)?);
        }
        insert.execute(params_from_iter(&values)).map_err(error)?;
        copied += 1;
    }
    Ok(copied)
}

fn copy_content(src: &Connection, dest: &Connection) -> Result<u64> {
    let mut select = src
        .prepare("SELECT session_id, hash, kind, body FROM timeline_content")
        .map_err(error)?;
    let mut insert = dest
        .prepare(
            "INSERT INTO timeline_content(session_id, hash, kind, body) VALUES (?1, ?2, ?3, ?4)",
        )
        .map_err(error)?;
    let mut rows = select.query([]).map_err(error)?;
    let mut copied = 0u64;
    while let Some(row) = rows.next().map_err(error)? {
        let session: String = row.get(0).map_err(error)?;
        let hash_hex: String = row.get(1).map_err(error)?;
        let kind: String = row.get(2).map_err(error)?;
        let body: String = row.get(3).map_err(error)?;
        let hash = decode_hex32(&hash_hex)?;
        insert
            .execute(params![session, &hash[..], kind, body])
            .map_err(error)?;
        copied += 1;
    }
    Ok(copied)
}

fn copy_arrays(src: &Connection, dest: &Connection) -> Result<u64> {
    let mut select = src
        .prepare(
            "SELECT session_id, array_id, element_index, content_ref, array_length \
             FROM timeline_array_elements",
        )
        .map_err(error)?;
    let mut insert = dest
        .prepare(
            "INSERT INTO timeline_array_elements(session_id, array_id, element_index, content_ref, array_length) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .map_err(error)?;
    let mut rows = select.query([]).map_err(error)?;
    let mut copied = 0u64;
    while let Some(row) = rows.next().map_err(error)? {
        let session: String = row.get(0).map_err(error)?;
        let array_hex: String = row.get(1).map_err(error)?;
        let element_index: i64 = row.get(2).map_err(error)?;
        let content_hex: String = row.get(3).map_err(error)?;
        let array_length: Option<i64> = row.get(4).map_err(error)?;
        let array_id = decode_hex32(&array_hex)?;
        let content_ref = decode_hex32(&content_hex)?;
        insert
            .execute(params![
                session,
                &array_id[..],
                element_index,
                &content_ref[..],
                array_length
            ])
            .map_err(error)?;
        copied += 1;
    }
    Ok(copied)
}

fn copy_events(src: &Connection, dest: &Connection) -> Result<u64> {
    let mut select = src
        .prepare(
            "SELECT session_id, branch_id, sequence, last_sequence, kind, body, event_id, context_render, context_state \
             FROM timeline_events ORDER BY session_id, branch_id, sequence",
        )
        .map_err(error)?;
    let mut rows = select.query([]).map_err(error)?;
    let mut copied = 0u64;
    while let Some(row) = rows.next().map_err(error)? {
        let session: String = row.get(0).map_err(error)?;
        let branch: String = row.get(1).map_err(error)?;
        let sequence = read_sequence(row, 2).map_err(error)?;
        let last_sequence = read_sequence(row, 3).map_err(error)?;
        let kind: String = row.get(4).map_err(error)?;
        let body: String = row.get(5).map_err(error)?;
        let legacy_id: Option<String> = row.get(6).map_err(error)?;
        let render: i64 = row.get(7).map_err(error)?;
        let state: i64 = row.get(8).map_err(error)?;
        let parsed: Row = serde_json::from_str(&body).map_err(error)?;
        let mut cols = EventColumns::from_row(&kind, &parsed)?;
        if cols.event_id.is_none()
            && let Some(id) = legacy_id
        {
            let (uuid_id, bytes) = encode_event_id(&id);
            cols.uuid_id = uuid_id;
            cols.event_id = Some(bytes);
        }
        let batch_end = cols.batch_end.max(last_sequence);
        insert_timeline_event_row(
            dest,
            &session,
            &branch,
            sequence,
            last_sequence,
            batch_end,
            &kind,
            &body,
            (render != 0, state != 0),
            &cols,
        )?;
        copied += 1;
    }
    Ok(copied)
}

fn copy_snapshots(src: &Connection, dest: &Connection) -> Result<u64> {
    let mut select = src
        .prepare(
            "SELECT session_id, branch_id, sequence, interpreter, event_id, state \
             FROM timeline_snapshots",
        )
        .map_err(error)?;
    let mut insert = dest
        .prepare(
            "INSERT INTO timeline_snapshots(session_id, branch_id, sequence, interpreter, uuid_id, event_id, state) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .map_err(error)?;
    let mut rows = select.query([]).map_err(error)?;
    let mut copied = 0u64;
    while let Some(row) = rows.next().map_err(error)? {
        let session: String = row.get(0).map_err(error)?;
        let branch: String = row.get(1).map_err(error)?;
        let sequence = read_sequence(row, 2).map_err(error)?;
        let interpreter: String = row.get(3).map_err(error)?;
        let event_id: String = row.get(4).map_err(error)?;
        let state: String = row.get(5).map_err(error)?;
        let (uuid_id, bytes) = encode_event_id(&event_id);
        insert
            .execute(params![
                session,
                branch,
                sql_sequence(sequence)?,
                interpreter,
                uuid_id,
                bytes,
                state
            ])
            .map_err(error)?;
        copied += 1;
    }
    Ok(copied)
}

fn copy_or_rebuild_output_ids(src: &Connection, dest: &Connection, from: u32) -> Result<()> {
    if from >= 40 {
        let mut select = src
            .prepare(
                "SELECT session_id, event_id, branch_id, physical_sequence, logical_sequence \
                 FROM timeline_output_ids",
            )
            .map_err(error)?;
        let mut insert = dest
            .prepare(
                "INSERT INTO timeline_output_ids(session_id, uuid_id, event_id, branch_id, physical_sequence, logical_sequence) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .map_err(error)?;
        let mut rows = select.query([]).map_err(error)?;
        while let Some(row) = rows.next().map_err(error)? {
            let session: String = row.get(0).map_err(error)?;
            let event_id: String = row.get(1).map_err(error)?;
            let branch: String = row.get(2).map_err(error)?;
            let physical = read_sequence(row, 3).map_err(error)?;
            let logical = read_sequence(row, 4).map_err(error)?;
            let (uuid_id, bytes) = encode_event_id(&event_id);
            insert
                .execute(params![
                    session,
                    uuid_id,
                    bytes,
                    branch,
                    sql_sequence(physical)?,
                    sql_sequence(logical)?
                ])
                .map_err(error)?;
        }
    } else {
        let mut select = dest
            .prepare(
                "SELECT session_id, branch_id, sequence, kind, body \
                 FROM timeline_events WHERE kind IN ('step/text', 'step/thinking') \
                 ORDER BY session_id, branch_id, sequence",
            )
            .map_err(error)?;
        let mut rows = select.query([]).map_err(error)?;
        while let Some(row) = rows.next().map_err(error)? {
            let session: String = row.get(0).map_err(error)?;
            let branch: String = row.get(1).map_err(error)?;
            let physical = read_sequence(row, 2).map_err(error)?;
            let kind: String = row.get(3).map_err(error)?;
            let body: String = row.get(4).map_err(error)?;
            if output_row(&kind) {
                identities::row(dest, &session, &branch, physical, &body, u64::MAX)?;
            }
        }
    }
    Ok(())
}

fn table_count(connection: &Connection, table: &str) -> Result<u64> {
    let count: i64 = connection
        .query_row(&format!("SELECT count(*) FROM \"{table}\""), [], |row| {
            row.get(0)
        })
        .map_err(error)?;
    u64::try_from(count).map_err(error)
}

pub fn migrate_store(path: PathBuf) -> Result<MigratedStore> {
    migrate_store_inner(path, None)
}

#[cfg(feature = "testing")]
pub fn migrate_store_with_fault(
    path: PathBuf,
    fault: Option<fn(&str) -> Result<()>>,
) -> Result<MigratedStore> {
    migrate_store_inner(path, fault)
}

fn migrate_store_inner(
    path: PathBuf,
    fault: Option<fn(&str) -> Result<()>>,
) -> Result<MigratedStore> {
    let path = resolve_database_path(path)?;
    let _lease = match try_lock_database(&path)? {
        Ok(lease) => lease,
        Err(()) => {
            return Err(error(format!(
                "another process owns the SQLite database: {}",
                path.display()
            )));
        }
    };
    super::binding::needs_binding(&path, None)?;

    let resumed = if let Some(pending) = read_pending_cutover(&path)? {
        let resumed = finish_cutover(&path, &pending, fault)?;
        if resumed.to == FORMAT {
            return Ok(resumed);
        }
        Some(resumed)
    } else {
        None
    };
    if !path.is_file() {
        return Err(error(format!("No dimcode database at {}", path.display())));
    }

    let before_bytes = store_bytes(&path);
    let (from, source_fk_violations) = {
        let source = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(error)?;
        source.busy_timeout(Duration::from_secs(5)).map_err(error)?;
        functions(&source)?;
        source.execute_batch("BEGIN").map_err(error)?;
        let actual = schema(&source)?;
        let stored_markers = markers(&source).unwrap_or_default();
        let unsupported = || {
            error(format!(
                "unsupported Timeline storage format at {}; the database was not changed",
                path.display()
            ))
        };
        let from = known_format(&actual, single_marker(&stored_markers)).ok_or_else(unsupported)?;
        if stored_markers != [i64::from(from)] {
            return Err(unsupported());
        }
        if from == FORMAT {
            let _ = source.execute_batch("COMMIT");
            source.close().map_err(|(_, failure)| error(failure))?;
            return Ok(MigratedStore {
                from: FORMAT,
                to: FORMAT,
                before_bytes,
                after_bytes: before_bytes,
                backup: None,
            });
        }
        let fk = violations(&source)?;
        let _ = source.execute_batch("COMMIT");
        source.close().map_err(|(_, failure)| error(failure))?;
        (from, fk)
    };

    if from >= FORMAT_BEFORE_CONTENT_COMPRESSION {
        let upgraded = Connection::open(&path).map_err(error)?;
        functions(&upgraded)?;
        upgraded
            .busy_timeout(Duration::from_secs(5))
            .map_err(error)?;
        upgraded.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
        upgrade_additive_format_in_place(&upgraded, from)?;
        upgraded.execute_batch("COMMIT").map_err(error)?;
        if known_format(&schema(&upgraded)?, Some(i64::from(FORMAT))) != Some(FORMAT) {
            return Err(error(
                "in-place migrated native store has an unexpected schema",
            ));
        }
        let _ = upgraded.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
        upgraded.close().map_err(|(_, failure)| error(failure))?;
        return Ok(MigratedStore {
            from: resumed.as_ref().map_or(from, |prior| prior.from),
            to: FORMAT,
            before_bytes: resumed
                .as_ref()
                .map_or(before_bytes, |prior| prior.before_bytes),
            after_bytes: store_bytes(&path),
            backup: resumed.and_then(|prior| prior.backup),
        });
    }

    let staging_v61 = sibling_with_suffix(&path, ".migrate-v61");
    let staging_v62 = sibling_with_suffix(&path, ".migrate-staging");
    let commit_file = commit_path(&path);
    let startup_note = startup_note_path(&path);
    remove_sqlite_files(&staging_v61);
    remove_sqlite_files(&staging_v62);
    let _cleanup = StagingCleanup {
        staging_v61: staging_v61.clone(),
        staging_v62: staging_v62.clone(),
        commit_file,
        startup_note,
    };

    write_startup_progress(&path, from, FORMAT, 1, UpgradeStage::Images);

    let v61_source_path = if from < LEGACY_V61_FORMAT {
        copy_and_sync(&path, &staging_v61)?;
        let source_wal = wal_path(&path);
        if source_wal.is_file() {
            copy_and_sync(&source_wal, &wal_path(&staging_v61))?;
        }
        let staged = Connection::open(&staging_v61).map_err(error)?;
        functions(&staged)?;
        staged.busy_timeout(Duration::from_secs(5)).map_err(error)?;
        staged
            .pragma_update(None, "foreign_keys", false)
            .map_err(error)?;
        staged.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
        let actual = schema(&staged)?;
        upgrade_legacy_to_v61(&staged, &actual, from, &path)?;
        staged.execute_batch("COMMIT").map_err(error)?;
        let _ = staged.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
        staged.close().map_err(|(_, failure)| error(failure))?;
        staging_v61.as_path()
    } else {
        path.as_path()
    };

    let dest = Connection::open(&staging_v62).map_err(error)?;
    functions(&dest)?;
    dest.busy_timeout(Duration::from_secs(5)).map_err(error)?;
    dest.pragma_update(None, "journal_mode", "OFF")
        .map_err(error)?;
    dest.pragma_update(None, "synchronous", "OFF")
        .map_err(error)?;
    dest.pragma_update(None, "foreign_keys", false)
        .map_err(error)?;
    dest.pragma_update(None, "cache_size", -16384)
        .map_err(error)?;
    dest.pragma_update(None, "temp_store", "MEMORY")
        .map_err(error)?;

    let all_schema: Vec<(&str, &str)> = SCHEMA
        .iter()
        .chain(text::SCHEMA)
        .chain(members::SCHEMA)
        .chain(arrays::SCHEMA)
        .chain(identities::SCHEMA)
        .copied()
        .collect();

    for (_, sql) in all_schema
        .iter()
        .filter(|(_, sql)| sql.starts_with("CREATE TABLE "))
    {
        dest.execute_batch(sql).map_err(error)?;
    }
    dest.execute("INSERT INTO agent_store_format VALUES (?1)", [FORMAT])
        .map_err(error)?;

    let (events_copied, content_copied, arrays_copied, snapshots_copied) = {
        let src = Connection::open_with_flags(
            v61_source_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(error)?;
        src.busy_timeout(Duration::from_secs(5)).map_err(error)?;
        functions(&src)?;
        src.execute_batch("BEGIN").map_err(error)?;

        dest.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
        for (name, sql) in &all_schema {
            if sql.starts_with("CREATE TABLE ") && !TRANSFORMED_TABLES.contains(name) {
                copy_table_verbatim(&src, &dest, name)?;
            }
        }
        let content_copied = copy_content(&src, &dest)?;
        let arrays_copied = copy_arrays(&src, &dest)?;
        let events_copied = copy_events(&src, &dest)?;
        let snapshots_copied = copy_snapshots(&src, &dest)?;
        copy_or_rebuild_output_ids(&src, &dest, from)?;
        dest.execute_batch("COMMIT").map_err(error)?;

        let _ = src.execute_batch("COMMIT");
        src.close().map_err(|(_, failure)| error(failure))?;
        (
            events_copied,
            content_copied,
            arrays_copied,
            snapshots_copied,
        )
    };

    if let Some(fault) = fault {
        fault("after_copy")?;
    }

    dest.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
    for (_, sql) in all_schema
        .iter()
        .filter(|(_, sql)| !sql.starts_with("CREATE TABLE "))
    {
        dest.execute_batch(sql).map_err(error)?;
    }
    for (_, sql) in DERIVED_INDEXES {
        dest.execute_batch(sql).map_err(error)?;
    }
    dest.execute_batch("COMMIT").map_err(error)?;

    write_startup_progress(&path, from, FORMAT, 2, UpgradeStage::Index);
    dest.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
    text::backfill(&dest)?;
    dest.execute_batch("COMMIT").map_err(error)?;

    write_startup_progress(&path, from, FORMAT, 3, UpgradeStage::Verify);

    if known_format(&schema(&dest)?, Some(i64::from(FORMAT))) != Some(FORMAT)
        || markers(&dest)? != [i64::from(FORMAT)]
    {
        return Err(error("migrated native store has an unexpected schema"));
    }
    if table_count(&dest, "timeline_events")? != events_copied
        || table_count(&dest, "timeline_content")? != content_copied
        || table_count(&dest, "timeline_array_elements")? != arrays_copied
        || table_count(&dest, "timeline_snapshots")? != snapshots_copied
    {
        return Err(error(
            "migrated native store row counts disagree with source",
        ));
    }
    let integrity: Vec<String> = dest
        .prepare("PRAGMA integrity_check")
        .map_err(error)?
        .query_map([], |row| row.get(0))
        .map_err(error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(error)?;
    if integrity != ["ok"] {
        return Err(error(format!(
            "migrated native store failed integrity_check: {}",
            integrity.join("; ")
        )));
    }
    if let Some((table, parent, before, after)) = grew(violations(&dest)?, &source_fk_violations) {
        return Err(error(format!(
            "the migrated store for {} holds {after} rows of {table} that name no {parent}, against {before} before migration; the database was preserved",
            path.display()
        )));
    }
    reclaim::verify_all_sessions(&dest)?;
    for (table, where_clause) in [
        ("timeline_events", "WHERE event_id IS NOT NULL"),
        ("timeline_snapshots", ""),
        ("timeline_output_ids", ""),
    ] {
        let bad: i64 = dest
            .query_row(
                &format!(
                    "SELECT count(*) FROM {table} {where_clause} {}",
                    if where_clause.is_empty() {
                        "WHERE compact_decode_id(uuid_id, event_id) IS NULL"
                    } else {
                        "AND compact_decode_id(uuid_id, event_id) IS NULL"
                    }
                ),
                [],
                |row| row.get(0),
            )
            .map_err(error)?;
        if bad != 0 {
            return Err(error(format!(
                "migrated {table} contains {bad} undecodable binary event_id rows"
            )));
        }
    }

    dest.flush_prepared_statement_cache();
    dest.pragma_update(None, "journal_mode", "WAL")
        .map_err(error)?;
    dest.pragma_update(None, "synchronous", "FULL")
        .map_err(error)?;
    dest.pragma_update(None, "wal_autocheckpoint", 0)
        .map_err(error)?;
    dest.pragma_update(None, "journal_size_limit", WAL_LIMIT_BYTES)
        .map_err(error)?;
    dest.pragma_update(None, "foreign_keys", true)
        .map_err(error)?;
    #[cfg(target_os = "macos")]
    dest.pragma_update(None, "fullfsync", true).map_err(error)?;
    dest.close().map_err(|(_, failure)| error(failure))?;

    File::open(&staging_v62)
        .map_err(error)?
        .sync_all()
        .map_err(error)?;
    let _ = std::fs::remove_file(wal_path(&staging_v62));
    let _ = std::fs::remove_file(shm_path(&staging_v62));

    let staging_sha256 = file_sha256(&staging_v62)?;

    if let Some(fault) = fault {
        fault("before_swap")?;
    }

    let backup_path = choose_backup_path(&path, from);
    copy_and_sync(&path, &backup_path)?;
    let source_wal = wal_path(&path);
    if source_wal.is_file() {
        copy_and_sync(&source_wal, &wal_path(&backup_path))?;
    }
    sync_parent_dir(&backup_path)?;

    let pending = PendingCutover {
        from,
        to: FORMAT,
        before_bytes,
        backup: backup_path,
        staging_sha256,
    };
    write_pending_cutover(&path, &pending)?;
    if let Some(fault) = fault {
        fault("after_commit_marker")?;
    }

    finish_cutover(&path, &pending, fault)
}
