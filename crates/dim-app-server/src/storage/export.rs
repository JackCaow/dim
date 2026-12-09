use super::{
    SqliteStorage,
    codec::{CONTENT_BUDGET_BYTES, Reader},
    sqlite::error,
    timeline::read_range,
};
use dim_agent_runtime::{BranchRecord, Result, TimelineKey, TimelineTrace};
use dim_agent_types::AgentEvent;
use serde::Serialize;
use std::{io::Write, path::PathBuf, sync::Arc};

const EXPORT_VERSION: u32 = 1;
const EVENTS_PER_PAGE: u64 = 256;

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Line<'a> {
    Header {
        export: u32,
        session_id: &'a str,
        store_format: u32,
        sensitive: bool,
    },
    Branch {
        info: &'a BranchRecord,
        head: u64,
    },
    Event {
        branch_id: &'a str,
        event: &'a AgentEvent,
        trace: Option<&'a TimelineTrace>,
        batch_end: u64,
    },
    End {
        branches: usize,
        events: u64,
    },
}

pub async fn export_timeline(path: PathBuf, session: &str, out: &mut impl Write) -> Result<()> {
    let (db, format) = SqliteStorage::open_read_only(path)?;
    let written = write(&db, format, session, out).await;
    let closed = db.close().await;
    written.and(closed)
}

async fn write(
    db: &Arc<SqliteStorage>,
    format: u32,
    session: &str,
    out: &mut impl Write,
) -> Result<()> {
    super::binding::needs_binding(&db.path.canonicalize().map_err(error)?, None)?;
    let id = session.to_owned();
    let exists = db
        .run(move |connection| {
            connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id = ?1)",
                    [&id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(error)
        })
        .await?;
    if !exists {
        return Err(error(format!(
            "Session {session} is not in {}",
            db.path.display()
        )));
    }
    let mut reader = Reader::with_format(
        CONTENT_BUDGET_BYTES,
        format >= super::sqlite::FORMAT_BEFORE_CONTENT_COMPRESSION,
        db.encoded_content,
    );
    let branches = db.branches(session.to_owned()).await?;
    line(
        out,
        &Line::Header {
            export: EXPORT_VERSION,
            session_id: session,
            store_format: format,
            sensitive: true,
        },
    )?;
    for branch in &branches {
        line(
            out,
            &Line::Branch {
                info: &branch.info,
                head: branch.sequence,
            },
        )?;
    }
    let mut events = 0;
    for branch in &branches {
        let key = TimelineKey {
            session_id: session.to_owned(),
            branch_id: branch.info.id.clone(),
        };
        let mut next = 1;
        let mut expected = 1;
        let mut batch_end = 0;
        while next <= branch.sequence {
            let last = branch.sequence.min(next + EVENTS_PER_PAGE - 1);
            for record in read_range(db, &mut reader, &key, next..=last, false).await? {
                let sequence = record.event.sequence;
                if sequence != expected {
                    return Err(error("Timeline export contains a sequence gap"));
                }
                if batch_end < sequence {
                    batch_end = record.batch_end;
                }
                if record.batch_end != batch_end
                    || batch_end < sequence
                    || batch_end > branch.sequence
                {
                    return Err(error("Timeline export contains an invalid batch boundary"));
                }
                expected += 1;
                line(
                    out,
                    &Line::Event {
                        branch_id: &key.branch_id,
                        event: &record.event,
                        trace: record.trace.as_ref(),
                        batch_end: record.batch_end,
                    },
                )?;
                events += 1;
            }
            next = last + 1;
        }
        if expected != branch.sequence + 1 || batch_end != branch.sequence {
            return Err(error("Timeline export does not reach the branch head"));
        }
    }
    line(
        out,
        &Line::End {
            branches: branches.len(),
            events,
        },
    )?;
    out.flush().map_err(error)
}

fn line(out: &mut impl Write, line: &Line) -> Result<()> {
    serde_json::to_writer(&mut *out, line).map_err(error)?;
    out.write_all(b"\n").map_err(error)
}
