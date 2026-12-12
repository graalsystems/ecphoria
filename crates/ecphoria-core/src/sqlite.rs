//! What the embedded SQLite stores (state, runs, lexical index) share when they open a file.

use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode};

/// How long an opener waits for another one to finish with the file.
const OPEN_WAIT: Duration = Duration::from_secs(5);

/// Put a freshly opened connection in WAL mode with `synchronous=NORMAL`, waiting for a
/// concurrent opener instead of failing.
///
/// Two connections that open the same new file at once both ask for the lock the switch to WAL
/// needs. SQLite answers one of them `database is locked` at once, without calling the busy
/// handler (waiting would be a deadlock), so `busy_timeout` alone does not cover this: the
/// switch is retried here until [`OPEN_WAIT`] has passed. It matters because a store that cannot
/// be opened stops the start: without the retry, a second process on the same volume (or a test
/// next to this one) could turn a race into a refusal to start.
pub(crate) fn open_in_wal(conn: &Connection) -> rusqlite::Result<()> {
    conn.busy_timeout(OPEN_WAIT)?;
    let started = Instant::now();
    let mut pause = Duration::from_millis(2);
    loop {
        match conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;") {
            Ok(()) => return Ok(()),
            Err(e) if is_contention(&e) && started.elapsed() < OPEN_WAIT => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(Duration::from_millis(100));
            }
            Err(e) => return Err(e),
        }
    }
}

fn is_contention(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}
