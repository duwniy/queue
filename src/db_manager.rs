use rusqlite::{params, Connection};

#[derive(Debug, PartialEq)]
pub enum LogEntry {
    Add { id: u64, payload: String },
    Take { id: u64, taken_at: u64 },
    Confirm { id: u64 },
}

#[derive(Debug)]
pub struct DbManager {
    conn: Connection,
}

impl DbManager {
    pub fn new(path: &str) -> Result<Self, String> {
        let conn = match Connection::open(path) {
            Ok(c) => c,
            Err(e) => return Err(e.to_string()),
        };

        if let Err(e) = conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             CREATE TABLE IF NOT EXISTS queue_log (
                 seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                 action   TEXT NOT NULL,
                 job_id   INTEGER NOT NULL,
                 payload  TEXT,
                 taken_at INTEGER
             );",
        ) {
            return Err(e.to_string());
        }

        Ok(Self { conn })
    }

    pub fn append(&mut self, entry: &LogEntry) -> Result<(), String> {
        let result = match entry {
            LogEntry::Add { id, payload } => self.conn.execute(
                "INSERT INTO queue_log (action, job_id, payload, taken_at) VALUES ('ADD', ?1, ?2, NULL)",
                params![*id as i64, payload],
            ),
            LogEntry::Take { id, taken_at } => self.conn.execute(
                "INSERT INTO queue_log (action, job_id, payload, taken_at) VALUES ('TAKE', ?1, NULL, ?2)",
                params![*id as i64, *taken_at as i64],
            ),
            LogEntry::Confirm { id } => self.conn.execute(
                "INSERT INTO queue_log (action, job_id, payload, taken_at) VALUES ('CONFIRM', ?1, NULL, NULL)",
                params![*id as i64],
            ),
        };

        match result {
            Ok(_) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    pub fn read_all(&self) -> Result<Vec<LogEntry>, String> {
        let mut stmt = match self.conn.prepare(
            "SELECT action, job_id, payload, taken_at FROM queue_log ORDER BY seq ASC",
        ) {
            Ok(s) => s,
            Err(e) => return Err(e.to_string()),
        };

        let rows = match stmt.query_map([], |row| {
            let action: String = row.get(0)?;
            let job_id: i64 = row.get(1)?;
            let payload: Option<String> = row.get(2)?;
            let taken_at: Option<i64> = row.get(3)?;
            Ok((action, job_id as u64, payload, taken_at))
        }) {
            Ok(r) => r,
            Err(e) => return Err(e.to_string()),
        };

        let mut entries = Vec::new();

        for row in rows {
            let (action, id, payload, taken_at) = match row {
                Ok(data) => data,
                Err(e) => return Err(e.to_string()),
            };

            match action.as_str() {
                "ADD" => match payload {
                    Some(p) => entries.push(LogEntry::Add { id, payload: p }),
                    None => return Err("CorruptedLog: ADD missing payload".to_string()),
                },
                "TAKE" => match taken_at {
                    Some(t) => entries.push(LogEntry::Take {
                        id,
                        taken_at: t as u64,
                    }),
                    None => return Err("CorruptedLog: TAKE missing taken_at".to_string()),
                },
                "CONFIRM" => entries.push(LogEntry::Confirm { id }),
                _ => return Err("CorruptedLog: unknown action".to_string()),
            }
        }

        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_db_append_and_read_all() {
        let mut db = DbManager::new(":memory:").unwrap();

        db.append(&LogEntry::Add {
            id: 1,
            payload: "send email to user".to_string(),
        })
        .unwrap();
        db.append(&LogEntry::Take {
            id: 1,
            taken_at: 1700000000,
        })
        .unwrap();
        db.append(&LogEntry::Confirm { id: 1 }).unwrap();

        let entries = db.read_all().unwrap();
        assert_eq!(
            entries,
            vec![
                LogEntry::Add {
                    id: 1,
                    payload: "send email to user".to_string()
                },
                LogEntry::Take {
                    id: 1,
                    taken_at: 1700000000
                },
                LogEntry::Confirm { id: 1 },
            ]
        );
    }

    #[test]
    fn test_db_persists_on_disk_across_reopen() {
        let path = "/tmp/test_queue_log_sqlite.db";
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));

        {
            let mut db = DbManager::new(path).unwrap();
            db.append(&LogEntry::Add {
                id: 1,
                payload: "job on disk".to_string(),
            })
            .unwrap();
            db.append(&LogEntry::Take {
                id: 1,
                taken_at: 1700000123,
            })
            .unwrap();
        }

        let db_reopened = DbManager::new(path).unwrap();
        let entries = db_reopened.read_all().unwrap();
        assert_eq!(
            entries,
            vec![
                LogEntry::Add {
                    id: 1,
                    payload: "job on disk".to_string()
                },
                LogEntry::Take {
                    id: 1,
                    taken_at: 1700000123
                },
            ]
        );

        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));
    }
}
