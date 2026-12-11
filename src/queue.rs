use crate::db_manager::{DbManager, LogEntry};
use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Some error occured with time")
        .as_secs()
}

#[derive(Debug)]
pub struct Job {
    id: u64,
    payload: String,
    attempts: u32,
    taken_at: Option<u64>,
}

impl Job {
    pub fn new(attempts: u32, taken_at: Option<u64>, payload: String, id: u64) -> Self {
        Self {
            id,
            payload,
            attempts,
            taken_at,
        }
    }
}

#[derive(Debug)]
pub struct Queue {
    inprogress_jobs: HashMap<u64, Job>,
    failed_jobs: Vec<Job>,
    pending_jobs: VecDeque<Job>,
    next_id: u64,
    timeout_secs: u64,
    max_attempts: u32,
    db_manager: Option<DbManager>,
}

#[derive(Debug, PartialEq)]
pub enum QueueError {
    JobNotFound,
    JobNotInProgress,
    JobFailed,
    StorageError(String),
}

impl Queue {
    pub fn new(timeout_secs: u64, max_attempts: u32) -> Self {
        Self {
            inprogress_jobs: HashMap::new(),
            failed_jobs: Vec::new(),
            pending_jobs: VecDeque::new(),
            timeout_secs,
            max_attempts,
            next_id: 1,
            db_manager: None,
        }
    }

    pub fn add(&mut self, payload: String) -> Result<u64, QueueError> {
        let id = self.next_id;

        if let Some(db) = &mut self.db_manager {
            if let Err(e) = db.append(&LogEntry::Add {
                id,
                payload: payload.clone(),
            }) {
                return Err(QueueError::StorageError(e));
            }
        }

        self.pending_jobs.push_back(Job::new(0, None, payload, id));
        self.next_id += 1;
        Ok(id)
    }

    pub fn take(&mut self) -> Result<Option<(u64, String)>, QueueError> {
        self.reclaim_expired();

        let id = match self.pending_jobs.front() {
            Some(job) => job.id,
            None => return Ok(None),
        };

        let now = current_timestamp();

        if let Some(db) = &mut self.db_manager {
            if let Err(e) = db.append(&LogEntry::Take { id, taken_at: now }) {
                return Err(QueueError::StorageError(e));
            }
        }

        match self.pending_jobs.pop_front() {
            Some(mut job) => {
                job.attempts += 1;
                job.taken_at = Some(now);
                let payload = job.payload.clone();
                let id = job.id;
                self.inprogress_jobs.insert(id, job);
                Ok(Some((id, payload)))
            }
            None => Ok(None),
        }
    }

    pub fn complete(&mut self, id: u64) -> Result<(), QueueError> {
        self.reclaim_expired();

        if self.inprogress_jobs.contains_key(&id) {
            if let Some(db) = &mut self.db_manager {
                if let Err(e) = db.append(&LogEntry::Confirm { id }) {
                    return Err(QueueError::StorageError(e));
                }
            }
            self.inprogress_jobs.remove(&id);
            return Ok(());
        }

        for i in 0..self.pending_jobs.len() {
            if id == self.pending_jobs[i].id {
                return Err(QueueError::JobNotInProgress);
            }
        }

        for i in 0..self.failed_jobs.len() {
            if id == self.failed_jobs[i].id {
                return Err(QueueError::JobFailed);
            }
        }

        Err(QueueError::JobNotFound)
    }

    pub fn reclaim_expired(&mut self) {
        let now = current_timestamp();
        let mut expired_ids = Vec::new();

        for (&id, job) in &self.inprogress_jobs {
            if let Some(taken_at) = job.taken_at {
                if now.saturating_sub(taken_at) >= self.timeout_secs {
                    expired_ids.push(id);
                }
            }
        }

        expired_ids.sort();

        for id in expired_ids {
            match self.inprogress_jobs.remove(&id) {
                Some(mut job) => {
                    if job.attempts >= self.max_attempts {
                        job.taken_at = None;
                        self.failed_jobs.push(job);
                    } else {
                        job.taken_at = None;
                        self.pending_jobs.push_back(job);
                    }
                }
                None => {}
            }
        }
    }

    pub fn recover(
        entries: Vec<LogEntry>,
        timeout_secs: u64,
        max_attempts: u32,
        db_manager: Option<DbManager>,
    ) -> Self {
        let mut queue = Self::new(timeout_secs, max_attempts);
        let mut max_id: u64 = 0;

        for entry in entries {
            match entry {
                LogEntry::Add { id, payload } => {
                    if id > max_id {
                        max_id = id;
                    }
                    queue.pending_jobs.push_back(Job::new(0, None, payload, id));
                }
                LogEntry::Take { id, taken_at } => {
                    if id > max_id {
                        max_id = id;
                    }

                    let mut found_idx = None;
                    for i in 0..queue.pending_jobs.len() {
                        if queue.pending_jobs[i].id == id {
                            found_idx = Some(i);
                            break;
                        }
                    }

                    if let Some(idx) = found_idx {
                        if let Some(mut job) = queue.pending_jobs.remove(idx) {
                            job.attempts += 1;
                            job.taken_at = Some(taken_at);
                            queue.inprogress_jobs.insert(id, job);
                        }
                    } else if let Some(job) = queue.inprogress_jobs.get_mut(&id) {
                        job.attempts += 1;
                        job.taken_at = Some(taken_at);
                    }
                }
                LogEntry::Confirm { id } => {
                    if id > max_id {
                        max_id = id;
                    }
                    queue.inprogress_jobs.remove(&id);
                }
            }
        }

        queue.next_id = max_id + 1;
        queue.db_manager = db_manager;
        queue.reclaim_expired();
        queue
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_add() {
        let mut q = Queue::new(30, 3);
        assert_eq!(q.add("do job".to_string()), Ok(1));
        assert_eq!(q.add("second job".to_string()), Ok(2));
    }

    #[test]
    fn test_take() {
        let mut q = Queue::new(30, 3);
        q.add("send email".to_string()).unwrap();
        assert_eq!(q.take(), Ok(Some((1, "send email".to_string()))));

        q.add("delete db".to_string()).unwrap();
        assert_eq!(q.take(), Ok(Some((2, "delete db".to_string()))));

        assert_eq!(q.take(), Ok(None));
    }

    #[test]
    fn test_complete() {
        let mut q = Queue::new(30, 3);
        q.add("send email".to_string()).unwrap();
        q.add("delete db".to_string()).unwrap();
        q.add("check logs".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        assert_eq!(q.complete(1), Ok(()));
        assert_eq!(q.complete(2), Ok(()));
        assert_eq!(q.complete(4), Err(QueueError::JobNotFound));
        assert_eq!(q.complete(3), Err(QueueError::JobNotInProgress));

        q.failed_jobs.push(Job::new(3, None, "bad".to_string(), 1));
        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
    }

    #[test]
    fn test_reclaim_expired() {
        use std::time::Duration;

        let mut q = Queue::new(1, 3);
        q.add("play video".to_string()).unwrap();

        assert_eq!(q.take(), Ok(Some((1, "play video".to_string()))));
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), Ok(Some((1, "play video".to_string()))));
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), Ok(Some((1, "play video".to_string()))));
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), Ok(None));
        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
    }

    #[test]
    fn test_persistence_and_recover_across_restart_with_db() {
        let path = "/tmp/test_queue_ram_plus_sqlite.db";
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));

        {
            let db = DbManager::new(path).unwrap();
            let mut q = Queue::recover(Vec::new(), 30, 3, Some(db));

            assert_eq!(q.add("job one".to_string()), Ok(1));
            assert_eq!(q.add("job two".to_string()), Ok(2));
            assert_eq!(q.add("job three".to_string()), Ok(3));

            assert_eq!(q.take(), Ok(Some((1, "job one".to_string()))));
            assert_eq!(q.complete(1), Ok(()));

            assert_eq!(q.take(), Ok(Some((2, "job two".to_string()))));
        }

        let db2 = DbManager::new(path).unwrap();
        let entries = db2.read_all().unwrap();
        let mut recovered = Queue::recover(entries, 30, 3, Some(db2));

        assert_eq!(recovered.complete(1), Err(QueueError::JobNotFound));
        assert_eq!(recovered.complete(2), Ok(()));
        assert_eq!(recovered.take(), Ok(Some((3, "job three".to_string()))));
        assert_eq!(recovered.add("job four".to_string()), Ok(4));

        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));
    }

    #[test]
    fn test_recover_handles_multiple_expired_takes_and_failed() {
        let entries = vec![
            LogEntry::Add {
                id: 1,
                payload: "doomed job".to_string(),
            },
            LogEntry::Take {
                id: 1,
                taken_at: 100,
            },
            LogEntry::Take {
                id: 1,
                taken_at: 140,
            },
            LogEntry::Take {
                id: 1,
                taken_at: 180,
            },
            LogEntry::Add {
                id: 2,
                payload: "retryable job".to_string(),
            },
            LogEntry::Take {
                id: 2,
                taken_at: 180,
            },
        ];

        let mut q = Queue::recover(entries, 30, 3, None);

        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
        assert_eq!(q.take(), Ok(Some((2, "retryable job".to_string()))));
        assert_eq!(q.add("fresh job".to_string()), Ok(3));
    }
}
