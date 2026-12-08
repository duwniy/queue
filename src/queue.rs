use std::collections::{HashMap, VecDeque};



#[derive(Debug)]
pub struct Job {
    id: u64,
    payload: String, 
    status: JobStatus,
    attempts: u32, 
    taken_at: Option<u64>,
}

#[derive(Debug, PartialEq)]
pub enum JobStatus {
    Pending, 
    InProgress, 
    Failed, 
}

#[derive(Debug)]
pub struct Queue {
    inprogress_jobs: HashMap<u64, Job>,
    failed_jobs: Vec<Job>, 
    pending_jobs: VecDeque<Job>, 
    next_id: u64, 
    timeout_secs: u64, 
    max_attempts: u32,  
}

#[derive(Debug, PartialEq)]
pub enum QueueError {
    InvalidPayload, 
    JobNotFound, 
    JobNotInProgress, 
    JobFailed,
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
        }

    }

    pub fn add(&mut self, payload: String) -> Result<u64, QueueError> {

        if payload.trim().is_empty() || payload.contains("\r") || payload.contains("\n") {
            Err(QueueError::InvalidPayload)
        } else {
            let id = self.next_id;
            self.pending_jobs.push_back(Job::new(JobStatus::Pending, 0, None, payload, id));
            self.next_id += 1;
            Ok(id)
        }

    }

    pub fn take(&mut self) -> Option<(u64, String)> {
        
        match self.pending_jobs.pop_front() {
            Some(mut job) => {
                job.status = JobStatus::InProgress;
                job.attempts += 1; 
                job.taken_at = Some(0);
                let payload = job.payload.clone();
                let id = job.id; 
                self.inprogress_jobs.insert(id, job);
                Some((id, payload))
            }
            None => None 
        }
 
    }

    pub fn complete(&mut self, id: u64) -> Result<(), QueueError> {
        
        match self.inprogress_jobs.remove(&id) {
            Some(_) => Ok(()),
            None => {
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
        }

    }

}

impl Job {
   
    pub fn new(status: JobStatus, attempts: u32, taken_at: Option<u64>, payload: String, id: u64) -> Self {
        
        Self {
            id, 
            payload, 
            status, 
            attempts,
            taken_at, 
        }

    
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] 
    fn test_add() {
        let mut q = Queue::new(30, 3);
        assert_eq!(q.add("do job".to_string()), Ok(1));
        assert_eq!(q.add(" ".to_string()), Err(QueueError::InvalidPayload));
        assert_eq!(q.add("\n".to_string()), Err(QueueError::InvalidPayload));
        assert_eq!(q.add("\r".to_string()), Err(QueueError::InvalidPayload));
    }

    #[test]
    fn test_take() {
        let mut q = Queue::new(30, 3);
        let a = q.add("send email".to_string());
        assert_eq!(q.take(), Some((1, "send email".to_string())));

        let b = q.add("delete db".to_string());
        assert_eq!(q.take(), Some((2, "delete db".to_string())));

        assert_eq!(q.take(), None);
    }

    #[test]
    fn test_complete() {
        let mut q = Queue::new(30, 3); 
        let a = q.add("send email".to_string());
        let b = q.add("delete db".to_string());
        let c = q.add("check logs".to_string());
        let aa = q.take();
        let bb = q.take();

        assert_eq!(q.complete(1), Ok(()));
        assert_eq!(q.complete(2), Ok(()));
        assert_eq!(q.complete(4), Err(QueueError::JobNotFound));
        assert_eq!(q.complete(3), Err(QueueError::JobNotInProgress));

        q.failed_jobs.push(Job::new(JobStatus::Failed, 3, None, "bad".to_string(), 1));
        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
    }

}

