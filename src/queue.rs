use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

fn current_timestamp() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).expect("Some error occured with time").as_secs()
}

#[derive(Debug)]
pub struct Job {
    id: u64,
    payload: String, 
    attempts: u32, 
    taken_at: Option<u64>,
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

    pub fn add(&mut self, payload: String) -> u64 {
        
            let id = self.next_id;
            self.pending_jobs.push_back(Job::new(0, None, payload, id));
            self.next_id += 1;
            return id;

    }

    pub fn take(&mut self) -> Option<(u64, String)> {

        self.reclaim_expired();
        
        match self.pending_jobs.pop_front() {   
            Some(mut job) => {  job.attempts += 1; 
                job.taken_at = Some(current_timestamp());
                let payload = job.payload.clone();
                let id = job.id; 
                self.inprogress_jobs.insert(id, job);
                Some((id, payload))
            }, 
            None => None
        }
 
    }

    pub fn complete(&mut self, id: u64) -> Result<(), QueueError> {
        self.reclaim_expired();
        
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test] 
    fn test_add() {
        let mut q = Queue::new(30, 3);
        assert_eq!(q.add("do job".to_string()), 1);
        assert_eq!(q.add("second job".to_string()), 2);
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

        q.failed_jobs.push(Job::new(3, None, "bad".to_string(), 1));
        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
    }

    #[test]
    fn test_reclaim_expired() {
        use std::time::Duration;
        
        let mut q = Queue::new(1, 3); 
        let a = q.add("play video".to_string()); 

        assert_eq!(q.take(), Some((1, "play video".to_string())));
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), Some((1, "play video".to_string())));
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), Some((1, "play video".to_string())));        
        std::thread::sleep(Duration::from_secs(1));

        assert_eq!(q.take(), None);        
        assert_eq!(q.complete(1), Err(QueueError::JobFailed));
    }

}

