use crate::queue::{Queue, QueueError}; 
use crate::protocol::{Command, parse_command};
use std::net::{TcpStream};
use std::io::{BufReader, Write, BufRead};

pub fn handle_client(mut stream: TcpStream, queue: &mut Queue) {
    
    let mut reader = match stream.try_clone() {
        Ok(flow) => BufReader::new(flow),
        Err(e) => {
            eprintln!("Clone error: {e}");
            return;
        }
    };

    let mut line = String::new();

    loop {
        line.clear();

        let bytes = read_next_line(&mut line, &mut reader);

        if bytes == 0 {
            break;
        }

        let resp = response(&line, queue);

        if let Err(e) = stream.write_all(resp.as_bytes()) {
            eprintln!("Write error: {e}");
            break;
        }

        if let Err(e) = stream.flush() {
            eprintln!("Flush error: {e}");
            break;
        }
    }
}

pub fn read_next_line(line: &mut String, buf_reader: &mut BufReader<TcpStream>) -> usize {
    match buf_reader.read_line(line) {
        Ok(n) => n,
        Err(e) => {
            eprintln!("Read error: {e}");
            0
        }
    }
}

pub fn response(line: &str, queue: &mut Queue) -> String {
    match parse_command(line) {
        Ok(Command::Add(payload)) => match queue.add(payload) {
            Ok(id) => format!("OK {}\n", id),
            Err(QueueError::StorageError(_)) => "ERR StorageError\n".to_string(),
            Err(_) => "ERR QueueError\n".to_string(),
        },
        Ok(Command::Take) => match queue.take() {
            Ok(Some((id, payload))) => format!("JOB {} {}\n", id, payload),
            Ok(None) => "EMPTY\n".to_string(),
            Err(QueueError::StorageError(_)) => "ERR StorageError\n".to_string(),
            Err(_) => "ERR QueueError\n".to_string(),
        },
        Ok(Command::Confirm(id)) => match queue.complete(id) {
            Ok(_) => "OK\n".to_string(),
            Err(QueueError::JobNotInProgress) => "ERR JobNotInProgress\n".to_string(),
            Err(QueueError::JobFailed) => "ERR JobFailed\n".to_string(),
            Err(QueueError::JobNotFound) => "ERR JobNotFound\n".to_string(),
            Err(QueueError::StorageError(_)) => "ERR StorageError\n".to_string(),
        },
        Err(msg) => format!("ERR {}\n", msg),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db_manager::DbManager;
    use std::fs;

    #[test]
    fn test_handle_line_flow() {
        let mut q = Queue::new(30, 3);

        assert_eq!(response("TAKE\n", &mut q), "EMPTY\n");
        assert_eq!(response("ADD resize image\n", &mut q), "OK 1\n");
        assert_eq!(response("CONFIRM 1\n", &mut q), "ERR JobNotInProgress\n");
        assert_eq!(response("TAKE\n", &mut q), "JOB 1 resize image\n");
        assert_eq!(response("CONFIRM 1\n", &mut q), "OK\n");
        assert_eq!(response("CONFIRM 1\n", &mut q), "ERR JobNotFound\n");
        assert_eq!(response("PING\n", &mut q), "ERR CommandNotFound\n");
    }

    #[test]
    fn test_end_to_end_crash_and_restart_via_handler() {
        let path = "/tmp/test_handler_ram_sqlite_crash.db";
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));

        {
            let db = DbManager::new(path).unwrap();
            let mut q = Queue::recover(Vec::new(), 30, 3, Some(db));

            assert_eq!(response("ADD alpha\n", &mut q), "OK 1\n");
            assert_eq!(response("ADD beta\n", &mut q), "OK 2\n");
            assert_eq!(response("TAKE\n", &mut q), "JOB 1 alpha\n");
            assert_eq!(response("CONFIRM 1\n", &mut q), "OK\n");
        }

        let db_after = DbManager::new(path).unwrap();
        let entries = db_after.read_all().unwrap();
        let mut q_after = Queue::recover(entries, 30, 3, Some(db_after));

        assert_eq!(response("TAKE\n", &mut q_after), "JOB 2 beta\n");
        assert_eq!(response("ADD gamma\n", &mut q_after), "OK 3\n");
        assert_eq!(response("CONFIRM 2\n", &mut q_after), "OK\n");
        assert_eq!(response("TAKE\n", &mut q_after), "JOB 3 gamma\n");

        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{path}-wal"));
        let _ = fs::remove_file(format!("{path}-shm"));
    }
}
