use std::fs::{File, OpenOptions}; 
use std::io::{BufRead, BufReader, Write}; 

#[derive(Debug, PartialEq)]
pub enum LogEntry {
    Add{id: u64, payload: String}, 
    Take{id: u64, taken_at: u64}, 
    Confirm{id: u64},
}

#[derive(Debug)]
pub struct FileManager {
    path: String, 
    file: File, 
}

impl FileManager {
    
    pub fn new(path: &str) -> Result<Self, String> {
        
        match OpenOptions::new()
            .create(true)
            .append(true) 
            .open(path) {

                Ok(file) => Ok (
                    Self {
                        path: path.to_string(), 
                        file, 
                    } ),
                Err(e) => Err(e.to_string()),

        }
    }

    pub fn append(&mut self, entry: &LogEntry) -> Result<(), String> {

        let line = match entry {
            LogEntry::Add { id, payload } => format!("ADD {} {}\n", id, payload),
            LogEntry::Take { id, taken_at } => format!{"TAKE {} {}\n", id, taken_at}, 
            LogEntry::Confirm { id } => format!("CONFIRM {}\n", id), 
        };
            
        if let Err(e) = self.file.write_all(line.as_bytes()) {
            return Err(e.to_string());
        }

        if let Err(e) = self.file.flush() {
            return Err(e.to_string());
        }

        Ok(())

    }

    pub fn read_all(&self) -> Result<Vec<LogEntry>, String> {
        
        let read_file = match File::open(&self.path) {
            Ok(f) => f, 
            Err(e) => return Err(e.to_string()), 
        };


        let mut reader = BufReader::new(read_file); 
        let mut entries = Vec::new(); 
        let mut line = String::new();

        loop {
            line.clear();

            match reader.read_line(&mut line) {
                Ok(0) => break, 
                Ok(_) => {
                    
                    if !line.ends_with("\n") {
                        break;
                    }

                    match parse_entry(&line) {
                        Ok(entry) => entries.push(entry),
                        Err(e) => return Err(e),
                    }
                }

                Err(e) => return Err(e.to_string()),
            }
        }

        Ok(entries)

    }

}

fn parse_entry(line: &str) -> Result<LogEntry, String> {
    let clean = line.trim_end_matches('\n').trim_end_matches('\r');

    if let Some(rest) = clean.strip_prefix("ADD ") {
        match rest.split_once(' ') {
            Some((id_str, payload)) => match id_str.parse::<u64>() {
                Ok(id) => Ok(LogEntry::Add {
                    id,
                    payload: payload.to_string(),
                }),
                Err(_) => Err("CorruptedLog".to_string()),
            },
            None => Err("CorruptedLog".to_string()),
        }
    } else if let Some(rest) = clean.strip_prefix("TAKE ") {
        match rest.split_once(' ') {
            Some((id_str, time_str)) => match (id_str.parse::<u64>(), time_str.parse::<u64>()) {
                (Ok(id), Ok(taken_at)) => Ok(LogEntry::Take { id, taken_at }),
                _ => Err("CorruptedLog".to_string()),
            },
            None => Err("CorruptedLog".to_string()),
        }
    } else if let Some(id_str) = clean.strip_prefix("CONFIRM ") {
        match id_str.parse::<u64>() {
            Ok(id) => Ok(LogEntry::Confirm { id }),
            Err(_) => Err("CorruptedLog".to_string()),
        }
    } else {
        Err("CorruptedLog".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_append_and_read_all() {
        let path = "/tmp/test_queue_wal_roundtrip.log";
        let _ = fs::remove_file(path);

        let mut fm = FileManager::new(path).unwrap();
        fm.append(&LogEntry::Add {
            id: 1,
            payload: "send email to user".to_string(),
        })
        .unwrap();
        fm.append(&LogEntry::Take {
            id: 1,
            taken_at: 1700000000,
        })
        .unwrap();
        fm.append(&LogEntry::Confirm { id: 1 }).unwrap();

        let entries = fm.read_all().unwrap();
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

        let _ = fs::remove_file(path);
    }

    #[test]
    fn test_truncated_last_line_is_ignored() {
        let path = "/tmp/test_queue_wal_truncated.log";
        let _ = fs::remove_file(path);

        fs::write(path, "ADD 1 good job\nTAKE 1 170000").unwrap();

        let fm = FileManager::new(path).unwrap();
        let entries = fm.read_all().unwrap();

        assert_eq!(
            entries,
            vec![LogEntry::Add {
                id: 1,
                payload: "good job".to_string()
            }]
        );

        let _ = fs::remove_file(path);
    }

    #[test]
    fn test_corrupted_complete_line_returns_error() {
        let path = "/tmp/test_queue_wal_corrupted.log";
        let _ = fs::remove_file(path);

        fs::write(path, "ADD 1 good job\nBROKEN LINE\n").unwrap();

        let fm = FileManager::new(path).unwrap();
        assert_eq!(fm.read_all(), Err("CorruptedLog".to_string()));

        let _ = fs::remove_file(path);
    }
}