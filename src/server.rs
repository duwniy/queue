use std::net::{TcpListener, TcpStream}; 
use std::io::{BufRead, BufReader, Write}; 
use crate::queue::{Queue, QueueError};


#[derive(Debug, PartialEq)]
enum Command {
    Add(String),
    Take, 
    Completed(u64), 
}

pub fn run(addr: &str, queue: &mut Queue) -> Result<(), String> {
    
    match TcpListener::bind(addr) {
        
        Ok(mut listener) => {
            for stream in listener.incoming() {
                match stream {
                    Ok(stream) => handle_client(stream, queue),
                    Err(e) =>  eprintln!("Connection error: {e}"),
                }
               
            }
            Ok(())
        },
        Err(e) => Err(e.to_string())
    }


}

fn parse_command(line: &str) -> Result<Command, String> {
    
    let clean = line.trim_end_matches('\n').trim_end_matches('\r');
     
    if clean == "TAKE" {
        Ok(Command::Take)
    } else if let Some(payload) = clean.strip_prefix("ADD ") {
        
        if payload.trim().is_empty() || payload.contains('\r') || payload.contains('\n') {
            Err("InvalidPayload".to_string())
        } else {
            Ok(Command::Add(payload.to_string())) 
        }

    } else if let Some(payload) = clean.strip_prefix("COMPLETED ") {
        
        match payload.parse::<u64>() {
            Ok(id) => Ok(Command::Completed(id)), 
            Err(_) => Err("InvalidId".to_string()),
        }

    } else {
        Err("CommandNotFound".to_string())
    }

}

fn handle_client(mut stream: TcpStream, queue: &mut Queue) {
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

        let bytes = match reader.read_line(&mut line) {
            Ok(n) => n,
            Err(e) => {
                eprintln!("Read error: {e}");
                break;
            }
        };

        if bytes == 0 {
            break;
        }

        let response = handle_line(&line, queue);

        if let Err(e) = stream.write_all(response.as_bytes()) {
            eprintln!("Write error: {e}");
            break;
        }

        if let Err(e) = stream.flush() {
            eprintln!("Flush error: {e}");
            break;
        }
    }
}

fn handle_line(line: &str, queue: &mut Queue) -> String {
    match parse_command(line) {
        Ok(Command::Add(payload)) => {
            let id = queue.add(payload);
            format!("OK {}\n", id)
        }
        Ok(Command::Take) => match queue.take() {
            Some((id, payload)) => format!("JOB {} {}\n", id, payload),
            None => "EMPTY\n".to_string(),
        },
        Ok(Command::Completed(id)) => match queue.complete(id) {
            Ok(_) => "OK\n".to_string(),
            Err(QueueError::JobNotInProgress) => "ERR JobNotInProgress\n".to_string(),
            Err(QueueError::JobFailed) => "ERR JobFailed\n".to_string(),
            Err(QueueError::JobNotFound) => "ERR JobNotFound\n".to_string(),
        },
        Err(msg) => format!("ERR {}\n", msg),
    }
}


