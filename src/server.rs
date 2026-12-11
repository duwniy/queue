use crate::handler::handle_client; 
use crate::queue::Queue; 
use std::net::TcpListener; 

pub fn run(addr: &str, queue: &mut Queue) -> Result<(), String> {
    
    let listener = match TcpListener::bind(addr) {
        Ok(listener) => listener, 
        Err(e) => return Err(format!("Failed to bind {addr}: {e}")),
    };

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => handle_client(stream, queue),
            Err(e) => eprintln!("Connection error: {e}"),
        } 
    }

    Ok(())

}