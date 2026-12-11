use crate::handler::handle_client; 
use crate::queue::Queue; 
use std::net::TcpListener; 

pub fn run(addr: &str, queue: &mut Queue) -> Result<(), String> {
    
    match TcpListener::bind(addr) {
        
        Ok(listener) => { 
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