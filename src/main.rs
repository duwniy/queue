mod queue;
mod server;

fn main() {
    let mut queue = queue::Queue::new(30, 3); 
    if let Err(e) = server::run("127.0.0.1:7878", &mut queue) {
        eprintln!("Server error: {e}");
    }
}
