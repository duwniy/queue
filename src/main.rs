mod db_manager;
mod handler;
mod protocol;
mod queue;
mod server;

use db_manager::DbManager;
use queue::Queue;

fn main() {
    let db = match DbManager::new("queue.db") {
        Ok(db) => db,
        Err(e) => {
            eprintln!("Failed to open database: {e}");
            return;
        }
    };

    let data = match db.read_all() {
        Ok(data) => data,
        Err(e) => {
            eprintln!("Failed to read log from database: {e}");
            return;
        }
    };

    let mut queue = Queue::recover(data, 30, 3, Some(db));

    match server::run("127.0.0.1:8787", &mut queue) {
        Ok(_) => {}, 
        Err(e) => eprintln!("Server error: {e}"),
    }

}
