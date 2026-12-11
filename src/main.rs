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

    let entries = match db.read_all() {
        Ok(entries) => entries,
        Err(e) => {
            eprintln!("Failed to read log from database: {e}");
            return;
        }
    };

    let mut queue = Queue::recover(entries, 30, 3, Some(db));

    if let Err(e) = server::run("127.0.0.1:7878", &mut queue) {
        eprintln!("Server error: {e}");
    }
}
