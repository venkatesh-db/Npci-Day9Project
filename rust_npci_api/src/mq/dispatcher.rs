
use tokio::sync::broadcast;

pub fn setup_broadcast() -> broadcast::Sender<String> {
    let (tx, _rx) = broadcast::channel(100);
    tx
}
