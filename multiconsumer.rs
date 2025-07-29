
//tokio = { version = "1.37", features = ["full"] }

use tokio::sync::broadcast;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() {
    let (tx, _) = broadcast::channel::<String>(16);

    // Spawn 3 consumers
    for id in 0..3 {
        let mut rx = tx.subscribe();
        tokio::spawn(async move {
            while let Ok(msg) = rx.recv().await {
                println!("Consumer {} got: {}", id, msg);
            }
        });
    }

    // Producer task
    for i in 0..5 {
        let msg = format!("Message {}", i);
        println!("Producer sent: {}", msg);
        tx.send(msg).unwrap();
        sleep(Duration::from_millis(500)).await;
    }

    // Give consumers time
    sleep(Duration::from_secs(2)).await;
}
