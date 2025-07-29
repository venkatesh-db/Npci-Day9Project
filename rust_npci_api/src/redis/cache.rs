
use redis::AsyncCommands;

pub async fn cache_user(redis: &redis::Client, id: i32, name: &str) {
    let mut con = redis.get_async_connection().await.unwrap();
    let _: () = con.set(format!("user:{}", id), name).await.unwrap();
}
