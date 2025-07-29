
use actix_web::{get, web, App, HttpResponse, HttpServer, Responder};
use redis::AsyncCommands;
use scylla::{Session, SessionBuilder};
use std::sync::Arc;

#[get("/get")]
async fn get_data(
    session: web::Data<Arc<Session>>,
    redis: web::Data<Arc<redis::Client>>,
) -> impl Responder {
    let mut redis_conn = match redis.get_async_connection().await {
        Ok(conn) => conn,
        Err(e) => return HttpResponse::InternalServerError().body(format!("Redis error: {}", e)),
    };

    // Step 1: Try getting value from Redis
    let cached: redis::RedisResult<Option<String>> = redis_conn.get("username").await;

    if let Ok(Some(val)) = cached {
        return HttpResponse::Ok().body(format!("(cached) Value: {}", val));
    }

    // Step 2: Not in Redis → Fetch from ScyllaDB
    let result = session
        .query("SELECT name FROM myks.users LIMIT 1", &[])
        .await;

    match result {
        Ok(res) => {
            if let Some(row) = res.rows.and_then(|mut r| r.pop()) {
                let name: String = row.columns[0].as_ref().unwrap().as_text().unwrap().to_string();

                // Step 3: Save to Redis with TTL = 30 seconds
                let _: () = redis_conn
                    .set_ex("username", name.clone(), 30)
                    .await
                    .unwrap_or_default();

                HttpResponse::Ok().body(format!("(fresh) Value: {}", name))
            } else {
                HttpResponse::NotFound().body("No data found in ScyllaDB")
            }
        }
        Err(e) => HttpResponse::InternalServerError().body(format!("Scylla error: {}", e)),
    }
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Step 1: ScyllaDB setup
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await
        .expect("ScyllaDB connection failed");

    session
        .query(
            "CREATE KEYSPACE IF NOT EXISTS myks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};",
            &[],
        )
        .await
        .unwrap();

    session
        .query("CREATE TABLE IF NOT EXISTS myks.users (name TEXT PRIMARY KEY);", &[])
        .await
        .unwrap();

    session
        .query("INSERT INTO myks.users (name) VALUES ('Venkatesh');", &[])
        .await
        .unwrap_or_default();

    // Step 2: Redis setup
    let redis_client =
        redis::Client::open("redis://127.0.0.1/").expect("Failed to connect to Redis");

    let session_data = web::Data::new(Arc::new(session));
    let redis_data = web::Data::new(Arc::new(redis_client));

    println!("Server running at http://127.0.0.1:9080/");
    HttpServer::new(move || {
        App::new()
            .app_data(session_data.clone())
            .app_data(redis_data.clone())
            .service(get_data)
    })
    .bind(("127.0.0.1", 9080))?
    .run()
    .await
}
