
// main.rs

use actix_web::{web, App, HttpResponse, HttpServer, Responder};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use scylla::{Session, SessionBuilder};
use redis::AsyncCommands;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::config::ClientConfig;

#[derive(Debug, Clone)]
struct AppState {
    scylla: Arc<Session>,
    redis: Arc<redis::Client>,
    kafka: Arc<FutureProducer>,
}

#[derive(Serialize, Deserialize, Debug)]
struct Item {
    id: i32,
    name: String,
}

async fn create_item(data: web::Data<AppState>, item: web::Json<Item>) -> impl Responder {
    let session = &data.scylla;
    let redis = &data.redis;
    let kafka = &data.kafka;

    // Insert into ScyllaDB
    let query = "INSERT INTO test.keyspace_items (id, name) VALUES (?, ?)";
    if let Err(e) = session.query(query, (item.id, item.name.clone())).await {
        return HttpResponse::InternalServerError().body(format!("ScyllaDB error: {e}"));
    }

    // Cache in Redis
    let mut con = match redis.get_tokio_connection().await {
        Ok(c) => c,
        Err(e) => return HttpResponse::InternalServerError().body(format!("Redis error: {e}")),
    };
    let _: () = match con.set(item.id, &item.name).await {
        Ok(_) => (),
        Err(e) => return HttpResponse::InternalServerError().body(format!("Redis set error: {e}")),
    };

    // Publish to Kafka
    let record = FutureRecord::to("items").payload(&item.name).key(&item.id.to_string());
    if let Err((e, _)) = kafka.send(record, Duration::from_secs(0)).await {
        return HttpResponse::InternalServerError().body(format!("Kafka error: {e}"));
    }

    HttpResponse::Ok().json(item.0.clone())
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // ScyllaDB session
    let scylla_session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await
        .expect("Scylla connection failed");
    
    // Redis client
    let redis_client = redis::Client::open("redis://127.0.0.1/").expect("Redis connection failed");

    // Kafka producer
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .create()
        .expect("Kafka producer creation failed");

    let app_state = AppState {
        scylla: Arc::new(scylla_session),
        redis: Arc::new(redis_client),
        kafka: Arc::new(producer),
    };

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(app_state.clone()))
            .route("/items", web::post().to(create_item))
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}
