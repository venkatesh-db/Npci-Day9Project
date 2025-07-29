
mod api;
mod db;
mod redis;
mod mq;
mod core;

use actix_web::{App, HttpServer};
use sea_orm::{Database, DatabaseConnection};
use dotenv::dotenv;
use std::env;

// ✅ Alias redis::Client to RedisClient
use ::redis::Client as RedisClient;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();
    env_logger::init();

    let db_url = env::var("DATABASE_URL").expect("Missing DATABASE_URL");
    let db: DatabaseConnection = Database::connect(&db_url).await.unwrap();

    let redis_url = env::var("REDIS_URL").expect("Missing REDIS_URL");
    let redis_client = RedisClient::open(redis_url).expect("Failed to connect to Redis");

    let mq = mq::dispatcher::setup_broadcast();

    HttpServer::new(move || {
        App::new()
            .app_data(actix_web::web::Data::new(db.clone()))
            .app_data(actix_web::web::Data::new(redis_client.clone())) // ✅ Redis
            .app_data(actix_web::web::Data::new(mq.clone()))            // ✅ MQ
            .configure(api::routes::init)                               // ✅ API routes
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}
