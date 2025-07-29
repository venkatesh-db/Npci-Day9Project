
use actix_web::{get, post, web,  HttpResponse, Responder};
use sea_orm::{DatabaseConnection, ActiveModelTrait, Set};
use serde::Deserialize;
use redis::AsyncCommands;
use tokio::sync::broadcast::{Sender};
use actix_web::web::Data;


use crate::db::models::users;

#[derive(Deserialize)]
pub struct CreateUser {
    pub name: String,
    pub email: String,
}

#[post("/user")]
async fn create_user(
    payload: web::Json<CreateUser>,
    db: Data<DatabaseConnection>,
    redis_client: Data<redis::Client>,
    mq_sender: Data<Sender<String>>,
) -> impl Responder {
    let user = users::ActiveModel {
        name: Set(payload.name.clone()),
        email: Set(payload.email.clone()),
        ..Default::default()
    };

    match user.insert(db.get_ref()).await {
        Ok(saved) => {
            // Get Redis async connection
            let mut con = match redis_client.get_async_connection().await {
                Ok(c) => c,
                Err(e) => return HttpResponse::InternalServerError().body(format!("Redis error: {}", e)),
            };

            // Use id.unwrap_or(0) if optional; here assumed `saved.id` is i32 or i64
            let id = saved.id;
            let name = saved.name.clone();
            let redis_key = format!("user:{}", id);

            if let Err(e) = con.set::<_, _, ()>(redis_key, name).await {
                return HttpResponse::InternalServerError().body(format!("Redis SET error: {}", e));
            }

            let _ = mq_sender.send(format!("User {} created", saved.name));

            HttpResponse::Ok().json(saved)
        }
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

#[get("/mq_listen")]
async fn mq_listener(mq_sender: Data<Sender<String>>) -> impl Responder {
    let mut rx = mq_sender.subscribe();

    tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            println!("📨 MQ Received: {}", msg);
        }
    });

    HttpResponse::Ok().body("🔁 Listening to MQ events")
}

pub fn init(cfg: &mut web::ServiceConfig) {
    cfg.service(create_user);
    cfg.service(mq_listener);
}