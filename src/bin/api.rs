use async_task_queue::{AppState, CreateTaskRequest, TaskResponse, TaskStatus, TaskStatusResponse};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use fred::{
    interfaces::{ClientLike, StreamsInterface},
    types::{Builder, RedisConfig},
};
use sqlx::PgPool;
use std::env;
use tokio::net::TcpListener;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load variables from .env file
    dotenvy::dotenv().ok();

    // 1. Connect to PostgreSQL
    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let db = PgPool::connect(&db_url).await?;

    // 2. Connect to Redis via `fred`
    let redis_url = env::var("REDIS_URL").expect("REDIS_URL must be set");
    let config = RedisConfig::from_url(&redis_url)?;
    let redis = Builder::from_config(config).build()?;
    redis.init().await?; // Important: initialize the background connection

    // 3. Create the shared state
    let state = AppState { db, redis };

    // 4. Configure Axum router
    let app = Router::new()
        .route("/api/tasks", post(create_task))
        .route("/api/tasks/{id}", get(get_task))
        .with_state(state);

    println!("API Server running on http://0.0.0.0:3000");
    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    axum::serve(listener, app).await?;

    Ok(())
}

// POST /api/tasks
async fn create_task(
    State(state): State<AppState>,
    Json(req): Json<CreateTaskRequest>,
) -> Result<(StatusCode, Json<TaskResponse>), (StatusCode, String)> {
    let task_id = Uuid::new_v4();

    // STEP 1: Persist in PostgreSQL first to guarantee a state exists
    sqlx::query!(
        r#"
        INSERT INTO tasks (id, status)
        VALUES ($1, 'QUEUED')
        "#,
        task_id
    )
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    // STEP 2: Append to Redis Stream (Stream Name: "task_stream")
    let _entry_id: String = state
        .redis
        .xadd(
            "task_stream", // stream name
            false,         // nomkstream (allow creating the stream if it doesn't exist)
            None,          // maxlen (no trimming for now)
            "*",           // auto-generate the Redis entry ID
            vec![
                ("task_id", task_id.to_string()),
                ("payload", req.payload),
            ],
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    // STEP 3: Return to client instantly
    Ok((
        StatusCode::ACCEPTED,
        Json(TaskResponse {
            task_id,
            status: TaskStatus::Queued,
            message: "Task submitted successfully".to_string(),
        }),
    ))
}

// GET /api/tasks/:id
async fn get_task(
    State(state): State<AppState>,
    Path(task_id): Path<Uuid>,
) -> Result<Json<TaskStatusResponse>, (StatusCode, String)> {
    // Explicitly cast the Postgres ENUM back to our Rust Enum
    let task = sqlx::query_as!(
        TaskStatusResponse,
        r#"
        SELECT id, status AS "status: TaskStatus", result
        FROM tasks
        WHERE id = $1
        "#,
        task_id
    )
    .fetch_one(&state.db)
    .await
    .map_err(|e| match e {
        sqlx::Error::RowNotFound => (StatusCode::NOT_FOUND, "Task not found".to_string()),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    })?;

    Ok(Json(task))
}