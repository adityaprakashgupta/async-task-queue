use fred::clients::RedisClient;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool, Type};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub redis: RedisClient,
}

// Map the PostgreSQL ENUM exactly as created in Phase 1
#[derive(Type, Serialize, Deserialize, Debug, Clone)]
#[sqlx(type_name = "task_status", rename_all = "UPPERCASE")]
pub enum TaskStatus {
    Queued,
    Processing,
    Completed,
    Failed,
}

#[derive(Deserialize)]
pub struct CreateTaskRequest {
    pub payload: String,
}

#[derive(Serialize)]
pub struct TaskResponse {
    pub task_id: Uuid,
    pub status: TaskStatus,
    pub message: String,
}

#[derive(Serialize, FromRow)]
pub struct TaskStatusResponse {
    pub id: Uuid,
    pub status: TaskStatus,
    pub result: Option<serde_json::Value>,
}