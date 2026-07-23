use fred::clients::RedisClient;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool, Type};
use uuid::Uuid;
use utoipa::ToSchema;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub redis: RedisClient,
}

// Map the PostgreSQL ENUM
#[derive(Type, Serialize, Deserialize, Debug, Clone, ToSchema)]
#[sqlx(type_name = "task_status", rename_all = "UPPERCASE")]
pub enum TaskStatus {
    Queued,
    Processing,
    Completed,
    Failed,
}

#[derive(Deserialize, ToSchema)]
pub struct CreateTaskRequest {
    pub payload: String,
}

#[derive(Serialize, ToSchema)]
pub struct TaskResponse {
    pub task_id: Uuid,
    pub status: TaskStatus,
    pub message: String,
}

#[derive(Serialize, FromRow, ToSchema)]
pub struct TaskStatusResponse {
    pub id: Uuid,
    pub status: TaskStatus,
    #[schema(value_type = Option<Object>)]
    pub result: Option<serde_json::Value>,
}