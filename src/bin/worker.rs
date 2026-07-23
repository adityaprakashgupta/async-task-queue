use fred::{
    interfaces::{ClientLike, StreamsInterface},
    types::{Builder, RedisConfig},
};
use sqlx::PgPool;
use std::{collections::HashMap, env, time::Duration};
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();

    // 1. Connect to PostgreSQL & Redis
    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let db = PgPool::connect(&db_url).await?;

    // Automatically run database migrations on startup
    sqlx::migrate!("./migrations").run(&db).await?;

    let redis_url = env::var("REDIS_URL").expect("REDIS_URL must be set");
    let config = RedisConfig::from_url(&redis_url)?;
    let redis = Builder::from_config(config).build()?;
    redis.init().await?;

    let stream_name = "task_stream";
    let group_name = "worker_group";
    let unique_id = Uuid::new_v4().simple().to_string();
    let consumer_name = format!("worker_{}", unique_id);

    println!("Worker starting... Identity: {}", consumer_name);

    // 2. Create the Consumer Group
    // We use the 'MKSTREAM' flag (true) to create the stream if it doesn't exist yet.
    // We ignore the error because Redis throws a BUSYGROUP error if the group already exists.
    let _: Result<(), _> = redis
        .xgroup_create(stream_name, group_name, "0", true)
        .await;

    println!("Scanning for stalled tasks...");

    // NEW FAULT TOLERANCE BLOCK: Claim tasks idle for more than 10,000ms (10 seconds)
    let min_idle_time_ms = 10_000;

    // xautoclaim returns (next_start_id, claimed_entries)
    // We explicitly type the expected response to satisfy Rust's inference.
    let claim_result: Result<(String, Vec<(String, HashMap<String, String>)>, Vec<String>), _> =
        redis
            .xautoclaim(
                stream_name,
                group_name,
                consumer_name.clone(),
                min_idle_time_ms,
                "0-0", // Start scanning from the beginning of the PEL
                None,  // No limit on count
                false, // justid = false
            )
            .await;

    match claim_result {
        Ok((_next_id, claimed_entries, _deleted_ids)) => {
            if !claimed_entries.is_empty() {
                println!(
                    "Found {} stalled task(s). Recovering...",
                    claimed_entries.len()
                );

                // Note: removed the underscore from entry_id so we can use it for xack!
                for (entry_id, fields) in claimed_entries {
                    if let Some(task_id_str) = fields.get("task_id") {
                        if let Ok(task_id) = Uuid::parse_str(task_id_str) {
                            println!("Processing Recovered Task: {}", task_id);

                            // STEP A: Set to PROCESSING
                            sqlx::query!(
                                "UPDATE tasks SET status = 'PROCESSING', updated_at = NOW() WHERE id = $1",
                                task_id
                            )
                            .execute(&db)
                            .await
                            .ok();

                            // STEP B: Simulate Work
                            tokio::time::sleep(Duration::from_secs(3)).await;

                            let mock_result = serde_json::json!({
                                "word_count": 4200,
                                "status": "recovered_success",
                                "extracted_data": "sample text"
                            });

                            // STEP C: Mark COMPLETED
                            sqlx::query!(
                                "UPDATE tasks SET status = 'COMPLETED', result = $1, updated_at = NOW() WHERE id = $2",
                                mock_result,
                                task_id
                            )
                            .execute(&db)
                            .await
                            .ok();

                            // STEP D: Acknowledge the task so Redis removes it from the PEL
                            let _: Result<i64, _> =
                                redis.xack(stream_name, group_name, vec![&entry_id]).await;

                            println!("Successfully completed recovered Task: {}", task_id);
                        }
                    }
                }
            } else {
                println!("No stalled tasks found. System clean.");
            }
        }
        Err(e) => {
            println!("Failed to run xautoclaim: {:?}", e);
        }
    }

    println!("Worker listening for jobs...");

    // 3. The Continuous Processing Loop
    loop {
        // Block for up to 5 seconds waiting for new messages (">" means undelivered messages)
        // We explicitly tell Rust the complex nested structure to deserialize the Redis response into.
        let result: Option<Vec<(String, Vec<(String, HashMap<String, String>)>)>> = redis
            .xreadgroup(
                group_name,
                consumer_name.clone(),
                Some(1),    // Pull 1 message at a time
                Some(5000), // 5000ms block
                false,      // noack = false (we will acknowledge it manually)
                stream_name,
                ">",
            )
            .await?;

        // If result is None, it means the 5-second block timed out with no new messages.
        let Some(streams) = result else {
            continue;
        };

        for (_stream, entries) in streams {
            for (entry_id, fields) in entries {
                let Some(task_id_str) = fields.get("task_id") else {
                    println!("Missing task_id in stream entry: {}", entry_id);
                    continue;
                };

                let Ok(task_id) = Uuid::parse_str(task_id_str) else {
                    println!("Invalid UUID format: {}", task_id_str);
                    continue;
                };

                println!("Picked up Task: {} (Entry: {})", task_id, entry_id);

                // STEP A: Update status to PROCESSING
                sqlx::query!(
                    "UPDATE tasks SET status = 'PROCESSING', updated_at = NOW() WHERE id = $1",
                    task_id
                )
                .execute(&db)
                .await?;

                // STEP B: Simulate Heavy Processing (e.g., parsing large text data)
                tokio::time::sleep(Duration::from_secs(3)).await;

                let mock_result = serde_json::json!({
                    "word_count": 4200,
                    "status": "success",
                    "extracted_data": "sample text"
                });

                // STEP C: Update status to COMPLETED and save the result
                sqlx::query!(
                    "UPDATE tasks SET status = 'COMPLETED', result = $1, updated_at = NOW() WHERE id = $2",
                    mock_result,
                    task_id
                )
                .execute(&db)
                .await?;

                // STEP D: Acknowledge the message so Redis removes it from the Pending Entries List (PEL)
                let _: i64 = redis.xack(stream_name, group_name, vec![&entry_id]).await?;

                println!("Successfully completed and acknowledged Task: {}", task_id);
            }
        }
    }
}
