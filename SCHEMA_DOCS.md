# Database Schema

### Table: `workflow_executions`

| Column | Type | Nullable | Primary Key |
|---|---|---|---|
| `execution_id` | CHAR(32) | ❌ | 🔑 |
| `workflow_name` | VARCHAR(255) | ❌ |  |
| `args` | JSON | ❌ |  |
| `kwargs` | JSON | ❌ |  |
| `result` | JSON | ✅ |  |
| `status` | VARCHAR(32) | ❌ |  |
| `current_step` | VARCHAR(255) | ✅ |  |
| `last_event_id` | BIGINT | ✅ |  |
| `parent_execution_id` | CHAR(32) | ✅ |  |
| `correlation_id` | VARCHAR(255) | ✅ |  |
| `created_at` | DATETIME | ❌ |  |
| `started_at` | DATETIME | ✅ |  |
| `completed_at` | DATETIME | ✅ |  |
| `attempt_count` | INTEGER | ❌ |  |
| `max_attempts` | INTEGER | ✅ |  |
| `error_reason` | VARCHAR | ✅ |  |
| `error_triggered_at` | DATETIME | ✅ |  |
| `error_traceback` | VARCHAR | ✅ |  |


### Table: `activity_tasks`

| Column | Type | Nullable | Primary Key |
|---|---|---|---|
| `task_id` | CHAR(32) | ❌ | 🔑 |
| `execution_id` | CHAR(32) | ❌ |  |
| `activity_name` | VARCHAR(255) | ❌ |  |
| `args` | JSON | ❌ |  |
| `kwargs` | JSON | ❌ |  |
| `result` | JSON | ✅ |  |
| `status` | VARCHAR(32) | ❌ |  |
| `error_reason` | VARCHAR | ✅ |  |
| `error_triggered_at` | DATETIME | ✅ |  |
| `error_traceback` | VARCHAR | ✅ |  |
| `scheduled_at` | DATETIME | ❌ |  |
| `started_at` | DATETIME | ✅ |  |
| `completed_at` | DATETIME | ✅ |  |
| `attempt_count` | INTEGER | ✅ |  |
| `max_attempts` | INTEGER | ✅ |  |
| `next_retry_at` | DATETIME | ✅ |  |
| `retry_config` | JSON | ✅ |  |
| `priority` | INTEGER | ✅ |  |
| `idempotency_key` | VARCHAR(255) | ✅ |  |


### Table: `history_events`

| Column | Type | Nullable | Primary Key |
|---|---|---|---|
| `event_id` | BIGINT | ❌ | 🔑 |
| `execution_id` | CHAR(32) | ❌ |  |
| `event_type` | VARCHAR(64) | ❌ |  |
| `event_data` | JSON | ❌ |  |
| `sequence_number` | INTEGER | ❌ |  |
| `activity_number` | VARCHAR(255) | ✅ |  |
| `step_name` | VARCHAR(255) | ✅ |  |
| `event_timestamp` | DATETIME | ❌ |  |
| `created_by` | VARCHAR(255) | ✅ |  |

