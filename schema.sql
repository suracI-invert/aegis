-- Auto-generated DDL from SQLAlchemy models

CREATE TABLE aegis.workflow_executions (
	execution_id UUID NOT NULL, 
	workflow_name VARCHAR(255) NOT NULL, 
	args JSON NOT NULL, 
	kwargs JSON NOT NULL, 
	result JSON, 
	status VARCHAR(32) NOT NULL, 
	current_step VARCHAR(255), 
	last_event_id BIGINT, 
	parent_execution_id UUID, 
	correlation_id VARCHAR(255), 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	started_at TIMESTAMP WITH TIME ZONE, 
	completed_at TIMESTAMP WITH TIME ZONE, 
	attempt_count INTEGER NOT NULL, 
	max_attempts INTEGER, 
	error_reason VARCHAR, 
	error_triggered_at TIMESTAMP WITH TIME ZONE, 
	error_traceback VARCHAR, 
	PRIMARY KEY (execution_id), 
	FOREIGN KEY(parent_execution_id) REFERENCES aegis.workflow_executions (execution_id)
);

CREATE TABLE aegis.activity_tasks (
	task_id UUID NOT NULL, 
	execution_id UUID NOT NULL, 
	activity_name VARCHAR(255) NOT NULL, 
	args JSON NOT NULL, 
	kwargs JSON NOT NULL, 
	result JSON, 
	status VARCHAR(32) NOT NULL, 
	error_reason VARCHAR, 
	error_triggered_at TIMESTAMP WITH TIME ZONE, 
	error_traceback VARCHAR, 
	scheduled_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	started_at TIMESTAMP WITH TIME ZONE, 
	completed_at TIMESTAMP WITH TIME ZONE, 
	attempt_count INTEGER, 
	max_attempts INTEGER, 
	next_retry_at TIMESTAMP WITH TIME ZONE, 
	retry_config JSON, 
	priority INTEGER, 
	idempotency_key VARCHAR(255), 
	PRIMARY KEY (task_id), 
	CONSTRAINT uq_activity_tasks_idempotency UNIQUE (idempotency_key), 
	FOREIGN KEY(execution_id) REFERENCES aegis.workflow_executions (execution_id)
);

CREATE TABLE aegis.history_events (
	event_id BIGSERIAL NOT NULL, 
	execution_id UUID NOT NULL, 
	event_type VARCHAR(64) NOT NULL, 
	event_data JSON NOT NULL, 
	sequence_number INTEGER NOT NULL, 
	activity_number VARCHAR(255), 
	step_name VARCHAR(255), 
	event_timestamp TIMESTAMP WITH TIME ZONE NOT NULL, 
	created_by VARCHAR(255), 
	PRIMARY KEY (event_id), 
	CONSTRAINT uq_history_events_execution_sequence UNIQUE (execution_id, sequence_number), 
	FOREIGN KEY(execution_id) REFERENCES aegis.workflow_executions (execution_id)
);

