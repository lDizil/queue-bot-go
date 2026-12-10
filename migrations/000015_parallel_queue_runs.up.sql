ALTER TABLE schedules ADD COLUMN active_parallel BOOLEAN NOT NULL DEFAULT false;
DROP INDEX schedules_active_topic_unique;
CREATE INDEX schedules_active_topic ON schedules (chat_id, active_thread_id) WHERE active_opens_at IS NOT NULL;

ALTER TABLE admin_permissions DROP CONSTRAINT admin_permissions_permission_check;
ALTER TABLE admin_permissions ADD CHECK (permission IN (
    'view_chat_id', 'create_one_shot', 'manage_queue_messages', 'edit_schedule',
    'manage_chats', 'change_week', 'mark_others', 'remove_participants', 'cancel_queue_opening', 'close_queue'
));

CREATE TABLE queue_run_operations (
    chat_id BIGINT NOT NULL,
    request_id TEXT NOT NULL,
    intent JSONB NOT NULL,
    result JSONB NOT NULL,
    PRIMARY KEY (chat_id, request_id)
);

CREATE TABLE queue_final_snapshots (
    schedule_id INT NOT NULL,
    chat_id BIGINT NOT NULL,
    opens_at TIMESTAMPTZ NOT NULL,
    schedule JSONB NOT NULL,
    entries JSONB NOT NULL,
    delivery_message_id INT NOT NULL DEFAULT 0,
    applied BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (schedule_id, chat_id, opens_at)
);
CREATE INDEX queue_final_snapshots_pending ON queue_final_snapshots (schedule_id) WHERE NOT applied;
