ALTER TABLE admin_permissions DROP CONSTRAINT admin_permissions_permission_check;
ALTER TABLE admin_permissions ADD CHECK (permission IN (
    'view_chat_id', 'create_one_shot', 'manage_queue_messages', 'edit_schedule',
    'manage_chats', 'change_week', 'mark_others', 'remove_participants', 'cancel_queue_opening'
));

CREATE TABLE queue_run_cancellations (
    schedule_id INT NOT NULL,
    opens_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (schedule_id, opens_at)
);

CREATE TABLE queue_opening_notices (
    id BIGSERIAL PRIMARY KEY,
    schedule_id INT NOT NULL,
    queue_chat_id BIGINT NOT NULL,
    opens_at TIMESTAMPTZ NOT NULL,
    chat_id BIGINT NOT NULL,
    thread_id INT NOT NULL,
    message_id INT NOT NULL DEFAULT 0,
    send_started BOOLEAN NOT NULL DEFAULT false,
    title TEXT NOT NULL,
    text TEXT NOT NULL DEFAULT '',
    closed BOOLEAN NOT NULL DEFAULT false,
    cancelled BOOLEAN NOT NULL DEFAULT false,
    applied_status INT NOT NULL DEFAULT -1,
    is_queue_preview BOOLEAN NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX queue_opening_notice_source ON queue_opening_notices (chat_id, message_id) WHERE message_id <> 0;
CREATE UNIQUE INDEX queue_opening_notice_run ON queue_opening_notices (schedule_id, opens_at, chat_id, thread_id)
    WHERE NOT closed AND NOT is_queue_preview;
