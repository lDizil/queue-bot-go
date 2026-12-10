DO $$
BEGIN
    LOCK TABLE schedules, queue_run_operations, queue_final_snapshots, admin_permissions IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM schedules WHERE active_parallel)
       OR EXISTS (SELECT 1 FROM schedules WHERE active_opens_at IS NOT NULL GROUP BY chat_id, active_thread_id HAVING COUNT(*) > 1)
       OR EXISTS (SELECT 1 FROM queue_run_operations)
       OR EXISTS (SELECT 1 FROM queue_final_snapshots)
       OR EXISTS (SELECT 1 FROM admin_permissions WHERE permission = 'close_queue') THEN
        RAISE EXCEPTION 'parallel queue data must be explicitly resolved before downgrade';
    END IF;
END $$;
DROP TABLE queue_final_snapshots;
DROP TABLE queue_run_operations;
DROP INDEX schedules_active_topic;
CREATE UNIQUE INDEX schedules_active_topic_unique ON schedules (chat_id, active_thread_id) WHERE active_opens_at IS NOT NULL;
ALTER TABLE schedules DROP COLUMN active_parallel;
ALTER TABLE admin_permissions DROP CONSTRAINT admin_permissions_permission_check;
ALTER TABLE admin_permissions ADD CHECK (permission IN (
    'view_chat_id', 'create_one_shot', 'manage_queue_messages', 'edit_schedule',
    'manage_chats', 'change_week', 'mark_others', 'remove_participants', 'cancel_queue_opening'
));
