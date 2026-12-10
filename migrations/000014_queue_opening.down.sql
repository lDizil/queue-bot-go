DROP TABLE queue_opening_notices;
DROP TABLE queue_run_cancellations;
DELETE FROM admin_permissions WHERE permission = 'cancel_queue_opening';
ALTER TABLE admin_permissions DROP CONSTRAINT admin_permissions_permission_check;
ALTER TABLE admin_permissions ADD CHECK (permission IN (
    'view_chat_id', 'create_one_shot', 'manage_queue_messages', 'edit_schedule',
    'manage_chats', 'change_week', 'mark_others', 'remove_participants'
));
