package access

type Permission string

const (
	ViewChatID          Permission = "view_chat_id"
	CreateOneShot       Permission = "create_one_shot"
	CancelQueueOpening  Permission = "cancel_queue_opening"
	ManageQueueMessages Permission = "manage_queue_messages"
	EditSchedule        Permission = "edit_schedule"
	ManageChats         Permission = "manage_chats"
	ChangeWeek          Permission = "change_week"
	MarkOthers          Permission = "mark_others"
	RemoveParticipants  Permission = "remove_participants"
	CloseQueue          Permission = "close_queue"
)

func AllPermissions() []Permission {
	return []Permission{ViewChatID, CreateOneShot, CancelQueueOpening, ManageQueueMessages, EditSchedule, ManageChats, ChangeWeek, MarkOthers, RemoveParticipants, CloseQueue}
}

func LegacyBootstrapPermissions() []Permission {
	return []Permission{ViewChatID, CreateOneShot, ManageQueueMessages, EditSchedule, ManageChats, ChangeWeek, MarkOthers, RemoveParticipants}
}

func validPermission(permission Permission) bool {
	switch permission {
	case ViewChatID, CreateOneShot, CancelQueueOpening, ManageQueueMessages, EditSchedule, ManageChats, ChangeWeek, MarkOthers, RemoveParticipants, CloseQueue:
		return true
	default:
		return false
	}
}
