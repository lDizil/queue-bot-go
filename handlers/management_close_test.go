package handlers

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"queuebot/access"
	"queuebot/queue"

	"github.com/go-telegram/bot/models"
)

func TestManagementCloseSDKCloseOnlyRoleConfirmsAndPreservesFinalParticipants(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	const moderator = int64(777)
	managementPermissions(t, h, moderator, access.CloseQueue)
	ref := openModerationQueue(t, h, -100, "Завершаем эту очередь")
	other := openModerationQueue(t, h, -200, "Оставляем открытой")
	for _, participant := range []struct {
		ref   queue.Reference
		actor queue.Actor
		pos   int
	}{
		{ref, queue.Actor{ID: 101, Username: "alice"}, 1},
		{ref, queue.Actor{ID: 202, DisplayName: "Борис"}, 2},
		{other, queue.Actor{ID: 303, Username: "carol"}, 1},
	} {
		if _, err := h.queues.Join(t.Context(), participant.ref, participant.actor, participant.pos); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.queues.Complete(t.Context(), ref, queue.Actor{ID: 101}, 0, 0, nil, "finish-complete"); err != nil {
		t.Fatal(err)
	}
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(moderator, ref))
	request := lastModerationEphemeralEdit(t, api, ref.ChatID)
	for _, action := range []string{"ModerationRemove:", "ModerationMode:", "ModerationBlocks", "ModerationUnblock:"} {
		if strings.Contains(request.values["reply_markup"], action) {
			t.Fatalf("close-only role received participant management %q: %+v", action, request)
		}
	}
	finish := privateModerationButton(t, request, "ModerationFinish:")
	unconfirmed := strings.Replace(finish, ":ModerationFinish:", ":ModerationFinishConfirm:", 1)
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, unconfirmed))
	assertManagementQueueOpen(t, h, ref)
	before := len(api.history())
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, finish))
	assertManagementQueueOpen(t, h, ref)
	confirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinishConfirm:")
	h.stateMu.RLock()
	pending := h.userState[moderator].moderationFinishPending
	h.stateMu.RUnlock()
	if !pending {
		t.Fatal("first close action did not require explicit confirmation")
	}
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, "m:"+h.MenuGeneration(moderator)+":ModerationParticipants"))
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, confirm))
	assertManagementQueueOpen(t, h, ref)
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, finish))
	h.editActionMu.Lock()
	_, active := h.refreshModerationSession(t.Context(), telegram, moderator, h.MenuGeneration(moderator), "")
	h.editActionMu.Unlock()
	if !active || !strings.Contains(lastModerationEphemeralEdit(t, api, ref.ChatID).values["reply_markup"], "ModerationFinishConfirm:") {
		t.Fatal("live refresh replaced the explicit confirmation")
	}
	first := privateModerationCallback(h, moderator, confirm)
	duplicate := privateModerationCallback(h, moderator, confirm)
	processTelegramUpdates(t, h, telegram, first, duplicate)
	schedule, err := h.db.GetScheduleEntry(t.Context(), ref.ScheduleID)
	if err != nil || schedule.ActiveOpensAt != nil || schedule.ActiveClosesAt != nil || schedule.Title != "Завершаем эту очередь" {
		t.Fatalf("finish did not close only the active run: schedule=%+v err=%v", schedule, err)
	}
	entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
	if err != nil || len(entries) != 0 {
		t.Fatalf("finished run retained active entries: %+v err=%v", entries, err)
	}
	assertManagementQueueOpen(t, h, other)
	otherEntries, err := h.db.GetQueue(t.Context(), other.ScheduleID)
	if err != nil || len(otherEntries) != 1 || otherEntries[0].UserID != 303 {
		t.Fatalf("finish changed another queue: %+v err=%v", otherEntries, err)
	}
	var final, deleted bool
	for _, call := range api.history()[before:] {
		if call.method == "sendMessage" {
			t.Fatalf("finish added a public service message: %+v", call)
		}
		if call.method == "deleteEphemeralMessage" {
			deleted = true
		}
		if call.method == "editMessageText" && call.values["chat_id"] == "-100" && call.values["message_id"] == fmt.Sprint(ref.MessageID) && strings.Contains(call.values["text"], "@alice ✅") && strings.Contains(call.values["text"], "Борис") && !strings.Contains(call.values["reply_markup"], "ManageQueue") {
			final = true
		}
	}
	if !final || !deleted || h.MenuGeneration(moderator) != "" {
		t.Fatalf("finish lost final participants or left private menu active: final=%t deleted=%t", final, deleted)
	}
}

func TestManagementCloseSDKRemoveOnlyRoleCannotFinish(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	const moderator = int64(777)
	managementPermissions(t, h, moderator, access.RemoveParticipants)
	ref := openModerationQueue(t, h, -100, "Только исключение")
	if _, err := h.queues.Join(t.Context(), ref, queue.Actor{ID: 101, Username: "alice"}, 1); err != nil {
		t.Fatal(err)
	}
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(moderator, ref))
	request := lastModerationEphemeralEdit(t, api, ref.ChatID)
	if strings.Contains(request.values["reply_markup"], "ModerationFinish") || !strings.Contains(request.values["reply_markup"], "Заблокированные пользователи") {
		t.Fatalf("remove-only menu exposes finish or kept old block name: %+v", request)
	}
	h.stateMu.RLock()
	run := h.userState[moderator].moderationRun
	h.stateMu.RUnlock()
	for _, action := range []string{"ModerationFinish:", "ModerationFinishConfirm:"} {
		processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, "m:"+h.MenuGeneration(moderator)+":"+action+moderationRunToken(run)))
	}
	assertManagementQueueOpen(t, h, ref)
	remove := privateModerationButton(t, request, "ModerationRemove:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, remove))
	entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
	if err != nil || len(entries) != 0 {
		t.Fatalf("remove permission stopped working independently: %+v err=%v", entries, err)
	}
}

func TestManagementCloseSDKRevocationRejectsParticipantActionsAndFinish(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	const moderator = int64(777)
	permissions := managementPermissions(t, h, moderator, access.RemoveParticipants, access.CloseQueue)
	ref := openModerationQueue(t, h, -100, "Меняем права")
	for index, id := range []int64{101, 202} {
		if _, err := h.queues.Join(t.Context(), ref, queue.Actor{ID: id, Username: fmt.Sprint(id)}, index+1); err != nil {
			t.Fatal(err)
		}
	}
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(moderator, ref))
	mode := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationMode:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, mode))
	request := lastModerationEphemeralEdit(t, api, ref.ChatID)
	remove := privateModerationButton(t, request, "ModerationRemove:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, remove))
	h.editActionMu.Lock()
	_, _ = h.refreshModerationSession(t.Context(), telegram, moderator, h.MenuGeneration(moderator), "")
	h.editActionMu.Unlock()
	staleRemove := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationRemove:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, "m:"+h.MenuGeneration(moderator)+":ModerationBlocks"))
	unblock := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationUnblock:")
	if err := permissions.SetPermission(t.Context(), h.developerID, moderator, access.RemoveParticipants, false); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{mode, staleRemove, "m:" + h.MenuGeneration(moderator) + ":ModerationBlocks", "m:" + h.MenuGeneration(moderator) + ":ModerationBlockPage:0", unblock} {
		processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, action))
	}
	entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
	if err != nil || len(entries) != 1 || entries[0].UserID != 202 {
		t.Fatalf("revoked removal changed participants: %+v err=%v", entries, err)
	}
	h.stateMu.RLock()
	run := h.userState[moderator].moderationRun
	h.stateMu.RUnlock()
	blocks, err := h.queues.Blocks(t.Context(), run, h.developerID)
	if err != nil || len(blocks) != 1 || blocks[0].UserID != 101 {
		t.Fatalf("revoked unblock changed block state: %+v err=%v", blocks, err)
	}
	h.editActionMu.Lock()
	_, active := h.refreshModerationSession(t.Context(), telegram, moderator, h.MenuGeneration(moderator), "")
	h.editActionMu.Unlock()
	if !active {
		t.Fatal("remaining close permission did not retain the management menu")
	}
	finish := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinish:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, moderator, finish))
	confirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinishConfirm:")
	stale := privateModerationCallback(h, moderator, confirm)
	generation := h.MenuGeneration(moderator)
	if err := permissions.SetPermission(t.Context(), h.developerID, moderator, access.CloseQueue, false); err != nil {
		t.Fatal(err)
	}
	processTelegramUpdates(t, h, telegram, stale)
	assertManagementQueueOpen(t, h, ref)
	h.editActionMu.Lock()
	_, active = h.refreshModerationSession(t.Context(), telegram, moderator, generation, "")
	h.editActionMu.Unlock()
	if active || h.MenuGeneration(moderator) != "" {
		t.Fatal("revoking all management rights retained the personal menu")
	}
}

func TestManagementCloseSDKConfirmationRejectsForeignTransportAndGeneration(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	ref := openModerationQueue(t, h, -100, "Приватное подтверждение")
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(h.developerID, ref))
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinish:")))
	confirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinishConfirm:")
	for _, mutate := range []func(*models.Update){
		func(update *models.Update) { update.CallbackQuery.From.ID++ },
		func(update *models.Update) { update.CallbackQuery.Message.Message.Chat.ID-- },
		func(update *models.Update) { update.CallbackQuery.Message.Message.MessageThreadID++ },
		func(update *models.Update) { update.CallbackQuery.Message.Message.EphemeralMessageID++ },
		func(update *models.Update) { update.CallbackQuery.Message.Message.ID = 10 },
		func(update *models.Update) {
			update.CallbackQuery.Data = "m:ffffffffffffffff:" + menuCallbackData(confirm)
		},
		func(update *models.Update) { update.CallbackQuery.Data = menuCallbackData(confirm) },
	} {
		update := privateModerationCallback(h, h.developerID, confirm)
		mutate(update)
		processTelegramUpdates(t, h, telegram, update)
		assertManagementQueueOpen(t, h, ref)
	}
	stale := privateModerationCallback(h, h.developerID, confirm)
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(h.developerID, ref))
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinish:")))
	processTelegramUpdates(t, h, telegram, stale)
	assertManagementQueueOpen(t, h, ref)
	current := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinishConfirm:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, current))
	if h.MenuGeneration(h.developerID) != "" {
		t.Fatal("current owner and generation could not finish")
	}
}

func TestManagementCloseSDKOldConfirmationCannotCloseAnotherSelection(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	first := openModerationQueue(t, h, -100, "Первая")
	second := openModerationQueue(t, h, -200, "Вторая")
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(h.developerID, first))
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, privateModerationButton(t, lastModerationEphemeralEdit(t, api, first.ChatID), "ModerationFinish:")))
	oldConfirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, first.ChatID), "ModerationFinishConfirm:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, "m:"+h.MenuGeneration(h.developerID)+":ModerationBack"))
	h.stateMu.RLock()
	refs := h.userState[h.developerID].moderationRuns
	h.stateMu.RUnlock()
	for _, run := range refs {
		if run.ScheduleID == second.ScheduleID {
			processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, "m:"+h.MenuGeneration(h.developerID)+":"+moderationSelectData(run)))
		}
	}
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, privateModerationButton(t, lastModerationEphemeralEdit(t, api, first.ChatID), "ModerationFinish:")))
	currentConfirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, first.ChatID), "ModerationFinishConfirm:")
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, oldConfirm))
	assertManagementQueueOpen(t, h, first)
	assertManagementQueueOpen(t, h, second)
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, currentConfirm))
	assertManagementQueueOpen(t, h, first)
	schedule, err := h.db.GetScheduleEntry(t.Context(), second.ScheduleID)
	if err != nil || schedule.ActiveOpensAt != nil {
		t.Fatalf("current confirmation did not finish its selected run: %+v err=%v", schedule, err)
	}
}

func TestManagementCloseSDKStaleRunCannotCloseNextOccurrence(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	ref := openModerationQueue(t, h, -100, "Следующая очередь")
	processTelegramUpdates(t, h, telegram, sharedModerationCallback(h.developerID, ref))
	processTelegramUpdates(t, h, telegram, privateModerationCallback(h, h.developerID, privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinish:")))
	confirm := privateModerationButton(t, lastModerationEphemeralEdit(t, api, ref.ChatID), "ModerationFinishConfirm:")
	stale := privateModerationCallback(h, h.developerID, confirm)
	if err := h.queues.Close(t.Context(), ref.ScheduleID); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := h.queues.Prepare(t.Context(), ref.ScheduleID, now.Add(-time.Second), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.queues.Refresh(t.Context(), ref.ScheduleID); err != nil {
		t.Fatal(err)
	}
	schedule, err := h.db.GetScheduleEntry(t.Context(), ref.ScheduleID)
	if err != nil || schedule.QueueMesID == nil {
		t.Fatalf("next run was not opened: %+v err=%v", schedule, err)
	}
	current := queue.Reference{ScheduleID: ref.ScheduleID, ChatID: ref.ChatID, MessageID: *schedule.QueueMesID}
	if _, err := h.queues.Join(t.Context(), current, queue.Actor{ID: 909, Username: "next"}, 1); err != nil {
		t.Fatal(err)
	}
	processTelegramUpdates(t, h, telegram, stale)
	assertManagementQueueOpen(t, h, current)
	entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
	if err != nil || len(entries) != 1 || entries[0].UserID != 909 {
		t.Fatalf("old confirmation changed the next occurrence: %+v err=%v", entries, err)
	}
}

func managementPermissions(t *testing.T, h *BotHandler, userID int64, allowed ...access.Permission) *access.Service {
	t.Helper()
	permissions := access.NewService(h.db, h.developerID)
	if err := permissions.Initialize(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := permissions.AddAdmin(t.Context(), h.developerID, userID); err != nil {
		t.Fatal(err)
	}
	for _, permission := range allowed {
		if err := permissions.SetPermission(t.Context(), h.developerID, userID, permission, true); err != nil {
			t.Fatal(err)
		}
	}
	h.access = permissions
	h.queues.SetAuthorizer(permissions)
	return permissions
}

func assertManagementQueueOpen(t *testing.T, h *BotHandler, ref queue.Reference) {
	t.Helper()
	if _, err := h.queues.Active(t.Context(), ref); err != nil {
		t.Fatalf("queue %d was unexpectedly closed: %v", ref.ScheduleID, err)
	}
}
