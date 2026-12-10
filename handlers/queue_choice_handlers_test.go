package handlers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"queuebot/access"
	"queuebot/db"
	"queuebot/queue"
	"queuebot/scheduler"

	"github.com/go-telegram/bot/models"
	"github.com/jackc/pgx/v5"
)

func TestQueueChoicePrivateOwnerGenerationTransportTimeoutAndDuplicate(t *testing.T) {
	h, telegram, api := newMenuTestHandler(t)
	calendar := &queueChoiceTestScheduler{}
	h.scheduler = calendar
	source := menuTestSource(h.developerID, -100)
	source.Message.Text = "/one_shot_queue Новая очередь"
	snapshots := queueChoiceSnapshots()
	h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Новая очередь", 0, snapshots)
	ref := h.menus[h.developerID].ref
	message := &models.Message{EphemeralMessageID: ref.EphemeralID, Chat: models.Chat{ID: ref.ChatID}, MessageThreadID: ref.ThreadID}
	data := "m:" + ref.Generation + ":QueueChoice:parallel"
	edits := api.methods("editEphemeralMessageText")
	if len(edits) != 1 || !strings.HasPrefix(edits[0].values["text"], "Уже есть активная очередь\n") || !strings.Contains(edits[0].values["text"], "Закроется в 13:00 (10.12) МСК") || !strings.Contains(edits[0].values["text"], "записано: 2") || !strings.Contains(edits[0].values["text"], "Семинар") {
		t.Fatalf("conflict menu lost its queue identity or summary: %+v", edits)
	}
	for _, tamper := range []func(*models.Update){
		func(update *models.Update) { update.CallbackQuery.From.ID++ },
		func(update *models.Update) { update.CallbackQuery.Message.Message.MessageThreadID++ },
		func(update *models.Update) { update.CallbackQuery.Message.Message.Chat.ID-- },
		func(update *models.Update) { update.CallbackQuery.Message.Message.ID = 300 },
		func(update *models.Update) { update.CallbackQuery.Data = "m:0000000000000000:QueueChoice:parallel" },
	} {
		update := menuTestCallback(h.developerID, message, data)
		tamper(update)
		h.QueueChoiceCallback(t.Context(), telegram, update)
	}
	if len(calendar.parallel) != 0 || h.MenuGeneration(h.developerID) != ref.Generation {
		t.Fatal("foreign callback executed or invalidated the owner's operation")
	}
	h.QueueChoiceCallback(t.Context(), telegram, menuTestCallback(h.developerID, message, data))
	h.QueueChoiceCallback(t.Context(), telegram, menuTestCallback(h.developerID, message, data))
	if len(calendar.parallel) != 1 || len(api.methods("deleteEphemeralMessage")) != 1 || h.MenuGeneration(h.developerID) != "" {
		t.Fatal("successful operation was duplicated or left its menu")
	}
	if call := calendar.parallel[0]; call.chat != -100 || call.thread != 7 || call.title != "Новая очередь" || call.requestID != ref.Generation+":parallel" {
		t.Fatalf("continuation lost its original command or stable intent: %+v", call)
	}

	h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Следующая", 0, snapshots)
	h.QueueChoiceCallback(t.Context(), telegram, menuTestCallback(h.developerID, message, data))
	if len(calendar.parallel) != 1 || h.MenuGeneration(h.developerID) == "" {
		t.Fatal("old generation reached a newer menu using the same ephemeral ID")
	}
	h.stateMu.Lock()
	session := h.userState[h.developerID]
	session.enteredAt = time.Now().Add(-h.menuTimeout() - time.Second)
	h.userState[h.developerID] = session
	h.stateMu.Unlock()
	h.isExpiredUserEditSes(h.menuTimeout())
	if h.MenuGeneration(h.developerID) != "" || len(api.methods("deleteEphemeralMessage")) != 2 || len(api.methods("sendMessage")) != 2 {
		t.Fatal("timeout did not remove the private menu without public messages")
	}
	for _, send := range api.methods("sendMessage") {
		if send.values["ephemeral_message_parameters"] == "" || send.values["reply_markup"] != "" {
			t.Fatalf("conflict controls escaped the private transport: %+v", send)
		}
	}
}

func TestQueueChoiceReplacementRequiresSpecificSelectionAndCurrentPermissions(t *testing.T) {
	h, telegram, api := newMenuTestHandler(t)
	calendar := &queueChoiceTestScheduler{}
	permissions := &queueChoiceAccess{allowed: map[access.Permission]bool{access.CreateOneShot: true, access.CloseQueue: true}}
	h.access, h.scheduler = permissions, calendar
	source := menuTestSource(h.developerID, -100)
	h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Замена", 0, queueChoiceSnapshots())
	callback := func(data string) {
		h.QueueChoiceCallback(t.Context(), telegram, queueChoiceCallback(h, h.developerID, data))
	}
	callback("QueueChoice:replace")
	callback("QueueChoice:select:0")
	staleConfirm := queueChoiceCallback(h, h.developerID, "QueueChoice:confirm:0")
	callback("QueueChoice:back")
	callback("QueueChoice:select:1")
	h.QueueChoiceCallback(t.Context(), telegram, staleConfirm)
	if len(calendar.replaced) != 0 {
		t.Fatal("queue selection closed a queue without showing its confirmation")
	}
	edits := api.methods("editEphemeralMessageText")
	if text := edits[len(edits)-1].values["text"]; !strings.Contains(text, "Практика") || strings.Contains(text, "Семинар") {
		t.Fatalf("replacement confirmation did not identify exactly the chosen queue: %s", text)
	}
	permissions.allowed[access.CloseQueue] = false
	callback("QueueChoice:confirm:1")
	if len(calendar.replaced) != 0 || len(api.methods("sendMessage")) != 1 {
		t.Fatal("revoked closing permission still replaced a queue or wrote a public denial")
	}
	permissions.allowed[access.CloseQueue] = true
	callback("QueueChoice:confirm:1")
	if len(calendar.replaced) != 1 || calendar.replaced[0].ref != queueRunReference(queueChoiceSnapshots()[1].Schedule) || calendar.replaced[0].actor != source.Message.From.ID {
		t.Fatalf("replacement lost the selected run or original actor: %+v", calendar.replaced)
	}

	h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Запрещённая", 0, queueChoiceSnapshots())
	permissions.allowed[access.CreateOneShot] = false
	callback("QueueChoice:parallel")
	if len(calendar.parallel) != 0 || h.MenuGeneration(h.developerID) != "" {
		t.Fatal("revoked creation permission kept a writable operation")
	}
}

func TestQueueChoiceFailedOperationRetriesTheSameIntentOnly(t *testing.T) {
	h, telegram, _ := newMenuTestHandler(t)
	calendar := &queueChoiceTestScheduler{failures: 1}
	h.scheduler = calendar
	h.openQueueChoice(t.Context(), telegram, menuTestSource(h.developerID, -100), queueChoiceOneShot, -100, "Повтор", 0, queueChoiceSnapshots())
	generation := h.MenuGeneration(h.developerID)
	h.QueueChoiceCallback(t.Context(), telegram, queueChoiceCallback(h, h.developerID, "QueueChoice:parallel"))
	if h.MenuGeneration(h.developerID) != generation {
		t.Fatal("uncertain operation lost its idempotency key before retry")
	}
	h.QueueChoiceCallback(t.Context(), telegram, queueChoiceCallback(h, h.developerID, "QueueChoice:replace"))
	if len(calendar.replaced) != 0 {
		t.Fatal("an uncertain create could change into a different operation")
	}
	h.QueueChoiceCallback(t.Context(), telegram, queueChoiceCallback(h, h.developerID, "QueueChoice:retry"))
	if len(calendar.parallel) != 2 || calendar.parallel[0] != calendar.parallel[1] || h.MenuGeneration(h.developerID) != "" {
		t.Fatalf("retry changed its target or idempotency key: %+v", calendar.parallel)
	}
}

func TestQueueChoiceNewCommandWaitsForPreviousDecision(t *testing.T) {
	h, telegram, _ := newMenuTestHandler(t)
	calendar := &queueChoiceTestScheduler{entered: make(chan struct{}), release: make(chan struct{})}
	h.scheduler = calendar
	source := menuTestSource(h.developerID, -100)
	h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Первая", 0, queueChoiceSnapshots())
	oldGeneration := h.MenuGeneration(h.developerID)
	callback := queueChoiceCallback(h, h.developerID, "QueueChoice:parallel")
	decisionDone := make(chan struct{})
	go func() {
		defer close(decisionDone)
		h.QueueChoiceCallback(t.Context(), telegram, callback)
	}()
	<-calendar.entered
	opened := make(chan struct{})
	go func() {
		defer close(opened)
		h.openQueueChoice(t.Context(), telegram, source, queueChoiceOneShot, -100, "Вторая", 0, queueChoiceSnapshots())
	}()
	select {
	case <-opened:
		close(calendar.release)
		<-decisionDone
		t.Fatal("a new menu opened while a callback was finalizing the previous menu")
	case <-time.After(30 * time.Millisecond):
	}
	close(calendar.release)
	<-decisionDone
	<-opened
	h.stateMu.RLock()
	choice := h.userState[h.developerID].queueChoice
	h.stateMu.RUnlock()
	if h.MenuGeneration(h.developerID) == "" || h.MenuGeneration(h.developerID) == oldGeneration || choice == nil || choice.title != "Вторая" {
		t.Fatal("the previous callback erased the next command's menu")
	}
}

func TestParallelQueueCommandsSwapChooserRecoversFromWrongSelectionAndKeepsAuthorAndPosition(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	first := parallelQueueFixture(t, h, 7, "Семинар")
	selected := parallelQueueFixture(t, h, 7, "Практика")
	parallelQueueFixture(t, h, 9, "Другая тема")
	if _, err := h.queues.Join(t.Context(), selected, queue.Actor{ID: 101, Username: "alice"}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := h.queues.Join(t.Context(), selected, queue.Actor{ID: 202, Username: "bob"}, 3); err != nil {
		t.Fatal(err)
	}
	processTelegramUpdates(t, h, telegram, chatEditorMessage(101, -100, 7, "/swap 3"))
	h.stateMu.RLock()
	choice := *h.userState[101].queueChoice
	h.stateMu.RUnlock()
	if len(choice.runs) != 2 || choice.position != 3 || choice.source.From.ID != 101 {
		t.Fatalf("chooser mixed topics or lost the original command: %+v", choice)
	}
	if countSwapRequests(api) != 0 {
		t.Fatal("public swap request was created before selecting a queue")
	}
	wrongIndex := queueChoiceRunIndex(t, choice, first.ScheduleID)
	processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, 101, fmt.Sprintf("QueueChoice:select:%d", wrongIndex)))
	h.stateMu.RLock()
	continued := h.userState[101].queueChoice
	h.stateMu.RUnlock()
	if countSwapRequests(api) != 0 || continued == nil || continued.retrying {
		t.Fatal("choosing a queue without the requester removed the remaining queue choices")
	}
	var denied bool
	for _, call := range api.history() {
		denied = denied || call.method == "answerCallbackQuery" && call.values["show_alert"] == "true" && strings.Contains(call.values["text"], "Вы не стоите в этой очереди")
	}
	if !denied {
		t.Fatal("wrong queue selection did not explain why the swap could not continue")
	}
	index := queueChoiceRunIndex(t, choice, selected.ScheduleID)
	update := queueChoiceCallback(h, 101, fmt.Sprintf("QueueChoice:select:%d", index))
	update.CallbackQuery.Message.Message.From = &models.User{ID: 999, IsBot: true}
	duplicate := queueChoiceCallback(h, 101, fmt.Sprintf("QueueChoice:select:%d", index))
	processTelegramUpdates(t, h, telegram, update, duplicate)
	if countSwapRequests(api) != 1 {
		t.Fatal("queue selection did not create exactly one original swap request")
	}
	h.swapMu.RLock()
	defer h.swapMu.RUnlock()
	if len(h.pendingSwaps) != 1 {
		t.Fatalf("unexpected swap continuations: %+v", h.pendingSwaps)
	}
	for _, req := range h.pendingSwaps {
		if req.RequesterUserID != 101 || req.TargetPosition != 3 || req.ScheduleID != selected.ScheduleID || req.ChatID != -100 || req.ThreadID != 7 || req.ScheduleID == first.ScheduleID {
			t.Fatalf("swap continuation used menu author/context instead of command author/context: %+v", req)
		}
	}
}

func TestParallelQueueCommandsReplacementClosesOnlyChosenRun(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	calendar := scheduler.NewScheduler(t.Context(), h.db, h.queues, h.settings)
	h.SetScheduler(calendar)
	var ids []int
	t.Cleanup(func() {
		for _, id := range ids {
			calendar.RemoveSchedule(id)
		}
	})
	for index, thread := range []int{7, 7, 9} {
		row, err := calendar.RunParallelInstant(t.Context(), -100, thread, []string{"Семинар", "Практика", "Другая тема"}[index], fmt.Sprintf("fixture-%d", index))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, row.ID)
	}
	processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, -100, 7, "/one_shot_queue Новая"))
	h.stateMu.RLock()
	choice := *h.userState[h.developerID].queueChoice
	h.stateMu.RUnlock()
	if len(choice.runs) != 2 {
		t.Fatalf("one-shot conflict included another topic: %+v", choice.runs)
	}
	index := queueChoiceRunIndex(t, choice, ids[1])
	processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, h.developerID, "QueueChoice:replace"))
	processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:select:%d", index)))
	confirm := queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:confirm:%d", index))
	duplicate := queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:confirm:%d", index))
	processTelegramUpdates(t, h, telegram, confirm, duplicate)
	if _, err := h.db.GetScheduleEntry(t.Context(), ids[1]); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("selected temporary run was not replaced: %v", err)
	}
	for _, id := range []int{ids[0], ids[2]} {
		if _, err := h.db.GetScheduleEntry(t.Context(), id); err != nil {
			t.Fatalf("replacement touched another queue %d: %v", id, err)
		}
	}
	rows, err := h.db.GetStartupSchedules(t.Context())
	if err != nil || len(rows) != 3 {
		t.Fatalf("duplicate click changed the number of queues: %+v %v", rows, err)
	}
	var found bool
	for _, row := range rows {
		ids = append(ids, row.ID)
		if row.Title == "Новая" {
			found = row.ThreadID == 7 && row.ChatID == -100
		}
	}
	if !found || h.MenuGeneration(h.developerID) != "" {
		t.Fatal("new queue lost its selected topic or retained conflict controls")
	}
	for _, call := range api.history() {
		if call.method == "sendMessage" && call.values["ephemeral_message_parameters"] == "" && !strings.Contains(call.values["text"], "Очередь откроется") {
			t.Fatalf("conflict choice sent a public service message: %+v", call)
		}
	}
}

func TestParallelQueueCommandsRecoveryRejectsClosedSelection(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	first := parallelQueueFixture(t, h, 7, "Первая")
	closed := parallelQueueFixture(t, h, 7, "Закрытая")
	parallelQueueFixture(t, h, 9, "Другая тема")
	processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, -100, 7, "/queue"))
	h.stateMu.RLock()
	choice := *h.userState[h.developerID].queueChoice
	h.stateMu.RUnlock()
	if len(choice.runs) != 2 {
		t.Fatal("recovery chooser escaped its command topic")
	}
	index := queueChoiceRunIndex(t, choice, closed.ScheduleID)
	if err := h.queues.Close(t.Context(), closed.ScheduleID); err != nil {
		t.Fatal(err)
	}
	before := len(api.history())
	processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:select:%d", index)))
	for _, call := range api.history()[before:] {
		if call.method == "sendMessage" || call.method == "editMessageText" && call.values["message_id"] == strconv.Itoa(first.MessageID) {
			t.Fatalf("closed selection recovered another queue: %+v", call)
		}
	}
	if _, err := h.queues.Active(t.Context(), first); err != nil {
		t.Fatalf("stale selection damaged an unrelated queue: %v", err)
	}
	firstIndex := queueChoiceRunIndex(t, choice, first.ScheduleID)
	processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:select:%d", firstIndex)))
	if h.MenuGeneration(h.developerID) != "" {
		t.Fatal("failed recovery prevented choosing another active queue")
	}
}

func TestParallelQueueCommandsRecoverySelectsOnlyChosenRunAndRechecksAccess(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		t.Run(fmt.Sprintf("revoked=%t", revoked), func(t *testing.T) {
			h, telegram, api := newModerationAdapter(t)
			first := parallelQueueFixture(t, h, 7, "Первая")
			selected := parallelQueueFixture(t, h, 7, "Вторая")
			permissions := &queueChoiceAccess{allowed: map[access.Permission]bool{access.ManageQueueMessages: true}}
			h.access = permissions
			processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, -100, 7, "/queue"))
			h.stateMu.RLock()
			choice := *h.userState[h.developerID].queueChoice
			h.stateMu.RUnlock()
			permissions.allowed[access.ManageQueueMessages] = !revoked
			index := queueChoiceRunIndex(t, choice, selected.ScheduleID)
			before := len(api.history())
			processTelegramUpdates(t, h, telegram, queueChoiceCallback(h, h.developerID, fmt.Sprintf("QueueChoice:select:%d", index)))
			var queueEdits int
			for _, call := range api.history()[before:] {
				if call.method == "sendMessage" {
					t.Fatalf("recovery sent an unexpected public message: %+v", call)
				}
				if call.method == "editMessageText" {
					queueEdits++
					if call.values["message_id"] != strconv.Itoa(selected.MessageID) || !strings.Contains(call.values["text"], "Вторая") {
						t.Fatalf("recovery updated another queue: %+v", call)
					}
				}
			}
			if revoked && queueEdits != 0 || !revoked && queueEdits != 1 || h.MenuGeneration(h.developerID) != "" {
				t.Fatalf("recovery result mismatch: revoked=%t queue edits=%d", revoked, queueEdits)
			}
			if _, err := h.queues.Active(t.Context(), first); err != nil {
				t.Fatalf("selected recovery changed another run: %v", err)
			}
		})
	}
}

func TestParallelQueueCommandsIgnoreAnActiveQueueInAnotherTopic(t *testing.T) {
	h, telegram, _ := newModerationAdapter(t)
	other := parallelQueueFixture(t, h, 7, "Другая тема")
	calendar := &chatTestScheduler{}
	h.scheduler = calendar
	processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, -100, 9, "/one_shot_queue Своя тема"))
	calls := calendar.instantCalls()
	if len(calls) != 1 || calls[0].thread != 9 || calls[0].title != "Своя тема" || h.MenuGeneration(h.developerID) != "" {
		t.Fatalf("another topic caused a false one-shot conflict: %+v", calls)
	}
	if _, err := h.queues.Active(t.Context(), other); err != nil {
		t.Fatalf("creating in a different topic touched an existing queue: %v", err)
	}
}

func queueChoiceSnapshots() []queue.Snapshot {
	opensAt := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	closesAt := opensAt.Add(time.Hour)
	return []queue.Snapshot{
		{Schedule: db.Schedule{ID: 1, ChatID: -100, ThreadID: 7, Title: "Семинар", ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt}, Entries: []db.QueueEntry{{UserID: 101}, {UserID: 202}}},
		{Schedule: db.Schedule{ID: 2, ChatID: -100, ThreadID: 7, Title: "Практика", ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt}},
	}
}

func queueChoiceCallback(h *BotHandler, userID int64, data string) *models.Update {
	h.menusMu.Lock()
	ref := h.menus[userID].ref
	h.menusMu.Unlock()
	message := &models.Message{ID: ref.MessageID, EphemeralMessageID: ref.EphemeralID, Chat: models.Chat{ID: ref.ChatID}, MessageThreadID: ref.ThreadID}
	if ref.EphemeralID > 0 {
		data = "m:" + ref.Generation + ":" + data
	}
	return menuTestCallback(userID, message, data)
}

func queueChoiceRunIndex(t *testing.T, choice queueChoiceState, scheduleID int) int {
	t.Helper()
	for index, run := range choice.runs {
		if run.ref.ScheduleID == scheduleID {
			return index
		}
	}
	t.Fatalf("queue %d is missing from choice", scheduleID)
	return 0
}

func parallelQueueFixture(t *testing.T, h *BotHandler, thread int, title string) queue.Reference {
	t.Helper()
	opensAt, closesAt := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	row, err := h.db.StartOneShot(t.Context(), title, db.Schedule{ChatID: -100, ThreadID: thread, Title: title, IsTemporary: true, ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt, ActiveThreadID: &thread, ActiveCapacity: 30, ActiveColumns: 5}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.queues.Refresh(t.Context(), row.ID); err != nil {
		t.Fatal(err)
	}
	row, err = h.db.GetScheduleEntry(t.Context(), row.ID)
	if err != nil || row.QueueMesID == nil {
		t.Fatalf("fixture queue did not publish: %+v %v", row, err)
	}
	return queue.Reference{ScheduleID: row.ID, ChatID: row.ChatID, MessageID: *row.QueueMesID}
}

func countSwapRequests(api *telegramAdapterAPI) int {
	var count int
	for _, call := range api.history() {
		if call.method == "sendMessage" && strings.HasPrefix(call.values["text"], "Запрос на обмен местами") {
			count++
		}
	}
	return count
}

type queueChoiceAccess struct {
	AccessControl
	allowed map[access.Permission]bool
}

func (control *queueChoiceAccess) Allowed(_ context.Context, _ int64, permission access.Permission) (bool, error) {
	return control.allowed[permission], nil
}

type queueChoiceCall struct {
	chat      int64
	thread    int
	title     string
	requestID string
	ref       queue.RunReference
	actor     int64
}

type queueChoiceTestScheduler struct {
	chatTestScheduler
	parallel []queueChoiceCall
	replaced []queueChoiceCall
	failures int
	entered  chan struct{}
	release  chan struct{}
}

func (calendar *queueChoiceTestScheduler) RunParallelInstant(_ context.Context, chatID int64, threadID int, title, requestID string) (db.Schedule, error) {
	calendar.parallel = append(calendar.parallel, queueChoiceCall{chat: chatID, thread: threadID, title: title, requestID: requestID})
	if calendar.entered != nil {
		close(calendar.entered)
		<-calendar.release
	}
	if calendar.failures > 0 {
		calendar.failures--
		return db.Schedule{}, errors.New("commit outcome unknown")
	}
	return db.Schedule{}, nil
}

func (calendar *queueChoiceTestScheduler) ReplaceInstant(_ context.Context, ref db.QueueRunReference, actorID int64, requestID, title string) (db.Schedule, error) {
	calendar.replaced = append(calendar.replaced, queueChoiceCall{ref: ref, actor: actorID, title: title, requestID: requestID})
	return db.Schedule{}, nil
}
