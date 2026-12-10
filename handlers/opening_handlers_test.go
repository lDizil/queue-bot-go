package handlers

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"queuebot/access"
	"queuebot/queue"
	"queuebot/scheduler"

	"github.com/go-telegram/bot/models"
	"github.com/jackc/pgx/v5"
)

func TestOpeningManualCancellationUsesSourceAndSeparatePermission(t *testing.T) {
	for _, source := range []struct {
		name   string
		chatID int64
		thread int
	}{{"group", -100, 7}, {"private receipt", 99, 0}} {
		t.Run(source.name, func(t *testing.T) {
			h, telegram, api := newModerationAdapter(t)
			permissions := access.NewService(h.db, h.developerID)
			if err := permissions.Initialize(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			const moderator = int64(777)
			if err := permissions.AddAdmin(t.Context(), h.developerID, moderator); err != nil {
				t.Fatal(err)
			}
			h.access = permissions
			h.queues.SetAuthorizer(permissions)
			calendar := scheduler.NewScheduler(t.Context(), h.db, h.queues, h.settings)
			h.SetScheduler(calendar)
			var ids []int
			t.Cleanup(func() {
				for _, id := range ids {
					calendar.RemoveSchedule(id)
				}
			})

			processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, source.chatID, source.thread, "/one_shot_queue Практика"))
			rows, err := h.db.GetStartupSchedules(t.Context())
			if err != nil || len(rows) != 1 || rows[0].ActiveOpensAt == nil {
				t.Fatalf("manual queue was not persisted: %+v err=%v", rows, err)
			}
			current := rows[0]
			ids = append(ids, current.ID)
			api.mu.Lock()
			messageID := api.nextMessageID
			api.mu.Unlock()
			waitOpeningKeyboard(t, api, source.chatID, messageID, true)
			notice, err := h.db.GetOpeningNotice(t.Context(), source.chatID, messageID)
			if err != nil || notice.ScheduleID != current.ID || notice.QueueChatID != -100 {
				t.Fatalf("receipt lost source/target binding: %+v err=%v", notice, err)
			}
			sends := openingSendCount(api)

			processTelegramUpdates(t, h, telegram, openingCallback(moderator, source.chatID, source.thread, messageID))
			var denied bool
			for _, call := range api.history() {
				denied = denied || call.method == "answerCallbackQuery" && call.values["show_alert"] == "true" && strings.Contains(call.values["text"], "нет доступа")
			}
			if !denied {
				t.Fatal("administrator without cancellation permission did not receive denial")
			}
			if _, err := h.db.GetScheduleEntry(t.Context(), current.ID); err != nil {
				t.Fatalf("denied click changed the queue: %v", err)
			}
			if err := permissions.SetPermission(t.Context(), h.developerID, moderator, access.CancelQueueOpening, true); err != nil {
				t.Fatal(err)
			}
			processTelegramUpdates(t, h, telegram, openingCallback(moderator, source.chatID, source.thread, messageID))
			if _, err := h.db.GetScheduleEntry(t.Context(), current.ID); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("cancelled manual run remains active: %v", err)
			}
			if cancelled, err := h.db.IsQueueRunCancelled(t.Context(), current.ID, *current.ActiveOpensAt); err != nil || !cancelled {
				t.Fatalf("cancellation was not durable: cancelled=%t err=%v", cancelled, err)
			}
			waitOpeningKeyboard(t, api, source.chatID, messageID, false)
			if openingSendCount(api) != sends {
				t.Fatal("denial/cancellation sent additional chat messages")
			}

			nextCommand := chatEditorMessage(h.developerID, source.chatID, source.thread, "/one_shot_queue Следующая")
			nextCommand.Message.ID++
			processTelegramUpdates(t, h, telegram, nextCommand)
			rows, err = h.db.GetStartupSchedules(t.Context())
			if err != nil || len(rows) != 1 || rows[0].ID == current.ID {
				t.Fatalf("cancelled topic could not create another queue: %+v err=%v", rows, err)
			}
			ids = append(ids, rows[0].ID)
			processTelegramUpdates(t, h, telegram, openingCallback(moderator, source.chatID, source.thread, messageID))
			if _, err := h.db.GetScheduleEntry(t.Context(), rows[0].ID); err != nil {
				t.Fatalf("old cancellation reached the next run: %v", err)
			}
		})
	}
}

func TestOpeningScheduledCancellationKeepsScheduleAndClosesPreview(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	id := addChatSchedule(t, h, -100, "Семинар")
	opensAt := time.Now().Add(time.Hour)
	if err := h.queues.Prepare(t.Context(), id, opensAt, opensAt.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	row, err := h.db.GetScheduleEntry(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.queues.Notify(t.Context(), row, "Через 5 минут откроется запись в очередь."); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	messageID := api.nextMessageID
	api.mu.Unlock()
	waitOpeningKeyboard(t, api, -100, messageID, true)
	if err := h.queues.Refresh(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	sends := openingSendCount(api)
	processTelegramUpdates(t, h, telegram, openingCallback(h.developerID, -100, 7, messageID))
	current, err := h.db.GetScheduleEntry(t.Context(), id)
	if err != nil || current.ActiveOpensAt != nil || current.Title != row.Title || current.DayOfWeek != row.DayOfWeek || current.StartTime != row.StartTime {
		t.Fatalf("single cancellation removed/changed the calendar: %+v err=%v", current, err)
	}
	waitOpeningKeyboard(t, api, -100, messageID, false)
	if openingSendCount(api) != sends {
		t.Fatal("cancellation published an additional queue/message")
	}
}

func TestOpeningButtonExpiresAndCannotRemoveOpenParticipants(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	id := addChatSchedule(t, h, -100, "Уже открытая")
	opensAt := time.Now().Add(3 * time.Second)
	if err := h.queues.Prepare(t.Context(), id, opensAt, opensAt.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	row, err := h.db.GetScheduleEntry(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.queues.Notify(t.Context(), row, "Очередь скоро откроется."); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	messageID := api.nextMessageID
	api.mu.Unlock()
	waitOpeningKeyboard(t, api, -100, messageID, true)
	waitOpeningKeyboard(t, api, -100, messageID, false)
	if err := h.queues.Refresh(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	current, err := h.db.GetScheduleEntry(t.Context(), id)
	if err != nil || current.QueueMesID == nil {
		t.Fatalf("queue did not open: %+v err=%v", current, err)
	}
	ref := queue.Reference{ScheduleID: id, ChatID: -100, MessageID: *current.QueueMesID}
	if _, err := h.queues.Join(t.Context(), ref, queue.Actor{ID: 101, Username: "alice"}, 1); err != nil {
		t.Fatal(err)
	}
	sends := openingSendCount(api)
	processTelegramUpdates(t, h, telegram, openingCallback(h.developerID, -100, 7, messageID))
	entries, err := h.db.GetQueue(t.Context(), id)
	if err != nil || len(entries) != 1 || entries[0].UserID != 101 {
		t.Fatalf("late cancellation removed participants: %+v err=%v", entries, err)
	}
	if openingSendCount(api) != sends {
		t.Fatal("late cancellation wrote a chat message")
	}
}

func TestOpeningNoticeRecoversAfterTelegramRejectedDelivery(t *testing.T) {
	h, _, api := newModerationAdapter(t)
	id := addChatSchedule(t, h, -100, "Восстановление права отправки")
	opensAt := time.Now().Add(time.Hour)
	if err := h.queues.Prepare(t.Context(), id, opensAt, opensAt.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	row, err := h.db.GetScheduleEntry(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	messageID := api.nextMessageID + 1
	api.mu.Unlock()
	api.fail("sendMessage", 403, "Forbidden: temporarily restricted")
	var rejected *queue.OpeningSendRejectedError
	if err := h.queues.Notify(t.Context(), row, "Очередь скоро откроется."); !errors.As(err, &rejected) {
		t.Fatalf("definite Telegram rejection treated as unknown delivery: %v", err)
	}
	api.fail("", 0, "")
	waitOpeningKeyboard(t, api, -100, messageID, true)
	notice, err := h.db.GetOpeningNotice(t.Context(), -100, messageID)
	if err != nil || notice.ScheduleID != id || notice.MessageID != messageID {
		t.Fatalf("recovered notice was not bound: %+v err=%v", notice, err)
	}
}

func openingCallback(userID, chatID int64, threadID, messageID int) *models.Update {
	return &models.Update{CallbackQuery: &models.CallbackQuery{ID: fmt.Sprintf("cancel-%d-%d", messageID, time.Now().UnixNano()), Data: "CancelOpening", From: models.User{ID: userID}, Message: models.MaybeInaccessibleMessage{Message: &models.Message{ID: messageID, Chat: models.Chat{ID: chatID}, MessageThreadID: threadID}}}}
}

func waitOpeningKeyboard(t *testing.T, api *telegramAdapterAPI, chatID int64, messageID int, enabled bool) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		var (
			found         bool
			latestEnabled bool
		)
		for _, call := range api.history() {
			if call.method != "editMessageReplyMarkup" && call.method != "editMessageText" || call.values["chat_id"] != fmt.Sprint(chatID) || call.values["message_id"] != fmt.Sprint(messageID) {
				continue
			}
			found = true
			latestEnabled = strings.Contains(call.values["reply_markup"], "CancelOpening")
		}
		if found && latestEnabled == enabled {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("opening keyboard enabled=%t did not appear for message %d", enabled, messageID)
}

func openingSendCount(api *telegramAdapterAPI) int {
	var count int
	for _, call := range api.history() {
		if call.method == "sendMessage" {
			count++
		}
	}
	return count
}
