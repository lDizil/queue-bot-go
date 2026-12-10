package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"queuebot/db"
	"queuebot/queue"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

func TestSwapCleanupRestartRetainsDeadlineAndRetriesWithoutClosingConfig(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	ref := openModerationQueue(t, h, -100, "Обмен после перезапуска")
	processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, 99, 0, "/edit_config"))
	generation := h.MenuGeneration(h.developerID)
	initial := swapCleanupRecords(t, h)
	if len(initial) != 1 {
		t.Fatalf("configuration cleanup setup: %+v", initial)
	}

	req, message := createCleanupSwap(t, h, telegram, api, ref)
	stored := swapCleanupRecords(t, h)
	cleanup := findSwapCleanup(t, stored, req.ID)
	if cleanup.OwnerID != h.developerID || cleanup.MessageID != message.ID || !cleanup.Deadline.Equal(req.ExpiresAt.Add(swapResultDeleteTTL).Truncate(time.Microsecond)) {
		t.Fatalf("pending swap has an incorrect durable identity or deadline: %+v request=%+v", cleanup, req)
	}
	if h.MenuGeneration(h.developerID) != generation {
		t.Fatal("creating a swap replaced the configuration menu")
	}
	if err := h.db.TouchMenuCleanup(t.Context(), cleanup.Generation, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	restarted, restartBot, restartAPI := newMenuTestHandler(t)
	restarted.db = h.db
	restartAPI.failDeletes = 1
	if err := restarted.BootstrapMenuCleanup(t.Context(), restartBot); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := restarted.ShutdownMenuCleanup(ctx); err != nil {
			t.Error(err)
		}
	})
	if len(restarted.pendingSwaps) != 0 || len(restarted.menus) != 0 || len(restarted.userState) != 0 || len(restartAPI.methods("deleteMessage")) != 0 {
		t.Fatal("restart restored a swap or deleted its message before the durable deadline")
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(restartAPI.methods("deleteMessage")) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	restarted.menusMu.Lock()
	retry := restarted.menuCleanup[cleanup.Generation]
	restarted.menusMu.Unlock()
	stored = swapCleanupRecords(t, h)
	cleanup = findSwapCleanup(t, stored, req.ID)
	if !cleanup.Deadline.After(time.Now()) || !cleanup.Deadline.Equal(retry.Deadline.Truncate(time.Microsecond)) {
		t.Fatalf("failed deletion lost its durable retry: stored=%+v memory=%+v", cleanup, retry)
	}
	restarted.menusMu.Lock()
	cleanup.Deadline = time.Now().Add(-time.Second)
	restarted.menuCleanup[cleanup.Generation] = cleanup
	restarted.retryMenuCleanupLocked(t.Context(), restartBot)
	restarted.menusMu.Unlock()
	deletes := restartAPI.methods("deleteMessage")
	if len(deletes) != 2 || deletes[0].values["message_id"] != strconv.Itoa(req.MessageID) || deletes[1].values["message_id"] != strconv.Itoa(req.MessageID) {
		t.Fatalf("restart did not retry the same swap message: %+v", deletes)
	}
	stored = swapCleanupRecords(t, h)
	if len(stored) != 1 || stored[0].Generation != generation || !stored[0].Deadline.Equal(initial[0].Deadline) || h.MenuGeneration(h.developerID) != generation {
		t.Fatalf("swap cleanup changed the open configuration: refs=%+v initial=%+v", stored, initial)
	}
	h.stateMu.RLock()
	state := h.userState[h.developerID]
	h.stateMu.RUnlock()
	if state.menu != "config" || !h.menuCallbackMatches(t.Context(), chatEditorCallback(h, h.developerID, "ConfigBack")) {
		t.Fatal("swap cleanup closed or invalidated configuration input")
	}
	stale := menuTestCallback(req.TargetUserID, message, "SwapConfirm:"+req.ID)
	restarted.SwapConfirm(t.Context(), restartBot, stale)
	entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
	if err != nil || len(entries) != 2 || entries[0].UserID != req.RequesterUserID || entries[1].UserID != req.TargetUserID {
		t.Fatalf("stale callback changed the queue after restart: entries=%+v err=%v", entries, err)
	}
	if len(restartAPI.methods("editMessageReplyMarkup")) != 1 {
		t.Fatal("stale pending swap kept its old buttons")
	}
}

func TestSwapCleanupResultShortensDeadlineAndDuplicateCallbackHasNoEffect(t *testing.T) {
	for _, outcome := range []string{"confirm", "reject", "expire"} {
		t.Run(outcome, func(t *testing.T) {
			h, telegram, api := newModerationAdapter(t)
			ref := openModerationQueue(t, h, -100, "Однократный обмен")
			req, message := createCleanupSwap(t, h, telegram, api, ref)
			prefix := "SwapConfirm:"
			if outcome == "reject" {
				prefix = "SwapReject:"
			}
			before := time.Now()
			if outcome == "expire" {
				h.swapMu.Lock()
				expired := h.pendingSwaps[req.ID]
				expired.ExpiresAt = time.Now().Add(-time.Second)
				h.pendingSwaps[req.ID] = expired
				h.swapMu.Unlock()
				h.expireSwapRequest(req.ID)
			}
			callback := menuTestCallback(req.TargetUserID, message, prefix+req.ID)
			processTelegramUpdates(t, h, telegram, callback, callback)
			stored := swapCleanupRecords(t, h)
			cleanup := findSwapCleanup(t, stored, req.ID)
			if cleanup.Deadline.Before(before.Add(swapResultDeleteTTL)) || cleanup.Deadline.After(time.Now().Add(swapResultDeleteTTL)) || !cleanup.Deadline.Before(req.ExpiresAt) {
				t.Fatalf("result did not shorten its durable deletion deadline: %+v", cleanup)
			}
			h.swapMu.RLock()
			pending := len(h.pendingSwaps)
			h.swapMu.RUnlock()
			if pending != 0 {
				t.Fatal("completed swap remained actionable")
			}
			var resultEdits int
			for _, request := range api.history() {
				if request.method == "editMessageText" && request.values["message_id"] == strconv.Itoa(req.MessageID) {
					resultEdits++
				}
			}
			if resultEdits != 1 {
				t.Fatalf("duplicate callback repeated swap completion: edits=%d", resultEdits)
			}
			entries, err := h.db.GetQueue(t.Context(), ref.ScheduleID)
			first, second := req.RequesterUserID, req.TargetUserID
			if outcome == "confirm" {
				first, second = second, first
			}
			if err != nil || len(entries) != 2 || entries[0].UserID != first || entries[1].UserID != second {
				t.Fatalf("callback did not produce exactly one expected result: entries=%+v err=%v", entries, err)
			}
			h.menusMu.Lock()
			cleanup.Deadline = time.Now().Add(-time.Second)
			h.menuCleanup[cleanup.Generation] = cleanup
			h.retryMenuCleanupLocked(t.Context(), telegram)
			h.retryMenuCleanupLocked(t.Context(), telegram)
			h.menusMu.Unlock()
			var deletes int
			for _, request := range api.history() {
				if request.method == "deleteMessage" && request.values["message_id"] == strconv.Itoa(req.MessageID) {
					deletes++
				}
			}
			if deletes != 1 || len(swapCleanupRecords(t, h)) != 0 {
				t.Fatalf("completed swap cleanup was lost or repeated: deletes=%d", deletes)
			}
		})
	}
}

func TestSwapCleanupSaveFailureDisablesMessageAndRetainsRetry(t *testing.T) {
	h, _, _ := newModerationAdapter(t)
	ref := openModerationQueue(t, h, -100, "Ошибка сохранения обмена")
	joinCleanupParticipants(t, h, ref)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failedAPI := &swapCancelSendAPI{base: &menuTestAPI{failDeletes: 1}, cancel: cancel}
	failedBot, err := bot.New("1:test", bot.WithSkipGetMe(), bot.WithHTTPClient(time.Second, failedAPI))
	if err != nil {
		t.Fatal(err)
	}
	h.SwapRequest(ctx, failedBot, chatEditorMessage(h.developerID, -100, 7, "/swap 2"))
	if len(h.pendingSwaps) != 0 {
		t.Fatal("swap remained actionable after its cleanup could not be saved")
	}
	if len(failedAPI.base.methods("deleteMessage")) != 1 || len(failedAPI.base.methods("editMessageReplyMarkup")) != 1 {
		t.Fatal("save failure did not attempt deletion and disable the failed request")
	}
	stored := swapCleanupRecords(t, h)
	if len(stored) != 1 || !stored[0].Deadline.After(time.Now()) {
		t.Fatalf("failed immediate deletion lost its durable retry: %+v", stored)
	}
	messages := failedAPI.base.methods("sendMessage")
	if len(messages) != 2 || !strings.Contains(messages[1].values["text"], "Не удалось сохранить запрос") {
		t.Fatalf("save failure was reported as a successful request: %+v", messages)
	}
	h.menusMu.Lock()
	cleanup := stored[0]
	cleanup.Deadline = time.Now().Add(-time.Second)
	h.menuCleanup[cleanup.Generation] = cleanup
	h.retryMenuCleanupLocked(t.Context(), failedBot)
	h.menusMu.Unlock()
	if len(swapCleanupRecords(t, h)) != 0 || len(failedAPI.base.methods("deleteMessage")) != 2 {
		t.Fatal("failed request deletion was not retried")
	}
}

func TestStaleSwapCallbackOnlyClearsItsOwnKeyboard(t *testing.T) {
	h, telegram, api := newMenuTestHandler(t)
	h.pendingSwaps = make(map[string]swapRequest)
	requestID := strings.Repeat("a", 32)
	markup := &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{{{Text: "Да", CallbackData: "SwapConfirm:" + requestID}, {Text: "Нет", CallbackData: "SwapReject:" + requestID}}}}
	message := &models.Message{ID: 700, Chat: models.Chat{ID: -100}, ReplyMarkup: markup}
	for _, test := range []struct {
		name   string
		change func(*models.Update)
	}{
		{"another menu", func(update *models.Update) { update.CallbackQuery.Message.Message.ReplyMarkup = menuTestMarkup() }},
		{"another request", func(update *models.Update) { update.CallbackQuery.Data = "SwapConfirm:" + strings.Repeat("b", 32) }},
		{"active request on same message", func(update *models.Update) {
			h.pendingSwaps["current"] = swapRequest{ChatID: -100, MessageID: 700}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			update := menuTestCallback(202, message, "SwapConfirm:"+requestID)
			test.change(update)
			h.SwapConfirm(t.Context(), telegram, update)
			delete(h.pendingSwaps, "current")
			if len(api.methods("editMessageReplyMarkup")) != 0 || len(api.methods("deleteMessage")) != 0 {
				t.Fatal("stale request changed another live message")
			}
		})
	}
	h.SwapConfirm(t.Context(), telegram, menuTestCallback(202, message, "SwapConfirm:"+requestID))
	if len(api.methods("editMessageReplyMarkup")) != 1 || len(api.methods("deleteMessage")) != 0 {
		t.Fatal("old swap keyboard was not cleared safely")
	}
}

func TestSlowStaleSwapCleanupDoesNotBlockAnotherGroupConfirmation(t *testing.T) {
	h, telegram, api := newModerationAdapter(t)
	ref := openModerationQueue(t, h, -100, "Независимый обмен")
	req, message := createCleanupSwap(t, h, telegram, api, ref)
	blocked := &swapBlockedMarkupAPI{
		base:    &menuTestAPI{},
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	blockedBot, err := bot.New("1:test", bot.WithSkipGetMe(), bot.WithHTTPClient(time.Second, blocked))
	if err != nil {
		t.Fatal(err)
	}
	staleID := strings.Repeat("a", 32)
	stale := &models.Message{
		ID: 700, Chat: models.Chat{ID: -500}, MessageThreadID: 7,
		ReplyMarkup: &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{{{Text: "Да", CallbackData: "SwapConfirm:" + staleID}, {Text: "Нет", CallbackData: "SwapReject:" + staleID}}}},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	staleDone := make(chan struct{})
	go func() {
		h.SwapConfirm(ctx, blockedBot, menuTestCallback(202, stale, "SwapConfirm:"+staleID))
		close(staleDone)
	}()
	defer func() {
		close(blocked.release)
		<-staleDone
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("stale swap cleanup did not reach the Telegram barrier")
	}

	telegram.ProcessUpdate(ctx, menuTestCallback(req.TargetUserID, message, "SwapConfirm:"+req.ID))
	var swapped bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries, err := h.db.GetQueue(ctx, ref.ScheduleID)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) == 2 && entries[0].UserID == req.TargetUserID && entries[1].UserID == req.RequesterUserID {
			swapped = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !swapped || ctx.Err() != nil {
		t.Fatalf("another group could not confirm while stale Telegram cleanup was blocked: swapped=%v context=%v", swapped, ctx.Err())
	}
	select {
	case <-staleDone:
		t.Fatal("stale cleanup barrier was released before the other group exchanged places")
	default:
	}
}

func createCleanupSwap(t *testing.T, h *BotHandler, telegram *bot.Bot, api *telegramAdapterAPI, ref queue.Reference) (swapRequest, *models.Message) {
	t.Helper()
	joinCleanupParticipants(t, h, ref)
	processTelegramUpdates(t, h, telegram, chatEditorMessage(h.developerID, ref.ChatID, 7, "/swap 2"))
	var request telegramAdapterRequest
	for _, call := range api.history() {
		if call.method == "sendMessage" && strings.HasPrefix(call.values["text"], "Запрос на обмен местами") {
			request = call
		}
	}
	var markup models.InlineKeyboardMarkup
	if err := json.Unmarshal([]byte(request.values["reply_markup"]), &markup); err != nil {
		t.Fatal(err)
	}
	h.swapMu.RLock()
	defer h.swapMu.RUnlock()
	if len(h.pendingSwaps) != 1 {
		t.Fatalf("swap request was not registered: %+v", h.pendingSwaps)
	}
	for _, req := range h.pendingSwaps {
		return req, &models.Message{ID: req.MessageID, Chat: models.Chat{ID: req.ChatID}, MessageThreadID: req.ThreadID, ReplyMarkup: &markup}
	}
	panic("unreachable")
}

func joinCleanupParticipants(t *testing.T, h *BotHandler, ref queue.Reference) {
	t.Helper()
	if _, err := h.queues.Join(t.Context(), ref, queue.Actor{ID: h.developerID, DisplayName: "Алиса"}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := h.queues.Join(t.Context(), ref, queue.Actor{ID: 202, DisplayName: "Борис"}, 2); err != nil {
		t.Fatal(err)
	}
}

func swapCleanupRecords(t *testing.T, h *BotHandler) []db.MenuCleanup {
	t.Helper()
	stored, err := h.db.ListMenuCleanup(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func findSwapCleanup(t *testing.T, refs []db.MenuCleanup, requestID string) db.MenuCleanup {
	t.Helper()
	for _, ref := range refs {
		if ref.Generation == "swap-"+requestID {
			return ref
		}
	}
	t.Fatalf("swap has no durable cleanup: %+v", refs)
	return db.MenuCleanup{}
}

type swapCancelSendAPI struct {
	base   *menuTestAPI
	cancel context.CancelFunc
}

func (api *swapCancelSendAPI) Do(request *http.Request) (*http.Response, error) {
	response, err := api.base.Do(request)
	if path.Base(request.URL.Path) == "sendMessage" {
		api.cancel()
	}
	return response, err
}

type swapBlockedMarkupAPI struct {
	base    *menuTestAPI
	entered chan struct{}
	release chan struct{}
}

func (api *swapBlockedMarkupAPI) Do(request *http.Request) (*http.Response, error) {
	if path.Base(request.URL.Path) == "editMessageReplyMarkup" {
		close(api.entered)
		select {
		case <-api.release:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}
	return api.base.Do(request)
}
