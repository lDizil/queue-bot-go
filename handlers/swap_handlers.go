package handlers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"queuebot/db"
	"queuebot/queue"
	u "queuebot/utils"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
	"github.com/jackc/pgx/v5"
)

const (
	swapRequestTTL      = 2 * time.Minute
	swapResultDeleteTTL = 5 * time.Second
)

func (h *BotHandler) SwapRequest(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update == nil || update.Message == nil || update.Message.From == nil || h.queues == nil {
		return
	}
	message := update.Message
	position, err := swapTargetPosition(message.Text)
	if err != nil {
		h.sendSwapInfoMessage(ctx, b, message.Chat.ID, message.MessageThreadID, err.Error())
		return
	}
	snapshots, err := h.queues.TopicQueues(ctx, message.Chat.ID, message.MessageThreadID)
	if err != nil {
		h.sendSwapInfoMessage(ctx, b, message.Chat.ID, message.MessageThreadID, queue.ErrorText(err))
		return
	}
	var open []queue.Snapshot
	for _, snapshot := range snapshots {
		if snapshot.Status == u.QueueOpen {
			open = append(open, snapshot)
		}
	}
	if len(open) == 0 {
		h.sendSwapInfoMessage(ctx, b, message.Chat.ID, message.MessageThreadID, "В этой теме сейчас нет активной очереди")
		return
	}
	if len(open) > 1 {
		h.openQueueChoice(ctx, b, update, queueChoiceSwap, message.Chat.ID, "", position, open)
		return
	}
	if err := h.requestQueueSwap(ctx, b, message, open[0].Schedule, position); err != nil {
		h.sendSwapInfoMessage(ctx, b, message.Chat.ID, message.MessageThreadID, err.Error())
	}
}

func (h *BotHandler) requestQueueSwap(ctx context.Context, b *bot.Bot, message *models.Message, schedule db.Schedule, targetPosition int) error {
	var (
		chatID            = message.Chat.ID
		threadID          = message.MessageThreadID
		requesterUserID   = message.From.ID
		requesterUsername = message.From.Username
		scheduleID        = schedule.ID
	)
	if targetPosition > schedule.ActiveCapacity {
		return fmt.Errorf("Место %d вне диапазона очереди", targetPosition)
	}
	if schedule.QueueMesID == nil {
		return errors.New("Очередь уже закрыта")
	}
	if _, err := h.queues.Active(ctx, queue.Reference{ScheduleID: scheduleID, ChatID: schedule.ChatID, MessageID: *schedule.QueueMesID}); err != nil {
		return errors.New(queue.ErrorText(err))
	}
	requesterEntry, err := h.db.GetQueueEntryByUser(ctx, requesterUserID, scheduleID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.New("Вы не стоите в этой очереди, обмен невозможен")
		}
		log.Printf("[swap] ошибка поиска места инициатора (очередь=%d, пользователь=%s). %v", scheduleID, queueUserTag(requesterUsername, requesterUserID), err)
		return errors.New("Не удалось проверить место инициатора, попробуйте позже")
	}
	targetEntry, err := h.db.GetQueueEntryByPosition(ctx, targetPosition, scheduleID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.New("Указанное место сейчас свободно, обмен возможен только с занятым местом")
		}
		log.Printf("[swap] ошибка поиска участника по позиции (очередь=%d, позиция=%d, пользователь=%s). %v", scheduleID, targetPosition, queueUserTag(requesterUsername, requesterUserID), err)
		return errors.New("Не удалось проверить целевое место, попробуйте позже")
	}
	if targetEntry.UserID == requesterUserID {
		return errors.New("Это ваше текущее место, обмен не требуется")
	}
	requestID, err := h.nextSwapRequestID()
	if err != nil {
		log.Printf("create swap ID: %v", err)
		return errors.New("Не удалось сохранить запрос на обмен, попробуйте позже")
	}
	text := fmt.Sprintf(
		"Запрос на обмен местами\n\nПользователь %s (место %d) хочет обменяться с %s (место %d).\n\n%s, подтвердите обмен.",
		swapUserLabel(requesterEntry.Username, requesterEntry.DisplayName), requesterEntry.Position,
		swapUserLabel(targetEntry.Username, targetEntry.DisplayName), targetEntry.Position,
		swapUserLabel(targetEntry.Username, targetEntry.DisplayName),
	)
	markup := &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{{
		{Text: "Да", CallbackData: fmt.Sprintf("SwapConfirm:%s", requestID)},
		{Text: "Нет", CallbackData: fmt.Sprintf("SwapReject:%s", requestID)},
	}}}
	sent, err := b.SendMessage(ctx, &bot.SendMessageParams{ChatID: chatID, MessageThreadID: threadID, Text: text, ReplyMarkup: markup})
	if err != nil {
		log.Printf("[swap] ошибка отправки запроса на подтверждение (очередь=%d, пользователь=%s). %v", scheduleID, queueUserTag(requesterUsername, requesterUserID), err)
		return errors.New("Не удалось отправить запрос на подтверждение")
	}
	req := swapRequest{
		ID:                   requestID,
		ScheduleID:           scheduleID,
		ChatID:               chatID,
		ThreadID:             threadID,
		MessageID:            sent.ID,
		RequesterUserID:      requesterEntry.UserID,
		RequesterUsername:    requesterEntry.Username,
		RequesterDisplayName: requesterEntry.DisplayName,
		RequesterPosition:    requesterEntry.Position,
		RequesterEntryID:     requesterEntry.ID,
		TargetUserID:         targetEntry.UserID,
		TargetUsername:       targetEntry.Username,
		TargetDisplayName:    targetEntry.DisplayName,
		TargetPosition:       targetEntry.Position,
		TargetEntryID:        targetEntry.ID,
		QueueMessageID:       *schedule.QueueMesID,
		ExpiresAt:            time.Now().Add(swapRequestTTL),
	}
	if err := h.registerSwapCleanup(ctx, b, req); err != nil {
		log.Printf("[swap] ошибка сохранения удаления запроса (request=%s). %v", requestID, err)
		return errors.New("Не удалось сохранить запрос на обмен, попробуйте позже")
	}
	h.swapMu.Lock()
	h.pendingSwaps[requestID] = req
	h.swapMu.Unlock()
	go h.expireSwapRequest(requestID)
	return nil
}

func (h *BotHandler) SwapConfirm(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update == nil || update.CallbackQuery == nil || update.CallbackQuery.Message.Message == nil {
		return
	}

	query := update.CallbackQuery
	requestID, err := h.parseSwapRequestID(query.Data)
	if err != nil {
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            "Некорректный запрос на обмен",
			ShowAlert:       true,
		})
		return
	}

	req, ok, unauthorized := h.claimSwapRequest(requestID, query.From.ID, query.Message.Message.Chat.ID, query.Message.Message.ID)
	if unauthorized != "" {
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            unauthorized,
			ShowAlert:       true,
		})
		return
	}

	if !ok {
		h.clearStaleSwapButtons(ctx, b, query, requestID)
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            "Запрос уже обработан или истек",
			ShowAlert:       true,
		})
		return
	}

	resultText := "Обмен не выполнен"
	callbackText := "Обмен отклонен"

	if time.Now().After(req.ExpiresAt) {
		resultText = "Время подтверждения истекло. Обмен не выполнен"
		callbackText = "Время подтверждения истекло"
	} else if !h.IsQueueOpen(req.ScheduleID) {
		resultText = "Очередь уже закрыта, обмен не выполнен"
		callbackText = "Очередь закрыта"
	} else {
		err = h.queues.Swap(ctx, queue.Reference{ScheduleID: req.ScheduleID, ChatID: req.ChatID, MessageID: req.QueueMessageID}, req.RequesterEntryID, req.TargetEntryID, req.RequesterPosition, req.TargetPosition)
		switch {
		case err == nil:
			resultText = fmt.Sprintf(
				"Обмен выполнен успешно: %s теперь на месте %d, %s теперь на месте %d",
				swapUserLabel(req.RequesterUsername, req.RequesterDisplayName), req.TargetPosition,
				swapUserLabel(req.TargetUsername, req.TargetDisplayName), req.RequesterPosition,
			)
			callbackText = "Обмен подтвержден"

		case errors.Is(err, queue.ErrClosed):
			resultText = "Очередь уже закрыта, обмен не выполнен"
			callbackText = "Очередь закрыта"
		case errors.Is(err, queue.ErrStale), errors.Is(err, db.ErrSwapStateChanged):
			resultText = "Кто-то изменил очередь раньше подтверждения. Обмен не выполнен, отправьте новый запрос"
			callbackText = "Очередь уже изменилась"
		default:
			log.Printf("[swap] ошибка подтверждения обмена (request=%s, очередь=%d). %v", req.ID, req.ScheduleID, err)
			resultText = "Ошибка во время обмена. Попробуйте еще раз"
			callbackText = "Ошибка обмена"
		}
	}

	h.finishSwapRequest(ctx, b, req, resultText)

	b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
		CallbackQueryID: query.ID,
		Text:            callbackText,
		ShowAlert:       false,
	})
}

func (h *BotHandler) SwapReject(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update == nil || update.CallbackQuery == nil || update.CallbackQuery.Message.Message == nil {
		return
	}

	query := update.CallbackQuery
	requestID, err := h.parseSwapRequestID(query.Data)
	if err != nil {
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            "Некорректный запрос на обмен",
			ShowAlert:       true,
		})
		return
	}

	req, ok, unauthorized := h.claimSwapRequest(requestID, query.From.ID, query.Message.Message.Chat.ID, query.Message.Message.ID)
	if unauthorized != "" {
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            unauthorized,
			ShowAlert:       true,
		})
		return
	}

	if !ok {
		h.clearStaleSwapButtons(ctx, b, query, requestID)
		b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: query.ID,
			Text:            "Запрос уже обработан или истек",
			ShowAlert:       true,
		})
		return
	}

	resultText := fmt.Sprintf("%s отказался от обмена местами", swapUserLabel(req.TargetUsername, req.TargetDisplayName))
	h.finishSwapRequest(ctx, b, req, resultText)

	b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
		CallbackQueryID: query.ID,
		Text:            "Обмен отменен",
		ShowAlert:       false,
	})
}

func swapTargetPosition(rawText string) (int, error) {
	parts := strings.Fields(strings.TrimSpace(rawText))
	if len(parts) != 2 {
		return 0, errors.New("Формат: /swap <место>")
	}
	position, err := strconv.Atoi(parts[1])
	if err != nil || position <= 0 {
		return 0, errors.New("Неверный формат места. Пример: /swap 5")
	}
	return position, nil
}

func (h *BotHandler) parseSwapRequestID(data string) (string, error) {
	parts := strings.Split(data, ":")
	if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
		return "", errors.New("invalid swap request id")
	}

	return parts[1], nil
}

func (h *BotHandler) claimSwapRequest(requestID string, actorUserID, chatID int64, messageID int) (swapRequest, bool, string) {
	h.swapMu.Lock()
	defer h.swapMu.Unlock()

	req, ok := h.pendingSwaps[requestID]
	if !ok {
		return swapRequest{}, false, ""
	}
	if req.ChatID != chatID || req.MessageID != messageID {
		return swapRequest{}, false, "Запрос обмена устарел"
	}

	if req.TargetUserID != actorUserID {
		return swapRequest{}, false, "Подтвердить или отклонить обмен может только пользователь, к которому обращен запрос"
	}

	delete(h.pendingSwaps, requestID)
	return req, true, ""
}

func (h *BotHandler) nextSwapRequestID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func swapCleanupRef(req swapRequest) db.MenuCleanup {
	return db.MenuCleanup{
		Generation: "swap-" + req.ID,
		OwnerID:    req.RequesterUserID,
		ChatID:     req.ChatID,
		ThreadID:   req.ThreadID,
		MessageID:  req.MessageID,
		Deadline:   req.ExpiresAt.Add(swapResultDeleteTTL),
	}
}

func (h *BotHandler) registerSwapCleanup(ctx context.Context, b *bot.Bot, req swapRequest) error {
	ref := swapCleanupRef(req)
	h.menusMu.Lock()
	defer h.menusMu.Unlock()
	h.queueMenuCleanupLocked(ref)
	if h.db == nil {
		return nil
	}
	if err := h.db.SaveMenuCleanup(ctx, ref); err != nil {
		ref.Deadline = time.Now()
		h.queueMenuCleanupLocked(ref)
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if deleteErr := h.deleteMenuLocked(cleanupCtx, b, ref); deleteErr != nil {
			h.clearSwapButtons(cleanupCtx, b, req.ChatID, req.MessageID)
		}
		return err
	}
	return nil
}

func (h *BotHandler) expireSwapRequest(requestID string) {
	h.swapMu.RLock()
	req, ok := h.pendingSwaps[requestID]
	h.swapMu.RUnlock()
	if !ok {
		return
	}
	timer := time.NewTimer(time.Until(req.ExpiresAt))
	defer timer.Stop()
	ctx := h.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
	}

	h.swapMu.Lock()
	req, ok = h.pendingSwaps[requestID]
	if ok {
		delete(h.pendingSwaps, requestID)
	}
	h.swapMu.Unlock()

	if !ok {
		return
	}

	finishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	h.finishSwapRequest(finishCtx, h.b, req, "Время подтверждения истекло. Обмен не выполнен")
}

func (h *BotHandler) finishSwapRequest(ctx context.Context, b *bot.Bot, req swapRequest, resultText string) {
	ref := swapCleanupRef(req)
	ref.Deadline = time.Now().Add(swapResultDeleteTTL)
	h.menusMu.Lock()
	h.queueMenuCleanupLocked(ref)
	if h.db != nil {
		if err := h.db.SaveMenuCleanup(ctx, ref); err != nil {
			log.Printf("[swap] ошибка обновления срока удаления запроса (request=%s). %v", req.ID, err)
		}
	}
	h.menusMu.Unlock()
	if b == nil {
		return
	}

	_, err := b.EditMessageText(ctx, &bot.EditMessageTextParams{
		ChatID:      req.ChatID,
		MessageID:   req.MessageID,
		Text:        resultText,
		ReplyMarkup: &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{}},
	})
	if err != nil {
		log.Printf("[swap] ошибка изменения результата запроса (request=%s). %v", req.ID, err)
		h.clearSwapButtons(ctx, b, req.ChatID, req.MessageID)
	}
}

func (h *BotHandler) clearStaleSwapButtons(ctx context.Context, b *bot.Bot, query *models.CallbackQuery, requestID string) {
	message := query.Message.Message
	if message == nil || message.ID <= 0 || message.EphemeralMessageID != 0 || message.ReplyMarkup == nil {
		return
	}
	confirm, reject := "SwapConfirm:"+requestID, "SwapReject:"+requestID
	if query.Data != confirm && query.Data != reject {
		return
	}
	var matched bool
	for _, row := range message.ReplyMarkup.InlineKeyboard {
		for _, button := range row {
			if button.CallbackData != confirm && button.CallbackData != reject {
				return
			}
			matched = matched || button.CallbackData == query.Data
		}
	}
	if !matched {
		return
	}
	h.swapMu.RLock()
	for _, req := range h.pendingSwaps {
		if req.ChatID == message.Chat.ID && req.MessageID == message.ID {
			h.swapMu.RUnlock()
			return
		}
	}
	h.swapMu.RUnlock()
	h.clearSwapButtons(ctx, b, message.Chat.ID, message.ID)
}

func (h *BotHandler) clearSwapButtons(ctx context.Context, b *bot.Bot, chatID int64, messageID int) {
	if b == nil {
		return
	}
	if _, err := b.EditMessageReplyMarkup(ctx, &bot.EditMessageReplyMarkupParams{
		ChatID: chatID, MessageID: messageID,
		ReplyMarkup: &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{}},
	}); err != nil {
		log.Printf("[swap] ошибка удаления кнопок запроса (message=%d). %v", messageID, err)
	}
}

func (h *BotHandler) sendSwapInfoMessage(ctx context.Context, b *bot.Bot, chatID int64, threadID int, text string) {
	if b == nil {
		return
	}

	_, err := b.SendMessage(ctx, &bot.SendMessageParams{
		ChatID:          chatID,
		MessageThreadID: threadID,
		Text:            text,
	})
	if err != nil {
		log.Printf("[swap] ошибка отправки информационного сообщения: %v", err)
	}
}

func swapUserLabel(username, displayName string) string {
	if username = strings.TrimSpace(username); username != "" {
		return "@" + username
	}
	if displayName = strings.Join(strings.Fields(displayName), " "); displayName != "" {
		return displayName
	}
	return "пользователь"
}
