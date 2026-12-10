package handlers

import (
	"context"
	"errors"
	"strings"

	"queuebot/db"
	"queuebot/queue"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

func (h *BotHandler) CancelOpening(ctx context.Context, b *bot.Bot, update *models.Update) {
	query := update.CallbackQuery
	if query == nil {
		return
	}
	message := query.Message.Message
	if query.Data != "CancelOpening" || message == nil || message.ID <= 0 || h.queues == nil {
		h.answer(ctx, b, query, "Кнопка устарела. Используйте актуальное сообщение")
		return
	}
	if err := h.queues.CancelOpening(ctx, query.From.ID, message.Chat.ID, message.ID); err != nil {
		h.answer(ctx, b, query, queue.ErrorText(err))
		return
	}
	h.answer(ctx, b, query, "Открытие очереди отменено")
}

func (h *BotHandler) SendOpeningNotice(ctx context.Context, schedule db.Schedule, target queue.OpeningTarget, text string) (int, error) {
	if schedule.Title != "" {
		text = queueLabel(schedule.Title, 200) + "\n\n" + text
	}
	message, err := h.b.SendMessage(ctx, &bot.SendMessageParams{ChatID: target.ChatID, MessageThreadID: target.ThreadID, Text: text})
	if err != nil {
		var migrated *bot.MigrateError
		if errors.Is(err, bot.ErrorBadRequest) || errors.Is(err, bot.ErrorUnauthorized) || errors.Is(err, bot.ErrorForbidden) || errors.Is(err, bot.ErrorNotFound) || errors.Is(err, bot.ErrorConflict) || errors.As(err, &migrated) {
			return 0, &queue.OpeningSendRejectedError{Err: err}
		}
		return 0, queueDeliveryError(err)
	}
	if message == nil || message.ID <= 0 {
		return 0, errors.New("Telegram returned an invalid opening notice")
	}
	return message.ID, nil
}

func (h *BotHandler) EditOpeningNotice(ctx context.Context, notice db.OpeningNotice, status queue.OpeningNoticeStatus) error {
	markup := &models.InlineKeyboardMarkup{InlineKeyboard: [][]models.InlineKeyboardButton{}}
	if status == queue.OpeningPending {
		markup.InlineKeyboard = [][]models.InlineKeyboardButton{{{Text: "Отменить открытие", CallbackData: "CancelOpening"}}}
	}
	if status == queue.OpeningCancelled {
		text := "Открытие очереди отменено."
		if notice.Title != "" {
			text = queueLabel(notice.Title, 200) + "\n\n" + text
		}
		_, err := h.b.EditMessageText(ctx, &bot.EditMessageTextParams{ChatID: notice.ChatID, MessageID: notice.MessageID, Text: text, ReplyMarkup: markup})
		return openingDeliveryError(err)
	}
	_, err := h.b.EditMessageReplyMarkup(ctx, &bot.EditMessageReplyMarkupParams{ChatID: notice.ChatID, MessageID: notice.MessageID, ReplyMarkup: markup})
	return openingDeliveryError(err)
}

func openingDeliveryError(err error) error {
	if err == nil || errors.Is(err, bot.ErrorBadRequest) && strings.Contains(err.Error(), "message is not modified") {
		return nil
	}
	if errors.Is(err, bot.ErrorBadRequest) && strings.Contains(err.Error(), "message to edit not found") {
		return queue.ErrMessageMissing
	}
	return queueDeliveryError(err)
}
