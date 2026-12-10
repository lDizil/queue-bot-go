package handlers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"queuebot/access"
	"queuebot/db"
	"queuebot/queue"
	u "queuebot/utils"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

type queueChoiceAction string

const (
	queueChoiceOneShot queueChoiceAction = "one-shot"
	queueChoiceRecover queueChoiceAction = "recover"
	queueChoiceSwap    queueChoiceAction = "swap"
)

type queueChoiceState struct {
	action     queueChoiceAction
	source     models.Message
	target     int64
	title      string
	position   int
	runs       []queueChoiceRun
	selecting  bool
	selected   int
	page       int
	requestID  string
	retrying   bool
	pendingRef queue.RunReference
}

type queueChoiceRun struct {
	ref      queue.RunReference
	label    string
	opensAt  time.Time
	closesAt time.Time
	joined   int
}

func queueRunReference(schedule db.Schedule) queue.RunReference {
	ref := queue.RunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID}
	if schedule.ActiveOpensAt != nil {
		ref.OpensAt = *schedule.ActiveOpensAt
	}
	return ref
}

func (h *BotHandler) openQueueChoice(ctx context.Context, b *bot.Bot, update *models.Update, action queueChoiceAction, target int64, title string, position int, snapshots []queue.Snapshot) {
	h.editActionMu.Lock()
	defer h.editActionMu.Unlock()
	if update == nil || update.Message == nil || update.Message.From == nil || len(snapshots) == 0 {
		return
	}
	choice := queueChoiceState{action: action, source: *update.Message, target: target, title: title, position: position, selecting: action != queueChoiceOneShot, selected: -1}
	actor := *update.Message.From
	choice.source.From = &actor
	for _, snapshot := range snapshots {
		schedule := snapshot.Schedule
		if schedule.ActiveOpensAt == nil || schedule.ActiveClosesAt == nil {
			continue
		}
		label := fmt.Sprintf("Очередь №%d", schedule.ID)
		if schedule.IsTemporary {
			label = fmt.Sprintf("Разовая очередь №%d", schedule.ID)
		}
		if title := strings.Join(strings.Fields(schedule.Title), " "); title != "" {
			label = fmt.Sprintf("%s · №%d", queueLabel(title, 200), schedule.ID)
		}
		choice.runs = append(choice.runs, queueChoiceRun{ref: queueRunReference(schedule), label: label, opensAt: *schedule.ActiveOpensAt, closesAt: *schedule.ActiveClosesAt, joined: len(snapshot.Entries)})
	}
	if len(choice.runs) == 0 {
		return
	}
	text, markup := queueChoiceContent(choice)
	if _, err := h.sendMenu(ctx, b, update, "queue-choice", text, markup); err != nil {
		return
	}
	choice.requestID = h.MenuGeneration(actor.ID)
	h.stateMu.Lock()
	session := h.userState[actor.ID]
	session.queueChoice = &choice
	h.userState[actor.ID] = session
	h.stateMu.Unlock()
}

func queueChoiceContent(choice queueChoiceState) (string, *models.InlineKeyboardMarkup) {
	const pageSize = 5
	var rows [][]models.InlineKeyboardButton
	if choice.retrying {
		text := "Не удалось подтвердить результат действия. Повторите попытку."
		if choice.pendingRef.ScheduleID > 0 {
			for _, run := range choice.runs {
				if run.ref == choice.pendingRef {
					text += "\n\n" + queueChoiceDetails(run)
					break
				}
			}
		}
		rows = append(rows,
			[]models.InlineKeyboardButton{{Text: "Повторить действие", CallbackData: "QueueChoice:retry"}},
			[]models.InlineKeyboardButton{{Text: "Закрыть меню", CallbackData: "QueueChoice:keep"}})
		return text, &models.InlineKeyboardMarkup{InlineKeyboard: rows}
	}
	if choice.action == queueChoiceOneShot && !choice.selecting && choice.selected < 0 {
		text := "Уже есть активная очередь"
		for index, run := range choice.runs {
			if index == pageSize {
				text += fmt.Sprintf("\n\nВсего активных очередей в этой теме: %d", len(choice.runs))
				break
			}
			text += "\n\n" + queueChoiceDetails(run)
		}
		rows = append(rows,
			[]models.InlineKeyboardButton{{Text: "Закрыть текущую и создать новую", CallbackData: "QueueChoice:replace"}},
			[]models.InlineKeyboardButton{{Text: "Создать параллельную", CallbackData: "QueueChoice:parallel"}},
			[]models.InlineKeyboardButton{{Text: "Оставить текущую", CallbackData: "QueueChoice:keep"}})
		return text, &models.InlineKeyboardMarkup{InlineKeyboard: rows}
	}
	if choice.selected >= 0 {
		text := "Закрыть эту очередь и создать новую?\n\n" + queueChoiceDetails(choice.runs[choice.selected])
		rows = append(rows,
			[]models.InlineKeyboardButton{{Text: "Закрыть текущую и создать новую", CallbackData: fmt.Sprintf("QueueChoice:confirm:%d", choice.selected)}},
			[]models.InlineKeyboardButton{{Text: "Назад к выбору", CallbackData: "QueueChoice:back"}},
			[]models.InlineKeyboardButton{{Text: "Оставить текущую", CallbackData: "QueueChoice:keep"}})
		return text, &models.InlineKeyboardMarkup{InlineKeyboard: rows}
	}
	text := "Выберите очередь для обновления."
	if choice.action == queueChoiceSwap {
		text = fmt.Sprintf("Выберите очередь для обмена на место %d.", choice.position)
	}
	if choice.action == queueChoiceOneShot {
		text = "Выберите очередь, которую нужно закрыть и заменить новой."
	}
	pages := (len(choice.runs) + pageSize - 1) / pageSize
	page := max(0, min(choice.page, pages-1))
	for index := page * pageSize; index < min((page+1)*pageSize, len(choice.runs)); index++ {
		run := choice.runs[index]
		text += "\n\n" + queueChoiceDetails(run)
		label := fmt.Sprintf("%s · %s МСК", queueLabel(run.label, 50), run.opensAt.In(u.Moscow()).Format("15:04"))
		rows = append(rows, []models.InlineKeyboardButton{{Text: label, CallbackData: fmt.Sprintf("QueueChoice:select:%d", index)}})
	}
	if pages > 1 {
		text += fmt.Sprintf("\n\nСтраница %d из %d", page+1, pages)
		var navigation []models.InlineKeyboardButton
		if page > 0 {
			navigation = append(navigation, models.InlineKeyboardButton{Text: "← Назад", CallbackData: fmt.Sprintf("QueueChoice:page:%d", page-1)})
		}
		if page+1 < pages {
			navigation = append(navigation, models.InlineKeyboardButton{Text: "Далее →", CallbackData: fmt.Sprintf("QueueChoice:page:%d", page+1)})
		}
		rows = append(rows, navigation)
	}
	rows = append(rows, []models.InlineKeyboardButton{{Text: "Отмена", CallbackData: "QueueChoice:keep"}})
	return text, &models.InlineKeyboardMarkup{InlineKeyboard: rows}
}

func queueChoiceDetails(run queueChoiceRun) string {
	text := run.label + "\nЗакроется в " + run.closesAt.In(u.Moscow()).Format("15:04 (02.01)") + fmt.Sprintf(" МСК · записано: %d", run.joined)
	if time.Now().Before(run.opensAt) {
		text += "\nОткроется " + run.opensAt.In(u.Moscow()).Format("02.01 в 15:04") + " МСК"
	}
	return text
}

func (h *BotHandler) QueueChoiceCallback(ctx context.Context, b *bot.Bot, update *models.Update) {
	h.editActionMu.Lock()
	defer h.editActionMu.Unlock()
	if update == nil || update.CallbackQuery == nil {
		return
	}
	query := update.CallbackQuery
	var ok bool
	ctx, ok = h.NormalizeMenuCallback(ctx, update)
	if !ok || !h.menuCallbackMatches(ctx, update) {
		h.answerQueueChoice(ctx, b, query, "Кнопка устарела. Выполните команду заново", true)
		return
	}
	h.stateMu.RLock()
	session := h.userState[query.From.ID]
	h.stateMu.RUnlock()
	if session.menu != "queue-choice" || session.queueChoice == nil || session.queueChoice.source.From == nil || session.queueChoice.source.From.ID != query.From.ID {
		h.answerQueueChoice(ctx, b, query, "Кнопка устарела. Выполните команду заново", true)
		return
	}
	choice := *session.queueChoice
	parts := strings.Split(query.Data, ":")
	if len(parts) < 2 || parts[0] != "QueueChoice" {
		return
	}
	if !h.queueChoiceAllowed(ctx, query.From.ID, choice.action) {
		_ = h.closeMenu(ctx, b, query.From.ID)
		h.answerQueueChoice(ctx, b, query, "У Вас недостаточно прав для выполнения действия", true)
		return
	}
	if choice.retrying && parts[1] != "retry" && parts[1] != "keep" {
		h.answerQueueChoice(ctx, b, query, "Повторите уже выбранное действие", true)
		return
	}
	var selected queue.RunReference
	switch parts[1] {
	case "keep":
		if len(parts) != 2 {
			return
		}
		_ = h.closeMenu(ctx, b, query.From.ID)
		h.answerQueueChoice(ctx, b, query, "", false)
		return
	case "retry":
		if len(parts) != 2 || !choice.retrying {
			return
		}
		selected = choice.pendingRef
	case "parallel":
		if len(parts) != 2 || choice.action != queueChoiceOneShot || choice.selecting || choice.selected >= 0 {
			return
		}
	case "replace":
		if len(parts) != 2 || choice.action != queueChoiceOneShot || choice.selecting || choice.selected >= 0 {
			return
		}
		if !h.allowed(ctx, query.From.ID, access.CloseQueue) {
			h.answerQueueChoice(ctx, b, query, "У вас нет доступа к завершению очередей", true)
			return
		}
		if len(choice.runs) > 1 {
			choice.selecting = true
			h.updateQueueChoice(ctx, b, query, session, choice)
			return
		}
		selected = choice.runs[0].ref
	case "select":
		index, err := queueChoiceIndex(parts, len(choice.runs))
		if err != nil || !choice.selecting || choice.selected >= 0 || index/5 != choice.page {
			h.answerQueueChoice(ctx, b, query, "Выберите очередь из текущего списка", true)
			return
		}
		selected = choice.runs[index].ref
		if choice.action == queueChoiceOneShot {
			choice.selected = index
			h.updateQueueChoice(ctx, b, query, session, choice)
			return
		}
	case "confirm":
		index, err := queueChoiceIndex(parts, len(choice.runs))
		if err != nil || choice.action != queueChoiceOneShot || choice.selected < 0 || index != choice.selected {
			h.answerQueueChoice(ctx, b, query, "Подтвердите выбранную очередь из текущего меню", true)
			return
		}
		selected = choice.runs[index].ref
	case "back":
		if len(parts) != 2 || choice.action != queueChoiceOneShot || choice.selected < 0 {
			return
		}
		choice.selected, choice.selecting = -1, true
		h.updateQueueChoice(ctx, b, query, session, choice)
		return
	case "page":
		pages := (len(choice.runs) + 4) / 5
		index, err := queueChoiceIndex(parts, pages)
		if err != nil || !choice.selecting || choice.selected >= 0 {
			return
		}
		choice.page = index
		h.updateQueueChoice(ctx, b, query, session, choice)
		return
	default:
		return
	}
	if selected.ScheduleID > 0 && choice.action == queueChoiceOneShot && !h.allowed(ctx, query.From.ID, access.CloseQueue) {
		h.answerQueueChoice(ctx, b, query, "У вас нет доступа к завершению очередей", true)
		return
	}
	if choice.action == queueChoiceOneShot {
		choice.retrying, choice.pendingRef = true, selected
		session.queueChoice = &choice
		h.stateMu.Lock()
		h.userState[query.From.ID] = session
		h.stateMu.Unlock()
	}
	if err := h.finishQueueChoice(ctx, b, choice, selected); err != nil {
		text := queue.ErrorText(err)
		if choice.action == queueChoiceSwap {
			text = err.Error()
		}
		content, markup := queueChoiceContent(choice)
		_ = h.editMenu(ctx, b, query.From.ID, content, markup)
		h.answerQueueChoice(ctx, b, query, text, true)
		return
	}
	_ = h.closeMenu(ctx, b, query.From.ID)
	text := ""
	if choice.action == queueChoiceRecover {
		text = "Очередь обновлена"
	}
	h.answerQueueChoice(ctx, b, query, text, false)
}

func queueChoiceIndex(parts []string, limit int) (int, error) {
	if len(parts) != 3 {
		return 0, queue.ErrStale
	}
	index, err := strconv.Atoi(parts[2])
	if err != nil || index < 0 || index >= limit {
		return 0, queue.ErrStale
	}
	return index, nil
}

func (h *BotHandler) queueChoiceAllowed(ctx context.Context, userID int64, action queueChoiceAction) bool {
	switch action {
	case queueChoiceOneShot:
		return h.allowed(ctx, userID, access.CreateOneShot)
	case queueChoiceRecover:
		return h.allowed(ctx, userID, access.ManageQueueMessages)
	case queueChoiceSwap:
		return true
	}
	return false
}

func (h *BotHandler) updateQueueChoice(ctx context.Context, b *bot.Bot, query *models.CallbackQuery, session userState, choice queueChoiceState) {
	text, markup := queueChoiceContent(choice)
	if err := h.editMenu(ctx, b, query.From.ID, text, markup); err != nil {
		h.answerQueueChoice(ctx, b, query, "Не удалось обновить меню. Выполните команду заново", true)
		return
	}
	session.queueChoice = &choice
	h.stateMu.Lock()
	h.userState[query.From.ID] = session
	h.stateMu.Unlock()
	h.answerQueueChoice(ctx, b, query, "", false)
}

func (h *BotHandler) finishQueueChoice(ctx context.Context, b *bot.Bot, choice queueChoiceState, selected queue.RunReference) error {
	switch choice.action {
	case queueChoiceOneShot:
		var (
			schedule db.Schedule
			err      error
		)
		if selected.ScheduleID > 0 {
			schedule, err = h.scheduler.ReplaceInstant(ctx, selected, choice.source.From.ID, choice.requestID+":replace", choice.title)
		} else {
			schedule, err = h.scheduler.RunParallelInstant(ctx, choice.target, choice.source.MessageThreadID, choice.title, choice.requestID+":parallel")
		}
		if err != nil {
			return err
		}
		h.announceOneShotOpening(ctx, &choice.source, schedule)
		return nil
	case queueChoiceRecover:
		return h.queues.RecoverRun(ctx, selected)
	case queueChoiceSwap:
		snapshot, err := h.queues.InspectRun(ctx, selected)
		if err != nil {
			return errors.New(queue.ErrorText(err))
		}
		return h.requestQueueSwap(ctx, b, &choice.source, snapshot.Schedule, choice.position)
	}
	return queue.ErrStale
}

func (h *BotHandler) answerQueueChoice(ctx context.Context, b *bot.Bot, query *models.CallbackQuery, text string, alert bool) {
	_, _ = b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{CallbackQueryID: query.ID, Text: text, ShowAlert: alert})
}
