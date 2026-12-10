package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrQueueStartMissed  = errors.New("queue opening time has passed")
	ErrQueueRunCancelled = errors.New("queue run was cancelled")
)

type OpeningNotice struct {
	ID             int64
	ScheduleID     int
	QueueChatID    int64
	OpensAt        time.Time
	ChatID         int64
	ThreadID       int
	MessageID      int
	Title          string
	Text           string
	Closed         bool
	Cancelled      bool
	AppliedStatus  int
	IsQueuePreview bool
	Status         int
}

const noticeColumns = `id, schedule_id, queue_chat_id, opens_at, chat_id, thread_id, message_id,
 title, text, closed, cancelled, applied_status, is_queue_preview,
 CASE WHEN cancelled THEN 2 WHEN closed OR opens_at <= clock_timestamp() THEN 1 ELSE 0 END`

func scanOpeningNotice(row rowScanner) (OpeningNotice, error) {
	var n OpeningNotice
	err := row.Scan(&n.ID, &n.ScheduleID, &n.QueueChatID, &n.OpensAt, &n.ChatID, &n.ThreadID, &n.MessageID,
		&n.Title, &n.Text, &n.Closed, &n.Cancelled, &n.AppliedStatus, &n.IsQueuePreview, &n.Status)
	return n, err
}

func (db *DBRepository) IsQueueRunCancelled(ctx context.Context, id int, opensAt time.Time) (bool, error) {
	var cancelled bool
	err := db.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM queue_run_cancellations WHERE schedule_id=$1 AND opens_at=$2)`, id, opensAt).Scan(&cancelled)
	return cancelled, err
}

func (db *DBRepository) ReserveOpeningNotice(ctx context.Context, id int, opensAt time.Time, chatID int64, threadID int, text string) (OpeningNotice, bool, error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return OpeningNotice{}, false, err
	}
	defer tx.Rollback(ctx)
	if err := lockQueue(ctx, tx, id); err != nil {
		return OpeningNotice{}, false, err
	}
	schedule, err := scanSchedule(tx.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM schedules WHERE id=$1 FOR UPDATE", id))
	if err != nil {
		return OpeningNotice{}, false, err
	}
	if schedule.ActiveOpensAt == nil || !schedule.ActiveOpensAt.Equal(opensAt) {
		return OpeningNotice{}, false, ErrQueueStateChanged
	}
	existing, err := scanOpeningNotice(tx.QueryRow(ctx, "SELECT "+noticeColumns+" FROM queue_opening_notices WHERE schedule_id=$1 AND opens_at=$2 AND chat_id=$3 AND thread_id=$4 AND NOT closed AND NOT is_queue_preview", id, opensAt, chatID, threadID))
	if err == nil {
		return existing, false, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return OpeningNotice{}, false, err
	}
	notice, err := scanOpeningNotice(tx.QueryRow(ctx, `INSERT INTO queue_opening_notices
 (schedule_id, queue_chat_id, opens_at, chat_id, thread_id, title, text)
 SELECT $1,$2,$3,$4,$5,$6,$7 WHERE clock_timestamp()<$3 RETURNING `+noticeColumns, id, schedule.ChatID, opensAt, chatID, threadID, schedule.Title, text))
	if errors.Is(err, pgx.ErrNoRows) {
		return OpeningNotice{}, false, ErrQueueStartMissed
	}
	if err != nil {
		return OpeningNotice{}, false, err
	}
	return notice, true, tx.Commit(ctx)
}

func (db *DBRepository) ClaimOpeningNotice(ctx context.Context, id int64) (bool, error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var scheduleID int
	if err := tx.QueryRow(ctx, "SELECT schedule_id FROM queue_opening_notices WHERE id=$1", id).Scan(&scheduleID); err != nil {
		return false, err
	}
	if err := lockQueue(ctx, tx, scheduleID); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE queue_opening_notices AS n SET send_started=true FROM schedules AS s
 WHERE n.id=$1 AND n.schedule_id=s.id AND n.queue_chat_id=s.chat_id AND s.active_opens_at=n.opens_at
 AND NOT n.closed AND NOT n.send_started AND clock_timestamp()<n.opens_at`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, tx.Commit(ctx)
}

func (db *DBRepository) ReleaseOpeningNoticeClaim(ctx context.Context, id int64) error {
	_, err := db.pool.Exec(ctx, `UPDATE queue_opening_notices SET send_started=false WHERE id=$1 AND message_id=0`, id)
	return err
}

func (db *DBRepository) CompleteUnsentOpeningNotice(ctx context.Context, id int64) error {
	_, err := db.pool.Exec(ctx, `UPDATE queue_opening_notices AS n SET closed=true,
 applied_status=CASE WHEN cancelled THEN 2 ELSE 1 END
 WHERE id=$1 AND message_id=0 AND NOT send_started AND (closed OR opens_at<=clock_timestamp()
 OR NOT EXISTS(SELECT 1 FROM schedules AS s WHERE s.id=n.schedule_id AND s.chat_id=n.queue_chat_id
 AND s.active_opens_at=n.opens_at AND s.active_closes_at>s.active_opens_at))`, id)
	return err
}

func (db *DBRepository) BindOpeningNotice(ctx context.Context, id int64, messageID int) error {
	tag, err := db.pool.Exec(ctx, `UPDATE queue_opening_notices SET message_id=$2 WHERE id=$1 AND (message_id=0 OR message_id=$2)`, id, messageID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQueueStateChanged
	}
	return nil
}

func (db *DBRepository) GetOpeningNotice(ctx context.Context, chatID int64, messageID int) (OpeningNotice, error) {
	return scanOpeningNotice(db.pool.QueryRow(ctx, "SELECT "+noticeColumns+" FROM queue_opening_notices WHERE chat_id=$1 AND message_id=$2", chatID, messageID))
}

func (db *DBRepository) ListOpeningNoticeUpdates(ctx context.Context, scheduleID int, afterID int64, limit int) ([]OpeningNotice, error) {
	rows, err := db.pool.Query(ctx, `SELECT `+noticeColumns+` FROM queue_opening_notices
 WHERE ($2::int=0 OR schedule_id=$2) AND id>$3 AND (message_id<>0 OR NOT send_started)
 AND applied_status <> CASE WHEN cancelled THEN 2 WHEN closed OR opens_at<=clock_timestamp() THEN 1 ELSE 0 END
 ORDER BY id LIMIT $1`, limit, scheduleID, afterID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var notices []OpeningNotice
	for rows.Next() {
		n, err := scanOpeningNotice(rows)
		if err != nil {
			return nil, err
		}
		notices = append(notices, n)
	}
	return notices, rows.Err()
}

func (db *DBRepository) MarkOpeningNoticeApplied(ctx context.Context, id int64, status int) error {
	_, err := db.pool.Exec(ctx, `UPDATE queue_opening_notices SET applied_status=$2 WHERE id=$1
 AND $2=CASE WHEN cancelled THEN 2 WHEN closed OR opens_at<=clock_timestamp() THEN 1 ELSE 0 END`, id, status)
	return err
}

func closeOpeningNotices(ctx context.Context, tx pgx.Tx, id int) error {
	_, err := tx.Exec(ctx, `UPDATE queue_opening_notices SET closed=true,
 cancelled=cancelled OR opens_at>clock_timestamp() WHERE schedule_id=$1 AND NOT closed`, id)
	return err
}

func saveCancelledPreview(ctx context.Context, tx pgx.Tx, s Schedule) error {
	if s.QueueMesID == nil || s.ActiveOpensAt == nil {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO queue_opening_notices
 (schedule_id,queue_chat_id,opens_at,chat_id,thread_id,message_id,title,closed,cancelled,is_queue_preview)
 VALUES ($1,$2,$3,$2,$4,$5,$6,true,true,true) ON CONFLICT (chat_id,message_id) WHERE message_id<>0
 DO UPDATE SET closed=true,cancelled=true`, s.ID, s.ChatID, s.ActiveOpensAt, s.ThreadID, s.QueueMesID, s.Title)
	return err
}

func (db *DBRepository) CancelQueueOpening(ctx context.Context, chatID int64, messageID int) (Schedule, error) {
	notice, err := db.GetOpeningNotice(ctx, chatID, messageID)
	if err != nil {
		return Schedule{}, err
	}
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, err
	}
	defer tx.Rollback(ctx)
	if err := lockQueue(ctx, tx, notice.ScheduleID); err != nil {
		return Schedule{}, err
	}
	notice, err = scanOpeningNotice(tx.QueryRow(ctx, "SELECT "+noticeColumns+" FROM queue_opening_notices WHERE id=$1 FOR UPDATE", notice.ID))
	if err != nil {
		return Schedule{}, err
	}
	if notice.Closed {
		return Schedule{}, ErrQueueStateChanged
	}
	schedule, err := scanSchedule(tx.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM schedules WHERE id=$1 FOR UPDATE", notice.ScheduleID))
	if err != nil {
		return Schedule{}, err
	}
	if schedule.ChatID != notice.QueueChatID || schedule.ActiveOpensAt == nil || !schedule.ActiveOpensAt.Equal(notice.OpensAt) {
		return Schedule{}, ErrQueueStateChanged
	}
	if err := cancelPendingRun(ctx, tx, schedule, true); err != nil {
		return Schedule{}, err
	}
	return schedule, tx.Commit(ctx)
}

func (db *DBRepository) CancelPendingQueueRun(ctx context.Context, id int, opensAt, closesAt time.Time) error {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := lockQueue(ctx, tx, id); err != nil {
		return err
	}
	schedule, err := scanSchedule(tx.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM schedules WHERE id=$1 FOR UPDATE", id))
	if err != nil {
		return err
	}
	if schedule.ActiveOpensAt == nil || schedule.ActiveClosesAt == nil || !schedule.ActiveOpensAt.Equal(opensAt) || !schedule.ActiveClosesAt.Equal(closesAt) {
		return ErrQueueStateChanged
	}
	if err := cancelPendingRun(ctx, tx, schedule, false); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func cancelPendingRun(ctx context.Context, tx pgx.Tx, schedule Schedule, receipt bool) error {
	tag, err := tx.Exec(ctx, `UPDATE schedules SET active_opens_at=NULL,active_closes_at=NULL,
 active_thread_id=NULL,active_capacity=0,active_columns=0,queue_message_id=NULL,
 notified_5min=false,notified_1min=false,notified_open=false
 WHERE id=$1 AND active_opens_at=$2 AND active_closes_at=$3 AND clock_timestamp()<active_opens_at`, schedule.ID, schedule.ActiveOpensAt, schedule.ActiveClosesAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQueueStartMissed
	}
	if receipt {
		if _, err := tx.Exec(ctx, `INSERT INTO queue_run_cancellations (schedule_id,opens_at) VALUES ($1,$2) ON CONFLICT DO NOTHING`, schedule.ID, schedule.ActiveOpensAt); err != nil {
			return err
		}
	}
	if err := saveCancelledPreview(ctx, tx, schedule); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE queue_opening_notices SET closed=true,cancelled=true WHERE schedule_id=$1 AND NOT closed`, schedule.ID); err != nil {
		return err
	}
	return finishQueueRun(ctx, tx, schedule.ID)
}
