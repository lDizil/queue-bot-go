package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type QueueRunReference struct {
	ScheduleID int
	ChatID     int64
	OpensAt    time.Time
}

type FinalSnapshot struct {
	Schedule  Schedule
	Entries   []QueueEntry
	MessageID int
}

type runIntent struct {
	Kind     string
	ThreadID int
	Title    string
	Target   *QueueRunReference
}

func (db *DBRepository) StartOneShot(ctx context.Context, requestID string, schedule Schedule, parallel bool) (Schedule, error) {
	kind := "exclusive"
	if parallel {
		kind = "parallel"
	}
	intent := runIntent{Kind: kind, ThreadID: schedule.ThreadID, Title: schedule.Title}
	return db.runOperation(ctx, schedule.ChatID, requestID, intent, func(tx pgx.Tx) (Schedule, error) {
		if err := lockTopic(ctx, tx, schedule.ChatID, schedule.ThreadID); err != nil {
			return Schedule{}, err
		}
		if !parallel {
			if err := topicAvailable(ctx, tx, schedule.ChatID, schedule.ThreadID, 0); err != nil {
				return Schedule{}, err
			}
		}
		schedule.ActiveParallel = parallel
		return insertOneShot(ctx, tx, schedule)
	})
}

func insertOneShot(ctx context.Context, tx pgx.Tx, schedule Schedule) (Schedule, error) {
	if schedule.ActiveOpensAt == nil || schedule.ActiveClosesAt == nil || !schedule.ActiveClosesAt.After(*schedule.ActiveOpensAt) || schedule.ActiveCapacity <= 0 || schedule.ActiveColumns <= 0 {
		return Schedule{}, ErrQueueStateChanged
	}
	return scanSchedule(tx.QueryRow(ctx, `INSERT INTO schedules
 (chat_id,title,day_of_week,week_type,start_time,end_time,thread_id,thread_description,is_temporary,
 active_opens_at,active_closes_at,active_thread_id,active_capacity,active_columns,active_parallel)
 VALUES ($1,$2,'','',$3,$4,$5,$6,true,$7,$8,$5,$9,$10,$11) RETURNING `+scheduleColumns,
		schedule.ChatID, schedule.Title, schedule.StartTime, schedule.EndTime, schedule.ThreadID,
		schedule.ThreadDescription, schedule.ActiveOpensAt, schedule.ActiveClosesAt,
		schedule.ActiveCapacity, schedule.ActiveColumns, schedule.ActiveParallel))
}

func (db *DBRepository) ReplaceQueueRun(ctx context.Context, ref QueueRunReference, requestID string, replacement Schedule) (Schedule, error) {
	if ref.ChatID != replacement.ChatID {
		return Schedule{}, ErrQueueStateChanged
	}
	intent := runIntent{Kind: "replace", Title: replacement.Title, Target: &ref}
	return db.runOperation(ctx, ref.ChatID, requestID, intent, func(tx pgx.Tx) (Schedule, error) {
		if err := finalizeSelectedRun(ctx, tx, ref, &replacement); err != nil {
			return Schedule{}, err
		}
		replacement.ActiveParallel = true
		return insertOneShot(ctx, tx, replacement)
	})
}

func (db *DBRepository) CloseSelectedQueueRun(ctx context.Context, ref QueueRunReference, requestID string) error {
	_, err := db.runOperation(ctx, ref.ChatID, requestID, runIntent{Kind: "close", Target: &ref}, func(tx pgx.Tx) (Schedule, error) {
		return Schedule{}, finalizeSelectedRun(ctx, tx, ref, nil)
	})
	return err
}

func finalizeSelectedRun(ctx context.Context, tx pgx.Tx, ref QueueRunReference, replacement *Schedule) error {
	if err := lockQueue(ctx, tx, ref.ScheduleID); err != nil {
		return err
	}
	schedule, err := scanSchedule(tx.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM schedules WHERE id=$1 FOR UPDATE", ref.ScheduleID))
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrQueueStateChanged
	}
	if err != nil {
		return err
	}
	if schedule.ChatID != ref.ChatID || schedule.ActiveOpensAt == nil || schedule.ActiveClosesAt == nil || !schedule.ActiveOpensAt.Equal(ref.OpensAt) {
		return ErrQueueStateChanged
	}
	threadID := schedule.ThreadID
	if schedule.ActiveThreadID != nil {
		threadID = *schedule.ActiveThreadID
	}
	if replacement != nil {
		replacement.ThreadID = threadID
		replacement.ActiveThreadID = &threadID
	}
	if err := lockTopic(ctx, tx, schedule.ChatID, threadID); err != nil {
		return err
	}
	var pending, live bool
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()<$1, clock_timestamp()<$2", schedule.ActiveOpensAt, schedule.ActiveClosesAt).Scan(&pending, &live); err != nil {
		return err
	}
	if !live {
		return ErrQueueStateChanged
	}
	rows, err := tx.Query(ctx, "SELECT "+queueColumns+" FROM queue_entries WHERE schedule_id=$1 ORDER BY position", ref.ScheduleID)
	if err != nil {
		return err
	}
	var entries []QueueEntry
	for rows.Next() {
		entry, err := scanQueueEntry(rows)
		if err != nil {
			rows.Close()
			return err
		}
		entries = append(entries, entry)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	scheduleJSON, err := json.Marshal(schedule)
	if err != nil {
		return err
	}
	entriesJSON, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO queue_final_snapshots (schedule_id,chat_id,opens_at,schedule,entries,delivery_message_id)
 VALUES ($1,$2,$3,$4,$5,COALESCE($6,0))`, ref.ScheduleID, ref.ChatID, ref.OpensAt, scheduleJSON, entriesJSON, schedule.QueueMesID); err != nil {
		return err
	}
	if pending && !schedule.IsTemporary {
		if _, err := tx.Exec(ctx, "INSERT INTO queue_run_cancellations (schedule_id,opens_at) VALUES ($1,$2) ON CONFLICT DO NOTHING", ref.ScheduleID, ref.OpensAt); err != nil {
			return err
		}
	}
	return finishQueueRun(ctx, tx, ref.ScheduleID)
}

func (db *DBRepository) runOperation(ctx context.Context, chatID int64, requestID string, intent runIntent, apply func(pgx.Tx) (Schedule, error)) (Schedule, error) {
	if requestID == "" || len(requestID) > 200 {
		return Schedule{}, ErrQueueStateChanged
	}
	if intent.Target != nil {
		ref := *intent.Target
		ref.OpensAt = ref.OpensAt.UTC().Truncate(time.Microsecond)
		intent.Target = &ref
	}
	intentJSON, err := json.Marshal(intent)
	if err != nil {
		return Schedule{}, err
	}
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", fmt.Sprintf("queue-operation:%d:%s", chatID, requestID)); err != nil {
		return Schedule{}, err
	}
	var resultJSON []byte
	err = tx.QueryRow(ctx, "SELECT result FROM queue_run_operations WHERE chat_id=$1 AND request_id=$2 AND intent=$3::jsonb", chatID, requestID, intentJSON).Scan(&resultJSON)
	if err == nil {
		var schedule Schedule
		if err := json.Unmarshal(resultJSON, &schedule); err != nil {
			return Schedule{}, err
		}
		return schedule, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Schedule{}, err
	}
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM queue_run_operations WHERE chat_id=$1 AND request_id=$2)", chatID, requestID).Scan(&exists); err != nil {
		return Schedule{}, err
	}
	if exists {
		return Schedule{}, ErrQueueStateChanged
	}
	schedule, err := apply(tx)
	if err != nil {
		return Schedule{}, err
	}
	resultJSON, err = json.Marshal(schedule)
	if err != nil {
		return Schedule{}, err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO queue_run_operations (chat_id,request_id,intent,result) VALUES ($1,$2,$3,$4)", chatID, requestID, intentJSON, resultJSON); err != nil {
		return Schedule{}, err
	}
	return schedule, tx.Commit(ctx)
}

func (db *DBRepository) ListFinalSnapshotSchedules(ctx context.Context) ([]int, error) {
	rows, err := db.pool.Query(ctx, "SELECT DISTINCT schedule_id FROM queue_final_snapshots WHERE NOT applied ORDER BY schedule_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (db *DBRepository) ListFinalSnapshots(ctx context.Context, scheduleID int) ([]FinalSnapshot, error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err := lockQueue(ctx, tx, scheduleID); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, "SELECT schedule,entries,delivery_message_id FROM queue_final_snapshots WHERE schedule_id=$1 AND NOT applied ORDER BY opens_at", scheduleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var snapshots []FinalSnapshot
	for rows.Next() {
		var (
			snapshot                  FinalSnapshot
			scheduleJSON, entriesJSON []byte
		)
		if err := rows.Scan(&scheduleJSON, &entriesJSON, &snapshot.MessageID); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(scheduleJSON, &snapshot.Schedule); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(entriesJSON, &snapshot.Entries); err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshot)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return snapshots, tx.Commit(ctx)
}

func (db *DBRepository) BindFinalSnapshotMessage(ctx context.Context, ref QueueRunReference, messageID int) error {
	if messageID <= 0 {
		return ErrQueueStateChanged
	}
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := lockQueue(ctx, tx, ref.ScheduleID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE queue_final_snapshots SET delivery_message_id=$4 WHERE schedule_id=$1 AND chat_id=$2 AND opens_at=$3", ref.ScheduleID, ref.ChatID, ref.OpensAt, messageID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (db *DBRepository) MarkFinalSnapshotApplied(ctx context.Context, ref QueueRunReference) error {
	_, err := db.pool.Exec(ctx, "UPDATE queue_final_snapshots SET applied=true WHERE schedule_id=$1 AND chat_id=$2 AND opens_at=$3", ref.ScheduleID, ref.ChatID, ref.OpensAt)
	return err
}

func (db *DBRepository) ResolveRunOperation(ctx context.Context, chatID int64, requestID string) (Schedule, error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", fmt.Sprintf("queue-operation:%d:%s", chatID, requestID)); err != nil {
		return Schedule{}, err
	}
	var resultJSON []byte
	if err := tx.QueryRow(ctx, "SELECT result FROM queue_run_operations WHERE chat_id=$1 AND request_id=$2", chatID, requestID).Scan(&resultJSON); err != nil {
		return Schedule{}, err
	}
	var schedule Schedule
	if err := json.Unmarshal(resultJSON, &schedule); err != nil {
		return Schedule{}, err
	}
	return schedule, tx.Commit(ctx)
}
