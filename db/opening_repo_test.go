package db

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openingSchedule(t *testing.T, repo *DBRepository, temporary bool) (int, time.Time, time.Time) {
	t.Helper()
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
	closesAt := opensAt.Add(time.Hour)
	s := Schedule{ChatID: -99001, ThreadID: int(time.Now().UnixNano() % 1000000000), StartTime: opensAt, EndTime: closesAt}
	var (
		id  int
		err error
	)
	if temporary {
		id, err = repo.AddTemporarySchedule(context.Background(), s)
	} else {
		id, err = repo.AddNewScheduleEntry(context.Background(), s)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = repo.DeleteScheduleEntry(context.Background(), id)
		_, _ = repo.pool.Exec(context.Background(), "DELETE FROM queue_opening_notices WHERE schedule_id=$1", id)
		_, _ = repo.pool.Exec(context.Background(), "DELETE FROM queue_run_cancellations WHERE schedule_id=$1", id)
	})
	return id, opensAt, closesAt
}

func boundOpening(t *testing.T, repo *DBRepository, id int, opensAt time.Time, chatID int64, messageID int) OpeningNotice {
	t.Helper()
	n, created, err := repo.ReserveOpeningNotice(context.Background(), id, opensAt, chatID, 0, "soon")
	if err != nil || !created {
		t.Fatalf("reserve notice: created=%v err=%v", created, err)
	}
	if err := repo.BindOpeningNotice(context.Background(), n.ID, messageID); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestScheduledBeginChecksDeadlineAfterEveryLock(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	for _, kind := range []string{"queue", "row", "topic"} {
		t.Run(kind, func(t *testing.T) {
			id, _, _ := openingSchedule(t, repo, false)
			schedule, err := repo.GetScheduleEntry(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := repo.JoinQueue(ctx, QueueEntry{ScheduleID: id, UserID: 1, Position: 1}); err != nil {
				t.Fatal(err)
			}
			blocker, err := repo.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer blocker.Rollback(ctx)
			switch kind {
			case "queue":
				err = lockQueue(ctx, blocker, id)
			case "row":
				_, err = blocker.Exec(ctx, "SELECT id FROM schedules WHERE id=$1 FOR UPDATE", id)
			case "topic":
				err = lockTopic(ctx, blocker, schedule.ChatID, schedule.ThreadID)
			}
			if err != nil {
				t.Fatal(err)
			}
			opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(300 * time.Millisecond)
			writer, writerPID := openingWriter(t, repo)
			done := make(chan error, 1)
			go func() {
				_, err := writer.BeginScheduledQueueRun(ctx, id, opensAt, opensAt.Add(time.Hour), 10, 3)
				done <- err
			}()
			awaitOpeningLock(t, repo, writerPID, blocker.Conn().PgConn().PID())
			if _, err := blocker.Exec(ctx, "SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp())+0.02))", opensAt); err != nil {
				t.Fatal(err)
			}
			if err := blocker.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, ErrQueueStartMissed) {
				t.Fatalf("late begin=%v", err)
			}
			entries, err := repo.GetQueue(ctx, id)
			if err != nil || len(entries) != 1 {
				t.Fatalf("missed begin changed entries=%+v err=%v", entries, err)
			}
			current, err := repo.GetScheduleEntry(ctx, id)
			if err != nil || current.ActiveOpensAt != nil {
				t.Fatalf("late run created: %+v err=%v", current, err)
			}
		})
	}
}

func openingWriter(t *testing.T, repo *DBRepository) (*DBRepository, uint32) {
	t.Helper()
	cfg := repo.pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	var pid uint32
	if err := pool.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return NewDBRepo(pool), pid
}

func awaitOpeningLock(t *testing.T, repo *DBRepository, writerPID, blockerPID uint32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting bool
		if err := repo.pool.QueryRow(t.Context(), "SELECT $2::int=ANY(pg_blocking_pids($1::int))", writerPID, blockerPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("writer did not reach blocked lock")
}

func TestCancellationPersistsAcrossRepositoryRestartAndOnlySkipsOneRun(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	for _, temporary := range []bool{false, true} {
		t.Run(fmt.Sprint(temporary), func(t *testing.T) {
			id, opensAt, closesAt := openingSchedule(t, repo, temporary)
			if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, closesAt, 10, 3); err != nil {
				t.Fatal(err)
			}
			boundOpening(t, repo, id, opensAt, 12345, id)
			boundOpening(t, repo, id, opensAt, -99001, id+100000)
			if err := repo.SetQueueMessageID(ctx, id, id+200000); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.CancelQueueOpening(ctx, 12345, id); err != nil {
				t.Fatal(err)
			}
			restarted := NewDBRepo(repo.pool)
			cancelled, err := restarted.IsQueueRunCancelled(ctx, id, opensAt)
			if err != nil || !cancelled {
				t.Fatalf("receipt lost: %v %v", cancelled, err)
			}
			notices, err := restarted.ListOpeningNoticeUpdates(ctx, 0, 0, 1000)
			if err != nil {
				t.Fatal(err)
			}
			var matching int
			for _, n := range notices {
				if n.ScheduleID == id {
					matching++
					if !n.Closed || !n.Cancelled {
						t.Fatalf("cleanup missed source: %+v", n)
					}
				}
			}
			if matching != 3 {
				t.Fatalf("notice/grid cleanup count=%d", matching)
			}
			if temporary {
				if _, err := repo.GetScheduleEntry(ctx, id); !errors.Is(err, pgx.ErrNoRows) {
					t.Fatalf("temporary run retained=%v", err)
				}
				return
			}
			if _, err := restarted.BeginScheduledQueueRun(ctx, id, opensAt, closesAt, 10, 3); !errors.Is(err, ErrQueueRunCancelled) {
				t.Fatalf("cancelled run recreated=%v", err)
			}
			if _, err := restarted.BeginScheduledQueueRun(ctx, id, opensAt.AddDate(0, 0, 7), closesAt.AddDate(0, 0, 7), 10, 3); err != nil {
				t.Fatalf("next recurrence blocked=%v", err)
			}
		})
	}
}

func TestStaleNoticeCannotCancelReconfiguredSameStart(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	id, opensAt, closesAt := openingSchedule(t, repo, false)
	if _, err := repo.BeginQueueRun(ctx, id, opensAt, closesAt, 10, 3); err != nil {
		t.Fatal(err)
	}
	boundOpening(t, repo, id, opensAt, 12345, id)
	if err := repo.FinishQueueRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.BeginQueueRun(ctx, id, opensAt, closesAt.Add(time.Hour), 10, 3); err != nil {
		t.Fatal(err)
	}
	boundOpening(t, repo, id, opensAt, 12345, id+100000)
	if _, err := repo.CancelQueueOpening(ctx, 12345, id); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("old notice accepted: %v", err)
	}
	current, err := repo.GetScheduleEntry(ctx, id)
	if err != nil || current.ActiveClosesAt == nil || !current.ActiveClosesAt.Equal(closesAt.Add(time.Hour)) {
		t.Fatalf("replacement removed: %+v %v", current, err)
	}
}

func TestCancellationWaitingPastOpeningPreservesParticipants(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	id, _, _ := openingSchedule(t, repo, false)
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(300 * time.Millisecond)
	if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, opensAt.Add(time.Hour), 10, 3); err != nil {
		t.Fatal(err)
	}
	boundOpening(t, repo, id, opensAt, 12345, id)
	blocker, err := repo.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if err := lockQueue(ctx, blocker, id); err != nil {
		t.Fatal(err)
	}
	writer, writerPID := openingWriter(t, repo)
	done := make(chan error, 1)
	go func() { _, err := writer.CancelQueueOpening(ctx, 12345, id); done <- err }()
	awaitOpeningLock(t, repo, writerPID, blocker.Conn().PgConn().PID())
	if _, err := blocker.Exec(ctx, "SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp())+0.02))", opensAt); err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, "INSERT INTO queue_entries(schedule_id,user_id,position) VALUES($1,1,1)", id); err != nil {
		t.Fatal(err)
	}
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrQueueStartMissed) {
		t.Fatalf("late cancellation=%v", err)
	}
	if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, opensAt.Add(time.Hour), 10, 3); err != nil {
		t.Fatalf("idempotent restore after deadline=%v", err)
	}
	entries, err := repo.GetQueue(ctx, id)
	if err != nil || len(entries) != 1 {
		t.Fatalf("open participants lost: %+v %v", entries, err)
	}
}

func TestOpeningMigrationPreservesExistingGrantsAndRollsBack(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	schema := fmt.Sprintf("queue_opening_migration_%d", time.Now().UnixNano())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := repo.pool.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = repo.pool.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE") })
	databaseURL, err := url.Parse(os.Getenv("QUEUEBOT_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	query := databaseURL.Query()
	query.Set("search_path", schema)
	databaseURL.RawQuery = query.Encode()
	migrations, err := migrate.New("file://../migrations", databaseURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = migrations.Close() })
	if err := migrations.Migrate(13); err != nil {
		t.Fatal(err)
	}
	connection, err := pgx.Connect(ctx, databaseURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	if _, err := connection.Exec(ctx, "INSERT INTO global_admins(user_id) VALUES(999); INSERT INTO admin_permissions(user_id,permission) VALUES(999,'create_one_shot')"); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Migrate(14); err != nil {
		t.Fatal(err)
	}
	var grants []string
	if err := connection.QueryRow(ctx, "SELECT array_agg(permission ORDER BY permission) FROM admin_permissions WHERE user_id=999").Scan(&grants); err != nil {
		t.Fatal(err)
	}
	if len(grants) != 1 || grants[0] != "create_one_shot" {
		t.Fatalf("migration changed old grants: %v", grants)
	}
	if _, err := connection.Exec(ctx, "INSERT INTO admin_permissions(user_id,permission) VALUES(999,'cancel_queue_opening')"); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Migrate(13); err != nil {
		t.Fatal(err)
	}
	if err := connection.QueryRow(ctx, "SELECT array_agg(permission ORDER BY permission) FROM admin_permissions WHERE user_id=999").Scan(&grants); err != nil {
		t.Fatal(err)
	}
	if len(grants) != 1 || grants[0] != "create_one_shot" {
		t.Fatalf("rollback changed old grants: %v", grants)
	}
	if err := migrations.Migrate(14); err != nil {
		t.Fatalf("reapply migration: %v", err)
	}
}

func TestOpeningCancellationRejectsChangedTargetChat(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	id, opensAt, closesAt := openingSchedule(t, repo, false)
	if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, closesAt, 10, 3); err != nil {
		t.Fatal(err)
	}
	boundOpening(t, repo, id, opensAt, 12345, id)
	if _, err := repo.pool.Exec(ctx, "UPDATE schedules SET chat_id=chat_id-1 WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CancelQueueOpening(ctx, 12345, id); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("notice cancelled a changed chat: %v", err)
	}
	current, err := repo.GetScheduleEntry(ctx, id)
	if err != nil || current.ActiveOpensAt == nil {
		t.Fatalf("changed chat run removed: %+v %v", current, err)
	}
}
