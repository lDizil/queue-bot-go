package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func oneShotFixture(t *testing.T, repo *DBRepository) Schedule {
	t.Helper()
	chatID := -time.Now().UnixNano()
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	closesAt := opensAt.Add(time.Hour)
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = repo.pool.Exec(ctx, "DELETE FROM schedules WHERE chat_id=$1", chatID)
		_, _ = repo.pool.Exec(ctx, "DELETE FROM queue_run_operations WHERE chat_id=$1", chatID)
		_, _ = repo.pool.Exec(ctx, "DELETE FROM queue_final_snapshots WHERE chat_id=$1", chatID)
	})
	return Schedule{ChatID: chatID, ThreadID: 7, Title: "Test queue", StartTime: opensAt, EndTime: closesAt,
		ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt, ActiveCapacity: 30, ActiveColumns: 5}
}

func TestOneShotParallelIsExplicitAndReceiptsSurviveRunDeletion(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	input := oneShotFixture(t, repo)
	first, err := repo.StartOneShot(ctx, "first", input, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.StartOneShot(ctx, "exclusive", input, false); !errors.Is(err, ErrTopicBusy) {
		t.Fatalf("exclusive occupied topic: %v", err)
	}
	second, err := repo.StartOneShot(ctx, "parallel", input, true)
	if err != nil || second.ID == first.ID || !second.ActiveParallel {
		t.Fatalf("parallel: %+v %v", second, err)
	}
	if _, err := repo.AddTemporarySchedule(ctx, input); !errors.Is(err, ErrTopicBusy) {
		t.Fatalf("legacy API became parallel: %v", err)
	}
	if _, err := repo.GetActiveScheduleByTopic(ctx, input.ChatID, input.ThreadID); !errors.Is(err, ErrMultipleActiveQueuesInThread) {
		t.Fatalf("ambiguous lookup: %v", err)
	}
	if err := repo.FinishQueueRun(ctx, second.ID); err != nil {
		t.Fatal(err)
	}
	restarted := NewDBRepo(repo.pool)
	future := input
	later := input.ActiveOpensAt.Add(time.Hour)
	future.ActiveOpensAt = &later
	repeated, err := restarted.StartOneShot(ctx, "parallel", future, true)
	if err != nil || repeated.ID != second.ID || !repeated.ActiveOpensAt.Equal(*second.ActiveOpensAt) {
		t.Fatalf("receipt lost original result: %+v %v", repeated, err)
	}
	if _, err := repo.GetScheduleEntry(ctx, repeated.ID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("receipt resurrected run: %v", err)
	}
	if _, err := repo.StartOneShot(ctx, "parallel", input, false); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("request ID reused for different mode: %v", err)
	}
}

func TestReplaceTargetsOneRunPreservesFinalListAndIsDurablyIdempotent(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	input := oneShotFixture(t, repo)
	first, err := repo.StartOneShot(ctx, "first", input, false)
	if err != nil {
		t.Fatal(err)
	}
	other, err := repo.StartOneShot(ctx, "other", input, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.SetQueueMessageID(ctx, first.ID, 777); err != nil {
		t.Fatal(err)
	}
	if err := repo.JoinQueue(ctx, QueueEntry{ScheduleID: first.ID, UserID: 100, DisplayName: "First", Position: 3, Completed: true}); err != nil {
		t.Fatal(err)
	}
	ref := QueueRunReference{ScheduleID: first.ID, ChatID: first.ChatID, OpensAt: *first.ActiveOpensAt}
	badRef := ref
	badRef.OpensAt = badRef.OpensAt.Add(time.Second)
	if _, err := repo.ReplaceQueueRun(ctx, badRef, "bad", input); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("stale run accepted: %v", err)
	}
	const requests = 12
	start := make(chan struct{})
	type result struct {
		schedule Schedule
		err      error
	}
	results := make(chan result, requests)
	var wg sync.WaitGroup
	for range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			schedule, err := repo.ReplaceQueueRun(ctx, ref, "replace", input)
			results <- result{schedule, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var replacement Schedule
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if replacement.ID != 0 && replacement.ID != result.schedule.ID {
			t.Fatal("same operation created different replacements")
		}
		replacement = result.schedule
	}
	if replacement.ID == first.ID || !replacement.ActiveParallel || replacement.ThreadID != input.ThreadID {
		t.Fatalf("replacement: %+v", replacement)
	}
	if _, err := repo.ReplaceQueueRun(ctx, ref, "another menu", input); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("another old menu replaced again: %v", err)
	}
	if entries, err := repo.GetQueue(ctx, replacement.ID); err != nil || len(entries) != 0 {
		t.Fatalf("replacement inherited entries: %+v %v", entries, err)
	}
	finals, err := repo.ListFinalSnapshots(ctx, first.ID)
	if err != nil || len(finals) != 1 || len(finals[0].Entries) != 1 || !finals[0].Entries[0].Completed || finals[0].Entries[0].Position != 3 || *finals[0].Schedule.QueueMesID != 777 {
		t.Fatalf("final snapshot: %+v %v", finals, err)
	}
	if current, err := repo.GetScheduleEntry(ctx, other.ID); err != nil || !current.ActiveOpensAt.Equal(*other.ActiveOpensAt) {
		t.Fatalf("other run changed: %+v %v", current, err)
	}
	if err := repo.FinishQueueRun(ctx, replacement.ID); err != nil {
		t.Fatal(err)
	}
	replayed, err := NewDBRepo(repo.pool).ReplaceQueueRun(ctx, ref, "replace", input)
	if err != nil || replayed.ID != replacement.ID {
		t.Fatalf("restart retry changed result: %+v %v", replayed, err)
	}
	active, err := repo.ListActiveSchedulesByTopic(ctx, input.ChatID, input.ThreadID)
	if err != nil || len(active) != 1 || active[0].ID != other.ID {
		t.Fatalf("replay revived replacement: %+v %v", active, err)
	}
}

func TestClosePendingRecurringRunKeepsScheduleAndCancelsOnlySelectedOccurrence(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	input := oneShotFixture(t, repo)
	id, err := repo.AddNewScheduleEntry(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
	closesAt := opensAt.Add(time.Hour)
	if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, closesAt, 30, 5); err != nil {
		t.Fatal(err)
	}
	ref := QueueRunReference{ScheduleID: id, ChatID: input.ChatID, OpensAt: opensAt}
	t.Cleanup(func() {
		_, _ = repo.pool.Exec(context.Background(), "DELETE FROM queue_run_cancellations WHERE schedule_id=$1", id)
	})
	if err := repo.CloseSelectedQueueRun(ctx, ref, "close"); err != nil {
		t.Fatal(err)
	}
	if current, err := repo.GetScheduleEntry(ctx, id); err != nil || current.IsTemporary || current.ActiveOpensAt != nil {
		t.Fatalf("schedule removed: %+v %v", current, err)
	}
	if _, err := repo.BeginScheduledQueueRun(ctx, id, opensAt, closesAt, 30, 5); !errors.Is(err, ErrQueueRunCancelled) {
		t.Fatalf("cancelled occurrence prepared again: %v", err)
	}
	nextOpen, nextClose := opensAt.AddDate(0, 0, 14), closesAt.AddDate(0, 0, 14)
	if _, err := repo.BeginScheduledQueueRun(ctx, id, nextOpen, nextClose, 30, 5); err != nil {
		t.Fatal(err)
	}
	if err := repo.CloseSelectedQueueRun(ctx, ref, "close"); err != nil {
		t.Fatal(err)
	}
	if err := repo.CloseSelectedQueueRun(ctx, ref, "stale"); !errors.Is(err, ErrQueueStateChanged) {
		t.Fatalf("stale close targeted next occurrence: %v", err)
	}
	current, err := repo.GetScheduleEntry(ctx, id)
	if err != nil || current.ActiveOpensAt == nil || !current.ActiveOpensAt.Equal(nextOpen) {
		t.Fatalf("next occurrence closed: %+v %v", current, err)
	}
}

func TestConcurrentDifferentMenusReplaceOnlyOnce(t *testing.T) {
	repo := newTestDBRepo(t)
	ctx := context.Background()
	input := oneShotFixture(t, repo)
	first, err := repo.StartOneShot(ctx, "first", input, false)
	if err != nil {
		t.Fatal(err)
	}
	ref := QueueRunReference{ScheduleID: first.ID, ChatID: first.ChatID, OpensAt: *first.ActiveOpensAt}
	const count = 8
	start := make(chan struct{})
	results := make(chan error, count)
	for n := range count {
		go func() {
			<-start
			_, err := repo.ReplaceQueueRun(ctx, ref, fmt.Sprintf("menu-%d", n), input)
			results <- err
		}()
	}
	close(start)
	var successes int
	for range count {
		err := <-results
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrQueueStateChanged) {
			t.Fatal(err)
		}
	}
	if successes != 1 {
		t.Fatalf("successful replacements: %d", successes)
	}
	active, err := repo.ListActiveSchedulesByTopic(ctx, input.ChatID, input.ThreadID)
	if err != nil || len(active) != 1 {
		t.Fatalf("active after competing menus: %+v %v", active, err)
	}
}

func TestParallelMigrationPreservesLegacyRunAndRejectsLossyDowngrade(t *testing.T) {
	repo, migration := newChatTestRepository(t, 14)
	ctx := t.Context()
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	closesAt := opensAt.Add(time.Hour)
	input := Schedule{ChatID: -100, ThreadID: 7, Title: "Existing", StartTime: opensAt, EndTime: closesAt,
		ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt, ActiveCapacity: 30, ActiveColumns: 5}
	id, err := repo.AddTemporarySchedule(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.JoinQueue(ctx, QueueEntry{ScheduleID: id, UserID: 1, Position: 1, Completed: true}); err != nil {
		t.Fatal(err)
	}
	before, err := historicalSchedule(ctx, repo, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.pool.Exec(ctx, "INSERT INTO global_admins(user_id) VALUES(10); INSERT INTO admin_permissions(user_id,permission) VALUES(10,'create_one_shot')"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := migration.Migrate(15); err != nil {
			t.Fatal(err)
		}
		after, err := repo.GetScheduleEntry(ctx, id)
		if err != nil || after.ID != before.ID || !after.ActiveOpensAt.Equal(*before.ActiveOpensAt) || after.Title != before.Title || after.ActiveParallel {
			t.Fatalf("upgrade changed existing run: %+v %v", after, err)
		}
		if err := migration.Migrate(14); err != nil {
			t.Fatalf("empty new tables prevented safe downgrade: %v", err)
		}
	}
	if err := migration.Migrate(15); err != nil {
		t.Fatal(err)
	}
	if grants, err := repo.LoadAdminPermissions(ctx, 10); err != nil || len(grants) != 1 || !grants["create_one_shot"] {
		t.Fatalf("migration changed permissions: %+v %v", grants, err)
	}
	parallel, err := repo.StartOneShot(ctx, "parallel", input, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := migration.Migrate(14); err == nil {
		t.Fatal("downgrade silently discarded parallel runs or operation receipts")
	}
	for _, currentID := range []int{id, parallel.ID} {
		if current, err := repo.GetScheduleEntry(ctx, currentID); err != nil || current.ActiveOpensAt == nil {
			t.Fatalf("failed downgrade changed run: %+v %v", current, err)
		}
	}
	entries, err := repo.GetQueue(ctx, id)
	if err != nil || len(entries) != 1 || !entries[0].Completed {
		t.Fatalf("migration lost entries: %+v %v", entries, err)
	}
}

func TestFinalSnapshotReadbackWaitsForBindingTransaction(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{false: "rollback", true: "commit"}[commit], func(t *testing.T) {
			repo := newTestDBRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			input := oneShotFixture(t, repo)
			schedule, err := repo.StartOneShot(ctx, "initial", input, false)
			if err != nil {
				t.Fatal(err)
			}
			ref := QueueRunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, OpensAt: *schedule.ActiveOpensAt}
			if err := repo.CloseSelectedQueueRun(ctx, ref, "close"); err != nil {
				t.Fatal(err)
			}
			writer, err := repo.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Rollback(ctx)
			if err := lockQueue(ctx, writer, schedule.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Exec(ctx, "UPDATE queue_final_snapshots SET delivery_message_id=777 WHERE schedule_id=$1", schedule.ID); err != nil {
				t.Fatal(err)
			}
			var settled []FinalSnapshot
			result := make(chan error, 1)
			go func() {
				var err error
				settled, err = repo.ListFinalSnapshots(ctx, schedule.ID)
				result <- err
			}()
			waitForQueueLockWaiter(t, ctx, repo, schedule.ID, result)
			if commit {
				err = writer.Commit(ctx)
			} else {
				err = writer.Rollback(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			awaitQueueWrite(t, ctx, result)
			wantID := 0
			if commit {
				wantID = 777
			}
			if len(settled) != 1 || settled[0].MessageID != wantID {
				t.Fatalf("readback ignored terminal binding outcome: %+v want message %d", settled, wantID)
			}
		})
	}
}
