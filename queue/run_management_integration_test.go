package queue_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"queuebot/access"
	"queuebot/db"
	"queuebot/queue"
	"queuebot/settings"
	"queuebot/utils"

	"github.com/jackc/pgx/v5"
)

func replacementInput(schedule db.Schedule) db.Schedule {
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Minute)
	closesAt := opensAt.Add(time.Hour)
	return db.Schedule{ChatID: schedule.ChatID, ThreadID: schedule.ThreadID, Title: "New queue",
		StartTime: opensAt, EndTime: closesAt, ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt,
		ActiveCapacity: 30, ActiveColumns: 5}
}

func TestSelectedCloseAndReplaceRecheckPermissionsOnEveryAttempt(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	ref := fixture.openQueue(t, -100, 7)
	schedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID)
	if err != nil {
		t.Fatal(err)
	}
	run := queue.RunReference{ScheduleID: ref.ScheduleID, ChatID: ref.ChatID, OpensAt: *schedule.ActiveOpensAt}
	fixture.service.SetAuthorizer(testPermissions(func(_ int64, permission access.Permission) (bool, error) {
		return permission == access.CloseQueue, nil
	}))
	if _, err := fixture.service.ReplaceRun(fixture.ctx, run, 999, "replace", replacementInput(schedule)); !errors.Is(err, queue.ErrForbidden) {
		t.Fatalf("replacement without create permission: %v", err)
	}
	fixture.service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return false, nil }))
	if err := fixture.service.CloseRun(fixture.ctx, run, 999, "close"); !errors.Is(err, queue.ErrForbidden) {
		t.Fatalf("close without permission: %v", err)
	}
	if current, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID); err != nil || current.ActiveOpensAt == nil {
		t.Fatalf("denied operation changed queue: %+v %v", current, err)
	}
	fixture.service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return true, nil }))
	if err := fixture.service.CloseRun(fixture.ctx, run, 999, "close"); err != nil {
		t.Fatal(err)
	}
	fixture.service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return false, nil }))
	if err := fixture.service.CloseRun(fixture.ctx, run, 999, "close"); !errors.Is(err, queue.ErrForbidden) {
		t.Fatalf("receipt bypassed revoked permission: %v", err)
	}
}

func TestReplacementFinalListRecoversAfterTemporaryRunDeletionAndRestart(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	input := replacementInput(db.Schedule{ChatID: -100, ThreadID: 8})
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	input.ActiveOpensAt = &opensAt
	schedule, err := fixture.repository.StartOneShot(fixture.ctx, "initial", input, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.Refresh(fixture.ctx, schedule.ID); err != nil {
		t.Fatal(err)
	}
	schedule, err = fixture.repository.GetScheduleEntry(fixture.ctx, schedule.ID)
	if err != nil {
		t.Fatal(err)
	}
	ref := queue.Reference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, MessageID: *schedule.QueueMesID}
	entry := fixture.join(t, ref, 101, 3)
	if _, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "completed"); err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	run := queue.RunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, OpensAt: *schedule.ActiveOpensAt}
	created, err := fixture.repository.ReplaceQueueRun(fixture.ctx, run, "replacement", replacementInput(schedule))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.repository.GetScheduleEntry(fixture.ctx, schedule.ID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("old temporary schedule survived: %v", err)
	}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, fixture.messenger)
	t.Cleanup(service.Stop)
	final := fixture.messenger.await(t, func(event delivery) bool {
		return event.Kind == "edit" && event.MessageID == ref.MessageID && event.Snapshot.Status == utils.QueueClosed
	})
	if len(final.Snapshot.Entries) != 1 || final.Snapshot.Entries[0].ID != entry.ID || !final.Snapshot.Entries[0].Completed || final.Snapshot.Entries[0].Position != 3 {
		t.Fatalf("recovered final snapshot lost participants: %+v", final.Snapshot)
	}
	queues, err := service.TopicQueues(fixture.ctx, schedule.ChatID, 8)
	if err != nil || len(queues) != 1 || queues[0].Schedule.ID != created.ID || queues[0].Status != utils.QueuePending {
		t.Fatalf("chooser missing pending replacement: %+v %v", queues, err)
	}
	if err := service.RecoverRun(fixture.ctx, run); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("stale run recovered a different queue: %v", err)
	}
	if err := service.RecoverRun(fixture.ctx, queue.RunReference{ScheduleID: created.ID, ChatID: created.ChatID, OpensAt: *created.ActiveOpensAt}); err != nil {
		t.Fatalf("recover pending replacement: %v", err)
	}
	if queues, err := service.TopicQueues(fixture.ctx, -200, 8); err != nil || len(queues) != 0 {
		t.Fatalf("chooser leaked another group: %+v %v", queues, err)
	}
}

type lostRunCommitStore struct {
	queue.Store
	mu          sync.Mutex
	failReplace bool
	failClose   bool
}

func (store *lostRunCommitStore) ReplaceQueueRun(ctx context.Context, ref db.QueueRunReference, requestID string, replacement db.Schedule) (db.Schedule, error) {
	created, err := store.Store.ReplaceQueueRun(ctx, ref, requestID, replacement)
	store.mu.Lock()
	defer store.mu.Unlock()
	if err == nil && store.failReplace {
		store.failReplace = false
		return db.Schedule{}, errors.New("commit acknowledgement lost")
	}
	return created, err
}

func (store *lostRunCommitStore) CloseSelectedQueueRun(ctx context.Context, ref db.QueueRunReference, requestID string) error {
	err := store.Store.CloseSelectedQueueRun(ctx, ref, requestID)
	store.mu.Lock()
	defer store.mu.Unlock()
	if err == nil && store.failClose {
		store.failClose = false
		return errors.New("commit acknowledgement lost")
	}
	return err
}

func TestSelectedRunOperationsReconcileLostCommitAcknowledgements(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	ref := fixture.openQueue(t, -100, 7)
	schedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID)
	if err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	store := &lostRunCommitStore{Store: fixture.observed, failReplace: true, failClose: true}
	service := queue.NewService(fixture.ctx, store, fixture.settings, fixture.messenger)
	t.Cleanup(service.Stop)
	service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return true, nil }))
	run := queue.RunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, OpensAt: *schedule.ActiveOpensAt}
	input := replacementInput(schedule)
	if _, err := service.ReplaceRun(fixture.ctx, run, 999, "replace", input); err == nil {
		t.Fatal("expected lost commit acknowledgement")
	}
	created, err := service.ReplaceRun(fixture.ctx, run, 999, "replace", input)
	if err != nil {
		t.Fatal(err)
	}
	queues, err := service.TopicQueues(fixture.ctx, schedule.ChatID, schedule.ThreadID)
	if err != nil || len(queues) != 1 || queues[0].Schedule.ID != created.ID {
		t.Fatalf("unknown commit duplicated replacement: %+v %v", queues, err)
	}
	newRef := queue.RunReference{ScheduleID: created.ID, ChatID: created.ChatID, OpensAt: *created.ActiveOpensAt}
	if err := service.CloseRun(fixture.ctx, newRef, 999, "close"); err == nil {
		t.Fatal("expected lost close acknowledgement")
	}
	if err := service.CloseRun(fixture.ctx, newRef, 999, "close"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.ReplaceRun(fixture.ctx, run, 999, "replace", input); err != nil {
		t.Fatal(err)
	}
	if queues, err := service.TopicQueues(fixture.ctx, schedule.ChatID, schedule.ThreadID); err != nil || len(queues) != 0 {
		t.Fatalf("repeated replacement resurrected closed queue: %+v %v", queues, err)
	}
}

func TestOldCloseReceiptDoesNotResetCompletionDeduplicationOfNextOccurrence(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	oldRef := fixture.openQueue(t, -100, 7)
	oldSchedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, oldRef.ScheduleID)
	if err != nil {
		t.Fatal(err)
	}
	oldRun := queue.RunReference{ScheduleID: oldSchedule.ID, ChatID: oldSchedule.ChatID, OpensAt: *oldSchedule.ActiveOpensAt}
	if err := fixture.service.CloseRun(fixture.ctx, oldRun, 999, "close-old"); err != nil {
		t.Fatal(err)
	}
	newOpen := time.Now().Add(-30 * time.Second)
	if err := fixture.service.Prepare(fixture.ctx, oldSchedule.ID, newOpen, newOpen.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.Refresh(fixture.ctx, oldSchedule.ID); err != nil {
		t.Fatal(err)
	}
	current, err := fixture.repository.GetScheduleEntry(fixture.ctx, oldSchedule.ID)
	if err != nil {
		t.Fatal(err)
	}
	ref := queue.Reference{ScheduleID: current.ID, ChatID: current.ChatID, MessageID: *current.QueueMesID}
	fixture.join(t, ref, 101, 1)
	if completed, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "new-completion"); err != nil || !completed {
		t.Fatalf("complete new occurrence: completed=%v err=%v", completed, err)
	}
	if err := fixture.service.CloseRun(fixture.ctx, oldRun, 999, "close-old"); err != nil {
		t.Fatal(err)
	}
	if completed, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "new-completion"); err != nil || !completed {
		t.Fatalf("old receipt reset new occurrence callback deduplication: completed=%v err=%v", completed, err)
	}
	if current, err := fixture.repository.GetScheduleEntry(fixture.ctx, oldSchedule.ID); err != nil || current.ActiveOpensAt == nil || !current.ActiveOpensAt.Equal(newOpen.Truncate(time.Microsecond)) {
		t.Fatalf("old receipt changed next occurrence: %+v err=%v", current, err)
	}
}

type runCleanupObservedStore struct {
	*uncertainStore
	refreshed chan int
}

func (store *runCleanupObservedStore) ListOpeningNoticeUpdates(ctx context.Context, id int, cursor int64, limit int) ([]db.OpeningNotice, error) {
	notices, err := store.DBRepository.ListOpeningNoticeUpdates(ctx, id, cursor, limit)
	if id != 0 {
		select {
		case store.refreshed <- id:
		default:
		}
	}
	return notices, err
}

func TestSelectedRunFinalCannotBeOverwrittenByUnresolvedPublication(t *testing.T) {
	for _, operation := range []string{"close", "replace"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			ref := fixture.openQueue(t, -100, 7)
			fixture.join(t, ref, 101, 1)
			other := fixture.openQueue(t, -200, 8)
			fixture.service.Stop()
			values := fixture.settings.Values()
			values.UpdateWorkers = 1
			manager, err := settings.NewManager(fixture.ctx, fixture.repository, values)
			if err != nil {
				t.Fatal(err)
			}
			store := &runCleanupObservedStore{uncertainStore: newUncertainStore(fixture.observed), refreshed: make(chan int, 16)}
			store.fail("publish", true, 1)
			service := queue.NewService(fixture.ctx, store, manager, fixture.messenger)
			t.Cleanup(service.Stop)
			service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return true, nil }))
			gate := fixture.messenger.block(t, other.ScheduleID, utils.QueueOpen)
			service.Changed(other.ScheduleID)
			awaitChannel(t, gate.started, "pause background reconciliation")
			if err := service.Repost(fixture.ctx, ref); !errors.Is(err, errLostWriteResponse) {
				t.Fatalf("lost publication acknowledgement: %v", err)
			}
			current, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID)
			if err != nil || current.QueueMesID == nil || *current.QueueMesID == ref.MessageID {
				t.Fatalf("repost did not commit its message ID: %+v %v", current, err)
			}
			currentRef := queue.Reference{ScheduleID: current.ID, ChatID: current.ChatID, MessageID: *current.QueueMesID}
			if _, err := service.Join(fixture.ctx, currentRef, participant(202), 2); err != nil {
				t.Fatal(err)
			}
			if _, err := service.Complete(fixture.ctx, currentRef, participant(202), 0, 0, nil, "complete-B"); err != nil {
				t.Fatal(err)
			}
			run := queue.RunReference{ScheduleID: current.ID, ChatID: current.ChatID, OpensAt: *current.ActiveOpensAt}
			if operation == "close" {
				if err := service.CloseRun(fixture.ctx, run, 999, "close"); err != nil {
					t.Fatal(err)
				}
			} else if _, err := service.ReplaceRun(fixture.ctx, run, 999, "replace", replacementInput(current)); err != nil {
				t.Fatal(err)
			}
			gate.unblock()
			for {
				if awaitChannel(t, store.refreshed, "background refresh after final publication") == current.ID {
					break
				}
			}
			if err := service.Refresh(fixture.ctx, current.ID); err != nil {
				t.Fatal(err)
			}
			var last delivery
			for _, event := range fixture.messenger.history() {
				if event.MessageID == currentRef.MessageID && (event.Kind == "send" || event.Kind == "edit") {
					last = event
				}
			}
			if last.Snapshot.Status != utils.QueueClosed || len(last.Snapshot.Entries) != 2 || last.Snapshot.Entries[0].UserID != 101 || last.Snapshot.Entries[1].UserID != 202 || !last.Snapshot.Entries[1].Completed {
				t.Fatalf("late cleanup overwrote full final list: %+v", last)
			}
		})
	}
}

type deletedFinalMessenger struct {
	queue.Messenger
	deletedID    int
	mu           sync.Mutex
	sendFailures int
}

func (messenger *deletedFinalMessenger) EditQueue(ctx context.Context, snapshot queue.Snapshot, messageID int) error {
	if messageID == messenger.deletedID {
		return queue.ErrMessageMissing
	}
	return messenger.Messenger.EditQueue(ctx, snapshot, messageID)
}

func (messenger *deletedFinalMessenger) SendQueue(ctx context.Context, snapshot queue.Snapshot) (int, error) {
	messenger.mu.Lock()
	fail := snapshot.Status == utils.QueueClosed && messenger.sendFailures > 0
	if fail {
		messenger.sendFailures--
	}
	messenger.mu.Unlock()
	if fail {
		return 0, errors.New("final send temporarily unavailable")
	}
	return messenger.Messenger.SendQueue(ctx, snapshot)
}

type finalBindingFaultStore struct {
	queue.Store
	mu              sync.Mutex
	failBinding     bool
	applyBinding    bool
	failedReadbacks int
	failMarks       bool
}

func (store *finalBindingFaultStore) BindFinalSnapshotMessage(ctx context.Context, ref db.QueueRunReference, messageID int) error {
	store.mu.Lock()
	fail, apply := store.failBinding, store.applyBinding
	store.failBinding = false
	store.mu.Unlock()
	if !fail || apply {
		if err := store.Store.BindFinalSnapshotMessage(ctx, ref, messageID); err != nil {
			return err
		}
	}
	if fail {
		store.mu.Lock()
		store.failedReadbacks = 1
		store.mu.Unlock()
		return errLostWriteResponse
	}
	return nil
}

func (store *finalBindingFaultStore) ListFinalSnapshots(ctx context.Context, id int) ([]db.FinalSnapshot, error) {
	store.mu.Lock()
	fail := store.failedReadbacks > 0
	if fail {
		store.failedReadbacks--
	}
	store.mu.Unlock()
	if fail {
		return nil, errReadbackUnavailable
	}
	return store.Store.ListFinalSnapshots(ctx, id)
}

func (store *finalBindingFaultStore) MarkFinalSnapshotApplied(ctx context.Context, ref db.QueueRunReference) error {
	store.mu.Lock()
	fail := store.failMarks
	store.mu.Unlock()
	if fail {
		return errors.New("applied status temporarily unavailable")
	}
	return store.Store.MarkFinalSnapshotApplied(ctx, ref)
}

func TestDeletedSelectedFinalReusesKnownMessageAfterUncertainBinding(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(map[bool]string{false: "binding rolled back", true: "binding committed"}[applied], func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			ref := fixture.openQueue(t, -100, 7)
			fixture.join(t, ref, 101, 1)
			if _, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "complete"); err != nil {
				t.Fatal(err)
			}
			schedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID)
			if err != nil {
				t.Fatal(err)
			}
			fixture.service.Stop()
			store := &finalBindingFaultStore{Store: fixture.observed, failBinding: true, applyBinding: applied}
			messenger := &deletedFinalMessenger{Messenger: fixture.messenger, deletedID: ref.MessageID}
			service := queue.NewService(fixture.ctx, store, fixture.settings, messenger)
			t.Cleanup(service.Stop)
			service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return true, nil }))
			run := queue.RunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, OpensAt: *schedule.ActiveOpensAt}
			created, err := service.ReplaceRun(fixture.ctx, run, 999, "replace", replacementInput(schedule))
			if err != nil {
				t.Fatal(err)
			}
			for range 3 {
				err := service.Refresh(fixture.ctx, schedule.ID)
				if err != nil && !errors.Is(err, errReadbackUnavailable) {
					t.Fatal(err)
				}
			}
			var closedSends int
			for _, event := range fixture.messenger.history() {
				if event.Kind == "send" && event.Snapshot.Schedule.ID == schedule.ID && event.Snapshot.Status == utils.QueueClosed {
					closedSends++
					if len(event.Snapshot.Entries) != 1 || !event.Snapshot.Entries[0].Completed {
						t.Fatalf("final lost participant: %+v", event)
					}
				}
			}
			if closedSends != 1 {
				t.Fatalf("known final message resent: %d closed sends", closedSends)
			}
			if finals, err := fixture.repository.ListFinalSnapshots(fixture.ctx, schedule.ID); err != nil || len(finals) != 0 {
				t.Fatalf("final binding not completed: %+v %v", finals, err)
			}
			current, err := fixture.repository.GetScheduleEntry(fixture.ctx, created.ID)
			if err != nil || current.QueueMesID != nil || current.ActiveOpensAt == nil {
				t.Fatalf("closed final became active replacement message: %+v %v", current, err)
			}
		})
	}
}

func TestDeletedFinalBindingSurvivesRestartBeforeAppliedStatus(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	ref := fixture.openQueue(t, -100, 7)
	fixture.join(t, ref, 101, 1)
	schedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, ref.ScheduleID)
	if err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	store := &finalBindingFaultStore{Store: fixture.observed, failMarks: true}
	messenger := &deletedFinalMessenger{Messenger: fixture.messenger, deletedID: ref.MessageID, sendFailures: 1}
	service := queue.NewService(fixture.ctx, store, fixture.settings, messenger)
	service.SetAuthorizer(testPermissions(func(int64, access.Permission) (bool, error) { return true, nil }))
	run := queue.RunReference{ScheduleID: schedule.ID, ChatID: schedule.ChatID, OpensAt: *schedule.ActiveOpensAt}
	if err := service.CloseRun(fixture.ctx, run, 999, "close"); err != nil {
		service.Stop()
		t.Fatal(err)
	}
	_ = service.Refresh(fixture.ctx, schedule.ID)
	service.Stop()
	finals, err := fixture.repository.ListFinalSnapshots(fixture.ctx, schedule.ID)
	if err != nil || len(finals) != 1 || finals[0].MessageID == 0 || finals[0].MessageID == ref.MessageID {
		t.Fatalf("replacement binding not saved before restart: %+v %v", finals, err)
	}
	boundID := finals[0].MessageID
	restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(restarted.Stop)
	fixture.messenger.await(t, func(event delivery) bool {
		return event.Kind == "edit" && event.MessageID == boundID && event.Snapshot.Status == utils.QueueClosed
	})
	if err := restarted.Refresh(fixture.ctx, schedule.ID); err != nil {
		t.Fatal(err)
	}
	var sends int
	for _, event := range fixture.messenger.history() {
		if event.Kind == "send" && event.Snapshot.Schedule.ID == schedule.ID && event.Snapshot.Status == utils.QueueClosed {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("restart resent bound final: %d closed sends", sends)
	}
}
