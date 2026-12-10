package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"queuebot/db"
	"queuebot/settings"

	"github.com/jackc/pgx/v5"
)

type lostOneShotCommitStore struct {
	*mockScheduleStore
	mu        sync.Mutex
	committed db.Schedule
}

func (store *lostOneShotCommitStore) StartOneShot(ctx context.Context, requestID string, schedule db.Schedule, parallel bool) (db.Schedule, error) {
	created, err := store.mockScheduleStore.StartOneShot(ctx, requestID, schedule, parallel)
	if err != nil {
		return db.Schedule{}, err
	}
	store.mu.Lock()
	store.committed = created
	store.mu.Unlock()
	return db.Schedule{}, errors.New("commit acknowledgement lost")
}

func (store *lostOneShotCommitStore) ResolveRunOperation(context.Context, int64, string) (db.Schedule, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.committed.ID == 0 {
		return db.Schedule{}, pgx.ErrNoRows
	}
	return store.committed, nil
}

type adoptionController struct {
	QueueController
	refreshed chan int
}

func (controller *adoptionController) Refresh(_ context.Context, id int) error {
	select {
	case controller.refreshed <- id:
	default:
	}
	return nil
}

func TestUnknownOneShotCommitIsScheduledWithoutRestartOrRepeatedRequest(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		t.Run(map[bool]string{false: "exclusive", true: "parallel"}[parallel], func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			manager := testManager(t)
			if err := manager.Update(ctx, func(values *settings.Values) error { values.OneShotDelay = time.Minute; return nil }); err != nil {
				t.Fatal(err)
			}
			store := &lostOneShotCommitStore{mockScheduleStore: &mockScheduleStore{rows: make(map[int]db.Schedule)}}
			controller := &adoptionController{QueueController: &mockController{store: store.mockScheduleStore}, refreshed: make(chan int, 1)}
			scheduler := NewScheduler(ctx, store, controller, manager)
			var err error
			if parallel {
				_, err = scheduler.RunParallelInstant(ctx, -100, 7, "Queue", "request")
			} else {
				_, err = scheduler.RunInstantOnce(ctx, -100, 7, "Queue", "request")
			}
			if err == nil {
				t.Fatal("expected unknown commit result")
			}
			select {
			case id := <-controller.refreshed:
				cancel()
				scheduler.RemoveSchedule(id)
				store.mockScheduleStore.mu.Lock()
				count := len(store.rows)
				store.mockScheduleStore.mu.Unlock()
				if count != 1 {
					t.Fatalf("reconcile applied operation again: %d rows", count)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("committed queue was left without scheduler worker")
			}
		})
	}
}
