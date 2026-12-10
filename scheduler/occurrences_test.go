package scheduler

import (
	"context"
	"testing"
	"time"

	"queuebot/db"
)

type occurrenceController struct {
	*mockController
	prepare func(context.Context, int, time.Time, time.Time) error
}

func (controller *occurrenceController) PrepareScheduled(ctx context.Context, id int, opensAt, closesAt time.Time) error {
	return controller.prepare(ctx, id, opensAt, closesAt)
}

func TestBusyScheduledRunRetriesOnlyBeforeItsStartAndKeepsNextRecurrence(t *testing.T) {
	for _, test := range []struct {
		name      string
		busyUntil time.Time
		wantOpen  time.Time
	}{
		{"released before start", moscowDate(7, 12, 58), moscowDate(7, 13, 0)},
		{"manual run ends after start", moscowDate(7, 15, 0), moscowDate(21, 13, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			row := db.Schedule{ID: 1, DayOfWeek: "monday", WeekType: "odd", StartTime: makeTimeOnly(13, 0), EndTime: makeTimeOnly(18, 0)}
			store := &mockScheduleStore{rows: map[int]db.Schedule{1: row}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clock := &advancingClock{now: moscowDate(7, 12, 55)}
			controller := &occurrenceController{mockController: &mockController{store: store}}
			var attempts []time.Time
			controller.prepare = func(ctx context.Context, id int, opensAt, closesAt time.Time) error {
				attempts = append(attempts, opensAt)
				if !clock.Now().Before(opensAt) {
					t.Fatalf("attempted late preparation at %v for %v", clock.Now(), opensAt)
				}
				if clock.Now().Before(test.busyUntil) {
					return db.ErrTopicBusy
				}
				if err := controller.mockController.PrepareScheduled(ctx, id, opensAt, closesAt); err != nil {
					return err
				}
				cancel()
				return nil
			}
			s := NewScheduler(ctx, store, controller, testManager(t))
			s.clock = clock
			worker := &scheduleWorker{}
			s.workers[row.ID] = worker
			s.run(ctx, row.ID, worker)
			persisted, err := store.GetScheduleEntry(context.Background(), row.ID)
			if err != nil || len(attempts) < 2 || persisted.ActiveOpensAt == nil || !persisted.ActiveOpensAt.Equal(test.wantOpen) {
				t.Fatalf("attempts=%v persisted=%+v err=%v", attempts, persisted, err)
			}
		})
	}
}

func TestPreparationCutoffAndCancellationAdvanceImmediatelyToNextOccurrence(t *testing.T) {
	for _, cause := range []error{db.ErrQueueStartMissed, db.ErrQueueRunCancelled} {
		t.Run(cause.Error(), func(t *testing.T) {
			row := db.Schedule{ID: 1, DayOfWeek: "monday", WeekType: "odd", StartTime: makeTimeOnly(13, 0), EndTime: makeTimeOnly(18, 0)}
			store := &mockScheduleStore{rows: map[int]db.Schedule{1: row}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clock := &advancingClock{now: moscowDate(7, 12, 55)}
			controller := &occurrenceController{mockController: &mockController{store: store}}
			var attempts []time.Time
			controller.prepare = func(ctx context.Context, id int, opensAt, closesAt time.Time) error {
				attempts = append(attempts, opensAt)
				if len(attempts) == 1 {
					return cause
				}
				cancel()
				return nil
			}
			s := NewScheduler(ctx, store, controller, testManager(t))
			s.clock = clock
			worker := &scheduleWorker{}
			s.workers[row.ID] = worker
			s.run(ctx, row.ID, worker)
			if len(attempts) != 2 || !attempts[0].Equal(moscowDate(7, 13, 0)) || !attempts[1].Equal(moscowDate(21, 13, 0)) {
				t.Fatalf("terminal preparation result repeated the old occurrence: %v", attempts)
			}
			if len(clock.waits) != 1 || clock.waits[0] != 14*24*time.Hour {
				t.Fatalf("terminal preparation result entered error backoff: %v", clock.waits)
			}
		})
	}
}

type occurrenceClock struct {
	now   time.Time
	waits chan time.Duration
}

func (clock *occurrenceClock) Now() time.Time { return clock.now }
func (clock *occurrenceClock) After(delay time.Duration) <-chan time.Time {
	clock.waits <- delay
	return make(chan time.Time)
}

func TestUnpreparedPastAndCancelledRunsStaySkippedAcrossRestartAndReconfigure(t *testing.T) {
	for _, lifecycle := range []string{"start", "schedule", "reconfigure"} {
		for _, cancelled := range []bool{false, true} {
			name := lifecycle + "/past start"
			if cancelled {
				name = lifecycle + "/cancelled start"
			}
			t.Run(name, func(t *testing.T) {
				row := db.Schedule{ID: 1, DayOfWeek: "monday", WeekType: "odd", StartTime: makeTimeOnly(13, 0), EndTime: makeTimeOnly(18, 0)}
				store := &mockScheduleStore{rows: map[int]db.Schedule{1: row}}
				now := moscowDate(7, 15, 0)
				if cancelled {
					now = moscowDate(7, 12, 55)
					store.cancelled = map[int]map[time.Time]bool{row.ID: {moscowDate(7, 13, 0).UTC(): true}}
				}
				controller := &mockController{store: store}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := NewScheduler(ctx, store, controller, testManager(t))
				s.clock = &occurrenceClock{now: now, waits: make(chan time.Duration, 1)}
				switch lifecycle {
				case "start":
					if err := s.Start(ctx); err != nil {
						t.Fatal(err)
					}
				case "schedule":
					s.ScheduleNext(row)
				case "reconfigure":
					if err := s.Reconfigure(); err != nil {
						t.Fatal(err)
					}
				}
				defer s.RemoveSchedule(row.ID)
				select {
				case delay := <-s.clock.(*occurrenceClock).waits:
					want := moscowDate(21, 12, 55).Sub(now)
					if delay != want || controller.prepareCalls != 0 {
						t.Fatalf("skipped occurrence was resurrected: delay=%v want=%v preparations=%d", delay, want, controller.prepareCalls)
					}
				case <-time.After(time.Second):
					t.Fatal("future recurrence lost its worker")
				}
			})
		}
	}
}

func TestCancellationLookupFailureRetriesWithoutDroppingTheRun(t *testing.T) {
	row := db.Schedule{ID: 1, DayOfWeek: "monday", WeekType: "odd", StartTime: makeTimeOnly(13, 0), EndTime: makeTimeOnly(18, 0)}
	store := &mockScheduleStore{rows: map[int]db.Schedule{1: row}, cancellationFailures: 1}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	controller := &occurrenceController{mockController: &mockController{store: store}}
	var prepared time.Time
	controller.prepare = func(ctx context.Context, id int, opensAt, closesAt time.Time) error {
		prepared = opensAt
		cancel()
		return nil
	}
	clock := &advancingClock{now: moscowDate(7, 12, 55)}
	s := NewScheduler(ctx, store, controller, testManager(t))
	s.clock = clock
	worker := &scheduleWorker{}
	s.workers[row.ID] = worker
	s.run(ctx, row.ID, worker)
	if !prepared.Equal(moscowDate(7, 13, 0)) || len(clock.waits) != 1 || clock.waits[0] != time.Second {
		t.Fatalf("transient lookup failure dropped the run: prepared=%v waits=%v", prepared, clock.waits)
	}
}

func TestPersistedRunRestoresAfterItsStartWithoutPublishedMessage(t *testing.T) {
	opensAt, closesAt := moscowDate(7, 13, 0), moscowDate(7, 18, 0)
	row := db.Schedule{ID: 1, ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt}
	store := &mockScheduleStore{rows: map[int]db.Schedule{1: row}}
	controller := &mockController{store: store}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clock := &occurrenceClock{now: moscowDate(7, 15, 0), waits: make(chan time.Duration, 1)}
	s := NewScheduler(ctx, store, controller, testManager(t))
	s.clock = clock
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.RemoveSchedule(row.ID)
	select {
	case <-clock.waits:
		persisted, err := store.GetScheduleEntry(ctx, row.ID)
		if err != nil || controller.prepareCalls != 0 || controller.refreshCalls != 1 || persisted.QueueMesID == nil || !persisted.ActiveOpensAt.Equal(opensAt) {
			t.Fatalf("persisted run was not restored: row=%+v refreshes=%d preparations=%d err=%v", persisted, controller.refreshCalls, controller.prepareCalls, err)
		}
	case <-time.After(time.Second):
		t.Fatal("persisted run did not resume")
	}
}

func TestRunInstantReturnsThePersistedIdentityAndMicrosecondDates(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := &mockScheduleStore{rows: make(map[int]db.Schedule), nextID: 40}
	s := NewScheduler(ctx, store, &mockController{store: store}, testManager(t))
	now := moscowDate(7, 10, 0).Add(123456789 * time.Nanosecond)
	s.clock = fixedClock{now: now}
	created, err := s.RunInstant(ctx, -100, 7, "One shot")
	if err != nil {
		t.Fatal(err)
	}
	defer s.RemoveSchedule(created.ID)
	persisted, err := store.GetScheduleEntry(ctx, created.ID)
	if err != nil || created.ID != 41 || created.ActiveOpensAt == nil || created.ActiveClosesAt == nil || created.ActiveThreadID == nil || *created.ActiveThreadID != 7 {
		t.Fatalf("created run identity differs from persisted run: created=%+v persisted=%+v err=%v", created, persisted, err)
	}
	wantOpen := now.Add(s.cfg.Values().OneShotDelay).Truncate(time.Microsecond)
	if !created.ActiveOpensAt.Equal(wantOpen) || !created.ActiveOpensAt.Equal(*persisted.ActiveOpensAt) || !created.ActiveClosesAt.Equal(*persisted.ActiveClosesAt) || created.ActiveClosesAt.Nanosecond()%1000 != 0 {
		t.Fatalf("run dates differ from PostgreSQL precision: open=%v close=%v", created.ActiveOpensAt, created.ActiveClosesAt)
	}
}
