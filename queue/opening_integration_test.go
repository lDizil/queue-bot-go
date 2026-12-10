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
	"queuebot/utils"

	"github.com/jackc/pgx/v5"
)

func TestOpeningCancellationUsesSavedDMSourceAndPreservesNextRun(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, closesAt, previewID := preparePending(t, fixture)
	ref := queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}
	if err := fixture.service.AnnounceOpening(fixture.ctx, ref, queue.OpeningTarget{ChatID: 999}, "Queue opens soon"); err != nil {
		t.Fatal(err)
	}
	notice := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	if notice.ChatID != 999 {
		t.Fatalf("manual source changed to target group: %+v", notice)
	}
	if err := fixture.service.CancelOpening(fixture.ctx, 101, 999, notice.MessageID); !errors.Is(err, queue.ErrForbidden) {
		t.Fatalf("participant cancelled: %v", err)
	}
	if err := fixture.service.CancelOpening(fixture.ctx, 999, -100, notice.MessageID); !errors.Is(err, queue.ErrStale) {
		t.Fatalf("foreign source accepted: %v", err)
	}
	if err := fixture.service.CancelOpening(fixture.ctx, 999, 999, notice.MessageID); err != nil {
		t.Fatal(err)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-2" && e.MessageID == notice.MessageID })
	fixture.messenger.await(t, func(e delivery) bool {
		return e.Kind == "edit" && e.MessageID == previewID && e.Snapshot.Status == utils.QueueClosed
	})
	if cancelled, err := fixture.repository.IsQueueRunCancelled(fixture.ctx, id, opensAt); err != nil || !cancelled {
		t.Fatalf("receipt absent: %v %v", cancelled, err)
	}
	if err := fixture.service.PrepareScheduled(fixture.ctx, id, opensAt, closesAt); !errors.Is(err, db.ErrQueueRunCancelled) {
		t.Fatalf("same occurrence recreated: %v", err)
	}
	next := opensAt.AddDate(0, 0, 7)
	if err := fixture.service.PrepareScheduled(fixture.ctx, id, next, closesAt.AddDate(0, 0, 7)); err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "stale"); !errors.Is(err, queue.ErrStale) {
		t.Fatalf("cancelled reminder sent: %v", err)
	}
	current, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
	if err != nil || current.ActiveOpensAt == nil || !current.ActiveOpensAt.Equal(next) {
		t.Fatalf("next run changed: %+v %v", current, err)
	}
}

func TestOpeningNoticeRetriesBindingAndEnableWithoutDuplicateSends(t *testing.T) {
	for _, operation := range []string{"bind", "enable"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			id, opensAt, _, _ := preparePending(t, fixture)
			fixture.service.Stop()
			store := &openingBindStore{observedStore: fixture.observed}
			messenger := &openingFaultMessenger{Messenger: fixture.messenger}
			if operation == "bind" {
				store.failures = 1
			} else {
				messenger.failures = 1
			}
			service := queue.NewService(fixture.ctx, store, fixture.settings, messenger)
			t.Cleanup(service.Stop)
			ref := queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}
			target := queue.OpeningTarget{ChatID: 999}
			if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); err == nil {
				t.Fatal("injected failure hidden")
			}
			if operation == "enable" {
				service.Stop()
				service = queue.NewService(fixture.ctx, store, fixture.settings, messenger)
				t.Cleanup(service.Stop)
			}
			if err := service.AnnounceOpening(fixture.ctx, ref, target, "retry"); err != nil {
				t.Fatal(err)
			}
			enabled := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" })
			var sends int
			for _, e := range fixture.messenger.history() {
				if e.Kind == "opening-send" {
					sends++
				}
			}
			if sends != 1 {
				t.Fatalf("retry duplicated neutral notice: %d", sends)
			}
			notice, err := fixture.repository.GetOpeningNotice(fixture.ctx, 999, enabled.MessageID)
			if err != nil || notice.Closed {
				t.Fatalf("enabled unbound notice: %+v %v", notice, err)
			}
		})
	}
}

func TestScheduledOpeningRetryDoesNotDuplicateFirstNotice(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, _, _, _ := preparePending(t, fixture)
	schedule, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, failures: 1}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	if err := service.Notify(fixture.ctx, schedule, "five minutes"); err == nil {
		t.Fatal("enable failure hidden")
	}
	if err := service.Notify(fixture.ctx, schedule, "five minutes"); err != nil {
		t.Fatal(err)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" })
	if err := service.Notify(fixture.ctx, schedule, "one minute"); err != nil {
		t.Fatal(err)
	}
	var first, later int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			first++
		}
		if e.Kind == "notify" {
			later++
			if e.Text != "one minute" {
				t.Fatalf("retry duplicated initial notice: %+v", e)
			}
		}
	}
	if first != 1 || later != 1 {
		t.Fatalf("notice counts first=%d later=%d", first, later)
	}
}

func TestOpenedNoticeButtonIsRemovedAfterRestart(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id := fixture.addSchedule(t, -100, 7)
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(2 * time.Second)
	if err := fixture.service.PrepareScheduled(fixture.ctx, id, opensAt, opensAt.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
		t.Fatal(err)
	}
	notice := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	fixture.service.Stop()
	time.Sleep(max(0, time.Until(opensAt)) + 10*time.Millisecond)
	restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, fixture.messenger)
	t.Cleanup(restarted.Stop)
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-1" && e.MessageID == notice.MessageID })
}

func TestOpeningCancellationReconcilesUncertainCommit(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(map[bool]string{false: "rollback", true: "commit"}[applied], func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			id, opensAt, _, _ := preparePending(t, fixture)
			if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
				t.Fatal(err)
			}
			notice := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
			fixture.service.Stop()
			store := &openingCancelFaultStore{observedStore: fixture.observed, applied: applied}
			service := queue.NewService(fixture.ctx, store, fixture.settings, fixture.messenger)
			service.SetAuthorizer(testPermissions(func(id int64, _ access.Permission) (bool, error) { return id == 999, nil }))
			t.Cleanup(service.Stop)
			err := service.CancelOpening(fixture.ctx, 999, 999, notice.MessageID)
			if applied && err != nil {
				t.Fatalf("committed cancellation rejected: %v", err)
			}
			if !applied && err == nil {
				t.Fatal("rolled back cancellation accepted")
			}
			current, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
			if err != nil || (current.ActiveOpensAt == nil) != applied {
				t.Fatalf("uncertain outcome changed current run: %+v %v", current, err)
			}
			if applied {
				fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-2" && e.MessageID == notice.MessageID })
			}
		})
	}
}

func TestUncertainOpeningSendIsNotRepeatedAfterRestart(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, unknownSend: true}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	ref := queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}
	target := queue.OpeningTarget{ChatID: 999}
	if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); err == nil {
		t.Fatal("uncertain send outcome hidden")
	}
	service.Stop()
	restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, fixture.messenger)
	t.Cleanup(restarted.Stop)
	if err := restarted.AnnounceOpening(fixture.ctx, ref, target, "retry"); err != nil {
		t.Fatal(err)
	}
	due, err := fixture.repository.ListOpeningNoticeUpdates(fixture.ctx, id, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, notice := range due {
		if notice.MessageID == 0 {
			t.Fatal("claimed unknown send entered automatic retry")
		}
	}
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
		if e.Kind == "opening-edit-0" {
			t.Fatal("unknown unbound message received cancel button")
		}
	}
	if sends != 1 {
		t.Fatalf("uncertain send duplicated after restart: %d", sends)
	}
}

func TestSlowOpeningNoticeDoesNotBlockOtherQueueCancellation(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	first, opensAt, _, _ := preparePending(t, fixture)
	if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: first, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
		t.Fatal(err)
	}
	notice := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	second := fixture.addSchedule(t, -200, 8)
	if err := fixture.service.PrepareScheduled(fixture.ctx, second, opensAt, opensAt.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, blockedID: second, started: make(chan struct{}), release: make(chan struct{})}
	defer messenger.unblock()
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	service.SetAuthorizer(testPermissions(func(id int64, p access.Permission) (bool, error) {
		return id == 999 && p == access.CancelQueueOpening, nil
	}))
	t.Cleanup(service.Stop)
	sent := make(chan error, 1)
	go func() {
		sent <- service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: second, ChatID: -200, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 888}, "soon")
	}()
	awaitChannel(t, messenger.started, "slow independent notice")
	ctx, cancel := context.WithTimeout(fixture.ctx, time.Second)
	defer cancel()
	if err := service.CancelOpening(ctx, 999, 999, notice.MessageID); err != nil {
		t.Fatalf("unrelated HTTP blocked cancellation: %v", err)
	}
	current, err := fixture.repository.GetScheduleEntry(fixture.ctx, first)
	if err != nil || current.ActiveOpensAt != nil {
		t.Fatalf("cancellation not committed: %+v %v", current, err)
	}
	messenger.unblock()
	if err := awaitChannel(t, sent, "independent send completion"); err != nil {
		t.Fatal(err)
	}
}

func TestTemporaryOpeningCancellationSurvivesServiceRestartAndCleanupFailure(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
	closesAt := opensAt.Add(time.Hour)
	id, err := fixture.repository.AddTemporarySchedule(fixture.ctx, db.Schedule{ChatID: -100, ThreadID: 7, StartTime: opensAt, EndTime: closesAt, ActiveOpensAt: &opensAt, ActiveClosesAt: &closesAt, ActiveCapacity: 10, ActiveColumns: 3})
	if err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	service.SetAuthorizer(testPermissions(func(id int64, _ access.Permission) (bool, error) { return id == 999, nil }))
	t.Cleanup(service.Stop)
	if err := service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
		t.Fatal(err)
	}
	notice := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	service.Stop()
	restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	restarted.SetAuthorizer(testPermissions(func(id int64, _ access.Permission) (bool, error) { return id == 999, nil }))
	t.Cleanup(restarted.Stop)
	messenger.mu.Lock()
	messenger.failures = 1
	messenger.mu.Unlock()
	if err := restarted.CancelOpening(fixture.ctx, 999, 999, notice.MessageID); err != nil {
		t.Fatalf("cleanup failure rejected cancellation: %v", err)
	}
	if _, err := fixture.repository.GetScheduleEntry(fixture.ctx, id); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("temporary schedule retained: %v", err)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-2" })
}

type openingBindStore struct {
	*observedStore
	mu       sync.Mutex
	failures int
}

func (s *openingBindStore) BindOpeningNotice(ctx context.Context, id int64, messageID int) error {
	s.mu.Lock()
	fail := s.failures > 0
	if fail {
		s.failures--
	}
	s.mu.Unlock()
	if fail {
		return errors.New("test lost binding response")
	}
	return s.DBRepository.BindOpeningNotice(ctx, id, messageID)
}

type openingFaultMessenger struct {
	queue.Messenger
	mu             sync.Mutex
	failures       int
	unknownSend    bool
	sendRejections int
	rejectAfter    time.Duration
	rejection      error
	blockedID      int
	started        chan struct{}
	release        chan struct{}
	once           sync.Once
}

func (m *openingFaultMessenger) unblock() {
	if m.release != nil {
		m.once.Do(func() { close(m.release) })
	}
}

func (m *openingFaultMessenger) SendOpeningNotice(ctx context.Context, s db.Schedule, target queue.OpeningTarget, text string) (int, error) {
	m.mu.Lock()
	reject := m.sendRejections > 0
	if reject {
		m.sendRejections--
	}
	m.mu.Unlock()
	if reject {
		if m.rejection != nil {
			return 0, m.rejection
		}
		return 0, &testRateLimit{after: m.rejectAfter}
	}
	if s.ID == m.blockedID {
		close(m.started)
		select {
		case <-m.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	id, err := m.Messenger.SendOpeningNotice(ctx, s, target, text)
	if err == nil && m.unknownSend {
		return 0, errors.New("test lost successful send response")
	}
	return id, err
}

func (m *openingFaultMessenger) EditOpeningNotice(ctx context.Context, n db.OpeningNotice, status queue.OpeningNoticeStatus) error {
	m.mu.Lock()
	fail := m.failures > 0
	if fail {
		m.failures--
	}
	m.mu.Unlock()
	if fail {
		return errors.New("test notice edit unavailable")
	}
	return m.Messenger.EditOpeningNotice(ctx, n, status)
}

type openingCancelFaultStore struct {
	*observedStore
	applied bool
}

func (s *openingCancelFaultStore) CancelQueueOpening(ctx context.Context, chatID int64, messageID int) (db.Schedule, error) {
	if s.applied {
		if _, err := s.DBRepository.CancelQueueOpening(ctx, chatID, messageID); err != nil {
			return db.Schedule{}, err
		}
	}
	return db.Schedule{}, errors.New("test lost cancellation response")
}

func TestOpeningCleanupPaginatesPastPersistentFailures(t *testing.T) {
	for _, sameQueue := range []bool{false, true} {
		name := "between groups"
		if sameQueue {
			name = "within one queue"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			poisonedID, opensAt, _, _ := preparePending(t, fixture)
			healthyID := poisonedID
			if !sameQueue {
				healthyID = fixture.addSchedule(t, -200, 8)
				if err := fixture.service.PrepareScheduled(fixture.ctx, healthyID, opensAt, opensAt.Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			fixture.service.Stop()
			for index := range 101 {
				id := poisonedID
				if index == 100 {
					id = healthyID
				}
				notice, created, err := fixture.repository.ReserveOpeningNotice(fixture.ctx, id, opensAt, int64(-1000-index), 0, "soon")
				if err != nil || !created {
					t.Fatalf("reserve source %d: created=%v err=%v", index, created, err)
				}
				if err := fixture.repository.BindOpeningNotice(fixture.ctx, notice.ID, 10000+index); err != nil {
					t.Fatal(err)
				}
			}
			if err := fixture.repository.FinishQueueRun(fixture.ctx, poisonedID); err != nil {
				t.Fatal(err)
			}
			if healthyID != poisonedID {
				if err := fixture.repository.FinishQueueRun(fixture.ctx, healthyID); err != nil {
					t.Fatal(err)
				}
			}
			messenger := &poisonedOpeningMessenger{Messenger: fixture.messenger, failed: make(chan struct{}, 1)}
			service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
			t.Cleanup(service.Stop)
			awaitChannel(t, messenger.failed, "persistent first-page cleanup failure")
			fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-2" && e.MessageID == 10100 })
			poisoned, err := fixture.repository.GetOpeningNotice(fixture.ctx, -1000, 10000)
			if err != nil || poisoned.AppliedStatus != -1 {
				t.Fatalf("poisoned source unexpectedly acknowledged: %+v %v", poisoned, err)
			}
		})
	}
}

type poisonedOpeningMessenger struct {
	queue.Messenger
	failed chan struct{}
}

func (m *poisonedOpeningMessenger) EditOpeningNotice(ctx context.Context, n db.OpeningNotice, status queue.OpeningNoticeStatus) error {
	if n.MessageID < 10100 {
		select {
		case m.failed <- struct{}{}:
		default:
		}
		return errors.New("test persistent HTTP 403")
	}
	return m.Messenger.EditOpeningNotice(ctx, n, status)
}

func TestStaleOpeningCancellationPreservesNewRunCallbackDeduplication(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
		t.Fatal(err)
	}
	old := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	if err := fixture.service.CancelOpening(fixture.ctx, 999, 999, old.MessageID); err != nil {
		t.Fatal(err)
	}
	nextOpensAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	nextClosesAt := nextOpensAt.Add(time.Hour)
	if err := fixture.service.Prepare(fixture.ctx, id, nextOpensAt, nextClosesAt); err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.Refresh(fixture.ctx, id); err != nil {
		t.Fatal(err)
	}
	next, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
	if err != nil || next.QueueMesID == nil {
		t.Fatalf("next run missing: %+v %v", next, err)
	}
	ref := queue.Reference{ScheduleID: id, ChatID: -100, MessageID: *next.QueueMesID}
	fixture.join(t, ref, 101, 1)
	if completed, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "X"); err != nil || !completed {
		t.Fatalf("first callback: %v %v", completed, err)
	}
	if err := fixture.service.CancelOpening(fixture.ctx, 999, 999, old.MessageID); !errors.Is(err, queue.ErrStale) {
		t.Fatalf("old source accepted: %v", err)
	}
	if completed, err := fixture.service.Complete(fixture.ctx, ref, participant(101), 0, 0, nil, "X"); err != nil || !completed {
		t.Fatalf("stale cancel cleared new callback dedup: %v %v", completed, err)
	}
	current, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
	if err != nil || current.ActiveOpensAt == nil || !current.ActiveOpensAt.Equal(nextOpensAt) || current.QueueMesID == nil || *current.QueueMesID != ref.MessageID {
		t.Fatalf("stale source changed next run: %+v %v", current, err)
	}
	entries := fixture.entries(t, id)
	if len(entries) != 1 || !entries[0].Completed {
		t.Fatalf("new participant changed: %+v", entries)
	}
}

func TestLocalCooldownDoesNotClaimUnsentOpeningNotice(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	messenger := &limitedMessenger{Messenger: fixture.messenger, target: id, after: 200 * time.Millisecond, failed: make(chan time.Time, 1)}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	var limited queue.RetryAfterError
	if err := service.Refresh(fixture.ctx, id); !errors.As(err, &limited) {
		t.Fatalf("expected injected cooldown: %v", err)
	}
	ref := queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}
	target := queue.OpeningTarget{ChatID: -100, ThreadID: 7}
	if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); !errors.As(err, &limited) {
		t.Fatalf("expected local cooldown: %v", err)
	}
	time.Sleep(messenger.after + 10*time.Millisecond)
	if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); err != nil {
		t.Fatal(err)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" })
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("unsent notice lost or duplicated after cooldown: %d", sends)
	}
}

func TestRemoteRateLimitReleasesUndeliveredOpeningNoticeClaim(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, sendRejections: 1, rejectAfter: 200 * time.Millisecond}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	ref := queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}
	target := queue.OpeningTarget{ChatID: 999}
	var limited queue.RetryAfterError
	if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); !errors.As(err, &limited) {
		t.Fatalf("remote rate rejection lost: %v", err)
	}
	for _, event := range fixture.messenger.history() {
		if event.Kind == "opening-send" {
			t.Fatal("rate rejection delivered a message")
		}
	}
	time.Sleep(messenger.rejectAfter + 10*time.Millisecond)
	if err := service.AnnounceOpening(fixture.ctx, ref, target, "soon"); err != nil {
		t.Fatal(err)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" })
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("known rejection lost or duplicated notice: %d", sends)
	}
}

func TestManualDMOpeningNoticeRetriesRemoteRateLimitWithoutCaller(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, sendRejections: 1, rejectAfter: 200 * time.Millisecond}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	err := service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "manual DM receipt")
	var limited queue.RetryAfterError
	if !errors.As(err, &limited) {
		t.Fatalf("remote rate rejection lost: %v", err)
	}
	delivered := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	if delivered.ChatID != 999 || delivered.Text != "manual DM receipt" {
		t.Fatalf("retry lost source or text: %+v", delivered)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" && e.MessageID == delivered.MessageID })
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("background retry duplicated manual receipt: %d", sends)
	}
}

func TestUnclaimedOpeningNoticeIsSentAfterRestart(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	if _, created, err := fixture.repository.ReserveOpeningNotice(fixture.ctx, id, opensAt, 999, 0, "saved before send"); err != nil || !created {
		t.Fatalf("reserve: %v %v", created, err)
	}
	restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, fixture.messenger)
	t.Cleanup(restarted.Stop)
	delivered := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	if delivered.ChatID != 999 || delivered.Text != "saved before send" {
		t.Fatalf("restart lost receipt: %+v", delivered)
	}
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" && e.MessageID == delivered.MessageID })
}

func TestUnclaimedClosedOrExpiredOpeningNoticeIsAcknowledgedWithoutHTTP(t *testing.T) {
	for _, expired := range []bool{false, true} {
		name := "cancelled"
		if expired {
			name = "expired"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			fixture.service.Stop()
			id := fixture.addSchedule(t, -100, 7)
			opensAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
			if expired {
				opensAt = time.Now().UTC().Truncate(time.Microsecond).Add(200 * time.Millisecond)
			}
			if _, err := fixture.repository.BeginScheduledQueueRun(fixture.ctx, id, opensAt, opensAt.Add(time.Hour), 10, 3); err != nil {
				t.Fatal(err)
			}
			if _, created, err := fixture.repository.ReserveOpeningNotice(fixture.ctx, id, opensAt, 999, 0, "soon"); err != nil || !created {
				t.Fatalf("reserve: %v %v", created, err)
			}
			want := 2
			if expired {
				time.Sleep(max(0, time.Until(opensAt)) + 10*time.Millisecond)
				want = 1
			} else if err := fixture.repository.FinishQueueRun(fixture.ctx, id); err != nil {
				t.Fatal(err)
			}
			restarted := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, fixture.messenger)
			t.Cleanup(restarted.Stop)
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			for {
				notice, err := fixture.repository.GetOpeningNotice(fixture.ctx, 999, 0)
				if err != nil {
					t.Fatal(err)
				}
				if notice.AppliedStatus == want {
					break
				}
				select {
				case <-ticker.C:
				case <-deadline.C:
					t.Fatal("unclaimed inactive notice was not acknowledged")
				}
			}
			for _, event := range fixture.messenger.history() {
				if event.Kind == "opening-send" || event.Kind == "opening-edit-0" || event.Kind == "opening-edit-1" || event.Kind == "opening-edit-2" {
					t.Fatalf("inactive unbound notice made HTTP call: %+v", event)
				}
			}
		})
	}
}

func TestOpeningClaimFailureBeforeHTTPRecoversWithoutDuplicateSend(t *testing.T) {
	for _, applied := range []bool{false, true} {
		name := "rollback"
		if applied {
			name = "committed with lost response"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newServiceFixture(t)
			id, opensAt, _, _ := preparePending(t, fixture)
			fixture.service.Stop()
			store := &openingPersistenceFaultStore{observedStore: fixture.observed, claimFailure: true, claimApplied: applied, blockRelease: true}
			service := queue.NewService(fixture.ctx, store, fixture.settings, fixture.messenger)
			t.Cleanup(service.Stop)
			err := service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon")
			if !errors.Is(err, errLostWriteResponse) {
				t.Fatalf("claim outcome hidden: %v", err)
			}
			for _, e := range fixture.messenger.history() {
				if e.Kind == "opening-send" {
					t.Fatal("claim error reached HTTP send")
				}
			}
			if applied {
				due, err := fixture.repository.ListOpeningNoticeUpdates(fixture.ctx, id, 0, 100)
				if err != nil || len(due) != 0 {
					t.Fatalf("failed release unexpectedly reset committed claim: %+v %v", due, err)
				}
			}
			store.mu.Lock()
			store.blockRelease = false
			store.mu.Unlock()
			delivered := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
			fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" && e.MessageID == delivered.MessageID })
			var sends int
			for _, e := range fixture.messenger.history() {
				if e.Kind == "opening-send" {
					sends++
				}
			}
			if sends != 1 {
				t.Fatalf("claim recovery duplicated notice: %d", sends)
			}
			store.mu.Lock()
			releaseCalls := store.releaseCalls
			store.mu.Unlock()
			if applied && releaseCalls < 2 {
				t.Fatalf("pending claim compensation was not retried: %d", releaseCalls)
			}
		})
	}
}

func TestKnownRejectedOpeningSendRetriesFailedReleaseAfterDBRecovery(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	store := &openingPersistenceFaultStore{observedStore: fixture.observed, blockRelease: true}
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, sendRejections: 1, rejectAfter: 200 * time.Millisecond}
	service := queue.NewService(fixture.ctx, store, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	var limited queue.RetryAfterError
	if err := service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); !errors.As(err, &limited) {
		t.Fatalf("known rejection hidden: %v", err)
	}
	due, err := fixture.repository.ListOpeningNoticeUpdates(fixture.ctx, id, 0, 100)
	if err != nil || len(due) != 0 {
		t.Fatalf("failed release changed claimed receipt: %+v %v", due, err)
	}
	store.mu.Lock()
	store.blockRelease = false
	store.mu.Unlock()
	delivered := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" && e.MessageID == delivered.MessageID })
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("failed-release recovery duplicated notice: %d", sends)
	}
}

func TestExplicitOpeningAPIRejectionIsRetried(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	fixture.service.Stop()
	cause := errors.New("test API 403 Forbidden")
	messenger := &openingFaultMessenger{Messenger: fixture.messenger, sendRejections: 1, rejection: &queue.OpeningSendRejectedError{Err: cause}}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	var rejected *queue.OpeningSendRejectedError
	err := service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon")
	if !errors.As(err, &rejected) || !errors.Is(err, cause) {
		t.Fatalf("explicit rejection cause lost: %v", err)
	}
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			t.Fatal("API rejection delivered a message")
		}
	}
	delivered := fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-send" })
	fixture.messenger.await(t, func(e delivery) bool { return e.Kind == "opening-edit-0" && e.MessageID == delivered.MessageID })
	var sends int
	for _, e := range fixture.messenger.history() {
		if e.Kind == "opening-send" {
			sends++
		}
	}
	if sends != 1 {
		t.Fatalf("explicit rejection recovery duplicated notice: %d", sends)
	}
}

func TestDMOpeningCleanupCooldownDoesNotDelayGroupParticipantRender(t *testing.T) {
	t.Parallel()
	fixture := newServiceFixture(t)
	id, opensAt, _, _ := preparePending(t, fixture)
	if err := fixture.service.AnnounceOpening(fixture.ctx, queue.RunReference{ScheduleID: id, ChatID: -100, OpensAt: opensAt}, queue.OpeningTarget{ChatID: 999}, "soon"); err != nil {
		t.Fatal(err)
	}
	fixture.service.Stop()
	if err := fixture.repository.FinishQueueRun(fixture.ctx, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := fixture.repository.BeginQueueRun(fixture.ctx, id, now.Add(-time.Minute), now.Add(time.Hour), 10, 3); err != nil {
		t.Fatal(err)
	}
	messenger := &dmOpeningCleanupRateMessenger{Messenger: fixture.messenger, failed: make(chan struct{}, 1)}
	service := queue.NewService(fixture.ctx, fixture.observed, fixture.settings, messenger)
	t.Cleanup(service.Stop)
	if err := service.Refresh(fixture.ctx, id); err != nil {
		t.Fatal(err)
	}
	awaitChannel(t, messenger.failed, "DM cleanup rate rejection")
	current, err := fixture.repository.GetScheduleEntry(fixture.ctx, id)
	if err != nil || current.QueueMesID == nil {
		t.Fatalf("open group message missing: %+v %v", current, err)
	}
	ref := queue.Reference{ScheduleID: id, ChatID: -100, MessageID: *current.QueueMesID}
	if _, err := service.Join(fixture.ctx, ref, participant(101), 1); err != nil {
		t.Fatal(err)
	}
	fixture.messenger.await(t, func(e delivery) bool {
		return e.Kind == "edit" && e.MessageID == ref.MessageID && len(e.Snapshot.Entries) == 1 && e.Snapshot.Entries[0].UserID == 101
	})
	time.Sleep(1100 * time.Millisecond)
	messenger.mu.Lock()
	attempts := messenger.attempts
	messenger.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("DM cleanup retried during its 60s cooldown: %d", attempts)
	}
}

type openingPersistenceFaultStore struct {
	*observedStore
	mu           sync.Mutex
	claimFailure bool
	claimApplied bool
	blockRelease bool
	releaseCalls int
}

func (s *openingPersistenceFaultStore) ClaimOpeningNotice(ctx context.Context, id int64) (bool, error) {
	s.mu.Lock()
	fail := s.claimFailure
	applied := s.claimApplied
	s.claimFailure = false
	s.mu.Unlock()
	if !fail {
		return s.DBRepository.ClaimOpeningNotice(ctx, id)
	}
	if applied {
		claimed, err := s.DBRepository.ClaimOpeningNotice(ctx, id)
		if err != nil {
			return claimed, err
		}
	}
	return true, errLostWriteResponse
}

func (s *openingPersistenceFaultStore) ReleaseOpeningNoticeClaim(ctx context.Context, id int64) error {
	s.mu.Lock()
	s.releaseCalls++
	blocked := s.blockRelease
	s.mu.Unlock()
	if blocked {
		return errReadbackUnavailable
	}
	return s.DBRepository.ReleaseOpeningNoticeClaim(ctx, id)
}

type dmOpeningCleanupRateMessenger struct {
	queue.Messenger
	mu       sync.Mutex
	attempts int
	failed   chan struct{}
}

func (m *dmOpeningCleanupRateMessenger) EditOpeningNotice(ctx context.Context, notice db.OpeningNotice, status queue.OpeningNoticeStatus) error {
	if notice.ChatID != 999 || status != queue.OpeningCancelled {
		return m.Messenger.EditOpeningNotice(ctx, notice, status)
	}
	m.mu.Lock()
	m.attempts++
	first := m.attempts == 1
	m.mu.Unlock()
	if first {
		m.failed <- struct{}{}
		return &testRateLimit{after: time.Minute}
	}
	return m.Messenger.EditOpeningNotice(ctx, notice, status)
}
