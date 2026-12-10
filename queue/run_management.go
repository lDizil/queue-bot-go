package queue

import (
	"context"
	"errors"
	"log"
	"time"

	"queuebot/access"
	"queuebot/db"
	u "queuebot/utils"

	"github.com/jackc/pgx/v5"
)

func (s *Service) TopicQueues(ctx context.Context, chatID int64, threadID int) ([]Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	schedules, err := s.store.ListActiveSchedulesByTopic(ctx, chatID, threadID)
	if err != nil {
		return nil, err
	}
	var snapshots []Snapshot
	for _, candidate := range schedules {
		if candidate.ActiveOpensAt == nil {
			continue
		}
		state := s.state(candidate.ID)
		state.mu.Lock()
		snapshot, err := s.inspectAvailableRun(ctx, RunReference{ScheduleID: candidate.ID, ChatID: chatID, OpensAt: *candidate.ActiveOpensAt}, state)
		state.mu.Unlock()
		if errors.Is(err, ErrClosed) || errors.Is(err, ErrStale) {
			continue
		}
		if err != nil {
			return nil, err
		}
		currentThread := snapshot.Schedule.ThreadID
		if snapshot.Schedule.ActiveThreadID != nil {
			currentThread = *snapshot.Schedule.ActiveThreadID
		}
		if currentThread == threadID {
			snapshots = append(snapshots, snapshot)
		}
	}
	return snapshots, nil
}

func (s *Service) inspectAvailableRun(ctx context.Context, ref RunReference, state *queueState) (Snapshot, error) {
	if state.closing || state.deleting {
		return Snapshot{}, ErrClosed
	}
	schedule, err := s.readSchedule(ctx, ref.ScheduleID, state)
	if errors.Is(err, pgx.ErrNoRows) {
		return Snapshot{}, ErrClosed
	}
	if err != nil {
		return Snapshot{}, err
	}
	if schedule.ChatID != ref.ChatID || schedule.ActiveOpensAt == nil || !schedule.ActiveOpensAt.Equal(ref.OpensAt) {
		return Snapshot{}, ErrStale
	}
	if schedule.ActiveClosesAt == nil || !s.now().Before(*schedule.ActiveClosesAt) {
		return Snapshot{}, ErrClosed
	}
	return s.snapshot(ctx, schedule)
}

func (s *Service) RecoverRun(ctx context.Context, ref RunReference) (result error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	state := s.state(ref.ScheduleID)
	if err := s.startHTTP(ctx, state, true); err != nil {
		return err
	}
	defer func() { s.finishHTTP(state, ref.ScheduleID, result, true) }()
	state.mu.Lock()
	_, err := s.inspectAvailableRun(ctx, ref, state)
	if err == nil {
		state.publish = true
	}
	state.mu.Unlock()
	if err != nil {
		return err
	}
	return s.refresh(ctx, ref.ScheduleID, state)
}

func (s *Service) ReplaceRun(ctx context.Context, ref RunReference, actorID int64, requestID string, replacement db.Schedule) (created db.Schedule, result error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	state := s.state(ref.ScheduleID)
	if err := s.startHTTP(ctx, state, false); err != nil {
		return db.Schedule{}, err
	}
	defer func() { s.finishHTTP(state, ref.ScheduleID, result, false) }()
	state.mu.Lock()
	if err := s.authorize(ctx, actorID, access.CloseQueue); err != nil {
		state.mu.Unlock()
		return db.Schedule{}, err
	}
	if err := s.authorize(ctx, actorID, access.CreateOneShot); err != nil {
		state.mu.Unlock()
		return db.Schedule{}, err
	}
	if state.deleting {
		state.mu.Unlock()
		return db.Schedule{}, ErrClosed
	}
	if err := s.resolveBeforeRunOperation(ctx, state, ref.ScheduleID); err != nil {
		state.mu.Unlock()
		return db.Schedule{}, err
	}
	created, err := s.store.ReplaceQueueRun(ctx, ref, requestID, replacement)
	s.afterRunOperation(ctx, state, ref, err)
	state.mu.Unlock()
	if err != nil {
		return db.Schedule{}, err
	}
	s.finishSelectedRun(ctx, ref.ScheduleID, state)
	return created, nil
}

func (s *Service) CloseRun(ctx context.Context, ref RunReference, actorID int64, requestID string) (result error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	state := s.state(ref.ScheduleID)
	if err := s.startHTTP(ctx, state, false); err != nil {
		return err
	}
	defer func() { s.finishHTTP(state, ref.ScheduleID, result, false) }()
	state.mu.Lock()
	if err := s.authorize(ctx, actorID, access.CloseQueue); err != nil {
		state.mu.Unlock()
		return err
	}
	if state.deleting {
		state.mu.Unlock()
		return ErrClosed
	}
	if err := s.resolveBeforeRunOperation(ctx, state, ref.ScheduleID); err != nil {
		state.mu.Unlock()
		return err
	}
	err := s.store.CloseSelectedQueueRun(ctx, ref, requestID)
	s.afterRunOperation(ctx, state, ref, err)
	state.mu.Unlock()
	if err != nil {
		return err
	}
	s.finishSelectedRun(ctx, ref.ScheduleID, state)
	return nil
}

func (s *Service) resolveBeforeRunOperation(ctx context.Context, state *queueState, id int) error {
	if state.publication == nil && state.cancellation == nil {
		return nil
	}
	current, err := s.readSchedule(ctx, id, state)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	s.resolveWrites(state, current, errors.Is(err, pgx.ErrNoRows))
	return nil
}

func (s *Service) afterRunOperation(ctx context.Context, state *queueState, ref RunReference, err error) {
	state.uncertain = true
	if err == nil {
		current, readErr := s.readSchedule(ctx, ref.ScheduleID, state)
		if errors.Is(readErr, pgx.ErrNoRows) || (readErr == nil && (current.ActiveOpensAt == nil || current.ActiveOpensAt.Equal(ref.OpensAt))) {
			state.publish = false
			clear(state.seen)
		}
	}
	s.scheduleUpdate(state, ref.ScheduleID, 0)
}

func (s *Service) finishSelectedRun(ctx context.Context, id int, state *queueState) {
	if err := s.applyFinalSnapshots(ctx, id); err != nil {
		log.Printf("[queue] finalize selected schedule=%d: %v", id, err)
		state.mu.Lock()
		s.scheduleRetry(state, id, httpRetryDelay(err))
		state.mu.Unlock()
	}
}

func (s *Service) applyFinalSnapshots(ctx context.Context, id int) error {
	finals, err := s.store.ListFinalSnapshots(ctx, id)
	if err != nil {
		return err
	}
	state := s.state(id)
	for _, final := range finals {
		ref := RunReference{ScheduleID: final.Schedule.ID, ChatID: final.Schedule.ChatID, OpensAt: final.Schedule.ActiveOpensAt.UTC()}
		state.mu.Lock()
		knownID := state.finalPublications[ref]
		state.mu.Unlock()
		if knownID != 0 {
			if final.MessageID != knownID {
				if err := s.store.BindFinalSnapshotMessage(ctx, ref, knownID); err != nil {
					return err
				}
				final.MessageID = knownID
			}
			state.mu.Lock()
			delete(state.finalPublications, ref)
			state.mu.Unlock()
		}
		if final.MessageID > 0 {
			snapshot := Snapshot{Schedule: final.Schedule, Entries: final.Entries, Status: u.QueueClosed}
			err := s.callHTTP(ctx, final.Schedule.ChatID, func() error {
				return s.messenger.EditQueue(ctx, snapshot, final.MessageID)
			})
			if errors.Is(err, ErrMessageMissing) {
				if err := s.replaceFinalMessage(ctx, state, ref, snapshot); err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
		}
		if err := s.store.MarkFinalSnapshotApplied(ctx, ref); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) replaceFinalMessage(ctx context.Context, state *queueState, ref RunReference, snapshot Snapshot) error {
	var messageID int
	if err := s.callHTTP(ctx, ref.ChatID, func() error {
		var err error
		messageID, err = s.messenger.SendQueue(ctx, snapshot)
		return err
	}); err != nil {
		return err
	}
	state.mu.Lock()
	state.finalPublications[ref] = messageID
	state.mu.Unlock()
	if err := s.store.BindFinalSnapshotMessage(ctx, ref, messageID); err != nil {
		return err
	}
	state.mu.Lock()
	delete(state.finalPublications, ref)
	state.mu.Unlock()
	return nil
}
