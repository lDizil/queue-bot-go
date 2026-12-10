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

type openingWrite struct {
	scheduleID   int
	messageID    int
	releaseClaim bool
}

type OpeningSendRejectedError struct{ Err error }

func (e *OpeningSendRejectedError) Error() string { return e.Err.Error() }
func (e *OpeningSendRejectedError) Unwrap() error { return e.Err }

type OpeningTarget struct {
	ChatID   int64
	ThreadID int
}

type OpeningNoticeStatus int

const (
	OpeningPending OpeningNoticeStatus = iota
	OpeningOpened
	OpeningCancelled
)

func (s *Service) AnnounceOpening(ctx context.Context, ref RunReference, target OpeningTarget, text string) error {
	return s.announceOpening(ctx, ref, target, text, false)
}

func (s *Service) announceOpening(ctx context.Context, ref RunReference, target OpeningTarget, text string, followup bool) (result error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	state := s.state(ref.ScheduleID)
	if err := s.startHTTP(ctx, state, false); err != nil {
		return err
	}
	defer func() { s.finishHTTP(state, ref.ScheduleID, result, false) }()
	state.mu.Lock()
	current, err := s.readSchedule(ctx, ref.ScheduleID, state)
	if err == nil && (state.closing || state.deleting || current.ChatID != ref.ChatID || current.ActiveOpensAt == nil || !current.ActiveOpensAt.Equal(ref.OpensAt)) {
		err = ErrStale
	}
	state.mu.Unlock()
	if err != nil {
		return err
	}
	notice, created, err := s.store.ReserveOpeningNotice(ctx, ref.ScheduleID, ref.OpensAt, target.ChatID, target.ThreadID, text)
	if err != nil {
		return err
	}
	if !created && notice.MessageID != 0 {
		if !followup || notice.Text == text {
			return nil
		}
		return s.callHTTP(ctx, target.ChatID, func() error { return s.messenger.NotifyQueue(ctx, current, text) })
	}
	return s.sendOpeningNotice(ctx, state, notice)
}

func (s *Service) sendOpeningNotice(ctx context.Context, state *queueState, notice db.OpeningNotice) error {
	s.openingMu.Lock()
	write, pending := s.openingWrites[notice.ID]
	s.openingMu.Unlock()
	if pending {
		if err := s.persistOpeningWrite(ctx, notice.ID, write); err != nil {
			return err
		}
	}
	state.mu.Lock()
	current, err := s.readSchedule(ctx, notice.ScheduleID, state)
	valid := err == nil && !state.closing && !state.deleting && current.ChatID == notice.QueueChatID &&
		current.ActiveOpensAt != nil && current.ActiveClosesAt != nil && current.ActiveOpensAt.Equal(notice.OpensAt)
	state.mu.Unlock()
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if !valid || notice.Closed || OpeningNoticeStatus(notice.Status) != OpeningPending {
		return s.store.CompleteUnsentOpeningNotice(ctx, notice.ID)
	}
	var (
		messageID int
		claimed   bool
	)
	if err := s.callHTTP(ctx, notice.ChatID, func() error {
		// The durable claim starts only when cooldown permits an actual send attempt.
		var err error
		claimed, err = s.store.ClaimOpeningNotice(ctx, notice.ID)
		if err != nil {
			if claimed {
				err = errors.Join(err, s.releaseOpeningClaim(ctx, notice))
			}
			return err
		}
		if !claimed {
			return nil
		}
		target := OpeningTarget{ChatID: notice.ChatID, ThreadID: notice.ThreadID}
		messageID, err = s.messenger.SendOpeningNotice(ctx, current, target, notice.Text)
		var limited RetryAfterError
		var rejected *OpeningSendRejectedError
		if errors.As(err, &limited) || errors.As(err, &rejected) {
			return errors.Join(err, s.releaseOpeningClaim(ctx, notice))
		}
		return err
	}); err != nil {
		return err
	}
	if !claimed {
		return s.store.CompleteUnsentOpeningNotice(ctx, notice.ID)
	}
	write = openingWrite{scheduleID: notice.ScheduleID, messageID: messageID}
	s.openingMu.Lock()
	s.openingWrites[notice.ID] = write
	s.openingMu.Unlock()
	if err := s.persistOpeningWrite(ctx, notice.ID, write); err != nil {
		return err
	}
	notice.MessageID = messageID
	return s.updateOpeningNotice(ctx, notice)
}

func (s *Service) releaseOpeningClaim(ctx context.Context, notice db.OpeningNotice) error {
	write := openingWrite{scheduleID: notice.ScheduleID, releaseClaim: true}
	s.openingMu.Lock()
	s.openingWrites[notice.ID] = write
	s.openingMu.Unlock()
	return s.persistOpeningWrite(ctx, notice.ID, write)
}

func (s *Service) persistOpeningWrite(ctx context.Context, id int64, write openingWrite) error {
	var err error
	if write.releaseClaim {
		err = s.store.ReleaseOpeningNoticeClaim(ctx, id)
	} else {
		err = s.store.BindOpeningNotice(ctx, id, write.messageID)
	}
	if err != nil {
		return err
	}
	s.openingMu.Lock()
	if s.openingWrites[id] == write {
		delete(s.openingWrites, id)
	}
	s.openingMu.Unlock()
	return nil
}

func (s *Service) CancelOpening(ctx context.Context, actorID, sourceChatID int64, sourceMessageID int) (result error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	notice, err := s.store.GetOpeningNotice(ctx, sourceChatID, sourceMessageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	state := s.state(notice.ScheduleID)
	if err := s.startHTTP(ctx, state, false); err != nil {
		return err
	}
	defer func() { s.finishHTTP(state, notice.ScheduleID, result, false) }()
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := s.authorize(ctx, actorID, access.CancelQueueOpening); err != nil {
		return err
	}
	notice, err = s.store.GetOpeningNotice(ctx, sourceChatID, sourceMessageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	if notice.Closed {
		return ErrStale
	}
	current, err := s.readSchedule(ctx, notice.ScheduleID, state)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	if current.ChatID != notice.QueueChatID || current.ActiveOpensAt == nil || current.ActiveClosesAt == nil || !current.ActiveOpensAt.Equal(notice.OpensAt) {
		return ErrStale
	}
	_, err = s.store.CancelQueueOpening(ctx, sourceChatID, sourceMessageID)
	reset := err == nil
	if errors.Is(err, db.ErrQueueStateChanged) || errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if errors.Is(err, db.ErrQueueStartMissed) || errors.Is(err, db.ErrQueueRunCancelled) {
		return err
	}
	if err != nil {
		state.uncertain = true
		current, syncErr := s.readSchedule(ctx, notice.ScheduleID, state)
		if syncErr == nil || errors.Is(syncErr, pgx.ErrNoRows) {
			cancelled, checkErr := s.store.IsQueueRunCancelled(ctx, notice.ScheduleID, notice.OpensAt)
			if checkErr == nil && cancelled {
				err = nil
				reset = errors.Is(syncErr, pgx.ErrNoRows) || current.ActiveOpensAt == nil
			}
		}
	}
	if err != nil {
		return err
	}
	if reset {
		state.publish = false
		clear(state.seen)
	}
	s.scheduleUpdate(state, notice.ScheduleID, 0)
	return nil
}

func (s *Service) openingWorker() {
	defer s.wg.Done()
	var cursor int64
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		notices, err := s.nextOpeningNotices(ctx, 0, cursor)
		finalIDs, finalErr := s.store.ListFinalSnapshotSchedules(ctx)
		if len(notices) > 0 {
			cursor = notices[len(notices)-1].ID
		} else if err == nil {
			cursor = 0
		}
		cancel()
		if err != nil && s.ctx.Err() == nil {
			log.Printf("[queue] list opening cleanup: %v", err)
		}
		ids := make(map[int]bool)
		if finalErr != nil && s.ctx.Err() == nil {
			log.Printf("[queue] list final snapshots: %v", finalErr)
		}
		for _, id := range finalIDs {
			ids[id] = true
		}
		for _, notice := range notices {
			if s.openingNoticeReady(notice) {
				ids[notice.ScheduleID] = true
			}
		}
		s.openingMu.Lock()
		for _, write := range s.openingWrites {
			ids[write.scheduleID] = true
		}
		s.openingMu.Unlock()
		for id := range ids {
			state := s.state(id)
			state.mu.Lock()
			s.scheduleUpdate(state, id, 0)
			state.mu.Unlock()
		}
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) cleanupOpeningNotices(ctx context.Context, id int) error {
	s.openingMu.Lock()
	writes := make(map[int64]openingWrite)
	for noticeID, write := range s.openingWrites {
		if write.scheduleID == id {
			writes[noticeID] = write
		}
	}
	s.openingMu.Unlock()
	var errs []error
	for noticeID, write := range writes {
		if err := s.persistOpeningWrite(ctx, noticeID, write); err != nil {
			errs = append(errs, err)
		}
	}
	state := s.state(id)
	state.mu.Lock()
	cursor := state.openingCursor
	state.mu.Unlock()
	notices, err := s.nextOpeningNotices(ctx, id, cursor)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	for _, notice := range notices {
		if s.openingNoticeReady(notice) {
			var err error
			if notice.MessageID == 0 {
				err = s.sendOpeningNotice(ctx, state, notice)
			} else {
				err = s.updateOpeningNotice(ctx, notice)
			}
			if err != nil {
				errs = append(errs, err)
			}
		}
		state.mu.Lock()
		state.openingCursor = notice.ID
		state.mu.Unlock()
		if ctx.Err() != nil {
			break
		}
	}
	return errors.Join(errs...)
}

func (s *Service) openingNoticeReady(notice db.OpeningNotice) bool {
	if notice.MessageID == 0 && (notice.Closed || OpeningNoticeStatus(notice.Status) != OpeningPending) {
		return true
	}
	return s.cooldownRemaining(notice.ChatID) == 0
}

func (s *Service) nextOpeningNotices(ctx context.Context, id int, cursor int64) ([]db.OpeningNotice, error) {
	notices, err := s.store.ListOpeningNoticeUpdates(ctx, id, cursor, 100)
	if err != nil || len(notices) > 0 || cursor == 0 {
		return notices, err
	}
	return s.store.ListOpeningNoticeUpdates(ctx, id, 0, 100)
}

func (s *Service) updateOpeningNotice(ctx context.Context, notice db.OpeningNotice) error {
	err := s.callHTTP(ctx, notice.ChatID, func() error {
		current, err := s.store.GetOpeningNotice(ctx, notice.ChatID, notice.MessageID)
		if err != nil {
			return err
		}
		notice = current
		if notice.IsQueuePreview {
			return s.messenger.EditQueue(ctx, Snapshot{Schedule: db.Schedule{ID: notice.ScheduleID, ChatID: notice.QueueChatID, ThreadID: notice.ThreadID, Title: notice.Title, ActiveOpensAt: &notice.OpensAt}, Status: u.QueueClosed}, notice.MessageID)
		}
		return s.messenger.EditOpeningNotice(ctx, notice, OpeningNoticeStatus(notice.Status))
	})
	if err != nil && !errors.Is(err, ErrMessageMissing) {
		return err
	}
	return s.store.MarkOpeningNoticeApplied(ctx, notice.ID, notice.Status)
}
