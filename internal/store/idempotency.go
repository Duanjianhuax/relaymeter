package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// IdemOutcome is the result of claiming an idempotency key.
type IdemOutcome int

const (
	// IdemClaimed: this caller now owns the key and must execute the request.
	IdemClaimed IdemOutcome = iota
	// IdemRunning: another in-flight request owns the key; reject with 409.
	IdemRunning
	// IdemReplay: a prior request finished; return its stored response verbatim.
	IdemReplay
)

// IdemResult carries the claim outcome and, for a replay, the stored response.
type IdemResult struct {
	Outcome     IdemOutcome
	Body        []byte
	HTTPStatus  int
	ContentType string
}

// ClaimIdempotency tries to take ownership of key for a non-stream request.
//
// Mutual exclusion comes from the PRIMARY KEY on request_id — NOT from the
// single-writer connection (SetMaxOpenConns(1)); a future read-pool split must
// not silently break this. A conflicting insert means the row already exists:
//   - state='done'               -> replay the stored response.
//   - state='running', fresh     -> 409, still in flight.
//   - state='running', stale     -> reclaim it (the owner crashed); a
//     conditional UPDATE guarded by the old created_at makes the reclaim a race
//     the loser simply treats as still-running.
func (s *Store) ClaimIdempotency(ctx context.Context, key string, now time.Time, staleAfter time.Duration) (IdemResult, error) {
	for attempt := 0; attempt < 2; attempt++ {
		_, insErr := s.db.ExecContext(ctx,
			`INSERT INTO idempotency(request_id,state,created_at) VALUES(?, 'running', ?)`,
			key, now.Unix())
		if insErr == nil {
			return IdemResult{Outcome: IdemClaimed}, nil
		}

		var (
			state       string
			createdUnix int64
			body        []byte
			httpStatus  sql.NullInt64
			contentType sql.NullString
		)
		scanErr := s.db.QueryRowContext(ctx,
			`SELECT state,created_at,result_body,http_status,content_type FROM idempotency WHERE request_id=?`,
			key).Scan(&state, &createdUnix, &body, &httpStatus, &contentType)

		if errors.Is(scanErr, sql.ErrNoRows) {
			// The row vanished between the failed insert and this read (a concurrent
			// release). Retry the insert once.
			continue
		}
		if scanErr != nil {
			return IdemResult{}, fmt.Errorf("claim idempotency %q: %w", key, scanErr)
		}

		if state == "done" {
			return IdemResult{
				Outcome:     IdemReplay,
				Body:        body,
				HTTPStatus:  int(httpStatus.Int64),
				ContentType: contentType.String,
			}, nil
		}

		// state == running
		if now.Sub(time.Unix(createdUnix, 0)) <= staleAfter {
			return IdemResult{Outcome: IdemRunning}, nil
		}
		res, updErr := s.db.ExecContext(ctx,
			`UPDATE idempotency SET created_at=? WHERE request_id=? AND state='running' AND created_at=?`,
			now.Unix(), key, createdUnix)
		if updErr != nil {
			return IdemResult{}, fmt.Errorf("reclaim idempotency %q: %w", key, updErr)
		}
		if n, _ := res.RowsAffected(); n == 1 {
			return IdemResult{Outcome: IdemClaimed}, nil
		}
		// Lost the reclaim race: someone else owns it now.
		return IdemResult{Outcome: IdemRunning}, nil
	}
	// Both insert attempts raced with a release; treat as still running.
	return IdemResult{Outcome: IdemRunning}, nil
}

// MarkIdempotencyDone stores the finished response so a later replay returns it
// verbatim. body must already fit the caller's size cap.
func (s *Store) MarkIdempotencyDone(ctx context.Context, key string, body []byte, httpStatus int, contentType string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE idempotency SET state='done', result_body=?, http_status=?, content_type=? WHERE request_id=?`,
		body, httpStatus, contentType, key)
	return err
}

// ReleaseIdempotency drops a running claim so the next request can re-execute
// (used on quota rejection, a skipped-too-large response, or client cancel).
// It never deletes a done row: a completed result stays replayable.
func (s *Store) ReleaseIdempotency(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM idempotency WHERE request_id=? AND state='running'`, key)
	return err
}
