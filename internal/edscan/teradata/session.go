package teradata

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

// Open starts a scan. Teradata offers no snapshot across tables, so the session
// says per_table and each table is read under its own ACCESS lock.
func (e *Engine) Open(context.Context, edscan.Work) (edscan.Session, error) {
	return &session{e: e}, nil
}

type session struct {
	e    *Engine
	open *reader
}

func (s *session) Consistency() string          { return "per_table" }
func (s *session) SnapshotAt() *time.Time       { return nil }
func (s *session) Finish(context.Context) error { return nil } // nothing to commit; Abort frees the reader
func (s *session) Abort() {
	if s.open != nil {
		s.open.close()
	}
}

// Now is the Teradata clock, in UTC.
func (s *session) Now(ctx context.Context) (t time.Time, err error) {
	defer protect(&err)
	var v string
	if err = s.e.one(ctx, &v, `SELECT CAST(CURRENT_TIMESTAMP(0) AT TIME ZONE INTERVAL '0:00' HOUR TO MINUTE AS VARCHAR(19))`); err != nil {
		return t, mapErr(err)
	}
	if t, err = time.Parse("2006-01-02 15:04:05", strings.TrimSpace(v)); err != nil {
		return t, errors.New("unexpected clock value from Teradata")
	}
	return t.UTC(), nil
}
