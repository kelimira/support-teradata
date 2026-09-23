package bus

import (
	"strconv"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// sourceDBType maps Quell's engine names onto the platform's.
//
// They disagree: Quell says "postgresql", the platform's enum value is
// "postgres". Checked against its serialised output, not its source.
func sourceDBType(t evidence.SourceType) string {
	switch t {
	case evidence.SourcePostgreSQL:
		return "postgres"
	case evidence.SourceMySQL:
		return "mysql"
	default:
		return string(t)
	}
}

func sourceType(dbType string) evidence.SourceType {
	switch dbType {
	case "postgres":
		return evidence.SourcePostgreSQL
	case "mysql":
		return evidence.SourceMySQL
	default:
		return evidence.SourceType(dbType)
	}
}

// Encode turns one committed transaction into the events that carry it.
//
// One event per change, in order, each tagged with its index and the last one
// marked. An empty transaction produces no events: there is nothing to send and
// nothing a consumer could do with it.
func Encode(env evidence.Envelope) []Event {
	if len(env.Changes) == 0 {
		return nil
	}

	txID, synthetic := env.TransactionRef, false
	if txID == "" {
		// Every event must name its transaction, and TransactionRef is
		// optional in the evidence model. The commit ordinal is unique per
		// transaction within a lineage, which is exactly what is needed for
		// grouping -- but it is NOT an xid, and the far end is told so rather
		// than left to hand a manufactured identifier to anything that joins
		// on real ones.
		txID, synthetic = strconv.FormatUint(env.Commit.Ordinal, 10), true
	}

	events := make([]Event, len(env.Changes))
	for i, c := range env.Changes {
		last := i == len(env.Changes)-1
		ev := Event{
			// Derived, not random: re-encoding the same transaction twice must
			// produce the same events, or a redelivery would look like new
			// evidence. The same rule the finding id follows.
			EventID:      env.SourceID + ":" + env.Lineage + ":" + txID + ":" + strconv.Itoa(i),
			SourceDBID:   env.SourceID,
			SourceDBType: sourceDBType(env.SourceType),
			TimestampUTC: env.CommitTime.String(),

			TransactionID: txID,
			Operation:     string(c.Operation),
			Actor: EventActor{
				// The platform's block: a string it can parse, carrying its
				// own sentinel when nothing was observed.
				Username:        deref(env.Actor.Username, unobserved),
				ClientIP:        env.Actor.ClientAddr,
				ApplicationName: env.Actor.Application,
			},
			// The attribution Quell will believe, with nil still meaning
			// not observed. Omitted entirely when there is nothing to say,
			// so an absent block and an observed-nothing block are the same
			// thing rather than two spellings of it.
			QuellActor: quellActor(env.Actor),
			Target: EventTarget{
				SchemaName: c.Schema,
				TableName:  c.Table,
			},
			RelationOID: c.RelationOID,
			Change: EventChange{
				RowCount: 1,
				Before:   c.Old,
				After:    c.New,
			},
			RawOffset: env.Commit.Raw,

			TxSeq:  i,
			TxLast: last,

			TransactionRefSynthetic: synthetic,
			BeginPosition:           env.Begin.Raw,
			BeginOrdinal:            env.Begin.Ordinal,

			CommitPosition: env.Commit.Raw,
			CommitOrdinal:  env.Commit.Ordinal,
			CommitTime:     env.CommitTime.String(),
			SchemaVersion:  env.SchemaVersion,
			Lineage:        env.Lineage,
			Key:            c.Key,
			KeyIsWholeRow:  c.KeyIsWholeRow,
			Warnings:       c.Warnings,
		}
		if last {
			// Carried once, on the event that closes the transaction, so a
			// consumer cannot double-count them.
			ev.TxWarnings = env.Warnings
		}
		events[i] = ev
	}
	return events
}

func deref(p *string, fallback string) string {
	if p == nil {
		return fallback
	}
	return *p
}

func quellActor(a evidence.Actor) *QuellActor {
	if !a.Known() {
		return nil
	}
	return &QuellActor{Username: a.Username, ClientAddr: a.ClientAddr, Application: a.Application}
}
