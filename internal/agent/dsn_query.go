package agent

import (
	"net/url"
	"strings"
)

// libpq (and pgx since 5.11, which parses postgres:// URIs exactly like libpq)
// percent-decodes query values but reads "+" as a literal plus, never as a
// space. net/url's query helpers follow HTML forms instead ("+" is a space),
// so a round trip through url.Values corrupts both directions: a password
// "a+b" becomes "a b", and a value such as options=-c wal_sender_timeout=3s is
// written back as "-c+wal_sender_timeout=3s". These two helpers keep the
// libpq meaning when the agent rewrites a database URL.

// parseDSNQuery decodes the raw query of a postgres:// URL the way libpq does.
func parseDSNQuery(raw string) (url.Values, error) {
	q := url.Values{}
	for part := range strings.SplitSeq(raw, "&") {
		if part == "" {
			continue
		}
		k, v, _ := strings.Cut(part, "=")
		key, err := url.PathUnescape(k)
		if err != nil {
			return nil, err
		}
		value, err := url.PathUnescape(v)
		if err != nil {
			return nil, err
		}
		q[key] = append(q[key], value)
	}
	return q, nil
}

// encodeDSNQuery encodes a query for a postgres:// URL the way libpq reads it.
// Encode escapes a literal "+" as %2B, so every "+" it emits is a space and is
// rewritten as %20.
func encodeDSNQuery(q url.Values) string {
	return strings.ReplaceAll(q.Encode(), "+", "%20")
}
