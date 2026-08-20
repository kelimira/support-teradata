package capture

import "strings"

// parseFields reads a run of "name[type]:value" pairs.
//
// Written as a scanner rather than a regular expression, because two properties
// of the real format defeat the obvious pattern and both appear in ordinary
// data: a value may contain a colon ('bob: with colon') and a value may contain
// an escaped quote ('has ”quote”'). The prototype used a regex here and
// mis-parsed both.
//
// Three states are kept distinct, matching the evidence contract: an absent
// column means not captured, a nil value means SQL NULL, and anything else is
// the text rendering.
func parseFields(s string) map[string]*string {
	out := map[string]*string{}
	i, n := 0, len(s)

	for i < n {
		for i < n && s[i] == ' ' {
			i++
		}
		if i >= n {
			break
		}

		// name[type]
		open := strings.IndexByte(s[i:], '[')
		if open < 0 {
			break
		}
		name := s[i : i+open]
		i += open + 1

		closeIdx := strings.IndexByte(s[i:], ']')
		if closeIdx < 0 {
			break
		}
		i += closeIdx + 1

		if i >= n || s[i] != ':' {
			break
		}
		i++

		value, next := readValue(s, i)
		i = next
		if name == "" {
			continue
		}
		out[name] = value
	}
	return out
}

// readValue reads one value starting at i, returning it and the next position.
//
// A quoted value runs to its closing quote, with a doubled quote meaning a
// literal one. A bare value runs to the next space. The bare token "null" is
// SQL NULL; the quoted token "'null'" is the four-character string, and keeping
// those apart is the whole reason this is not a split on whitespace.
func readValue(s string, i int) (*string, int) {
	n := len(s)
	if i < n && s[i] == '\'' {
		i++
		var b strings.Builder
		for i < n {
			if s[i] == '\'' {
				if i+1 < n && s[i+1] == '\'' {
					b.WriteByte('\'')
					i += 2
					continue
				}
				i++
				break
			}
			b.WriteByte(s[i])
			i++
		}
		v := b.String()
		return &v, i
	}

	start := i
	for i < n && s[i] != ' ' {
		i++
	}
	token := s[start:i]
	if token == "null" {
		return nil, i
	}
	v := token
	return &v, i
}
