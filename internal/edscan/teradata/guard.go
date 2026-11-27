package teradata

import (
	"errors"
	"regexp"
	"strings"
)

const queryBand = `SET QUERY_BAND = 'application=elastio-ed-scan;' FOR SESSION`

var leading = regexp.MustCompile(`^(SELECT|LOCKING ROW FOR ACCESS( NOWAIT)? SELECT)\b`)

// guard accepts a single read statement. Quoted text is skipped, so a name that
// contains a semicolon is data, while a semicolon or a comment outside quotes is
// a second statement or a hidden one and is refused.
func guard(sql string) error {
	if sql == queryBand {
		return nil
	}
	var skeleton strings.Builder
	for i := 0; i < len(sql); i++ {
		switch ch := sql[i]; {
		case ch == '"' || ch == '\'':
			j := i + 1
			for ; j < len(sql); j++ {
				if sql[j] == ch {
					if j+1 < len(sql) && sql[j+1] == ch { // doubled quote
						j++
						continue
					}
					break
				}
			}
			if j >= len(sql) {
				return errors.New("statement refused: unterminated quote")
			}
			skeleton.WriteString("?")
			i = j
		case ch == ';':
			return errors.New("statement refused: more than one statement")
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-', ch == '/' && i+1 < len(sql) && sql[i+1] == '*':
			return errors.New("statement refused: comments are not allowed")
		case ch == 0:
			return errors.New("statement refused: NUL byte")
		default:
			skeleton.WriteByte(ch)
		}
	}
	s := strings.ToUpper(strings.Join(strings.Fields(skeleton.String()), " "))
	if !leading.MatchString(s) {
		return errors.New("statement refused: only read statements are allowed")
	}
	return nil
}

// quoteIdent quotes one identifier. A NUL or more than 128 characters is refused.
func quoteIdent(name string) (string, error) {
	if name == "" || strings.ContainsRune(name, 0) || len([]rune(name)) > 128 {
		return "", errors.New("identifier is outside bounded scan limits")
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`, nil
}
