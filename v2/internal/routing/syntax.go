// Package routing identifies commands and connection-scoped CQL clauses.
package routing

import "strings"

// DirectOnlyReason explains why a statement needs a direct connection, if any.
// Numeric versions and connection IDs are scoped to a table epoch and a
// server process, respectively. The wire statements cannot bind those
// numbers to the source that issued them.
func DirectOnlyReason(statement string) string {
	statement = strings.TrimLeft(statement, " \t")
	verb, rest := takeCQLWord(statement)
	switch {
	case strings.EqualFold(verb, "PROMOTE"):
		return "promotion requires a direct, single-address client"
	case strings.EqualFold(verb, "KILL"), strings.EqualFold(verb, "CANCEL"):
		return "numeric connection controls require a direct, single-address client"
	case strings.EqualFold(verb, "SET"), strings.EqualFold(verb, "DELETE"):
		if hasVersionGuard(rest) {
			return "IF VERSION requires a direct, single-address client"
		}
	}
	return ""
}

func hasVersionGuard(statement string) bool {
	for len(statement) != 0 {
		if statement[0] == '\'' || statement[0] == '"' {
			TakeToken(&statement)
			continue
		}
		if isDigit(statement[0]) {
			statement = skipNumber(statement)
			continue
		}
		word, rest := takeCQLWord(statement)
		if word == "" {
			statement = statement[1:]
			continue
		}
		statement = rest
		if strings.EqualFold(word, "IF") {
			next, value := takeCQLWord(strings.TrimLeft(rest, " \t"))
			if !strings.EqualFold(next, "VERSION") {
				continue
			}
			value = strings.TrimLeft(value, " \t")
			// A minus is a sign only right before a digit. Otherwise version
			// is an operand of an expression.
			if value != "" && (value[0] == '$' || isDigit(value[0]) || value[0] == '-' && len(value) > 1 && isDigit(value[1])) {
				return true
			}
		}
	}
	return false
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// skipNumber drops the numeric literal at the start of text. As in the
// server, a word can follow the literal without a space.
func skipNumber(text string) string {
	end := 1
	for end < len(text) {
		b := text[end]
		if !isDigit(b) && b != '.' && b != 'e' && b != 'E' {
			break
		}
		end++
		if (b == 'e' || b == 'E') && end < len(text) && (text[end] == '-' || text[end] == '+') {
			end++
		}
	}
	return text[end:]
}

// takeCQLWord consumes one unquoted CQL identifier at the start of text.
func takeCQLWord(text string) (word, rest string) {
	end := 0
	for end < len(text) {
		b := text[end]
		if !(b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || end > 0 && b >= '0' && b <= '9') {
			break
		}
		end++
	}
	return text[:end], text[end:]
}

// TakeToken reads the words, punctuation and quoted values used for
// schema invalidation. It leaves full CQL validation to the server.
func TakeToken(statement *string) string {
	text := strings.TrimLeft(*statement, " \t\r\n")
	if text == "" {
		*statement = ""
		return ""
	}
	end := 1
	switch text[0] {
	case ',', '(', ')', ';':
	case '\'', '"':
		quote := text[0]
		for end < len(text) {
			end++
			if text[end-1] != quote {
				continue
			}
			if end == len(text) || text[end] != quote {
				break
			}
			end++
		}
	default:
		for end < len(text) && !strings.ContainsRune(" \t\r\n,();'\"", rune(text[end])) {
			end++
		}
	}
	*statement = text[end:]
	return text[:end]
}

// Command names a statement for errors: its verb, and the object for verbs
// that take one ("SET BLOCK").
func Command(statement string) string {
	fields := strings.Fields(strings.ToUpper(statement))
	if len(fields) == 0 {
		return ""
	}
	switch fields[0] {
	case "APPLY":
		if len(fields) > 1 && (fields[1] == "CATALOG" || strings.HasPrefix(fields[1], "CATALOG$")) {
			return "APPLY CATALOG"
		}
	case "SHOW":
		if len(fields) > 2 && fields[1] == "REPLICATION" && fields[2] == "GROUP" {
			return "SHOW REPLICATION GROUP"
		}
		if len(fields) > 2 && fields[1] == "APPLIED" && fields[2] == "CATALOG" {
			return "SHOW APPLIED CATALOG"
		}
		if len(fields) > 1 {
			return fields[0] + " " + fields[1]
		}
	case "GET", "SET", "DELETE", "CREATE", "ALTER", "DROP", "FLUSH", "SCAN", "CHECK", "PROMOTE", "COPY", "MOVE":
		if len(fields) > 1 {
			return fields[0] + " " + fields[1]
		}
	}
	return fields[0]
}
