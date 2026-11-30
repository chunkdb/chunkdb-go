// Package wire handles request and reply framing, protocol syntax, and packed bits.
package wire

import (
	"encoding/hex"
	neturl "net/url"
	"strings"
)

// SplitErrorLine splits "ERR <code> <message>" into its parts. A line that
// does not carry the ERR prefix is reported verbatim under the generic code.
func SplitErrorLine(line string) (code, message string) {
	rest, found := strings.CutPrefix(line, "ERR ")
	if !found {
		return "ERR", line
	}
	code, message, _ = strings.Cut(rest, " ")
	return code, message
}

// ParameterOccurrences counts frames without depending on statement grammar.
func ParameterOccurrences(statement string) int {
	count := 0
	for i := 0; i < len(statement); i++ {
		if quote := statement[i]; quote == '\'' || quote == '"' {
			for i++; i < len(statement); i++ {
				if statement[i] != quote {
					continue
				}
				if i+1 < len(statement) && statement[i+1] == quote {
					i++
					continue
				}
				break
			}
			continue
		}
		if statement[i] == '$' && i+1 < len(statement) && statement[i+1] >= '0' && statement[i+1] <= '9' {
			count++
			for i+1 < len(statement) && statement[i+1] >= '0' && statement[i+1] <= '9' {
				i++
			}
		}
	}
	return count
}

// ParseErrorKeys stops at the first non-key token, retaining free text verbatim.
func ParseErrorKeys(message string) (map[string]string, string) {
	keys := make(map[string]string)
	for message != "" {
		token, rest, _ := strings.Cut(message, " ")
		key, value, found := strings.Cut(token, "=")
		if !found || key == "" {
			break
		}
		if decoded, err := neturl.PathUnescape(value); err == nil {
			value = decoded
		}
		keys[key] = value
		message = strings.TrimLeft(rest, " ")
	}
	return keys, message
}

// ValidEpoch reports whether s is a 32-digit hexadecimal epoch.
func ValidEpoch(s string) bool {
	if len(s) != 32 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
