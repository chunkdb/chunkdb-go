package chunkdb

import (
	"context"
	"strings"
)

func (c *Client) schemaStatement(ctx context.Context, statement string, params [][]byte, tables ...string) (Reply, error) {
	if len(tables) != 0 {
		defer func() {
			c.schemaMu.Lock()
			defer c.schemaMu.Unlock()
			for _, table := range tables {
				delete(c.schemas, table)
			}
		}()
	}
	return c.call(ctx, statement, params)
}

// tableStatementTargets reads the names needed for cache invalidation. The
// server still parses the statement. Quoted values are one token so an AS
// inside a backup path or a semicolon inside a migration value has no effect.
func tableStatementTargets(statement string) []string {
	verb := strings.ToUpper(takeSchemaToken(&statement))
	if verb != "MIGRATE" {
		return schemaTargets(verb, &statement)
	}
	takeSchemaToken(&statement) // Migration name.
	var tables []string
	for statement != "" {
		step := statement
		verb := strings.ToUpper(takeSchemaToken(&step))
		tables = append(tables, schemaTargets(verb, &step)...)
		for statement != "" && takeSchemaToken(&statement) != ";" {
		}
	}
	return tables
}

func schemaTargets(verb string, statement *string) []string {
	var object string
	switch verb {
	case "CREATE", "ALTER", "DROP", "RESTORE", "RECOVER":
		object = "TABLE"
	case "SWAP":
		object = "TABLES"
	default:
		return nil
	}
	if !strings.EqualFold(takeSchemaToken(statement), object) {
		return nil
	}
	table := takeSchemaToken(statement)
	if (verb == "CREATE" || verb == "DROP") && strings.EqualFold(table, "IF") {
		if verb == "CREATE" && !strings.EqualFold(takeSchemaToken(statement), "NOT") {
			return nil
		}
		if !strings.EqualFold(takeSchemaToken(statement), "EXISTS") {
			return nil
		}
		table = takeSchemaToken(statement)
	}
	if !isName(table) {
		return nil
	}
	var second string
	switch verb {
	case "ALTER":
		if strings.EqualFold(takeSchemaToken(statement), "RENAME") && strings.EqualFold(takeSchemaToken(statement), "TO") {
			second = takeSchemaToken(statement)
		}
	case "SWAP":
		if takeSchemaToken(statement) == "," {
			second = takeSchemaToken(statement)
		}
	case "RESTORE":
		if strings.EqualFold(takeSchemaToken(statement), "FROM") && takeSchemaToken(statement) != "" && strings.EqualFold(takeSchemaToken(statement), "AS") {
			if target := takeSchemaToken(statement); isName(target) {
				return []string{target}
			}
		}
	}
	if isName(second) {
		return []string{table, second}
	}
	return []string{table}
}

// takeSchemaToken reads the words, punctuation and quoted values used for
// schema invalidation. It leaves full CQL validation to the server.
func takeSchemaToken(statement *string) string {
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
