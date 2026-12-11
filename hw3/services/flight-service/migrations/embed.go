package migrations

import "embed"

// FS embeds all SQL migration files for flight-service in lexicographical order.
//
//go:embed *.sql
var FS embed.FS
