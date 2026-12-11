package migrations

import "embed"

// FS embeds all SQL migration files for booking-service in lexicographical order.
//
//go:embed *.sql
var FS embed.FS
