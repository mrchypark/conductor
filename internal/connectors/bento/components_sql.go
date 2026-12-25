//go:build bento && bento_sql

package bento

import _ "github.com/warpstreamlabs/bento/public/components/sql"

func init() { registerComponent("sql") }
