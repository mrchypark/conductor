//go:build bento && bento_mongodb

package bento

import _ "github.com/warpstreamlabs/bento/public/components/mongodb"

func init() { registerComponent("mongodb") }
