//go:build bento && bento_nats

package bento

import _ "github.com/warpstreamlabs/bento/public/components/nats"

func init() { registerComponent("nats") }
