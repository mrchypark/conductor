//go:build bento && bento_amqp

package bento

import _ "github.com/warpstreamlabs/bento/public/components/amqp09"

func init() { registerComponent("amqp09") }
