//go:build bento && bento_kafka

package bento

import _ "github.com/warpstreamlabs/bento/public/components/kafka"

func init() { registerComponent("kafka") }
