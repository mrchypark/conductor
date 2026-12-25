//go:build bento && bento_redis

package bento

import _ "github.com/warpstreamlabs/bento/public/components/redis"

func init() { registerComponent("redis") }
