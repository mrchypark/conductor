//go:build bento && bento_elasticsearch

package bento

import _ "github.com/warpstreamlabs/bento/public/components/elasticsearch"

func init() { registerComponent("elasticsearch") }
