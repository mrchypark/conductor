// Package bento integrates optional MIT-licensed warpstreamlabs/bento
// components (SQL, Redis, Kafka, NATS, AMQP, MongoDB, SFTP, Elasticsearch,
// Bloblang) behind Go build tags so default Conductor builds remain lean.
//
// Enable with -tags bento (pure + Bloblang), and optionally add component tags:
// bento_sql, bento_redis, bento_kafka, bento_nats, bento_amqp, bento_mongodb,
// bento_sftp, bento_elasticsearch.
package bento

import (
	"errors"
	"slices"
	"sync"
)

// ErrDisabled is returned when a Bento feature is invoked in a binary built
// without the "bento" build tag.
var ErrDisabled = errors.New("bento connectors are disabled in this build (rebuild with -tags bento)")

var (
	compMu     sync.RWMutex
	components []string
)

func registerComponent(name string) {
	compMu.Lock()
	defer compMu.Unlock()
	if !slices.Contains(components, name) {
		components = append(components, name)
		slices.Sort(components)
	}
}

// EnabledComponents returns the sorted list of Bento component packs compiled
// into this binary.
func EnabledComponents() []string {
	compMu.RLock()
	defer compMu.RUnlock()
	return slices.Clone(components)
}
