package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	strict "github.com/go-json-experiment/json"
)

type storedServicePin struct {
	Digest   string `json:"digest"`
	Revision int64  `json:"revision"`
}

func (old storedServicePin) accepts(next storedServicePin) bool {
	// Revision zero is permanent (function, resource or client identity).
	return old == next || old.Revision > 0 && next.Revision > old.Revision
}

func pinHashValid(s string) bool {
	if len(s) != sha256.Size*2 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// AcceptPins commits the cumulative pin ledger and snapshot fence together.
// An omitted pin is retained: revocation must not make a version reusable.
// The current publication hash permits read-only rechecks without loading
// historical entries. Each service DB belongs to exactly one deployment.
func (s *ServiceStore) AcceptPins(ctx context.Context, generation int64, fingerprint string, pins map[string]string) error {
	if generation <= 0 || fingerprint == "" || pins == nil {
		return ErrServiceBlocked
	}
	active := make(map[string]storedServicePin, len(pins))
	for key, raw := range pins {
		var p struct {
			Digest   string `json:"digest"`
			Revision *int64 `json:"revision"`
		}
		if !pinHashValid(key) || strict.Unmarshal([]byte(raw), &p, strict.RejectUnknownMembers(true)) != nil || !pinHashValid(p.Digest) || p.Revision == nil || *p.Revision < 0 {
			return ErrServiceBlocked
		}
		active[key] = storedServicePin{Digest: p.Digest, Revision: *p.Revision}
	}
	data, err := json.Marshal(active)
	if err != nil {
		return err
	}
	h := sha256.Sum256(data)
	publication := hex.EncodeToString(h[:])

	// Bootstrap on first use, including stores opened before pins existed.
	rows, err := s.db.Query(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='service_pins'`)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		_, err = s.db.Mutate(ctx, "initialize service pins",
			st(`CREATE TABLE IF NOT EXISTS service_pins(id INTEGER PRIMARY KEY CHECK(id=1),generation INTEGER NOT NULL,publication TEXT NOT NULL,ledger TEXT NOT NULL)`),
			st(`INSERT OR IGNORE INTO service_pins VALUES(1,0,'','{}')`))
		if err != nil {
			return err
		}
	}
	for {
		rows, err = s.db.Query(ctx, `SELECT p.generation,p.publication,c.snapshot_generation,c.fingerprint
 FROM service_pins p CROSS JOIN service_control c WHERE p.id=1`)
		if err != nil {
			return err
		}
		if len(rows) != 1 {
			return ErrServiceBlocked
		}
		row := rows[0]
		prior, current := i64(row[0]), i64(row[2])
		if prior > current || current > generation || current == generation && str(row[3]) != fingerprint {
			return ErrServiceBlocked
		}
		if prior == generation {
			if str(row[1]) != publication {
				return ErrServiceBlocked
			}
			return nil
		}
		rows, err = s.db.Query(ctx, `SELECT ledger FROM service_pins WHERE id=1 AND generation=?`, prior)
		if err != nil {
			return err
		}
		if len(rows) == 0 { // another publisher committed; recheck its fence
			continue
		}
		var ledger map[string]storedServicePin
		if len(rows) != 1 || strict.Unmarshal([]byte(str(rows[0][0])), &ledger, strict.RejectUnknownMembers(true)) != nil || ledger == nil {
			return ErrServiceBlocked
		}
		for key, next := range active {
			if old, ok := ledger[key]; ok && !old.accepts(next) {
				return ErrServiceBlocked
			}
			ledger[key] = next
		}
		merged, err := json.Marshal(ledger)
		if err != nil {
			return err
		}

		// Only a writer that observed the still-current ledger may replace it.
		// Both statements run in one Rhiza mutation. On contention, reread and
		// merge against the winner rather than overwriting its historical pins.
		_, err = s.db.Mutate(ctx, "publish service pins",
			stm(`UPDATE service_pins SET generation=?,publication=?,ledger=?
 WHERE id=1 AND generation=? AND EXISTS(SELECT 1 FROM service_control
 WHERE snapshot_generation<? OR (snapshot_generation=? AND fingerprint=?))`, generation, publication, string(merged), prior, generation, generation, fingerprint),
			stm(`UPDATE service_control SET snapshot_generation=?,fingerprint=?
 WHERE snapshot_generation<? AND EXISTS(SELECT 1 FROM service_pins WHERE id=1 AND generation=? AND publication=?)`, generation, fingerprint, generation, generation, publication))
		if err != nil {
			return err
		}
	}
}
