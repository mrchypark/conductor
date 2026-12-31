package main

import (
	"testing"

	"github.com/mrchypark/conductor/internal/executions"
)

func TestScheduledGrantTokenURL(t *testing.T) {
	cfg, _ := mockScheduledFixture(t, t.TempDir(), "normal")
	const base = "https://issuer.example/tenant"
	for _, issuer := range []string{base, base + "/", base + "//"} {
		cfg.Issuer = issuer
		worker, err := cfg.worker(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		grant := worker.Authorizer.(*executions.ServiceGrant)
		if grant.TokenURL != base+"/oidc/token" || grant.Issuer != issuer {
			t.Errorf("issuer %q: got TokenURL %q, Issuer %q", issuer, grant.TokenURL, grant.Issuer)
		}
	}
}
