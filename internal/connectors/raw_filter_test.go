package connectors

import (
	"context"
	"testing"

	amp "github.com/amp-labs/connectors"
	"github.com/amp-labs/connectors/common"
	"github.com/amp-labs/connectors/providers"
)

type filterReader struct {
	amp.Connector
	provider  providers.Provider
	validated *common.RawFilter
	read      *common.ReadParams
}

func (r *filterReader) Provider() providers.Provider { return r.provider }

func (r *filterReader) ValidateRawFilter(f common.RawFilter) error {
	r.validated = &f
	if f.Filter == "invalid" {
		return common.ErrInvalidRawFilter
	}
	return nil
}

func (r *filterReader) Read(_ context.Context, p common.ReadParams) (*common.ReadResult, error) {
	r.read = &p
	return &common.ReadResult{}, nil
}

func TestDispatchReadRawFilter(t *testing.T) {
	for _, tc := range []struct {
		provider      providers.Provider
		value, syntax string
		reject        bool
	}{
		{providers.Salesforce, "Id != null", "soql", false},
		{providers.Marketo, "1,6", "activityTypeIds", false},
		{providers.Marketo, "", "", false},
		{providers.Marketo, "invalid", "", true},
		{"unknown", "x", "", true},
	} {
		t.Run(string(tc.provider)+"/"+tc.value, func(t *testing.T) {
			r := &filterReader{provider: tc.provider}
			_, err := dispatchConnector(t.Context(), r, nil, "read", invokeInput{Filter: tc.value})
			if tc.reject {
				if err == nil || r.read != nil {
					t.Fatal("invalid filter must stop the read")
				}
				return
			}
			if err != nil || r.read == nil {
				t.Fatalf("read failed: %v", err)
			}
			if tc.value == "" {
				if r.validated != nil || r.read.RawFilter != nil {
					t.Fatal("empty filter must be omitted")
				}
				return
			}
			want := common.RawFilter{Type: tc.syntax, Filter: tc.value}
			if r.validated == nil || *r.validated != want || r.read.RawFilter == nil || *r.read.RawFilter != want {
				t.Fatalf("expected validation and read with %+v", want)
			}
		})
	}
}
