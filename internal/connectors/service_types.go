package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/golang-jwt/jwt/v5"
)

// ServiceOAuth identifies one registered client. Secrets are resolved separately.
type ServiceOAuth struct {
	Issuer   string `json:"issuer"`
	ClientID string `json:"client_id"`
	Subject  string `json:"subject"`
	Audience string `json:"audience"`
	Scope    string `json:"scope"`
}

type ServiceConnection struct {
	Ref      string               `json:"ref"`
	Revision int64                `json:"revision"`
	Kind     string               `json:"kind"`
	Consumer ServiceOAuth         `json:"consumer"`
	Delivery OAuthDeliveryBinding `json:"delivery"`
}

// ServiceRule pins one exact request. ResponseFields selects top-level scalars.
type ServiceRule struct {
	Operation      string          `json:"operation"`
	ConnectionRef  string          `json:"connection_ref"`
	ProviderID     string          `json:"provider_id"`
	AccountID      string          `json:"account_id"`
	Method         string          `json:"method"`
	Endpoint       string          `json:"endpoint"`
	Body           json.RawMessage `json:"body,omitempty"`
	ResponseFields []string        `json:"response_fields"`
}

func (r ServiceRule) Write() bool { return r.Method != http.MethodGet }

// ServiceCaller belongs to one authorized attempt. Check must revalidate the
// registration, mode, deadline, cancellation and lease. Intent returns a
// durable call ID; Complete may only commit a confirmed call in that lease.
type ServiceCaller struct {
	Connection          ServiceConnection
	Rules               []ServiceRule
	KeyFunc             jwt.Keyfunc                                        `json:"-"`
	Secret              string                                             `json:"-"`
	Authority, Provider *http.Client                                       `json:"-"`
	Check               func(context.Context, ServiceRule) error           `json:"-"`
	Intent              func(context.Context, ServiceRule) (string, error) `json:"-"`
	Complete            func(context.Context, string) error                `json:"-"`
}

var (
	ErrServiceUnsupported = errors.New("unsupported service delivery")
	ErrServiceDenied      = errors.New("service request denied")
	ErrServiceDelivery    = errors.New("service credential rejected")
	ErrServiceProvider    = errors.New("service provider rejected")
	ErrServiceTemporary   = errors.New("service temporarily unavailable")
	ErrServiceUnknown     = errors.New("service write outcome unknown")
)

// Registration names used by the execution binding.
type Connection = ServiceConnection
type Rule = ServiceRule

func (ServiceCaller) String() string   { return "[redacted service caller]" }
func (ServiceCaller) GoString() string { return "[redacted service caller]" }
