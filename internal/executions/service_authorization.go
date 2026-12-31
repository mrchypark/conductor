package executions

import (
	"context"
	"errors"
)

var (
	ErrServiceDenied      = errors.New("service execution denied")
	ErrServiceUnavailable = errors.New("service authorization unavailable")
)

type ServiceAuthorizer interface {
	Authorize(context.Context, ServiceBinding) error
}
