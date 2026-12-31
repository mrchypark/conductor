package storage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrServiceExpired  = errors.New("service occurrence expired")
	ErrServiceConflict = errors.New("service occurrence conflict")
	ErrServiceBlocked  = errors.New("service control blocked")
	ErrServiceFenced   = errors.New("service lease fenced")
)

type ServiceControl struct {
	Mode                           string // off, read_only, enabled, draining
	Generation, SnapshotGeneration int64
	SnapshotFingerprint            string
}
type ServiceSubmission struct {
	WorkspaceID, OrganizationID, Submitter, ScheduleID          string
	ExecutionRequestID, IdempotencyKey, BindingRef, Fingerprint string
	BindingRevision                                             int64
	ScheduledAt, DeadlineAt                                     time.Time
	MaxAttempts                                                 int
	Write                                                       bool
	Payload                                                     []byte // validated, credential-free envelope
}
type ServiceExecution struct {
	ServiceSubmission
	ID, Status, ErrorClass        string
	Attempt                       int
	Generation, ControlGeneration int64
	LeaseUntil                    time.Time
}
type ServiceEvent struct {
	Stage, Outcome                 string
	Attempt, CallSeq               int
	Generation, ConnectionRevision int64
	At                             time.Time
}
type ServiceCall struct {
	Seq                int
	Operation          string
	ConnectionRevision int64
	Write              bool
}

// OpenService(ctx, dir, generalDir, deploymentID string) (*ServiceStore, error)
// NewService(ctx, db *persistence.DB, deploymentID string) (*ServiceStore, error)
// ServiceQueue is the internal worker boundary. Get, Events and Cancel take
// workspace, organization, submitter, execution ID, in that order.
// Pass the verified snapshot generation to Submit, Check and BeginCall.
// EndCall outcomes: success, no_effect, outcome_unknown.
// Finish: empty class means success; zero retryAt means terminal.
type ServiceQueue interface {
	Close() error
	Control(context.Context) (ServiceControl, error)
	SetMode(context.Context, int64, string, time.Time) error
	AcceptSnapshot(context.Context, int64, string) error
	Submit(context.Context, ServiceSubmission, int64, time.Time) (ServiceExecution, error)
	Get(context.Context, string, string, string, string) (ServiceExecution, error)
	Events(context.Context, string, string, string, string) ([]ServiceEvent, error)
	Cancel(context.Context, string, string, string, string, time.Time) error
	ClaimNext(context.Context, time.Time, time.Duration) (ServiceExecution, error)
	Check(context.Context, ServiceExecution, int64, bool, time.Time) error
	Audit(context.Context, ServiceExecution, ServiceEvent) error
	BeginCall(context.Context, ServiceExecution, ServiceCall, int64, time.Time) error
	EndCall(context.Context, ServiceExecution, int, string, time.Time) error
	Finish(context.Context, ServiceExecution, string, time.Time, time.Time) error // class, retryAt, now
	Recover(context.Context, time.Time) error
}
