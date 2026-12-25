//go:build !bento

package bento

import "github.com/mrchypark/conductor/internal/handlers"

// Enabled reports whether Bento handlers were compiled into this binary.
func Enabled() bool { return false }

// RegisterHandlers is a no-op when built without -tags bento.
func RegisterHandlers(_ *handlers.Registry) error { return nil }
