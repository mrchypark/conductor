//go:build bento

package bento

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/warpstreamlabs/bento/public/bloblang"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"
)

const (
	maxBloblangMappingBytes = 64 << 10 // 64 KiB
	maxBentoPayloadBytes    = 1 << 20  // 1 MiB
	maxBentoOutputBytes     = 1 << 20  // 1 MiB
)

// pureBloblangEnv strips host-side impure functions (env, file, hostname) so
// transform.bloblang@1 remains a pure, sandboxed JSON transform.
var pureBloblangEnv = bloblang.NewEnvironment().WithoutFunctions("env", "file", "file_rel", "hostname")

func init() {
	registerComponent("pure")
}

// Enabled reports whether Bento handlers were compiled into this binary.
func Enabled() bool { return true }

// RegisterHandlers registers transform.bloblang@1 on registry.
// Raw YAML execution (bento.invoke@1) is only registered when explicitly
// enabled via CONDUCTOR_ENABLE_BENTO_INVOKE=true by the operator.
func RegisterHandlers(registry *handlers.Registry) error {
	if registry == nil {
		return errors.New("handler registry is required")
	}
	blobHandler, err := NewBloblangHandler()
	if err != nil {
		return err
	}
	if err := registry.Register(blobHandler); err != nil {
		return err
	}
	if strings.EqualFold(os.Getenv("CONDUCTOR_ENABLE_BENTO_INVOKE"), "true") {
		invokeHandler, err := NewInvokeHandler()
		if err != nil {
			return err
		}
		if err := registry.Register(invokeHandler); err != nil {
			return err
		}
	}
	return nil
}

type bloblangInput struct {
	Mapping string          `json:"mapping"`
	Input   json.RawMessage `json:"input"`
}

// NewBloblangHandler creates a pure CPU JSON transformation handler powered by
// a sandboxed Bento Bloblang environment (transform.bloblang@1).
func NewBloblangHandler() (handlers.Handler, error) {
	return handlers.NewFuncHandler(handlers.Manifest{
		Key:            "transform.bloblang",
		Version:        "1",
		DefaultTimeout: 10,
		Idempotency:    "pure",
		ResourceClass:  "cpu",
	}, func(ctx context.Context, req handlers.Request) (handlers.Result, error) {
		if err := ctx.Err(); err != nil {
			return handlers.Result{}, err
		}
		if len(req.Input) > maxBentoPayloadBytes {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "bloblang request exceeds size limit"}
		}
		var in bloblangInput
		if err := json.Unmarshal(req.Input, &in); err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		if strings.TrimSpace(in.Mapping) == "" {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "mapping is required"}
		}
		if len(in.Mapping) > maxBloblangMappingBytes {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "mapping exceeds size limit"}
		}
		exec, err := pureBloblangEnv.Parse(in.Mapping)
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("parse bloblang: %v", err)}
		}
		var doc any
		if len(in.Input) > 0 && string(in.Input) != "null" {
			if err := json.Unmarshal(in.Input, &doc); err != nil {
				return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("decode input: %v", err)}
			}
		}
		res, err := exec.Query(doc)
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "transform_error", Message: err.Error()}
		}
		out, err := json.Marshal(res)
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "transform_error", Message: err.Error()}
		}
		if len(out) > maxBentoOutputBytes {
			return handlers.Result{}, &handlers.Error{Class: "output_too_large", Message: "bloblang output exceeds size limit"}
		}
		return handlers.Result{Output: out}, nil
	})
}

type bentoInvokeInput struct {
	ProcessorYAML string          `json:"processor_yaml,omitempty"`
	OutputYAML    string          `json:"output_yaml,omitempty"`
	Payload       json.RawMessage `json:"payload"`
}

// NewInvokeHandler creates a request-response Bento component runner
// (bento.invoke@1) with process env-var interpolation disabled.
func NewInvokeHandler() (handlers.Handler, error) {
	return handlers.NewFuncHandler(handlers.Manifest{
		Key:            "bento.invoke",
		Version:        "1",
		DefaultTimeout: 30,
		Idempotency:    "provider-defined",
		ResourceClass:  "network",
	}, func(ctx context.Context, req handlers.Request) (handlers.Result, error) {
		if len(req.Input) > maxBentoPayloadBytes {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "bento request exceeds size limit"}
		}
		var in bentoInvokeInput
		if err := json.Unmarshal(req.Input, &in); err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		if strings.TrimSpace(in.ProcessorYAML) == "" && strings.TrimSpace(in.OutputYAML) == "" {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "processor_yaml or output_yaml is required"}
		}

		builder := service.NewStreamBuilder()
		builder.SetLoggerYAML("level: NONE")
		// Never interpolate Conductor process secrets into caller YAML.
		builder.SetEnvVarLookupFunc(func(string) (string, bool) { return "", false })

		produce, err := builder.AddProducerFunc()
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "bento_config_error", Message: err.Error()}
		}
		if strings.TrimSpace(in.ProcessorYAML) != "" {
			if err := builder.AddProcessorYAML(in.ProcessorYAML); err != nil {
				return handlers.Result{}, &handlers.Error{Class: "bento_config_error", Message: fmt.Sprintf("processor_yaml: %v", err)}
			}
		}

		var (
			outMu    sync.Mutex
			results  []json.RawMessage
			totalLen int
		)
		if strings.TrimSpace(in.OutputYAML) != "" {
			if err := builder.AddOutputYAML(in.OutputYAML); err != nil {
				return handlers.Result{}, &handlers.Error{Class: "bento_config_error", Message: fmt.Sprintf("output_yaml: %v", err)}
			}
		} else {
			if err := builder.AddConsumerFunc(func(_ context.Context, msg *service.Message) error {
				b, err := msg.AsBytes()
				if err != nil {
					return err
				}
				outMu.Lock()
				defer outMu.Unlock()
				if totalLen+len(b) > maxBentoOutputBytes {
					return errors.New("bento output exceeds size limit")
				}
				totalLen += len(b)
				if json.Valid(b) {
					results = append(results, append(json.RawMessage(nil), b...))
				} else {
					encoded, _ := json.Marshal(string(b))
					results = append(results, encoded)
				}
				return nil
			}); err != nil {
				return handlers.Result{}, &handlers.Error{Class: "bento_config_error", Message: err.Error()}
			}
		}

		stream, err := builder.Build()
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "bento_config_error", Message: err.Error()}
		}

		runCtx, cancelRun := context.WithCancel(ctx)
		defer cancelRun()

		runErrCh := make(chan error, 1)
		go func() {
			runErrCh <- stream.Run(runCtx)
		}()

		payload := in.Payload
		if len(payload) == 0 {
			payload = json.RawMessage("{}")
		}
		prodErr := produce(runCtx, service.NewMessage(payload))

		// Always stop cleanly with a bounded shutdown context and drain runErrCh
		// so stream goroutines and external pools never leak.
		cancelRun()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
		stopErr := stream.Stop(stopCtx)
		cancelStop()
		runErr := <-runErrCh

		if prodErr != nil {
			return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: prodErr.Error(), Retryable: true}
		}
		if stopErr != nil && !errors.Is(stopErr, context.Canceled) {
			return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: stopErr.Error()}
		}
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: runErr.Error()}
		}

		if strings.TrimSpace(in.OutputYAML) != "" {
			return handlers.Result{Output: json.RawMessage(`{"sent":true}`)}, nil
		}
		outMu.Lock()
		defer outMu.Unlock()
		switch len(results) {
		case 0:
			return handlers.Result{Output: json.RawMessage("null")}, nil
		case 1:
			return handlers.Result{Output: results[0]}, nil
		default:
			arr, err := json.Marshal(results)
			if err != nil {
				return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: err.Error()}
			}
			return handlers.Result{Output: arr}, nil
		}
	})
}
