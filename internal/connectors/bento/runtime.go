//go:build bento

package bento

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/warpstreamlabs/bento/public/bloblang"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"
)

func init() {
	registerComponent("pure")
}

// Enabled reports whether Bento handlers were compiled into this binary.
func Enabled() bool { return true }

// RegisterHandlers registers transform.bloblang@1 and bento.invoke@1 on registry.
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
	invokeHandler, err := NewInvokeHandler()
	if err != nil {
		return err
	}
	return registry.Register(invokeHandler)
}

type bloblangInput struct {
	Mapping string          `json:"mapping"`
	Input   json.RawMessage `json:"input"`
}

// NewBloblangHandler creates a pure CPU JSON transformation handler powered by
// Bento's Bloblang engine (transform.bloblang@1).
func NewBloblangHandler() (handlers.Handler, error) {
	return handlers.NewFuncHandler(handlers.Manifest{
		Key:            "transform.bloblang",
		Version:        "1",
		DefaultTimeout: 10,
		Idempotency:    "pure",
		ResourceClass:  "cpu",
	}, func(_ context.Context, req handlers.Request) (handlers.Result, error) {
		var in bloblangInput
		if err := json.Unmarshal(req.Input, &in); err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		if strings.TrimSpace(in.Mapping) == "" {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "mapping is required"}
		}
		exec, err := bloblang.Parse(in.Mapping)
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
		return handlers.Result{Output: out}, nil
	})
}

type bentoInvokeInput struct {
	ProcessorYAML string          `json:"processor_yaml,omitempty"`
	OutputYAML    string          `json:"output_yaml,omitempty"`
	Payload       json.RawMessage `json:"payload"`
}

// NewInvokeHandler creates a request-response Bento component runner
// (bento.invoke@1) supporting any compiled Bento processor or output component.
func NewInvokeHandler() (handlers.Handler, error) {
	return handlers.NewFuncHandler(handlers.Manifest{
		Key:            "bento.invoke",
		Version:        "1",
		DefaultTimeout: 30,
		Idempotency:    "provider-defined",
		ResourceClass:  "network",
	}, func(ctx context.Context, req handlers.Request) (handlers.Result, error) {
		var in bentoInvokeInput
		if err := json.Unmarshal(req.Input, &in); err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		if strings.TrimSpace(in.ProcessorYAML) == "" && strings.TrimSpace(in.OutputYAML) == "" {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "processor_yaml or output_yaml is required"}
		}

		builder := service.NewStreamBuilder()
		builder.SetLoggerYAML("level: NONE")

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
			outMu  sync.Mutex
			result []byte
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
				result = append([]byte(nil), b...)
				outMu.Unlock()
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
		if err := produce(runCtx, service.NewMessage(payload)); err != nil {
			cancelRun()
			<-runErrCh
			return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: err.Error(), Retryable: true}
		}

		cancelRun()
		if err := stream.Stop(ctx); err != nil && !errors.Is(err, context.Canceled) {
			return handlers.Result{}, &handlers.Error{Class: "bento_runtime_error", Message: err.Error()}
		}
		<-runErrCh

		if strings.TrimSpace(in.OutputYAML) != "" {
			return handlers.Result{Output: json.RawMessage(`{"sent":true}`)}, nil
		}
		outMu.Lock()
		out := result
		outMu.Unlock()
		if len(out) == 0 {
			return handlers.Result{Output: json.RawMessage("null")}, nil
		}
		if !json.Valid(out) {
			encoded, _ := json.Marshal(string(out))
			return handlers.Result{Output: encoded}, nil
		}
		return handlers.Result{Output: out}, nil
	})
}
