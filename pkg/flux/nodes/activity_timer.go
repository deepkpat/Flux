package nodes

import (
	"context"
	"time"

	"github.com/deepkpat/flux/pkg/flux/core"
	"github.com/deepkpat/flux/pkg/flux/engine"
)

// EmptyNodeExecutor handles empty nodes (start, end markers)
type EmptyNodeExecutor struct{}

func NewEmptyNodeExecutor() *EmptyNodeExecutor {
	return &EmptyNodeExecutor{}
}

func (e *EmptyNodeExecutor) Execute(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node, input map[string]interface{}) (*engine.NodeResult, error) {
	return &engine.NodeResult{
		Status:     engine.NodeResultStatusSuccess,
		Output:     nil,
		Transition: nil, // Let executor find default transition
	}, nil
}

func (e *EmptyNodeExecutor) Cancel(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node) error {
	return nil
}

// TimerNodeExecutor handles timer nodes (delays)
type TimerNodeExecutor struct {
	// In a real implementation, you'd have a timer service to manage scheduled callbacks
}

func NewTimerNodeExecutor() *TimerNodeExecutor {
	return &TimerNodeExecutor{}
}

func (e *TimerNodeExecutor) Execute(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node, input map[string]interface{}) (*engine.NodeResult, error) {
	if node.Config == nil || node.Config.TimerConfig == nil {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("timer node missing config"),
		}, nil
	}

	duration := node.Config.TimerConfig.Duration
	if duration <= 0 {
		return &engine.NodeResult{
			Status:     engine.NodeResultStatusSuccess,
			Output:     nil,
			Transition: nil,
		}, nil
	}

	// Calculate when to fire
	fireAt := time.Now().Add(duration)

	return &engine.NodeResult{
		Status: engine.NodeResultStatusBlock,
		Block: &engine.BlockInfo{
			Type:   "timer",
			NodeID: node.ID,
			FireAt: &fireAt,
			Details: map[string]interface{}{
				"duration": duration.String(),
			},
		},
	}, nil
}

func (e *TimerNodeExecutor) Cancel(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node) error {
	// Timer cancellation - in real implementation would remove from timer service
	return nil
}

// ActivityHandler is the interface for activity implementations
type ActivityHandler interface {
	Execute(ctx context.Context, input map[string]interface{}) (map[string]interface{}, error)
}

// ActivityRegistry holds registered activity handlers
type ActivityRegistry struct {
	handlers map[string]ActivityHandler
}

func NewActivityRegistry() *ActivityRegistry {
	return &ActivityRegistry{
		handlers: make(map[string]ActivityHandler),
	}
}

func (r *ActivityRegistry) Register(name string, handler ActivityHandler) {
	r.handlers[name] = handler
}

func (r *ActivityRegistry) Get(name string) (ActivityHandler, bool) {
	handler, ok := r.handlers[name]
	return handler, ok
}

// ActivityNodeExecutor handles activity nodes
type ActivityNodeExecutor struct {
	registry *ActivityRegistry
}

func NewActivityNodeExecutor(registry *ActivityRegistry) *ActivityNodeExecutor {
	return &ActivityNodeExecutor{
		registry: registry,
	}
}

func (e *ActivityNodeExecutor) Execute(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node, input map[string]interface{}) (*engine.NodeResult, error) {
	if node.Config == nil || node.Config.ActivityConfig == nil {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("activity node missing config"),
		}, nil
	}

	cfg := node.Config.ActivityConfig
	handler, ok := e.registry.Get(cfg.Handler)
	if !ok {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("activity handler '%s' not found", cfg.Handler),
		}, nil
	}

	// Execute with timeout if configured
	var ctxCancel context.CancelFunc
	if cfg.Timeout != nil && *cfg.Timeout > 0 {
		ctx, ctxCancel = context.WithTimeout(ctx, *cfg.Timeout)
		defer ctxCancel()
	}

	output, err := handler.Execute(ctx, input)
	if err != nil {
		// Handle retry logic
		if cfg.Retry != nil && execCtx.Execution.Attempt < cfg.Retry.MaxAttempts {
			// Return block with retry info
			delay := cfg.Retry.InitialDelay
			if cfg.Retry.BackoffMultiplier > 1 {
				delay = delay * time.Duration(cfg.Retry.BackoffMultiplier*float64(execCtx.Execution.Attempt))
			}
			if delay > cfg.Retry.MaxDelay {
				delay = cfg.Retry.MaxDelay
			}
			fireAt := time.Now().Add(delay)
			return &engine.NodeResult{
				Status: engine.NodeResultStatusBlock,
				Block: &engine.BlockInfo{
					Type:   "retry",
					NodeID: node.ID,
					FireAt: &fireAt,
					Details: map[string]interface{}{
						"reason":       err.Error(),
						"attempt":      execCtx.Execution.Attempt + 1,
						"max_attempts": cfg.Retry.MaxAttempts,
					},
				},
			}, nil
		}
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  err,
		}, nil
	}

	return &engine.NodeResult{
		Status:     engine.NodeResultStatusSuccess,
		Output:     output,
		Transition: nil,
	}, nil
}

func (e *ActivityNodeExecutor) Cancel(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node) error {
	// Activity cancellation - would send cancellation signal to handler
	return nil
}
