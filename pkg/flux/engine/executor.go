package engine

import (
	"context"
	"time"

	"github.com/deepkpat/flux/pkg/flux/core"
	"github.com/deepkpat/flux/pkg/flux/store"
)

// NodeExecutor executes a specific node type
type NodeExecutor interface {
	// Execute runs the node and returns a result
	Execute(ctx context.Context, execCtx *ExecutionContext, node *core.Node, input map[string]interface{}) (*NodeResult, error)

	// Cancel cancels a running node (optional, implement if needed)
	Cancel(ctx context.Context, execCtx *ExecutionContext, node *core.Node) error
}

// NodeResult represents the outcome of node execution
type NodeResult struct {
	// Status indicates what happened
	Status NodeResultStatus

	// Output contains the node's output data
	Output map[string]interface{}

	// Transition indicates which transition to follow
	Transition *core.Transition

	// Error contains the error if Status is Failed
	Error error

	// Block indicates the execution should be blocked
	Block *BlockInfo
}

// NodeResultStatus indicates the result of node execution
type NodeResultStatus string

const (
	NodeResultStatusSuccess NodeResultStatus = "success"
	NodeResultStatusFailed  NodeResultStatus = "failed"
	NodeResultStatusBlock   NodeResultStatus = "block"
	NodeResultStatusSkip    NodeResultStatus = "skip"
)

// BlockInfo describes what the execution is blocked on
type BlockInfo struct {
	Type    string
	NodeID  string
	FireAt  *time.Time
	Details map[string]interface{}
}

// ExecutionContext provides access to workflow execution state during node execution
type ExecutionContext struct {
	// Execution is the workflow execution being run
	Execution *core.WorkflowExecution

	// Definition is the workflow definition
	Definition *core.WorkflowDefinition

	// NodeID is the currently executing node
	NodeID string

	// Input is the input to the current node
	Input map[string]interface{}

	// Store is the storage layer
	Store store.Store
}

// GetVariables returns the workflow variables
func (ec *ExecutionContext) GetVariables() core.Variables {
	return ec.Execution.State.Variables
}

// GetVariable retrieves a variable value
func (ec *ExecutionContext) GetVariable(key string) (interface{}, bool) {
	return ec.Execution.State.Variables.Get(key)
}

// SetVariable sets a workflow variable
func (ec *ExecutionContext) SetVariable(key string, value interface{}) {
	ec.Execution.State.Variables.Set(key, value)
}

// GetInput returns the node input (from config or mapping)
func (ec *ExecutionContext) GetInput() map[string]interface{} {
	return ec.Input
}

// ResolveInput resolves node input from config and variables
func ResolveInput(node *core.Node, variables core.Variables) map[string]interface{} {
	input := make(map[string]interface{})

	// Start with static config
	if node.Config != nil && node.Config.ActivityConfig != nil {
		for k, v := range node.Config.ActivityConfig.Input {
			input[k] = v
		}
	}

	// Apply input mapping (variable references)
	for k, mapping := range node.InputMapping {
		// Simple variable resolution: {{variable_name}}
		// In a real implementation, you'd have a proper expression evaluator
		if len(mapping) > 2 && mapping[0] == '{' && mapping[len(mapping)-1] == '}' {
			varName := mapping[1 : len(mapping)-1]
			if val, ok := variables.Get(varName); ok {
				input[k] = val
			}
		} else {
			input[k] = mapping
		}
	}

	return input
}

// Executor runs workflow executions
type Executor struct {
	nodeExecutors map[core.NodeType]NodeExecutor
	store         store.Store
}

// NewExecutor creates a new executor
func NewExecutor(store store.Store) *Executor {
	return &Executor{
		nodeExecutors: make(map[core.NodeType]NodeExecutor),
		store:         store,
	}
}

// RegisterExecutor registers a node executor for a specific type
func (e *Executor) RegisterExecutor(nodeType core.NodeType, executor NodeExecutor) {
	e.nodeExecutors[nodeType] = executor
}

// Execute runs a workflow execution
func (e *Executor) Execute(ctx context.Context, exec *core.WorkflowExecution, def *core.WorkflowDefinition) error {
	// Validate
	if exec == nil {
		return core.ErrExecutionFailed("execution is nil")
	}
	if def == nil {
		return core.ErrExecutionFailed("workflow definition is nil")
	}

	// If not started, mark as started
	if exec.State.Status == core.StatusCreated {
		exec.Start()
		_ = exec.AddEvent(core.EventWorkflowStarted, "", nil)
		_ = e.store.SaveExecution(exec)
	}

	// Main execution loop
	for {
		// Check if execution is terminal
		if exec.IsTerminal() {
			return nil
		}

		// Check context cancellation
		select {
		case <-ctx.Done():
			exec.Cancel()
			_ = e.store.SaveExecution(exec)
			return ctx.Err()
		default:
		}

		// Get current node
		currentNodeID := exec.State.CurrentNode
		if currentNodeID == "" {
			currentNodeID = def.StartNode
		}

		node := def.GetNode(currentNodeID)
		if node == nil {
			exec.Fail(core.ErrExecutionFailed("node '%s' not found", currentNodeID))
			_ = e.store.SaveExecution(exec)
			return core.ErrExecutionFailed("node '%s' not found", currentNodeID)
		}

		// Resolve input
		input := ResolveInput(node, exec.State.Variables)

		// Create execution context
		execCtx := &ExecutionContext{
			Execution:  exec,
			Definition: def,
			NodeID:     node.ID,
			Input:      input,
			Store:      e.store,
		}

		// Get executor for node type
		nodeExecutor, ok := e.nodeExecutors[node.Type]
		if !ok {
			exec.Fail(core.ErrExecutionFailed("no executor for node type '%s'", node.Type))
			_ = e.store.SaveExecution(exec)
			return core.ErrExecutionFailed("no executor for node type '%s'", node.Type)
		}

		// Record node entered event
		_ = exec.AddEvent(core.EventNodeEntered, node.ID, &core.NodeEnteredPayload{Input: input})
		_ = e.store.SaveExecution(exec)

		// Execute node
		result, err := nodeExecutor.Execute(ctx, execCtx, node, input)
		if err != nil {
			exec.Fail(err)
			_ = e.store.SaveExecution(exec)
			return err
		}

		// Handle result
		switch result.Status {
		case NodeResultStatusSuccess:
			// Record success
			_ = exec.AddEvent(core.EventNodeCompleted, node.ID, &core.NodeCompletedPayload{Output: result.Output})

			// Merge output to variables if there's output mapping
			if len(node.OutputMapping) > 0 && result.Output != nil {
				for k, mapping := range node.OutputMapping {
					if len(mapping) > 2 && mapping[0] == '{' && mapping[len(mapping)-1] == '}' {
						varName := mapping[1 : len(mapping)-1]
						exec.State.Variables.Set(varName, result.Output[k])
					}
				}
			}

			// Determine next transition
			transition := result.Transition
			if transition == nil {
				transition = def.GetTransition(node.ID, core.TriggerSuccess)
			}
			if transition != nil {
				_ = exec.AddEvent(core.EventTransition, node.ID, &core.TransitionPayload{
					FromNode: node.ID,
					ToNode:   transition.ToNode,
					Trigger:  core.TriggerSuccess,
				})
				exec.State.CurrentNode = transition.ToNode
			} else {
				// No more transitions, complete the workflow
				exec.Complete()
				_ = exec.AddEvent(core.EventWorkflowCompleted, "", nil)
			}

		case NodeResultStatusFailed:
			// Record failure
			_ = exec.AddEvent(core.EventNodeFailed, node.ID, &core.NodeFailedPayload{
				Error:   result.Error.Error(),
				Attempt: exec.Attempt,
			})

			// Determine failure transition
			transition := result.Transition
			if transition == nil {
				transition = def.GetTransition(node.ID, core.TriggerFailure)
			}
			if transition != nil {
				_ = exec.AddEvent(core.EventTransition, node.ID, &core.TransitionPayload{
					FromNode: node.ID,
					ToNode:   transition.ToNode,
					Trigger:  core.TriggerFailure,
				})
				exec.State.CurrentNode = transition.ToNode
			} else {
				// No failure handler, fail the workflow
				exec.Fail(result.Error)
				_ = e.store.SaveExecution(exec)
				return result.Error
			}

		case NodeResultStatusBlock:
			// Block the execution
			exec.Block(&core.BlockedOn{
				Type:    result.Block.Type,
				NodeID:  result.Block.NodeID,
				Details: result.Block.Details,
				FireAt:  result.Block.FireAt,
			})
			_ = exec.AddEvent(core.EventNodeBlocked, node.ID, &core.NodeBlockedPayload{
				BlockerType: result.Block.Type,
				Details:     result.Block.Details["reason"].(string),
			})
			_ = e.store.SaveExecution(exec)
			return nil

		case NodeResultStatusSkip:
			// Skip to next transition
			transition := result.Transition
			if transition != nil {
				exec.State.CurrentNode = transition.ToNode
			}
		}

		// Save execution state after each step
		_ = e.store.SaveExecution(exec)
	}
}

// ExecuteBlocking executes a blocked workflow (called when unblocking)
func (e *Executor) ExecuteBlocking(ctx context.Context, exec *core.WorkflowExecution, def *core.WorkflowDefinition) error {
	if exec.State.Status != core.StatusBlocked {
		return core.ErrExecutionFailed("execution is not blocked")
	}

	// Unblock and continue
	exec.Unblock()
	_ = exec.AddEvent(core.EventNodeUnblocked, exec.State.BlockedOn.NodeID, nil)

	return e.Execute(ctx, exec, def)
}
