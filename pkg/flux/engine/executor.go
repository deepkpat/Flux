package engine

import (
	"context"
	"sync"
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
	NodeResultStatusRunning NodeResultStatus = "running" // Used internally for async execution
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

// ==========================================
// PoolExecutor - Concurrent execution with pool
// ==========================================

// PoolExecutor runs workflow executions with concurrent node execution
type PoolExecutor struct {
	nodeExecutors map[core.NodeType]NodeExecutor
	store         store.Store
	poolSize      int
}

// NewPoolExecutor creates a new pool-based executor
func NewPoolExecutor(store store.Store, poolSize int) *PoolExecutor {
	if poolSize <= 0 {
		poolSize = 1 // Default to sequential execution
	}
	return &PoolExecutor{
		nodeExecutors: make(map[core.NodeType]NodeExecutor),
		store:         store,
		poolSize:      poolSize,
	}
}

// RegisterExecutor registers a node executor for a specific type
func (e *PoolExecutor) RegisterExecutor(nodeType core.NodeType, executor NodeExecutor) {
	e.nodeExecutors[nodeType] = executor
}

// Execute runs a workflow execution with concurrent node execution
func (e *PoolExecutor) Execute(ctx context.Context, exec *core.WorkflowExecution, def *core.WorkflowDefinition) error {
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

	// Build predecessor map for all nodes
	predecessors := make(map[string]map[string]bool)
	for _, node := range def.Nodes {
		predecessors[node.ID] = def.GetPredecessors(node.ID)
	}

	// Track running nodes and results
	var mu sync.Mutex
	running := make(map[string]context.CancelFunc)
	results := make(map[string]*NodeResult)

	// Process pending nodes until all are complete
	pending := e.getReadyNodes(def, exec, predecessors)

	for len(pending) > 0 || len(running) > 0 {
		// Check for cancellation
		select {
		case <-ctx.Done():
			// Cancel all running nodes
			mu.Lock()
			for _, cancel := range running {
				cancel()
			}
			mu.Unlock()
			exec.Cancel()
			_ = e.store.SaveExecution(exec)
			return ctx.Err()
		default:
		}

		// Start nodes while we have pool capacity
		mu.Lock()
		for len(pending) > 0 && len(running) < e.poolSize {
			nodeID := pending[0]
			pending = pending[1:]
			e.startNode(ctx, def, exec, nodeID, predecessors, &mu, running, results)
		}
		mu.Unlock()

		// Wait a bit for nodes to complete
		time.Sleep(10 * time.Millisecond)

		// Check for completed nodes and update state
		mu.Lock()
		completed := make([]string, 0)
		for nodeID, result := range results {
			if result != nil && result.Status != NodeResultStatusRunning {
				completed = append(completed, nodeID)
			}
		}
		for _, nodeID := range completed {
			delete(results, nodeID)
			if cancel, ok := running[nodeID]; ok {
				cancel()
			}
			delete(running, nodeID)
		}
		mu.Unlock()

		// Process completed nodes
		for _, nodeID := range completed {
			e.processNodeResult(ctx, def, exec, nodeID, predecessors, results)
			_ = e.store.SaveExecution(exec)
		}

		// Check if workflow is terminal
		if exec.IsTerminal() {
			break
		}

		// Get new ready nodes
		pending = e.getReadyNodes(def, exec, predecessors)
	}

	return nil
}

// getReadyNodes returns nodes that are ready to run based on policy evaluation
func (e *PoolExecutor) getReadyNodes(def *core.WorkflowDefinition, exec *core.WorkflowExecution, predecessors map[string]map[string]bool) []string {
	var ready []string

	for _, node := range def.Nodes {
		// Skip if already completed or running
		state := exec.GetNodeState(node.ID)
		if state == core.NodeStatusSuccess || state == core.NodeStatusFailed || state == core.NodeStatusRunning {
			continue
		}

		// Get predecessors and their states
		preds := predecessors[node.ID]
		predStates := make(map[string]core.NodeStatus)
		for predID := range preds {
			predStates[predID] = exec.GetNodeState(predID)
		}

		// Get the policy from incoming transitions
		transitions := def.GetTransitionsTo(node.ID)
		policy := core.GetPolicy("all_success") // Default
		for _, t := range transitions {
			if t.Policy != "" {
				policy = core.GetPolicy(t.Policy)
				break
			}
		}

		// Evaluate policy
		canRun, err := policy.ShouldRun(predStates)
		if err != nil {
			continue // Skip on error
		}
		if canRun {
			ready = append(ready, node.ID)
		}
	}

	return ready
}

// startNode starts execution of a node in a goroutine
func (e *PoolExecutor) startNode(ctx context.Context, def *core.WorkflowDefinition, exec *core.WorkflowExecution, nodeID string, predecessors map[string]map[string]bool, mu *sync.Mutex, running map[string]context.CancelFunc, results map[string]*NodeResult) {
	node := def.GetNode(nodeID)
	if node == nil {
		return
	}

	// Create context for this node
	nodeCtx, cancel := context.WithCancel(ctx)

	// Mark as running
	exec.SetNodeState(nodeID, core.NodeStatusRunning)
	mu.Lock()
	running[nodeID] = cancel
	mu.Unlock()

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

	// Record node entered event
	_ = exec.AddEvent(core.EventNodeEntered, node.ID, &core.NodeEnteredPayload{Input: input})
	_ = e.store.SaveExecution(exec)

	// Get executor
	nodeExecutor, ok := e.nodeExecutors[node.Type]
	if !ok {
		result := &NodeResult{
			Status: NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("no executor for node type '%s'", node.Type),
		}
		mu.Lock()
		results[nodeID] = result
		mu.Unlock()
		return
	}

	// Execute in goroutine
	go func() {
		result, err := nodeExecutor.Execute(nodeCtx, execCtx, node, input)
		mu.Lock()
		if err != nil {
			results[nodeID] = &NodeResult{
				Status: NodeResultStatusFailed,
				Error:  err,
			}
		} else {
			results[nodeID] = result
		}
		mu.Unlock()
	}()
}

// processNodeResult handles the result of a completed node
func (e *PoolExecutor) processNodeResult(ctx context.Context, def *core.WorkflowDefinition, exec *core.WorkflowExecution, nodeID string, predecessors map[string]map[string]bool, results map[string]*NodeResult) {
	node := def.GetNode(nodeID)
	if node == nil {
		return
	}

	result, ok := results[nodeID]
	if !ok {
		return
	}

	switch result.Status {
	case NodeResultStatusSuccess:
		exec.SetNodeState(nodeID, core.NodeStatusSuccess)
		_ = exec.AddEvent(core.EventNodeCompleted, node.ID, &core.NodeCompletedPayload{Output: result.Output})

		// Merge output to variables
		if len(node.OutputMapping) > 0 && result.Output != nil {
			for k, mapping := range node.OutputMapping {
				if len(mapping) > 2 && mapping[0] == '{' && mapping[len(mapping)-1] == '}' {
					varName := mapping[1 : len(mapping)-1]
					exec.State.Variables.Set(varName, result.Output[k])
				}
			}
		}

		// Check if all nodes are done
		if e.allNodesComplete(def, exec) {
			exec.Complete()
			_ = exec.AddEvent(core.EventWorkflowCompleted, "", nil)
		}

	case NodeResultStatusFailed:
		exec.SetNodeState(nodeID, core.NodeStatusFailed)
		_ = exec.AddEvent(core.EventNodeFailed, node.ID, &core.NodeFailedPayload{
			Error:   result.Error.Error(),
			Attempt: exec.Attempt,
		})

		// Check if all nodes are done (with failures)
		if e.allNodesComplete(def, exec) {
			exec.Fail(result.Error)
		}

	case NodeResultStatusBlock:
		// Handle blocking (timers, activities waiting, etc.)
		exec.SetNodeState(nodeID, core.NodeStatusRunning)
		exec.Block(&core.BlockedOn{
			Type:    result.Block.Type,
			NodeID:  result.Block.NodeID,
			Details: result.Block.Details,
			FireAt:  result.Block.FireAt,
		})
		_ = exec.AddEvent(core.EventNodeBlocked, node.ID, &core.NodeBlockedPayload{
			BlockerType: result.Block.Type,
			Details:     "node blocked",
		})
		// For blocked nodes, we keep them in running state and they'll be retried when unblocked
	}
}

// allNodesComplete checks if all nodes in the workflow have reached a terminal state
func (e *PoolExecutor) allNodesComplete(def *core.WorkflowDefinition, exec *core.WorkflowExecution) bool {
	for _, node := range def.Nodes {
		state := exec.GetNodeState(node.ID)
		if state != core.NodeStatusSuccess && state != core.NodeStatusFailed {
			return false
		}
	}
	return true
}

// ExecuteBlocking executes a blocked workflow (called when unblocking)
func (e *PoolExecutor) ExecuteBlocking(ctx context.Context, exec *core.WorkflowExecution, def *core.WorkflowDefinition) error {
	if exec.State.Status != core.StatusBlocked {
		return core.ErrExecutionFailed("execution is not blocked")
	}

	// Unblock and continue
	exec.Unblock()
	_ = exec.AddEvent(core.EventNodeUnblocked, exec.State.BlockedOn.NodeID, nil)

	return e.Execute(ctx, exec, def)
}

// ==========================================
// Legacy sequential executor (kept for compatibility)
// ==========================================

// Executor runs workflow executions sequentially
type Executor struct {
	nodeExecutors map[core.NodeType]NodeExecutor
	store         store.Store
}

// NewExecutor creates a new executor (legacy interface, uses poolSize=1)
func NewExecutor(store store.Store) *Executor {
	return &Executor{
		nodeExecutors: make(map[core.NodeType]NodeExecutor),
		store:         store,
	}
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

// RegisterExecutor registers a node executor for a specific type (legacy)
func (e *Executor) RegisterExecutor(nodeType core.NodeType, executor NodeExecutor) {
	e.nodeExecutors[nodeType] = executor
}

// ExecuteBlocking executes a blocked workflow (legacy)
func (e *Executor) ExecuteBlocking(ctx context.Context, exec *core.WorkflowExecution, def *core.WorkflowDefinition) error {
	if exec.State.Status != core.StatusBlocked {
		return core.ErrExecutionFailed("execution is not blocked")
	}

	// Unblock and continue
	exec.Unblock()
	_ = exec.AddEvent(core.EventNodeUnblocked, exec.State.BlockedOn.NodeID, nil)

	return e.Execute(ctx, exec, def)
}
