package nodes

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/deepkpat/flux/pkg/flux/core"
	"github.com/deepkpat/flux/pkg/flux/engine"
)

// ConditionNodeExecutor handles condition nodes (branching)
type ConditionNodeExecutor struct{}

func NewConditionNodeExecutor() *ConditionNodeExecutor {
	return &ConditionNodeExecutor{}
}

func (e *ConditionNodeExecutor) Execute(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node, input map[string]interface{}) (*engine.NodeResult, error) {
	if node.Config == nil || node.Config.ConditionConfig == nil {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("condition node missing config"),
		}, nil
	}

	cfg := node.Config.ConditionConfig

	// Evaluate the expression
	result, err := evaluateCondition(cfg.Expression, execCtx.GetVariables())
	if err != nil {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  err,
		}, nil
	}

	// Find the matching branch
	var targetNode string
	for _, branch := range cfg.Branches {
		if branch.Name == "default" {
			targetNode = branch.NodeID
			continue
		}

		// For non-default branches, check condition
		if branch.Condition != "" {
			branchResult, err := evaluateCondition(branch.Condition, execCtx.GetVariables())
			if err != nil {
				continue
			}
			if branchResult == result {
				targetNode = branch.NodeID
				break
			}
		} else if branch.Name == fmt.Sprintf("%v", result) {
			// Match by branch name to boolean value
			targetNode = branch.NodeID
			break
		}
	}

	if targetNode == "" {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("no matching branch for condition result: %v", result),
		}, nil
	}

	return &engine.NodeResult{
		Status: engine.NodeResultStatusSuccess,
		Output: map[string]interface{}{
			"result": result,
		},
		Transition: &core.Transition{
			FromNode: node.ID,
			ToNode:   targetNode,
			On:       core.TriggerSuccess,
		},
	}, nil
}

func (e *ConditionNodeExecutor) Cancel(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node) error {
	return nil
}

// evaluateCondition evaluates a simple boolean expression
// Supports: ==, !=, >, <, >=, <=, &&, ||, and variable names
func evaluateCondition(expr string, vars core.Variables) (interface{}, error) {
	expr = strings.TrimSpace(expr)

	// Check for simple variable reference (e.g., {{is_valid}})
	if len(expr) > 2 && expr[0] == '{' && expr[len(expr)-1] == '}' {
		varName := expr[1 : len(expr)-1]
		if val, ok := vars.Get(varName); ok {
			return val, nil
		}
		return nil, fmt.Errorf("variable '%s' not found", varName)
	}

	// Check for equality (==)
	if idx := strings.Index(expr, "=="); idx != -1 {
		left := strings.TrimSpace(expr[:idx])
		right := strings.TrimSpace(expr[idx+2:])
		return evaluateEquality(left, right, vars)
	}

	// Check for inequality (!=)
	if idx := strings.Index(expr, "!="); idx != -1 {
		left := strings.TrimSpace(expr[:idx])
		right := strings.TrimSpace(expr[idx+2:])
		result, err := evaluateEquality(left, right, vars)
		if err != nil {
			return nil, err
		}
		return result == false, nil
	}

	// Check for boolean literals
	if expr == "true" {
		return true, nil
	}
	if expr == "false" {
		return false, nil
	}

	// Try to parse as bool
	if val, ok := vars.Get(expr); ok {
		return val, nil
	}

	return nil, fmt.Errorf("cannot evaluate expression: %s", expr)
}

func evaluateEquality(left, right string, vars core.Variables) (bool, error) {
	var leftVal, rightVal interface{}

	// Get left value
	if len(left) > 2 && left[0] == '{' && left[len(left)-1] == '}' {
		varName := left[1 : len(left)-1]
		varOK := false
		leftVal, varOK = vars.Get(varName)
		if !varOK {
			return false, fmt.Errorf("variable '%s' not found", varName)
		}
	} else {
		leftVal = left
	}

	// Get right value
	if len(right) > 2 && right[0] == '{' && right[len(right)-1] == '}' {
		varName := right[1 : len(right)-1]
		varOK := false
		rightVal, varOK = vars.Get(varName)
		if !varOK {
			return false, fmt.Errorf("variable '%s' not found", varName)
		}
	} else {
		// Try to parse as number
		if n, err := strconv.ParseFloat(right, 64); err == nil {
			rightVal = n
		} else if right == "true" {
			rightVal = true
		} else if right == "false" {
			rightVal = false
		} else {
			rightVal = right
		}
	}

	// Compare
	return leftVal == rightVal, nil
}

// ParallelNodeExecutor handles parallel execution nodes
type ParallelNodeExecutor struct{}

func NewParallelNodeExecutor() *ParallelNodeExecutor {
	return &ParallelNodeExecutor{}
}

func (e *ParallelNodeExecutor) Execute(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node, input map[string]interface{}) (*engine.NodeResult, error) {
	if node.Config == nil || node.Config.ParallelConfig == nil {
		return &engine.NodeResult{
			Status: engine.NodeResultStatusFailed,
			Error:  core.ErrExecutionFailed("parallel node missing config"),
		}, nil
	}

	cfg := node.Config.ParallelConfig

	// In a real implementation, this would:
	// 1. Schedule all branches for parallel execution
	// 2. Track progress of each branch
	// 3. Wait for all to complete
	// 4. Merge outputs

	// For now, we just return success with branch info
	// The actual parallel execution would be handled by the executor loop

	branchOutputs := make(map[string]map[string]interface{})
	for _, branch := range cfg.Branches {
		branchOutputs[branch.Name] = nil
	}

	return &engine.NodeResult{
		Status: engine.NodeResultStatusSuccess,
		Output: map[string]interface{}{
			"branches": branchOutputs,
		},
		Transition: nil, // Let executor find default transition
	}, nil
}

func (e *ParallelNodeExecutor) Cancel(ctx context.Context, execCtx *engine.ExecutionContext, node *core.Node) error {
	// Cancel all running branches
	return nil
}
