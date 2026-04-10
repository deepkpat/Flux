package store

import (
	"github.com/deepkpat/flux/pkg/flux/core"
)

// Store defines the interface for persisting workflow definitions and executions
type Store interface {
	// Workflow Definitions
	SaveWorkflowDefinition(def *core.WorkflowDefinition) error
	GetWorkflowDefinition(id string) (*core.WorkflowDefinition, error)
	GetWorkflowDefinitionVersion(id, version string) (*core.WorkflowDefinition, error)
	ListWorkflowDefinitions() ([]*core.WorkflowDefinition, error)
	DeleteWorkflowDefinition(id string) error

	// Workflow Executions
	SaveExecution(exec *core.WorkflowExecution) error
	GetExecution(id string) (*core.WorkflowExecution, error)
	ListExecutions(workflowID string) ([]*core.WorkflowExecution, error)
	ListRunningExecutions(workflowID string) ([]*core.WorkflowExecution, error)
	DeleteExecution(id string) error

	// Lifecycle hooks (optional implementations can be no-ops)
	Close() error
}
