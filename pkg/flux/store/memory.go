package store

import (
	"fmt"
	"sync"
	"time"

	"github.com/deepkpat/flux/pkg/flux/core"
)

// InMemoryStore is a simple in-memory implementation of the Store interface
// Not suitable for production use - use for testing or as a reference implementation
type InMemoryStore struct {
	mu         sync.RWMutex
	workflows  map[string]*core.WorkflowDefinition // id -> definition
	executions map[string]*core.WorkflowExecution  // id -> execution
}

// NewInMemoryStore creates a new in-memory store
func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{
		workflows:  make(map[string]*core.WorkflowDefinition),
		executions: make(map[string]*core.WorkflowExecution),
	}
}

// SaveWorkflowDefinition stores a workflow definition
func (s *InMemoryStore) SaveWorkflowDefinition(def *core.WorkflowDefinition) error {
	if def == nil {
		return core.ErrValidationFailed("workflow definition is nil")
	}
	if def.ID == "" {
		return core.ErrValidationFailed("workflow definition ID is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.workflows[def.ID] = def
	return nil
}

// GetWorkflowDefinition retrieves the latest version of a workflow definition
func (s *InMemoryStore) GetWorkflowDefinition(id string) (*core.WorkflowDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	def, ok := s.workflows[id]
	if !ok {
		return nil, core.ErrNotFound("workflow definition '%s' not found", id)
	}
	return def, nil
}

// GetWorkflowDefinitionVersion retrieves a specific version of a workflow definition
func (s *InMemoryStore) GetWorkflowDefinitionVersion(id, version string) (*core.WorkflowDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	def, ok := s.workflows[id]
	if !ok {
		return nil, core.ErrNotFound("workflow definition '%s' not found", id)
	}
	if def.Version != version {
		return nil, core.ErrNotFound("workflow definition '%s' version '%s' not found", id, version)
	}
	return def, nil
}

// ListWorkflowDefinitions lists all workflow definitions
func (s *InMemoryStore) ListWorkflowDefinitions() ([]*core.WorkflowDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*core.WorkflowDefinition, 0, len(s.workflows))
	for _, def := range s.workflows {
		result = append(result, def)
	}
	return result, nil
}

// DeleteWorkflowDefinition removes a workflow definition
func (s *InMemoryStore) DeleteWorkflowDefinition(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.workflows[id]; !ok {
		return core.ErrNotFound("workflow definition '%s' not found", id)
	}
	delete(s.workflows, id)
	return nil
}

// SaveExecution stores a workflow execution
func (s *InMemoryStore) SaveExecution(exec *core.WorkflowExecution) error {
	if exec == nil {
		return core.ErrValidationFailed("workflow execution is nil")
	}
	if exec.ID == "" {
		return core.ErrValidationFailed("workflow execution ID is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.executions[exec.ID] = exec
	return nil
}

// GetExecution retrieves a workflow execution by ID
func (s *InMemoryStore) GetExecution(id string) (*core.WorkflowExecution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	exec, ok := s.executions[id]
	if !ok {
		return nil, core.ErrNotFound("workflow execution '%s' not found", id)
	}
	return exec, nil
}

// ListExecutions lists all executions for a workflow
func (s *InMemoryStore) ListExecutions(workflowID string) ([]*core.WorkflowExecution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*core.WorkflowExecution, 0)
	for _, exec := range s.executions {
		if exec.WorkflowID == workflowID {
			result = append(result, exec)
		}
	}
	return result, nil
}

// ListRunningExecutions lists all running executions for a workflow
func (s *InMemoryStore) ListRunningExecutions(workflowID string) ([]*core.WorkflowExecution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*core.WorkflowExecution, 0)
	for _, exec := range s.executions {
		if exec.WorkflowID == workflowID && !exec.IsTerminal() {
			result = append(result, exec)
		}
	}
	return result, nil
}

// DeleteExecution removes a workflow execution
func (s *InMemoryStore) DeleteExecution(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.executions[id]; !ok {
		return core.ErrNotFound("workflow execution '%s' not found", id)
	}
	delete(s.executions, id)
	return nil
}

// Close is a no-op for in-memory store
func (s *InMemoryStore) Close() error {
	return nil
}

// Ensure InMemoryStore implements Store
var _ Store = (*InMemoryStore)(nil)

// GenerateExecutionID generates a unique execution ID
func GenerateExecutionID() string {
	return fmt.Sprintf("exec_%d_%d", time.Now().Unix(), time.Now().Nanosecond())
}
