package core

import "time"

// NodeType defines the type of node in a workflow graph
type NodeType string

const (
	NodeTypeActivity  NodeType = "activity"
	NodeTypeWorkflow  NodeType = "workflow"
	NodeTypeCondition NodeType = "condition"
	NodeTypeTimer     NodeType = "timer"
	NodeTypeEmpty     NodeType = "empty"
)

// Trigger defines when a transition should be taken
type Trigger string

const (
	TriggerDefault Trigger = "default" // Always follows this transition
	TriggerSuccess Trigger = "success" // On node success
	TriggerFailure Trigger = "failure" // On node failure
	TriggerCancel  Trigger = "cancel"  // On workflow cancellation
)

// Status represents the state of a workflow execution
type Status string

const (
	StatusCreated   Status = "created"
	StatusRunning   Status = "running"
	StatusBlocked   Status = "blocked"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
)

// NodeConfig holds type-specific configuration for a node
// Only one field should be non-nil based on NodeType
type NodeConfig struct {
	// ActivityConfig for activity nodes
	ActivityConfig *ActivityConfig `json:"activity_config,omitempty"`

	// WorkflowConfig for sub-workflow nodes
	WorkflowConfig *WorkflowConfig `json:"workflow_config,omitempty"`

	// ConditionConfig for condition nodes
	ConditionConfig *ConditionConfig `json:"condition_config,omitempty"`

	// TimerConfig for timer/delay nodes
	TimerConfig *TimerConfig `json:"timer_config,omitempty"`
}

// ActivityConfig defines an activity task configuration
type ActivityConfig struct {
	Handler string                 `json:"handler"` // Name of the activity handler to invoke
	Input   map[string]interface{} `json:"input"`   // Static input parameters
	Timeout *time.Duration         `json:"timeout"` // Execution timeout
	Retry   *RetryConfig           `json:"retry"`   // Retry policy
}

// RetryConfig defines retry behavior
type RetryConfig struct {
	MaxAttempts       int           `json:"max_attempts"`       // Max retry attempts
	InitialDelay      time.Duration `json:"initial_delay"`      // Initial delay between retries
	MaxDelay          time.Duration `json:"max_delay"`          // Max delay cap
	BackoffMultiplier float64       `json:"backoff_multiplier"` // Exponential backoff multiplier
}

// WorkflowConfig defines a sub-workflow call configuration
type WorkflowConfig struct {
	WorkflowID string                 `json:"workflow_id"` // Target workflow definition ID
	Version    string                 `json:"version"`     // Target workflow version
	Input      map[string]interface{} `json:"input"`       // Input to pass to child workflow
}

// ConditionConfig defines branching logic
type ConditionConfig struct {
	Expression string            `json:"expression"` // Boolean expression (simple: {{variable}} == "value")
	Branches   []ConditionBranch `json:"branches"`   // Branch definitions
}

// ConditionBranch defines a single branch in a condition node
type ConditionBranch struct {
	Name      string `json:"name"`      // Branch name (e.g., "true", "false")
	NodeID    string `json:"node_id"`   // Target node ID for this branch
	Condition string `json:"condition"` // Optional additional condition
}

// TimerConfig defines timer/delay configuration
type TimerConfig struct {
	Duration time.Duration `json:"duration"` // How long to wait
}

// Node represents a vertex in the workflow graph
type Node struct {
	ID            string            `json:"id"`             // Unique identifier within workflow
	Type          NodeType          `json:"type"`           // Node type
	Name          string            `json:"name"`           // Human-readable name
	Description   string            `json:"description"`    // Optional description
	Config        *NodeConfig       `json:"config"`         // Type-specific configuration
	InputMapping  map[string]string `json:"input_mapping"`  // Variable bindings for input
	OutputMapping map[string]string `json:"output_mapping"` // Variable bindings for output
}

// Transition represents a directed edge between nodes
type Transition struct {
	FromNode string  `json:"from_node"` // Source node ID
	ToNode   string  `json:"to_node"`   // Target node ID
	On       Trigger `json:"on"`        // When this transition applies
	Policy   string  `json:"policy"`    // Run policy: "all_success", "at_least_one", "any_success", "always"
}

// WorkflowDefinition defines a workflow blueprint
type WorkflowDefinition struct {
	ID          string        `json:"id"`          // Unique workflow ID
	Name        string        `json:"name"`        // Human-readable name
	Version     string        `json:"version"`     // Version string
	Description string        `json:"description"` // Optional description
	Nodes       []*Node       `json:"nodes"`       // All nodes in the workflow
	Transitions []*Transition `json:"transitions"` // All transitions
	StartNode   string        `json:"start_node"`  // Starting node ID
	CreatedAt   time.Time     `json:"created_at"`  // Creation timestamp
	UpdatedAt   time.Time     `json:"updated_at"`  // Last update timestamp
}

// GetNode returns a node by ID
func (w *WorkflowDefinition) GetNode(id string) *Node {
	for _, n := range w.Nodes {
		if n.ID == id {
			return n
		}
	}
	return nil
}

// GetTransitionsFrom returns all transitions originating from a node
func (w *WorkflowDefinition) GetTransitionsFrom(nodeID string) []*Transition {
	var result []*Transition
	for _, t := range w.Transitions {
		if t.FromNode == nodeID {
			result = append(result, t)
		}
	}
	return result
}

// GetTransition returns the transition for a specific trigger
func (w *WorkflowDefinition) GetTransition(nodeID string, trigger Trigger) *Transition {
	for _, t := range w.Transitions {
		if t.FromNode == nodeID && t.On == trigger {
			return t
		}
	}
	return nil
}

// GetPredecessors returns all node IDs that are predecessors to the given node
func (w *WorkflowDefinition) GetPredecessors(nodeID string) map[string]bool {
	predecessors := make(map[string]bool)
	for _, t := range w.Transitions {
		if t.ToNode == nodeID {
			predecessors[t.FromNode] = true
		}
	}
	return predecessors
}

// GetSuccessors returns all node IDs that are successors to the given node
func (w *WorkflowDefinition) GetSuccessors(nodeID string) []string {
	var successors []string
	seen := make(map[string]bool)
	for _, t := range w.Transitions {
		if t.FromNode == nodeID && !seen[t.ToNode] {
			successors = append(successors, t.ToNode)
			seen[t.ToNode] = true
		}
	}
	return successors
}

// GetTransitionsTo returns all transitions targeting a specific node
func (w *WorkflowDefinition) GetTransitionsTo(nodeID string) []*Transition {
	var result []*Transition
	for _, t := range w.Transitions {
		if t.ToNode == nodeID {
			result = append(result, t)
		}
	}
	return result
}

// Validate validates the workflow definition
func (w *WorkflowDefinition) Validate() error {
	if w.ID == "" {
		return ErrValidationFailed("workflow ID is required")
	}
	if w.Name == "" {
		return ErrValidationFailed("workflow name is required")
	}
	if w.StartNode == "" {
		return ErrValidationFailed("start node is required")
	}

	// Verify start node exists
	if w.GetNode(w.StartNode) == nil {
		return ErrValidationFailed("start node '%s' not found", w.StartNode)
	}

	// Verify all transition targets exist
	nodeIDs := make(map[string]bool)
	for _, n := range w.Nodes {
		nodeIDs[n.ID] = true
	}
	for _, t := range w.Transitions {
		if !nodeIDs[t.FromNode] {
			return ErrValidationFailed("transition from node '%s' not found", t.FromNode)
		}
		if !nodeIDs[t.ToNode] {
			return ErrValidationFailed("transition to node '%s' not found", t.ToNode)
		}
	}

	return nil
}
