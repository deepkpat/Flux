package core

import (
	"encoding/json"
	"fmt"
	"time"
)

// EventType represents the type of event in workflow history
type EventType string

const (
	EventWorkflowStarted   EventType = "workflow_started"
	EventWorkflowCompleted EventType = "workflow_completed"
	EventWorkflowFailed    EventType = "workflow_failed"
	EventWorkflowCancelled EventType = "workflow_cancelled"
	EventNodeEntered       EventType = "node_entered"
	EventNodeCompleted     EventType = "node_completed"
	EventNodeFailed        EventType = "node_failed"
	EventNodeBlocked       EventType = "node_blocked"
	EventNodeUnblocked     EventType = "node_unblocked"
	EventTimerFired        EventType = "timer_fired"
	EventTransition        EventType = "transition"
)

// Event represents something that happened in the workflow
type Event struct {
	ID         string          `json:"id"`          // Unique event ID
	Type       EventType       `json:"type"`        // Event type
	Timestamp  time.Time       `json:"timestamp"`   // When it happened
	NodeID     string          `json:"node_id"`     // Associated node (if any)
	Payload    json.RawMessage `json:"payload"`     // Event-specific data
	WorkflowID string          `json:"workflow_id"` // Workflow execution ID
	Attempt    int             `json:"attempt"`     // Attempt number for retries
}

// EventPayload is a marker interface for event payloads
type EventPayload interface {
	eventPayloadMarker()
}

// NodeEnteredPayload payload for node entered event
type NodeEnteredPayload struct {
	Input map[string]interface{} `json:"input"`
}

// NodeCompletedPayload payload for node completed event
type NodeCompletedPayload struct {
	Output map[string]interface{} `json:"output"`
}

// NodeFailedPayload payload for node failed event
type NodeFailedPayload struct {
	Error   string `json:"error"`
	Attempt int    `json:"attempt"`
}

// NodeBlockedPayload payload for node blocked event
type NodeBlockedPayload struct {
	BlockerType string `json:"blocker_type"` // "timer", "activity", "signal", etc.
	Details     string `json:"details"`
}

// TimerFiredPayload payload for timer fired event
type TimerFiredPayload struct {
	TimerNodeID string `json:"timer_node_id"`
}

// TransitionPayload payload for transition event
type TransitionPayload struct {
	FromNode string  `json:"from_node"`
	ToNode   string  `json:"to_node"`
	Trigger  Trigger `json:"trigger"`
}

// WorkflowFailedPayload payload for workflow failed event
type WorkflowFailedPayload struct {
	Error string `json:"error"`
}

// WorkflowCompletedPayload payload for workflow completed event
type WorkflowCompletedPayload struct {
	Output map[string]interface{} `json:"output"`
}

func (*NodeEnteredPayload) eventPayloadMarker()       {}
func (*NodeCompletedPayload) eventPayloadMarker()     {}
func (*NodeFailedPayload) eventPayloadMarker()        {}
func (*NodeBlockedPayload) eventPayloadMarker()       {}
func (*TimerFiredPayload) eventPayloadMarker()        {}
func (*TransitionPayload) eventPayloadMarker()        {}
func (*WorkflowFailedPayload) eventPayloadMarker()    {}
func (*WorkflowCompletedPayload) eventPayloadMarker() {}

// EventSerializer provides JSON serialization for events
func EventToJSON(e *Event) ([]byte, error) {
	return json.Marshal(e)
}

func EventFromJSON(data []byte) (*Event, error) {
	var e Event
	err := json.Unmarshal(data, &e)
	return &e, err
}

// BlockedOn represents what the execution is waiting on
type BlockedOn struct {
	Type    string                 `json:"type"`    // "timer", "activity", "signal", "child_workflow"
	NodeID  string                 `json:"node_id"` // Which node is blocked
	Details map[string]interface{} `json:"details"` // Additional details
	FireAt  *time.Time             `json:"fire_at"` // For timers: when to fire
}

// ExecutionState represents the runtime state of a workflow execution
type ExecutionState struct {
	Status      Status                `json:"status"`       // Current status
	CurrentNode string                `json:"current_node"` // Currently executing node
	Variables   Variables             `json:"variables"`    // Workflow variables/scope
	History     []Event               `json:"history"`      // Event-sourced history
	BlockedOn   *BlockedOn            `json:"blocked_on"`   // What we're waiting on (if any)
	StartedAt   time.Time             `json:"started_at"`   // When execution started
	UpdatedAt   time.Time             `json:"updated_at"`   // Last update time
	NodeStates  map[string]NodeStatus `json:"node_states"`  // Global state of all executed nodes
}

// Variables holds workflow variables with helper methods
type Variables map[string]interface{}

// Get retrieves a variable value
func (v Variables) Get(key string) (interface{}, bool) {
	val, ok := v[key]
	return val, ok
}

// Set sets a variable value
func (v Variables) Set(key string, value interface{}) {
	v[key] = value
}

// GetString retrieves a string variable
func (v Variables) GetString(key string) (string, bool) {
	if val, ok := v[key]; ok {
		if s, ok := val.(string); ok {
			return s, true
		}
	}
	return "", false
}

// GetInt retrieves an int variable
func (v Variables) GetInt(key string) (int, bool) {
	if val, ok := v[key]; ok {
		switch v := val.(type) {
		case int:
			return v, true
		case float64:
			return int(v), true
		}
	}
	return 0, false
}

// GetBool retrieves a bool variable
func (v Variables) GetBool(key string) (bool, bool) {
	if val, ok := v[key]; ok {
		if b, ok := val.(bool); ok {
			return b, true
		}
	}
	return false, false
}

// Merge merges another variables map into this one
func (v Variables) Merge(other Variables) {
	for k, val := range other {
		v[k] = val
	}
}

// Copy creates a shallow copy of variables
func (v Variables) Copy() Variables {
	result := make(Variables, len(v))
	for k, val := range v {
		result[k] = val
	}
	return result
}

// WorkflowExecution represents a running or completed workflow instance
type WorkflowExecution struct {
	ID              string         `json:"id"`               // Unique execution ID
	WorkflowID      string         `json:"workflow_id"`      // Workflow definition ID
	WorkflowVersion string         `json:"workflow_version"` // Workflow definition version
	State           ExecutionState `json:"state"`            // Current execution state
	Attempt         int            `json:"attempt"`          // Current attempt (for retries)
	CreatedAt       time.Time      `json:"created_at"`       // When execution was created
	StartedAt       *time.Time     `json:"started_at"`       // When execution started
	CompletedAt     *time.Time     `json:"completed_at"`     // When execution completed
}

// NewWorkflowExecution creates a new workflow execution
func NewWorkflowExecution(id, workflowID, version string) *WorkflowExecution {
	now := time.Now()
	return &WorkflowExecution{
		ID:              id,
		WorkflowID:      workflowID,
		WorkflowVersion: version,
		State: ExecutionState{
			Status:     StatusCreated,
			Variables:  make(Variables),
			History:    make([]Event, 0),
			StartedAt:  now,
			UpdatedAt:  now,
			NodeStates: make(map[string]NodeStatus),
		},
		Attempt:   1,
		CreatedAt: now,
	}
}

// AddEvent adds an event to the execution history
func (e *WorkflowExecution) AddEvent(eventType EventType, nodeID string, payload EventPayload) error {
	event := Event{
		ID:         generateEventID(),
		Type:       eventType,
		Timestamp:  time.Now(),
		NodeID:     nodeID,
		WorkflowID: e.ID,
		Attempt:    e.Attempt,
	}

	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		event.Payload = data
	}

	e.State.History = append(e.State.History, event)
	e.State.UpdatedAt = time.Now()
	return nil
}

// AddEventRaw adds a raw event to the history
func (e *WorkflowExecution) AddEventRaw(eventType EventType, nodeID string, payload json.RawMessage) error {
	event := Event{
		ID:         generateEventID(),
		Type:       eventType,
		Timestamp:  time.Now(),
		NodeID:     nodeID,
		WorkflowID: e.ID,
		Attempt:    e.Attempt,
		Payload:    payload,
	}

	e.State.History = append(e.State.History, event)
	e.State.UpdatedAt = time.Now()
	return nil
}

// GetEventsByType returns all events of a specific type
func (e *WorkflowExecution) GetEventsByType(eventType EventType) []Event {
	var result []Event
	for _, ev := range e.State.History {
		if ev.Type == eventType {
			result = append(result, ev)
		}
	}
	return result
}

// GetLastNodeEvent returns the last event for a specific node
func (e *WorkflowExecution) GetLastNodeEvent(nodeID string, eventTypes ...EventType) *Event {
	for i := len(e.State.History) - 1; i >= 0; i-- {
		ev := e.State.History[i]
		if ev.NodeID == nodeID {
			for _, t := range eventTypes {
				if ev.Type == t {
					return &ev
				}
			}
		}
	}
	return nil
}

// Start marks the execution as started
func (e *WorkflowExecution) Start() {
	now := time.Now()
	e.StartedAt = &now
	e.State.Status = StatusRunning
	e.State.UpdatedAt = now
}

// Complete marks the execution as completed
func (e *WorkflowExecution) Complete() {
	now := time.Now()
	e.CompletedAt = &now
	e.State.Status = StatusCompleted
	e.State.UpdatedAt = now
}

// Fail marks the execution as failed
func (e *WorkflowExecution) Fail(err error) {
	now := time.Now()
	e.CompletedAt = &now
	e.State.Status = StatusFailed
	e.State.UpdatedAt = now

	// Add failure event
	_ = e.AddEvent(EventWorkflowFailed, "", &WorkflowFailedPayload{Error: err.Error()})
}

// Cancel marks the execution as cancelled
func (e *WorkflowExecution) Cancel() {
	now := time.Now()
	e.CompletedAt = &now
	e.State.Status = StatusCancelled
	e.State.UpdatedAt = now

	_ = e.AddEvent(EventWorkflowCancelled, "", nil)
}

// Block blocks the execution on a specific condition
func (e *WorkflowExecution) Block(blocker *BlockedOn) {
	e.State.Status = StatusBlocked
	e.State.BlockedOn = blocker
	e.State.UpdatedAt = time.Now()
}

// Unblock unblocks the execution
func (e *WorkflowExecution) Unblock() {
	e.State.BlockedOn = nil
	e.State.Status = StatusRunning
	e.State.UpdatedAt = time.Now()
}

// IsTerminal returns true if the execution is in a terminal state
func (e *WorkflowExecution) IsTerminal() bool {
	switch e.State.Status {
	case StatusCompleted, StatusFailed, StatusCancelled:
		return true
	}
	return false
}

// SetNodeState sets the state of a node
func (e *WorkflowExecution) SetNodeState(nodeID string, status NodeStatus) {
	if e.State.NodeStates == nil {
		e.State.NodeStates = make(map[string]NodeStatus)
	}
	e.State.NodeStates[nodeID] = status
}

// GetNodeState returns the state of a node
func (e *WorkflowExecution) GetNodeState(nodeID string) NodeStatus {
	if e.State.NodeStates == nil {
		return NodeStatusPending
	}
	status, ok := e.State.NodeStates[nodeID]
	if !ok {
		return NodeStatusPending
	}
	return status
}

// GetNodeStates returns all node states
func (e *WorkflowExecution) GetNodeStates() map[string]NodeStatus {
	if e.State.NodeStates == nil {
		return make(map[string]NodeStatus)
	}
	return e.State.NodeStates
}

// generateEventID generates a unique event ID
func generateEventID() string {
	return fmt.Sprintf("evt_%d_%d", time.Now().UnixNano(), time.Now().Nanosecond())
}
