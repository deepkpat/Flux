package core

import (
	"testing"
)

func TestWorkflowDefinition_GetNode(t *testing.T) {
	workflow := &WorkflowDefinition{
		Nodes: []*Node{
			{ID: "a", Name: "Node A"},
			{ID: "b", Name: "Node B"},
		},
	}

	node := workflow.GetNode("a")
	if node == nil || node.Name != "Node A" {
		t.Error("expected to find node A")
	}

	node = workflow.GetNode("c")
	if node != nil {
		t.Error("expected nil for non-existent node")
	}
}

func TestWorkflowDefinition_GetTransitionsFrom(t *testing.T) {
	workflow := &WorkflowDefinition{
		Transitions: []*Transition{
			{FromNode: "a", ToNode: "b", On: TriggerSuccess},
			{FromNode: "a", ToNode: "c", On: TriggerFailure},
		},
	}

	transitions := workflow.GetTransitionsFrom("a")
	if len(transitions) != 2 {
		t.Errorf("expected 2 transitions from a, got %d", len(transitions))
	}

	transitions = workflow.GetTransitionsFrom("b")
	if len(transitions) != 0 {
		t.Errorf("expected 0 transitions from b, got %d", len(transitions))
	}
}

func TestWorkflowDefinition_GetTransition(t *testing.T) {
	workflow := &WorkflowDefinition{
		Transitions: []*Transition{
			{FromNode: "a", ToNode: "b", On: TriggerSuccess},
			{FromNode: "a", ToNode: "c", On: TriggerFailure},
		},
	}

	transition := workflow.GetTransition("a", TriggerSuccess)
	if transition == nil || transition.ToNode != "b" {
		t.Error("expected to find success transition from a to b")
	}

	transition = workflow.GetTransition("a", TriggerFailure)
	if transition == nil || transition.ToNode != "c" {
		t.Error("expected to find failure transition from a to c")
	}

	transition = workflow.GetTransition("b", TriggerSuccess)
	if transition != nil {
		t.Error("expected nil for non-existent transition")
	}
}

func TestWorkflowDefinition_GetPredecessors(t *testing.T) {
	workflow := &WorkflowDefinition{
		Transitions: []*Transition{
			{FromNode: "a", ToNode: "x"},
			{FromNode: "b", ToNode: "x"},
			{FromNode: "c", ToNode: "x"},
			{FromNode: "a", ToNode: "y"},
		},
	}

	predecessors := workflow.GetPredecessors("x")
	if len(predecessors) != 3 {
		t.Errorf("expected 3 predecessors for x, got %d", len(predecessors))
	}
	if !predecessors["a"] || !predecessors["b"] || !predecessors["c"] {
		t.Error("expected a, b, c as predecessors of x")
	}

	predecessors = workflow.GetPredecessors("y")
	if len(predecessors) != 1 || !predecessors["a"] {
		t.Error("expected only a as predecessor of y")
	}

	predecessors = workflow.GetPredecessors("a")
	if len(predecessors) != 0 {
		t.Error("expected no predecessors for start node a")
	}
}

func TestWorkflowDefinition_GetSuccessors(t *testing.T) {
	workflow := &WorkflowDefinition{
		Transitions: []*Transition{
			{FromNode: "a", ToNode: "b"},
			{FromNode: "a", ToNode: "c"},
			{FromNode: "a", ToNode: "c"}, // duplicate should be deduplicated
		},
	}

	successors := workflow.GetSuccessors("a")
	if len(successors) != 2 {
		t.Errorf("expected 2 successors for a, got %d", len(successors))
	}

	successors = workflow.GetSuccessors("b")
	if len(successors) != 0 {
		t.Error("expected no successors for end node b")
	}
}

func TestWorkflowDefinition_GetTransitionsTo(t *testing.T) {
	workflow := &WorkflowDefinition{
		Transitions: []*Transition{
			{FromNode: "a", ToNode: "x", On: TriggerSuccess},
			{FromNode: "b", ToNode: "x", On: TriggerSuccess},
			{FromNode: "c", ToNode: "x", On: TriggerFailure},
		},
	}

	transitions := workflow.GetTransitionsTo("x")
	if len(transitions) != 3 {
		t.Errorf("expected 3 transitions to x, got %d", len(transitions))
	}

	transitions = workflow.GetTransitionsTo("a")
	if len(transitions) != 0 {
		t.Error("expected no transitions to start node a")
	}
}

func TestWorkflowDefinition_Validate(t *testing.T) {
	tests := []struct {
		name      string
		workflow  *WorkflowDefinition
		expectErr bool
	}{
		{
			name: "valid workflow",
			workflow: &WorkflowDefinition{
				ID:        "test",
				Name:      "Test",
				StartNode: "a",
				Nodes: []*Node{
					{ID: "a", Type: NodeTypeEmpty},
					{ID: "b", Type: NodeTypeEmpty},
				},
				Transitions: []*Transition{
					{FromNode: "a", ToNode: "b"},
				},
			},
			expectErr: false,
		},
		{
			name: "missing ID",
			workflow: &WorkflowDefinition{
				Name:      "Test",
				StartNode: "a",
			},
			expectErr: true,
		},
		{
			name: "missing name",
			workflow: &WorkflowDefinition{
				ID:        "test",
				StartNode: "a",
			},
			expectErr: true,
		},
		{
			name: "missing start node",
			workflow: &WorkflowDefinition{
				ID:   "test",
				Name: "Test",
			},
			expectErr: true,
		},
		{
			name: "start node not found",
			workflow: &WorkflowDefinition{
				ID:        "test",
				Name:      "Test",
				StartNode: "nonexistent",
				Nodes: []*Node{
					{ID: "a", Type: NodeTypeEmpty},
				},
			},
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.workflow.Validate()
			if tt.expectErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}
