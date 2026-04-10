package core

import (
	"testing"
)

func TestAllSuccessPolicy_NoPredecessors(t *testing.T) {
	policy := &AllSuccessPolicy{}
	predecessors := map[string]NodeStatus{}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run with no predecessors")
	}
}

func TestAllSuccessPolicy_AllSuccess(t *testing.T) {
	policy := &AllSuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusSuccess,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run when all predecessors succeeded")
	}
}

func TestAllSuccessPolicy_OneFailed(t *testing.T) {
	policy := &AllSuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusFailed,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if canRun {
		t.Error("expected not to run when one predecessor failed")
	}
}

func TestAllSuccessPolicy_OnePending(t *testing.T) {
	policy := &AllSuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusPending,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if canRun {
		t.Error("expected not to run when one predecessor is pending")
	}
}

func TestAtLeastOneSuccessPolicy_NoPredecessors(t *testing.T) {
	policy := &AtLeastOneSuccessPolicy{}
	predecessors := map[string]NodeStatus{}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run with no predecessors")
	}
}

func TestAtLeastOneSuccessPolicy_OneSuccess(t *testing.T) {
	policy := &AtLeastOneSuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusFailed,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run when at least one predecessor succeeded")
	}
}

func TestAtLeastOneSuccessPolicy_AllFailed(t *testing.T) {
	policy := &AtLeastOneSuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusFailed,
		"b": NodeStatusFailed,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if canRun {
		t.Error("expected not to run when all predecessors failed")
	}
}

func TestAnySuccessPolicy_NoPredecessors(t *testing.T) {
	policy := &AnySuccessPolicy{}
	predecessors := map[string]NodeStatus{}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run with no predecessors")
	}
}

func TestAnySuccessPolicy_AllComplete(t *testing.T) {
	policy := &AnySuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusFailed,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run when all predecessors are complete (any outcome)")
	}
}

func TestAnySuccessPolicy_OnePending(t *testing.T) {
	policy := &AnySuccessPolicy{}
	predecessors := map[string]NodeStatus{
		"a": NodeStatusSuccess,
		"b": NodeStatusPending,
	}

	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if canRun {
		t.Error("expected not to run when one predecessor is still pending")
	}
}

func TestAlwaysPolicy(t *testing.T) {
	policy := &AlwaysPolicy{}

	// Test with no predecessors
	predecessors := map[string]NodeStatus{}
	canRun, err := policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run with no predecessors")
	}

	// Test with pending predecessors
	predecessors = map[string]NodeStatus{
		"a": NodeStatusPending,
		"b": NodeStatusFailed,
	}
	canRun, err = policy.ShouldRun(predecessors)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !canRun {
		t.Error("expected to run always regardless of predecessors")
	}
}

func TestGetPolicy(t *testing.T) {
	tests := []struct {
		name       string
		policyName string
		expected   string
	}{
		{"all_success", "all_success", "all_success"},
		{"at_least_one_success", "at_least_one_success", "at_least_one_success"},
		{"any_success", "any_success", "any_success"},
		{"always", "always", "always"},
		{"unknown defaults to all_success", "unknown_policy", "all_success"},
		{"empty defaults to all_success", "", "all_success"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := GetPolicy(tt.policyName)
			if policy.Name() != tt.expected {
				t.Errorf("expected policy name %s, got %s", tt.expected, policy.Name())
			}
		})
	}
}

func TestPolicyRegistry(t *testing.T) {
	registry := NewPolicyRegistry()

	// Test default policies exist
	tests := []string{"all_success", "at_least_one_success", "any_success", "always"}
	for _, name := range tests {
		policy, ok := registry.Get(name)
		if !ok {
			t.Errorf("expected to find policy %s", name)
		}
		if policy.Name() != name {
			t.Errorf("expected policy name %s, got %s", name, policy.Name())
		}
	}

	// Test custom policy registration
	customPolicy := &AlwaysPolicy{}
	registry.Register("custom", customPolicy)
	policy, ok := registry.Get("custom")
	if !ok {
		t.Error("expected to find custom policy")
	}
	if policy.Name() != "always" {
		t.Error("custom policy should return AlwaysPolicy.Name()")
	}
}
