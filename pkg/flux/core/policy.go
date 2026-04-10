package core

// NodeStatus represents the state of a node execution
type NodeStatus string

const (
	NodeStatusPending NodeStatus = "pending"
	NodeStatusRunning NodeStatus = "running"
	NodeStatusSuccess NodeStatus = "success"
	NodeStatusFailed  NodeStatus = "failed"
	NodeStatusSkipped NodeStatus = "skipped"
)

// RunPolicy determines if a node is ready to run based on predecessor states
type RunPolicy interface {
	// ShouldRun returns true if the node should execute given the predecessor statuses
	ShouldRun(predecessors map[string]NodeStatus) (bool, error)

	// Name returns the policy name for logging/debugging
	Name() string
}

// AllSuccessPolicy runs only when all predecessors succeeded
type AllSuccessPolicy struct{}

func (p *AllSuccessPolicy) ShouldRun(predecessors map[string]NodeStatus) (bool, error) {
	if len(predecessors) == 0 {
		return true, nil // No predecessors, always run
	}
	for _, status := range predecessors {
		if status != NodeStatusSuccess {
			return false, nil
		}
	}
	return true, nil
}

func (p *AllSuccessPolicy) Name() string { return "all_success" }

// AtLeastOneSuccessPolicy runs when at least one predecessor succeeded
type AtLeastOneSuccessPolicy struct{}

func (p *AtLeastOneSuccessPolicy) ShouldRun(predecessors map[string]NodeStatus) (bool, error) {
	if len(predecessors) == 0 {
		return true, nil
	}
	for _, status := range predecessors {
		if status == NodeStatusSuccess {
			return true, nil
		}
	}
	return false, nil
}

func (p *AtLeastOneSuccessPolicy) Name() string { return "at_least_one_success" }

// AnySuccessPolicy runs when all predecessors are done (regardless of outcome)
// This is useful for "join" nodes that need to wait for all branches
type AnySuccessPolicy struct{}

func (p *AnySuccessPolicy) ShouldRun(predecessors map[string]NodeStatus) (bool, error) {
	if len(predecessors) == 0 {
		return true, nil
	}
	for _, status := range predecessors {
		if status == NodeStatusPending || status == NodeStatusRunning {
			return false, nil
		}
	}
	return true, nil
}

func (p *AnySuccessPolicy) Name() string { return "any_success" }

// AlwaysPolicy runs regardless of predecessor state
// Useful for start nodes or nodes that should always execute
type AlwaysPolicy struct{}

func (p *AlwaysPolicy) ShouldRun(predecessors map[string]NodeStatus) (bool, error) {
	return true, nil
}

func (p *AlwaysPolicy) Name() string { return "always" }

// PolicyRegistry maps policy names to RunPolicy implementations
type PolicyRegistry struct {
	policies map[string]RunPolicy
}

// NewPolicyRegistry creates a new policy registry with default policies
func NewPolicyRegistry() *PolicyRegistry {
	return &PolicyRegistry{
		policies: map[string]RunPolicy{
			"all_success":          &AllSuccessPolicy{},
			"at_least_one_success": &AtLeastOneSuccessPolicy{},
			"any_success":          &AnySuccessPolicy{},
			"always":               &AlwaysPolicy{},
		},
	}
}

// Get returns a policy by name
func (r *PolicyRegistry) Get(name string) (RunPolicy, bool) {
	policy, ok := r.policies[name]
	return policy, ok
}

// Register adds a custom policy to the registry
func (r *PolicyRegistry) Register(name string, policy RunPolicy) {
	r.policies[name] = policy
}

// GetPolicy returns the appropriate RunPolicy for a transition's policy string
// Defaults to AllSuccessPolicy if not specified or unknown
func GetPolicy(policyName string) RunPolicy {
	switch policyName {
	case "all_success":
		return &AllSuccessPolicy{}
	case "at_least_one_success":
		return &AtLeastOneSuccessPolicy{}
	case "any_success":
		return &AnySuccessPolicy{}
	case "always":
		return &AlwaysPolicy{}
	default:
		// Default to all_success for backward compatibility
		return &AllSuccessPolicy{}
	}
}
