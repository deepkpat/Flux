package main

import (
	"context"
	"fmt"
	"log"

	"github.com/deepkpat/flux/pkg/flux/core"
	"github.com/deepkpat/flux/pkg/flux/engine"
	"github.com/deepkpat/flux/pkg/flux/nodes"
	"github.com/deepkpat/flux/pkg/flux/store"
)

// SimpleActivityHandler is a demo activity handler
type SimpleActivityHandler struct{}

func (h *SimpleActivityHandler) Execute(ctx context.Context, input map[string]interface{}) (map[string]interface{}, error) {
	fmt.Printf("Activity executing with input: %v\n", input)
	return map[string]interface{}{
		"result":  "success",
		"message": "Activity completed",
	}, nil
}

func main() {
	// Create store
	memoryStore := store.NewInMemoryStore()

	// Create activity registry and register handlers
	registry := nodes.NewActivityRegistry()
	registry.Register("demo_activity", &SimpleActivityHandler{})

	// Create executor
	exec := engine.NewExecutor(memoryStore)

	// Register node executors
	exec.RegisterExecutor(core.NodeTypeEmpty, nodes.NewEmptyNodeExecutor())
	exec.RegisterExecutor(core.NodeTypeActivity, nodes.NewActivityNodeExecutor(registry))
	exec.RegisterExecutor(core.NodeTypeTimer, nodes.NewTimerNodeExecutor())
	exec.RegisterExecutor(core.NodeTypeCondition, nodes.NewConditionNodeExecutor())
	exec.RegisterExecutor(core.NodeTypeParallel, nodes.NewParallelNodeExecutor())

	// Create a simple workflow definition
	workflow := &core.WorkflowDefinition{
		ID:          "hello_world",
		Name:        "Hello World Workflow",
		Version:     "1.0",
		Description: "A simple demo workflow",
		StartNode:   "start",
		Nodes: []*core.Node{
			{
				ID:   "start",
				Type: core.NodeTypeEmpty,
				Name: "Start",
			},
			{
				ID:   "greet",
				Type: core.NodeTypeActivity,
				Name: "Greet",
				Config: &core.NodeConfig{
					ActivityConfig: &core.ActivityConfig{
						Handler: "demo_activity",
						Input: map[string]interface{}{
							"name": "World",
						},
					},
				},
			},
			{
				ID:   "end",
				Type: core.NodeTypeEmpty,
				Name: "End",
			},
		},
		Transitions: []*core.Transition{
			{FromNode: "start", ToNode: "greet", On: core.TriggerSuccess},
			{FromNode: "greet", ToNode: "end", On: core.TriggerSuccess},
		},
	}

	// Validate workflow
	if err := workflow.Validate(); err != nil {
		log.Fatalf("Invalid workflow: %v", err)
	}

	// Save workflow definition
	if err := memoryStore.SaveWorkflowDefinition(workflow); err != nil {
		log.Fatalf("Failed to save workflow: %v", err)
	}

	// Create workflow execution
	execution := core.NewWorkflowExecution(
		store.GenerateExecutionID(),
		workflow.ID,
		workflow.Version,
	)

	// Save initial execution
	if err := memoryStore.SaveExecution(execution); err != nil {
		log.Fatalf("Failed to save execution: %v", err)
	}

	// Execute the workflow
	fmt.Println("Starting workflow execution...")
	if err := exec.Execute(context.Background(), execution, workflow); err != nil {
		log.Fatalf("Execution failed: %v", err)
	}

	fmt.Printf("Workflow completed with status: %s\n", execution.State.Status)
	fmt.Printf("Events in history: %d\n", len(execution.State.History))

	// Print history
	fmt.Println("\nExecution History:")
	for i, event := range execution.State.History {
		fmt.Printf("  %d. %s at %s\n", i+1, event.Type, event.Timestamp.Format("15:04:05"))
	}

	_ = exec // suppress unused warning
}
