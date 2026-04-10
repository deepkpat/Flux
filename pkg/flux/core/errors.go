package core

import "fmt"

// FluxError is the base error type for flux
type FluxError struct {
	Message string
	Cause   error
}

func (e *FluxError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

func (e *FluxError) Unwrap() error {
	return e.Cause
}

// ErrValidationFailed creates a validation error
func ErrValidationFailed(format string, args ...interface{}) *FluxError {
	return &FluxError{
		Message: fmt.Sprintf("validation failed: "+format, args...),
	}
}

// ErrExecutionFailed creates an execution error
func ErrExecutionFailed(format string, args ...interface{}) *FluxError {
	return &FluxError{
		Message: fmt.Sprintf("execution failed: "+format, args...),
	}
}

// ErrNotFound creates a not found error
func ErrNotFound(format string, args ...interface{}) *FluxError {
	return &FluxError{
		Message: fmt.Sprintf("not found: "+format, args...),
	}
}

// ErrConflict creates a conflict error
func ErrConflict(format string, args ...interface{}) *FluxError {
	return &FluxError{
		Message: fmt.Sprintf("conflict: "+format, args...),
	}
}
