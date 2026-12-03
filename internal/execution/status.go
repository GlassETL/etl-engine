package execution

// Run and node status values from the v0.2 protocol.
const (
	StatusPending       = "pending"
	StatusValidating    = "validating"
	StatusCompiling     = "compiling"
	StatusCompiled      = "compiled"
	StatusRunning       = "running"
	StatusMaterializing = "materializing"
	StatusSucceeded     = "succeeded"
	StatusFailed        = "failed"
	StatusCanceled      = "canceled"
	StatusBlocked       = "blocked"
	StatusSkipped       = "skipped"
	StatusCached        = "cached"
)

// Terminal reports whether a status is a final node or run state.
func Terminal(status string) bool {
	switch status {
	case StatusSucceeded, StatusFailed, StatusCanceled, StatusBlocked, StatusSkipped:
		return true
	default:
		return false
	}
}

// IsSuccess is only true for actual successful computation, never for compiled.
func IsSuccess(status string) bool {
	return status == StatusSucceeded
}
