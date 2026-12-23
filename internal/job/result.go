package job

import "time"

type Result struct {
	Success    bool
	Output     []byte
	Error      string
	DurationMs int64
}

func NewResult(output []byte, duration time.Duration) *Result {
	return &Result{
		Success:    true,
		Output:     output,
		DurationMs: duration.Milliseconds(),
	}
}

func NewErrorResult(err error, duration time.Duration) *Result {
	return &Result{
		Success:    false,
		Error:      err.Error(),
		DurationMs: duration.Milliseconds(),
	}
}
