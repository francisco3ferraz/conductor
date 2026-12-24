package job

// Result is the outcome of one attempt.
type Result struct {
	Success    bool
	StatusCode int // 0 if no response came
	Error      string
	DurationMs int64
}
