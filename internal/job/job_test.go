package job

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewJob(t *testing.T) {
	j := New("https://receiver.test/hook", []byte(`{"n": 1}`), 5, 3, 0)

	assert.NotEmpty(t, j.ID)
	assert.NotContains(t, j.ID, ".", "a webhook signature separates the ID from the rest with a dot")
	assert.Equal(t, "https://receiver.test/hook", j.URL)
	assert.Equal(t, `{"n": 1}`, string(j.Body))
	assert.Equal(t, 5, j.Priority)
	assert.Equal(t, StatusPending, j.Status)
	assert.Equal(t, 3, j.MaxAttempts)
	assert.Equal(t, 0, j.FailedAttempts)
}

func newJob() *Job {
	return New("https://receiver.test/hook", []byte("{}"), 1, 3, 0)
}

func TestJobStateMachine(t *testing.T) {
	j := newJob()

	err := j.Assign("worker-1")
	require.NoError(t, err)
	assert.Equal(t, StatusAssigned, j.Status)
	assert.Equal(t, "worker-1", j.AssignedTo)

	err = j.Assign("worker-2")
	assert.Error(t, err)

	err = j.Start(time.Now())
	require.NoError(t, err)
	assert.Equal(t, StatusRunning, j.Status)
	assert.False(t, j.StartedAt.IsZero())

	result := &Result{Success: true, StatusCode: 200, DurationMs: 100}
	err = j.Complete(result, time.Now())
	require.NoError(t, err)
	assert.Equal(t, StatusCompleted, j.Status)
	assert.False(t, j.CompletedAt.IsZero())
	assert.Equal(t, result, j.Result)
}

func TestJobFailAndRetry(t *testing.T) {
	j := newJob()
	j.Assign("worker-1")
	j.Start(time.Now())

	err := j.Fail("network error", time.Now())
	require.NoError(t, err)
	assert.Equal(t, StatusPending, j.Status)
	assert.Equal(t, 1, j.FailedAttempts)
	assert.Empty(t, j.AssignedTo)

	j.Assign("worker-2")
	j.Start(time.Now())
	j.Fail("timeout", time.Now())

	assert.Equal(t, 2, j.FailedAttempts)

	j.Assign("worker-3")
	j.Start(time.Now())
	j.Fail("persistent error", time.Now())

	assert.Equal(t, 3, j.FailedAttempts)
	assert.Equal(t, StatusFailed, j.Status)
}

func TestJobFailRequiresActiveAttempt(t *testing.T) {
	pending := newJob()

	completed := newJob()
	require.NoError(t, completed.Assign("worker-1"))
	require.NoError(t, completed.Complete(&Result{Success: true}, time.Now()))

	cancelled := newJob()
	require.NoError(t, cancelled.Cancel(time.Now()))

	for _, tc := range []struct {
		job  *Job
		want Status
	}{{pending, StatusPending}, {completed, StatusCompleted}, {cancelled, StatusCancelled}} {
		assert.Error(t, tc.job.Fail("late failure", time.Now()), "fail from %s", tc.want)
		assert.Equal(t, tc.want, tc.job.Status)
		assert.Equal(t, 0, tc.job.FailedAttempts)
	}
}

func TestJobCancel(t *testing.T) {
	j := newJob()

	err := j.Cancel(time.Now())
	require.NoError(t, err)
	assert.Equal(t, StatusCancelled, j.Status)

	j2 := newJob()
	j2.Assign("worker-1")
	j2.Start(time.Now())
	j2.Complete(&Result{Success: true}, time.Now())

	err = j2.Cancel(time.Now())
	assert.Error(t, err)
}

func TestJobTimeout(t *testing.T) {
	j := newJob() // no timeout
	j.Assign("worker-1")
	j.Start(time.Now())

	assert.False(t, j.IsTimeout())
	assert.Equal(t, time.Duration(0), j.TimeoutDuration())

	timeoutJob := New("https://receiver.test/hook", []byte("{}"), 1, 3, 1) // 1 second timeout
	timeoutJob.Assign("worker-1")

	assert.False(t, timeoutJob.IsTimeout())

	timeoutJob.Start(time.Now())

	assert.False(t, timeoutJob.IsTimeout())
	assert.Equal(t, time.Second, timeoutJob.TimeoutDuration())

	timeoutJob.StartedAt = time.Now().Add(-2 * time.Second)

	assert.True(t, timeoutJob.IsTimeout())

	timeoutJob.Complete(&Result{Success: true}, time.Now())
	assert.False(t, timeoutJob.IsTimeout())
}

func TestStatusStringConversion(t *testing.T) {
	tests := []struct {
		status Status
		str    string
	}{
		{StatusPending, "pending"},
		{StatusAssigned, "assigned"},
		{StatusRunning, "running"},
		{StatusCompleted, "completed"},
		{StatusFailed, "failed"},
		{StatusCancelled, "cancelled"},
	}

	for _, tt := range tests {
		t.Run(tt.str, func(t *testing.T) {
			assert.Equal(t, tt.str, tt.status.String())

			parsed, err := ParseStatus(tt.str)
			require.NoError(t, err)
			assert.Equal(t, tt.status, parsed)
		})
	}
}
