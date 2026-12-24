package job

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewJob(t *testing.T) {
	j := New("https://receiver.test/hook", []byte(`{"n": 1}`), 5, 3)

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
	return New("https://receiver.test/hook", []byte("{}"), 1, 3)
}

func TestJobStateMachine(t *testing.T) {
	j := newJob()

	err := j.Assign("worker-1")
	require.NoError(t, err)
	assert.Equal(t, StatusAssigned, j.Status)
	assert.Equal(t, "worker-1", j.AssignedTo)

	err = j.Assign("worker-2")
	assert.Error(t, err)

	result := &Result{Success: true, StatusCode: 200, DurationMs: 100}
	err = j.Complete(result, time.Now())
	require.NoError(t, err)
	assert.Equal(t, StatusCompleted, j.Status)
	assert.False(t, j.CompletedAt.IsZero())
	assert.Equal(t, result, j.Result)
}

func TestJobFailAndRetry(t *testing.T) {
	j := newJob()
	assert.Equal(t, j.CreatedAt, j.DueAt, "a new job is due at once")
	j.Assign("worker-1")

	dueAt := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	err := j.Fail("network error", time.Now(), dueAt)
	require.NoError(t, err)
	assert.Equal(t, StatusPending, j.Status)
	assert.Equal(t, 1, j.FailedAttempts)
	assert.Empty(t, j.AssignedTo)
	assert.Equal(t, dueAt, j.DueAt)

	j.Assign("worker-2")
	j.Fail("timeout", time.Now(), dueAt)

	assert.Equal(t, 2, j.FailedAttempts)

	j.Assign("worker-3")
	j.Fail("persistent error", time.Now(), dueAt)

	assert.Equal(t, 3, j.FailedAttempts)
	assert.Equal(t, StatusFailed, j.Status)
}

func TestCompletedJobKeepsNoEarlierError(t *testing.T) {
	j := newJob()
	require.NoError(t, j.Assign("worker-1"))
	require.NoError(t, j.Fail("status 503", time.Now(), time.Now()))
	assert.Equal(t, "status 503", j.ErrorMessage)
	require.NoError(t, j.Assign("worker-1"))

	require.NoError(t, j.Complete(&Result{Success: true}, time.Now()))

	assert.Empty(t, j.ErrorMessage)
}

// Every master holds ended jobs in memory for a day, so they must be small.
func TestOnlyAJobThatCanBeSentAgainKeepsItsBody(t *testing.T) {
	completed, cancelled, failed := newJob(), newJob(), newJob()
	require.NoError(t, completed.Assign("worker-1"))
	require.NoError(t, completed.Complete(&Result{Success: true}, time.Now()))
	require.NoError(t, cancelled.Cancel(time.Now()))
	require.NoError(t, failed.SetAside("bad job", time.Now()))

	assert.Nil(t, completed.Body)
	assert.Nil(t, cancelled.Body)
	assert.Equal(t, "{}", string(failed.Body))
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
		assert.Error(t, tc.job.Fail("late failure", time.Now(), time.Now()), "fail from %s", tc.want)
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
	j2.Complete(&Result{Success: true}, time.Now())

	err = j2.Cancel(time.Now())
	assert.Error(t, err)
}

func TestStatusString(t *testing.T) {
	tests := []struct {
		status Status
		str    string
	}{
		{StatusPending, "pending"},
		{StatusAssigned, "assigned"},
		{StatusCompleted, "completed"},
		{StatusFailed, "failed"},
		{StatusCancelled, "cancelled"},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.str, tt.status.String())
	}
}
