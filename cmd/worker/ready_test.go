package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestReadyOnlyWhileRegistered(t *testing.T) {
	for _, tc := range []struct {
		registered bool
		code       int
		body       string
	}{{false, http.StatusServiceUnavailable, "NOT READY"}, {true, http.StatusOK, "READY"}} {
		rec := httptest.NewRecorder()
		readyHandler(zap.NewNop(), func() bool { return tc.registered })(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))

		assert.Equal(t, tc.code, rec.Code, "registered=%v", tc.registered)
		assert.Equal(t, tc.body, rec.Body.String(), "registered=%v", tc.registered)
	}
}
