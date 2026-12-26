package server

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUnclassifiedStorageFailureDoesNotEncourageResubmission(t *testing.T) {
	t.Parallel()
	w := httptest.NewRecorder()
	dbError(w, errors.New("storage unavailable"))
	if w.Code != 500 || !strings.Contains(w.Body.String(), `"retryable":false`) {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}
