package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetModelFromJSONBodyPreservesStream(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tests := []struct {
		name       string
		body       string
		wantStream *bool
		wantError  string
	}{
		{name: "stream true", body: `{"model":"gpt-5.1","stream":true}`, wantStream: common.GetPointer(true)},
		{name: "stream false", body: `{"model":"gpt-5.1","stream":false}`, wantStream: common.GetPointer(false)},
		{name: "stream omitted", body: `{"model":"gpt-5.1"}`},
		{name: "stream has invalid type", body: `{"model":"gpt-5.1","stream":"true"}`, wantError: "field stream must be a boolean"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(test.body))
			ctx.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(ctx) })

			request, err := getModelFromJSONBody(ctx)
			if test.wantError != "" {
				require.EqualError(t, err, test.wantError)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, request)
			assert.Equal(t, "gpt-5.1", request.Model)
			assert.Equal(t, test.wantStream, request.Stream)
		})
	}
}
