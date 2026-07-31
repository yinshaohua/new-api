package openai

import (
	"net/http"
	"testing"

	"github.com/QuantumNous/new-api/common"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResponsesStreamTerminalOutcomeRecognizesSupportedShapes(t *testing.T) {
	tests := []struct {
		name       string
		payload    string
		category   relaycommon.StreamFailureCategory
		statusCode int
		errorCode  types.ErrorCode
	}{
		{
			name:       "response failed with nested capacity error",
			payload:    `{"type":"response.failed","response":{"status":"failed","error":{"type":"server_error","code":"model_at_capacity","message":"Selected model is at capacity. Please try a different model."}}}`,
			category:   relaycommon.StreamFailureTransient,
			statusCode: http.StatusServiceUnavailable,
			errorCode:  "model_at_capacity",
		},
		{
			name:       "response error with top level error object",
			payload:    `{"type":"response.error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"temporarily rate limited"}}`,
			category:   relaycommon.StreamFailureTransient,
			statusCode: http.StatusTooManyRequests,
			errorCode:  "rate_limit_exceeded",
		},
		{
			name:       "response error with direct fields and no code",
			payload:    `{"type":"response.error","message":"unclassified upstream failure"}`,
			category:   relaycommon.StreamFailureUnknown,
			statusCode: http.StatusBadGateway,
			errorCode:  "unknown_error",
		},
		{
			name:       "failed response status on another event type",
			payload:    `{"type":"response.completed","response":{"status":"failed","error":{"type":"server_error","code":"503","message":"service unavailable"}}}`,
			category:   relaycommon.StreamFailureTransient,
			statusCode: http.StatusInternalServerError + 3,
			errorCode:  "503",
		},
		{
			name:       "nonempty response error on another event type",
			payload:    `{"type":"response.in_progress","response":{"status":"in_progress","error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"maximum context length exceeded"}}}`,
			category:   relaycommon.StreamFailureRequest,
			statusCode: http.StatusBadRequest,
			errorCode:  "context_length_exceeded",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var event dto.ResponsesStreamResponse
			require.NoError(t, common.UnmarshalJsonStr(test.payload, &event))

			apiErr, category, terminal := responsesStreamTerminalOutcome(&event)
			require.True(t, terminal)
			require.NotNil(t, apiErr)
			assert.Equal(t, test.category, category)
			assert.Equal(t, test.statusCode, apiErr.StatusCode)
			assert.Equal(t, test.errorCode, apiErr.GetErrorCode())
		})
	}
}

func TestResponsesStreamTerminalOutcomeHealthPolicy(t *testing.T) {
	tests := []struct {
		name      string
		payload   string
		category  relaycommon.StreamFailureCategory
		skipRetry bool
	}{
		{
			name:      "capacity is transient and never auto disabled",
			payload:   `{"type":"response.failed","response":{"error":{"code":"model_at_capacity","message":"model is at capacity"}}}`,
			category:  relaycommon.StreamFailureTransient,
			skipRetry: true,
		},
		{
			name:      "invalid request does not penalize channel",
			payload:   `{"type":"response.failed","response":{"error":{"code":"invalid_parameter","message":"invalid parameter"}}}`,
			category:  relaycommon.StreamFailureRequest,
			skipRetry: true,
		},
		{
			name:      "authentication reuses channel policy",
			payload:   `{"type":"response.failed","response":{"error":{"code":"invalid_api_key","message":"invalid API key"}}}`,
			category:  relaycommon.StreamFailureConfiguration,
			skipRetry: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var event dto.ResponsesStreamResponse
			require.NoError(t, common.UnmarshalJsonStr(test.payload, &event))

			apiErr, category, terminal := responsesStreamTerminalOutcome(&event)
			require.True(t, terminal)
			require.NotNil(t, apiErr)
			assert.Equal(t, test.category, category)
			assert.Equal(t, test.skipRetry, types.IsSkipRetryError(apiErr))
		})
	}
}

func TestResponsesStreamTerminalOutcomeIgnoresNonterminalEvent(t *testing.T) {
	event := dto.ResponsesStreamResponse{
		Type:  "response.output_text.delta",
		Delta: "hello",
	}

	apiErr, category, terminal := responsesStreamTerminalOutcome(&event)
	assert.False(t, terminal)
	assert.Nil(t, apiErr)
	assert.Empty(t, category)
}
