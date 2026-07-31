package openai

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
)

func responsesStreamTerminalOutcome(event *dto.ResponsesStreamResponse) (*types.NewAPIError, relaycommon.StreamFailureCategory, bool) {
	if event == nil {
		return nil, "", false
	}

	terminalEvent := event.Type == "response.failed" || event.Type == "response.error"
	failedStatus := event.Response != nil && isFailedResponsesStatus(event.Response.Status)
	openAIError := event.GetOpenAIError()
	if !terminalEvent && !failedStatus && openAIError == nil {
		return nil, "", false
	}

	if openAIError == nil {
		openAIError = &types.OpenAIError{
			Message: "Responses stream ended with a terminal upstream failure",
			Type:    "upstream_error",
			Code:    "responses_failed",
		}
	}
	openAIError.Message = common.MaskSensitiveInfo(strings.TrimSpace(openAIError.Message))
	if openAIError.Message == "" {
		openAIError.Message = "Responses stream ended with a terminal upstream failure"
	}
	if openAIError.Type == "" {
		openAIError.Type = "upstream_error"
	}

	category, statusCode := classifyResponsesStreamError(openAIError)
	options := make([]types.NewAPIErrorOptions, 0, 1)
	if category != relaycommon.StreamFailureConfiguration {
		options = append(options, types.ErrOptionWithSkipRetry())
	}
	return types.WithOpenAIError(*openAIError, statusCode, options...), category, true
}

func isFailedResponsesStatus(status []byte) bool {
	if len(status) == 0 {
		return false
	}
	var value string
	if err := common.Unmarshal(status, &value); err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(value), "failed")
}

func classifyResponsesStreamError(openAIError *types.OpenAIError) (relaycommon.StreamFailureCategory, int) {
	if openAIError == nil {
		return relaycommon.StreamFailureUnknown, http.StatusBadGateway
	}

	code := ""
	if openAIError.Code != nil {
		code = strings.ToLower(strings.TrimSpace(fmt.Sprint(openAIError.Code)))
	}
	errorType := strings.ToLower(strings.TrimSpace(openAIError.Type))
	message := strings.ToLower(strings.TrimSpace(openAIError.Message))
	combined := strings.Join([]string{code, errorType, message}, " ")

	if containsAny(combined,
		"at capacity", "capacity", "overloaded", "rate_limit", "rate limit",
		"temporarily unavailable", "temporary unavailable", "service_unavailable",
		"server_error", "server error", "try again later",
	) {
		if code == "429" || strings.Contains(combined, "rate_limit") || strings.Contains(combined, "rate limit") {
			return relaycommon.StreamFailureTransient, http.StatusTooManyRequests
		}
		return relaycommon.StreamFailureTransient, http.StatusServiceUnavailable
	}
	if numericCode, err := strconv.Atoi(code); err == nil {
		if numericCode == http.StatusTooManyRequests {
			return relaycommon.StreamFailureTransient, http.StatusTooManyRequests
		}
		if numericCode >= http.StatusInternalServerError && numericCode <= 599 {
			return relaycommon.StreamFailureTransient, numericCode
		}
	}

	if containsAny(combined, "authentication", "unauthorized", "invalid_api_key", "invalid api key") {
		return relaycommon.StreamFailureConfiguration, http.StatusUnauthorized
	}
	if containsAny(combined, "permission", "forbidden", "authorization") {
		return relaycommon.StreamFailureConfiguration, http.StatusForbidden
	}
	if containsAny(combined, "payment_required", "payment required", "billing", "insufficient_quota", "insufficient quota") {
		return relaycommon.StreamFailureConfiguration, http.StatusPaymentRequired
	}
	if containsAny(combined, "model_not_found", "model not found", "missing model") {
		return relaycommon.StreamFailureConfiguration, http.StatusNotFound
	}

	if containsAny(combined,
		"invalid_request", "invalid request", "invalid_parameter", "invalid parameter",
		"context_length", "context length", "content_filter", "content filter",
		"safety", "refusal", "max_output_tokens", "maximum context",
	) {
		return relaycommon.StreamFailureRequest, http.StatusBadRequest
	}

	return relaycommon.StreamFailureUnknown, http.StatusBadGateway
}

func containsAny(value string, candidates ...string) bool {
	for _, candidate := range candidates {
		if strings.Contains(value, candidate) {
			return true
		}
	}
	return false
}
