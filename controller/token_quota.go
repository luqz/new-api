package controller

import (
	"errors"
	"strconv"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type tokenQuotaAdjustRequest struct {
	Operation string `json:"operation"`
	Amount    int    `json:"amount"`
}

func AdjustTokenQuota(c *gin.Context) {
	params := tokenAuditParams(c)
	tokenID, err := strconv.Atoi(c.Param("id"))
	if err != nil || tokenID <= 0 {
		params["failure_reason"] = "invalid_parameters"
		common.ApiErrorT(c, "Invalid parameters")
		return
	}

	request := tokenQuotaAdjustRequest{}
	if err := common.DecodeJsonBody(c.Request.Body, &request); err != nil {
		params["failure_reason"] = "invalid_parameters"
		common.ApiErrorT(c, "Invalid parameters")
		return
	}
	if request.Amount <= 0 {
		params["failure_reason"] = "invalid_parameters"
		common.ApiErrorT(c, "Invalid parameters")
		return
	}

	var delta int
	switch request.Operation {
	case "increase":
		delta = request.Amount
	case "decrease":
		delta = -request.Amount
	default:
		params["failure_reason"] = "invalid_parameters"
		common.ApiErrorT(c, "Invalid parameters")
		return
	}

	params["operation"] = request.Operation
	params["amount"] = request.Amount
	params["id"] = tokenID
	maxQuota := maxTokenQuota()
	if request.Amount > maxQuota {
		params["failure_reason"] = "quota_limit_exceeded"
		common.ApiErrorT(c, "Quota value exceeds valid range, maximum is {{max}}", map[string]any{"max": logger.FormatQuota(maxQuota)})
		return
	}

	var idempotencyKey string
	if keys := c.Request.Header.Values("Idempotency-Key"); len(keys) == 1 {
		idempotencyKey = keys[0]
	}

	adjustment, err := model.AdjustTokenQuota(c.GetInt("id"), tokenID, delta, maxQuota, idempotencyKey)
	if err != nil {
		switch {
		case errors.Is(err, model.ErrInvalidTokenQuotaKey):
			params["failure_reason"] = "invalid_idempotency_key"
			common.ApiErrorT(c, "A valid Idempotency-Key header is required")
		case errors.Is(err, model.ErrTokenQuotaAdjustmentConflict):
			params["failure_reason"] = "idempotency_conflict"
			common.ApiErrorT(c, "This idempotency key was already used for a different adjustment")
		case errors.Is(err, model.ErrSettlementCommitUnknown):
			params["failure_reason"] = "commit_unknown"
			common.ApiErrorT(c, "Quota adjustment could not be confirmed. Retry with the same Idempotency-Key")
		case errors.Is(err, model.ErrTokenQuotaUnavailable):
			params["failure_reason"] = "quota_unavailable"
			common.ApiErrorT(c, "Token quota is temporarily unavailable")
		case errors.Is(err, model.ErrInvalidTokenQuotaAdjustment):
			params["failure_reason"] = "invalid_parameters"
			common.ApiErrorT(c, "Invalid parameters")
		case errors.Is(err, model.ErrTokenUnlimitedQuota):
			params["failure_reason"] = "unlimited_quota"
			common.ApiErrorT(c, "The API key has unlimited quota and cannot be adjusted")
		case errors.Is(err, model.ErrTokenQuotaInsufficient):
			params["failure_reason"] = "insufficient_quota"
			common.ApiErrorT(c, "Insufficient balance")
		case errors.Is(err, model.ErrTokenQuotaLimitExceeded):
			params["failure_reason"] = "quota_limit_exceeded"
			common.ApiErrorT(c, "Quota value exceeds valid range, maximum is {{max}}", map[string]any{"max": logger.FormatQuota(maxQuota)})
		case errors.Is(err, gorm.ErrRecordNotFound):
			params["failure_reason"] = "token_not_found"
			common.ApiErrorT(c, "API key does not exist")
		default:
			params["failure_reason"] = "database_error"
			common.SysError(common.LogText("failed to adjust quota for token %d: %s", tokenID, err))
			common.ApiErrorT(c, "Quota update failed")
		}
		return
	}

	if adjustment.TokenName != "" {
		params["name"] = adjustment.TokenName
	}
	params["from"] = adjustment.Before
	params["to"] = adjustment.After
	params["replayed"] = adjustment.Replayed
	common.SetContextKey(c, constant.ContextKeyTokenAuditSucceeded, true)
	common.ApiSuccess(c, gin.H{
		"id":           adjustment.TokenID,
		"remain_quota": adjustment.After,
		"before":       adjustment.Before,
		"delta":        delta,
	})
}
