package model

import (
	"errors"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

var (
	ErrInvalidTokenQuotaAdjustment  = errors.New("invalid token quota adjustment")
	ErrInvalidTokenQuotaKey         = errors.New("invalid token quota idempotency key")
	ErrTokenQuotaAdjustmentConflict = errors.New("token quota idempotency key conflict")
	ErrTokenQuotaUnavailable        = errors.New("token quota unavailable")
	ErrTokenUnlimitedQuota          = errors.New("unlimited quota token cannot be adjusted")
	ErrTokenQuotaInsufficient       = errors.New("token quota is insufficient")
	ErrTokenQuotaLimitExceeded      = errors.New("token quota limit exceeded")
)

type TokenQuotaAdjustment struct {
	TokenID   int
	TokenName string
	UserID    int
	Before    int
	After     int
	Replayed  bool
}

// AdjustTokenQuota commits the request, response and SQL delta together.
// Relay usage stays in its normal batch, independent of manual adjustments.
func AdjustTokenQuota(userID, tokenID, delta, maxQuota int, key string) (*TokenQuotaAdjustment, error) {
	if userID <= 0 || tokenID <= 0 || delta == 0 || maxQuota <= 0 || maxQuota > common.MaxWalletQuota || delta > maxQuota || delta < -maxQuota {
		return nil, ErrInvalidTokenQuotaAdjustment
	}
	if len(key) == 0 || len(key) > 64 {
		return nil, ErrInvalidTokenQuotaKey
	}
	for i := range len(key) {
		if key[i] < '!' || key[i] > '~' {
			return nil, ErrInvalidTokenQuotaKey
		}
	}

	var record *TokenQuotaAdjustmentRecord
	var token Token
	var replayed, applied bool
	err := settlementTransaction(func(tx *gorm.DB) error {
		var err error
		record, replayed, err = claimTokenQuotaAdjustment(tx, userID, tokenID, delta, key)
		if err != nil || replayed {
			return err
		}
		if err := lockForUpdate(tx).Where("id = ? AND user_id = ?", tokenID, userID).First(&token).Error; err != nil {
			return err
		}
		if token.UnlimitedQuota {
			return ErrTokenUnlimitedQuota
		}
		if token.RemainQuota > common.MaxWalletQuota || token.RemainQuota < -common.MaxWalletQuota {
			return ErrTokenQuotaLimitExceeded
		}
		// Only Redis sees reservations not yet flushed by other instances.
		record.Before = token.RemainQuota
		if common.RedisEnabled {
			if err := adjustCachedTokenQuota(&token, record, maxQuota); err != nil {
				return err
			}
			applied = true
		}
		record.After = record.Before + delta
		if record.After < 0 {
			return ErrTokenQuotaInsufficient
		}
		if record.After > maxQuota {
			return ErrTokenQuotaLimitExceeded
		}
		if err := tx.Model(record).Select("Before", "After").Updates(record).Error; err != nil {
			return err
		}
		result := tx.Model(&token).Where("user_id = ?", userID).UpdateColumn("remain_quota", gorm.Expr("remain_quota + ?", delta))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		return nil
	})
	if err != nil {
		if applied && !errors.Is(err, ErrSettlementCommitUnknown) {
			undoCachedTokenQuota(&token, record)
		}
		return nil, err
	}
	if applied {
		clearTokenQuotaReceipt(&token, record)
	}
	if replayed {
		// A missing or renamed token must not change the stored response.
		DB.Select("name").Where("id = ? AND user_id = ?", tokenID, userID).Limit(1).Find(&token)
	}
	return &TokenQuotaAdjustment{TokenID: tokenID, TokenName: token.Name, UserID: userID, Before: record.Before, After: record.After, Replayed: replayed}, nil
}
