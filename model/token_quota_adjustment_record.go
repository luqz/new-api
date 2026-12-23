package model

import (
	"encoding/hex"
	"strconv"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// TokenQuotaAdjustmentRecord commits together with the balance. RequestHash
// scopes the opaque key to its owner and remains stable across secret rotation.
type TokenQuotaAdjustmentRecord struct {
	RequestHash string `gorm:"type:varchar(64);primaryKey"`
	AttemptID   string `gorm:"type:varchar(32);not null"`
	TokenID     int
	Delta       int
	Before      int
	After       int
	CreatedAt   int64
}

func claimTokenQuotaAdjustment(tx *gorm.DB, userID, tokenID, delta int, key string) (*TokenQuotaAdjustmentRecord, bool, error) {
	hash := hex.EncodeToString(common.Sha256Raw([]byte(strconv.Itoa(userID) + ":" + key)))
	attempt := common.GetUUID()
	claim := TokenQuotaAdjustmentRecord{RequestHash: hash, AttemptID: attempt, TokenID: tokenID, Delta: delta}
	// Write first so SQLite also serializes concurrent claims. MySQL with
	// clientFoundRows may report one affected row even for a duplicate.
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&claim).Error; err != nil {
		return nil, false, err
	}
	var stored TokenQuotaAdjustmentRecord
	if err := lockForUpdate(tx).Where("request_hash = ?", hash).Take(&stored).Error; err != nil {
		return nil, false, err
	}
	if stored.TokenID != tokenID || stored.Delta != delta {
		return nil, false, ErrTokenQuotaAdjustmentConflict
	}
	return &stored, stored.AttemptID != attempt, nil
}
