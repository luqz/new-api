package model

import (
	"context"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
)

// A pending receipt shares the counter's lifetime and Redis slot. SQL serializes
// attempts for the same request, but a previous rollback may still be in flight.
const adjustTokenQuotaScript = `
if redis.call('EXISTS', KEYS[1]) == 0 then return 'cold' end
if redis.call('HGET', KEYS[1], 'Id') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'UnlimitedQuota') ~= 'false' then return 'unavailable' end
local receipt = redis.call('HGET', KEYS[1], ARGV[5])
if receipt then
  local delta, original = string.match(receipt, '^[^:]+:(-?%d+):(-?%d+)$')
  if not delta then return 'unavailable' end
  if delta ~= ARGV[2] then return 'conflict' end
  redis.call('HSET', KEYS[1], ARGV[5], ARGV[4] .. ':' .. delta .. ':' .. original)
  return original
end
local before = redis.call('HGET', KEYS[1], 'RemainQuota')
local remain = tonumber(before)
if not remain or not string.match(before, '^-?%d+$') or math.abs(remain) > 9007199254740991 then return 'unavailable' end
local after = remain + tonumber(ARGV[2])
if after < 0 then return 'insufficient' end
if after > tonumber(ARGV[3]) then return 'limit' end
redis.call('HINCRBY', KEYS[1], 'RemainQuota', ARGV[2])
redis.call('HSET', KEYS[1], ARGV[5], ARGV[4] .. ':' .. ARGV[2] .. ':' .. before)
return before`

func (record *TokenQuotaAdjustmentRecord) receiptField() string {
	return "QuotaAdjustment:" + record.RequestHash
}

func adjustCachedTokenQuota(token *Token, record *TokenQuotaAdjustmentRecord, maxQuota int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	key := getTokenCacheKey(token.Key)
	for attempt := range 2 {
		value, err := common.RDB.Eval(ctx, adjustTokenQuotaScript, []string{key}, token.Id, record.Delta, maxQuota, record.AttemptID, record.receiptField()).Text()
		if err != nil {
			// Redis may have applied the delta even though the reply was lost.
			undoCachedTokenQuota(token, record)
			return ErrTokenQuotaUnavailable
		}
		switch value {
		case "cold":
			if attempt == 0 {
				if n, err := cacheInitToken(*token); err == nil && n != 0 {
					continue
				}
			}
			return ErrTokenQuotaUnavailable
		case "insufficient":
			return ErrTokenQuotaInsufficient
		case "limit":
			return ErrTokenQuotaLimitExceeded
		case "conflict":
			return ErrTokenQuotaAdjustmentConflict
		default:
			before, err := strconv.Atoi(value)
			if err != nil || before > common.MaxWalletQuota || before < -common.MaxWalletQuota {
				return ErrTokenQuotaUnavailable
			}
			record.Before = before
			return nil
		}
	}
	return ErrTokenQuotaUnavailable
}

// Only the current owner may reverse the delta. Expiry drops the receipt too.
func undoCachedTokenQuota(token *Token, record *TokenQuotaAdjustmentRecord) {
	const script = `
local receipt = redis.call('HGET', KEYS[1], ARGV[1]) or ''
local prefix = ARGV[2] .. ':' .. ARGV[3] .. ':'
if string.sub(receipt, 1, #prefix) == prefix then
  redis.call('HINCRBY', KEYS[1], 'RemainQuota', ARGV[4])
  redis.call('HDEL', KEYS[1], ARGV[1])
end
return 1`
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	key := getTokenCacheKey(token.Key)
	if err := common.RDB.Eval(ctx, script, []string{key}, record.receiptField(), record.AttemptID, record.Delta, -record.Delta).Err(); err != nil {
		common.SysError(common.LogText("failed to compensate quota adjustment for token %d: %s", token.Id, err))
	}
}

// Once SQL commits, retries read the durable result. Don't accumulate receipts
// on frequently refreshed tokens or turn a cleanup failure into a failed charge.
func clearTokenQuotaReceipt(token *Token, record *TokenQuotaAdjustmentRecord) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := common.RDB.HDel(ctx, getTokenCacheKey(token.Key), record.receiptField()).Err(); err != nil {
		common.SysLog(common.LogText("failed to clear quota adjustment receipt for token %d: %s", token.Id, err))
	}
}
