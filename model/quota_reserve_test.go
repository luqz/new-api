package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func createReserveTestUser(t *testing.T, quota int) User {
	t.Helper()
	user := User{
		Username:    "reserve-user-" + common.GetRandomString(6),
		Password:    "unused-password-hash",
		Role:        common.RoleCommonUser,
		Status:      common.UserStatusEnabled,
		Group:       "default",
		AuthVersion: 1,
		Quota:       quota,
		AffCode:     "reserve-aff-" + common.GetRandomString(8),
	}
	require.NoError(t, DB.Create(&user).Error)
	return user
}

func createReserveTestToken(t *testing.T, remainQuota int) Token {
	t.Helper()
	token := Token{
		UserId:      1,
		Key:         "reserve-token-" + common.GetRandomString(8),
		Name:        "reserve-test",
		Status:      common.TokenStatusEnabled,
		ExpiredTime: -1,
		RemainQuota: remainQuota,
	}
	require.NoError(t, token.Insert())
	return token
}

func getUserQuotaFromDB(t *testing.T, id int) int {
	t.Helper()
	var user User
	require.NoError(t, DB.Select("quota").First(&user, id).Error)
	return user.Quota
}

func getTokenFromDB(t *testing.T, id int) Token {
	t.Helper()
	var token Token
	require.NoError(t, DB.First(&token, id).Error)
	return token
}

func resetBatchUpdateTestState(t *testing.T) {
	t.Helper()
	oldBatchEnabled := common.BatchUpdateEnabled
	common.BatchUpdateEnabled = false
	for i := range BatchUpdateTypeCount {
		batchUpdateLocks[i].Lock()
		batchUpdateStores[i] = make(map[int]int)
		batchUpdateLocks[i].Unlock()
	}
	t.Cleanup(func() {
		common.BatchUpdateEnabled = oldBatchEnabled
		for i := range BatchUpdateTypeCount {
			batchUpdateLocks[i].Lock()
			batchUpdateStores[i] = make(map[int]int)
			batchUpdateLocks[i].Unlock()
		}
	})
}

func TestTryReserveQuotaWithoutRedis(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)

	user := createReserveTestUser(t, 100)
	reserved, err := TryReserveUserQuota(user.Id, 60)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 40, getUserQuotaFromDB(t, user.Id))

	reserved, err = TryReserveUserQuota(user.Id, 41)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 40, getUserQuotaFromDB(t, user.Id))

	token := createReserveTestToken(t, 80)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 25, false)
	require.NoError(t, err)
	assert.True(t, reserved)
	reloaded := getTokenFromDB(t, token.Id)
	assert.Equal(t, 55, reloaded.RemainQuota)
	assert.Equal(t, 25, reloaded.UsedQuota)

	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 56, false)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 55, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestRedisBatchReserveNeverFallsBackToStaleDatabaseBalance(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)
	common.BatchUpdateEnabled = true

	user := createReserveTestUser(t, 10)
	reserved, err := TryReserveUserQuota(user.Id, 8)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 10, getUserQuotaFromDB(t, user.Id), "batch delta is not flushed yet")

	reserved, err = TryReserveUserQuota(user.Id, 3)
	require.NoError(t, err)
	assert.False(t, reserved, "stale DB balance must not authorize a second spend")
	cachedUser, err := GetUserCache(user.Id)
	require.NoError(t, err)
	assert.Equal(t, 2, cachedUser.Quota)

	token := createReserveTestToken(t, 9)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 7, false)
	require.NoError(t, err)
	assert.True(t, reserved)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 3, false)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 9, getTokenFromDB(t, token.Id).RemainQuota)

	batchUpdate()
	assert.Equal(t, 2, getUserQuotaFromDB(t, user.Id))
	reloadedToken := getTokenFromDB(t, token.Id)
	assert.Equal(t, 2, reloadedToken.RemainQuota)
	assert.Equal(t, 7, reloadedToken.UsedQuota)
}

func TestWalletSettlementPreservesRedisReservations(t *testing.T) {
	for _, batch := range []bool{false, true} {
		name := "direct"
		if batch {
			name = "batch"
		}
		t.Run(name, func(t *testing.T) {
			truncateTables(t)
			resetBatchUpdateTestState(t)
			useUserCacheMiniRedis(t)
			common.BatchUpdateEnabled = batch
			user := createReserveTestUser(t, 100)
			token := createReserveTestToken(t, 100)
			require.NoError(t, populateUserCache(user))
			_, err := cacheInitToken(token)
			require.NoError(t, err)
			// A reservation that has not reached this instance's queue or SQL.
			result, err := cacheTryReserveUserQuota(user.Id, 20)
			require.NoError(t, err)
			require.Equal(t, cacheQuotaOK, result)
			result, err = cacheTryReserveTokenQuota(token.Id, token.Key, 20)
			require.NoError(t, err)
			require.Equal(t, cacheQuotaOK, result)
			require.NoError(t, SettleWalletQuota(user.Id, 30, &SettlementToken{ID: token.Id, Key: token.Key}))
			if batch {
				assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
				batchUpdate()
			}
			assert.Equal(t, 70, getUserQuotaFromDB(t, user.Id))
			assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
			cachedUser, err := cacheGetUserBase(user.Id)
			require.NoError(t, err)
			cachedToken, err := cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, 50, cachedUser.Quota)
			assert.Equal(t, 50, cachedToken.RemainQuota)
			assert.Equal(t, 50, cachedToken.UsedQuota)
		})
	}
}

func TestSettlementAfterTokenDeletion(t *testing.T) {
	truncateTables(t)
	user := createReserveTestUser(t, 100)
	token := Token{UserId: user.Id, Key: "deleted-in-flight", RemainQuota: 100}
	require.NoError(t, DB.Create(&token).Error)
	require.NoError(t, DB.Delete(&token).Error)
	require.NoError(t, SettleWalletQuota(user.Id, 40, &SettlementToken{ID: token.Id, Key: token.Key}))
	assert.Equal(t, 60, getUserQuotaFromDB(t, user.Id))
	var stored Token
	require.NoError(t, DB.Unscoped().First(&stored, token.Id).Error)
	assert.True(t, stored.DeletedAt.Valid)
	assert.Equal(t, 40, stored.UsedQuota)
}

func TestBatchUpdateAccumulatesTwoMaximumRequestCharges(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	common.BatchUpdateEnabled = true

	user := createReserveTestUser(t, common.MaxQuota*2+100)
	require.NoError(t, DecreaseUserQuota(user.Id, common.MaxQuota, false))
	require.NoError(t, DecreaseUserQuota(user.Id, common.MaxQuota, false))

	batchUpdate()
	assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
}

func TestBatchUpdateAccumulatorSaturatesOverflow(t *testing.T) {
	resetBatchUpdateTestState(t)

	addNewRecord(BatchUpdateTypeUserQuota, 1, math.MaxInt)
	addNewRecord(BatchUpdateTypeUserQuota, 1, 1)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	assert.Equal(t, math.MaxInt, batchUpdateStores[BatchUpdateTypeUserQuota][1])
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()

	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	batchUpdateStores[BatchUpdateTypeUserQuota] = make(map[int]int)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()
	addNewRecord(BatchUpdateTypeUserQuota, 1, math.MinInt)
	addNewRecord(BatchUpdateTypeUserQuota, 1, -1)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	assert.Equal(t, math.MinInt, batchUpdateStores[BatchUpdateTypeUserQuota][1])
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()
}

func TestReserveFallsBackToDatabaseWhenRedisIsUnavailable(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	server := useUserCacheMiniRedis(t)

	user := createReserveTestUser(t, 20)
	require.NoError(t, populateUserCache(user))
	server.Close()

	// Redis 故障时降级为数据库条件更新：服务保持可用且不会超扣。
	reserved, err := TryReserveUserQuota(user.Id, 5)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 15, getUserQuotaFromDB(t, user.Id))

	reserved, err = TryReserveUserQuota(user.Id, 16)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 15, getUserQuotaFromDB(t, user.Id))
}

func TestSynchronousReserveCompensatesCacheWhenPersistenceFails(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)

	user := createReserveTestUser(t, 10)
	require.NoError(t, populateUserCache(user))
	require.NoError(t, DB.Delete(&user).Error)

	reserved, err := TryReserveUserQuota(user.Id, 6)
	assert.False(t, reserved)
	assert.ErrorIs(t, err, gorm.ErrRecordNotFound)
	cached, cacheErr := cacheGetUserBase(user.Id)
	require.NoError(t, cacheErr)
	assert.Equal(t, 10, cached.Quota)

	token := createReserveTestToken(t, 12)
	_, err = GetTokenByKey(token.Key, true)
	require.NoError(t, err)
	require.NoError(t, DB.Delete(&token).Error)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 7, false)
	assert.False(t, reserved)
	assert.ErrorIs(t, err, gorm.ErrRecordNotFound)
	cachedToken, cacheErr := cacheGetTokenByKey(token.Key)
	require.NoError(t, cacheErr)
	assert.Equal(t, 12, cachedToken.RemainQuota)
	assert.Zero(t, cachedToken.UsedQuota)
}

func TestTokenCacheInitPreservesLiveQuotaAndFenceBlocksStaleSnapshot(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	server := useUserCacheMiniRedis(t)

	token := createReserveTestToken(t, 100)
	loaded, err := GetTokenByKey(token.Key, true)
	require.NoError(t, err)
	stale := *loaded

	result, err := cacheApplyTokenQuotaDelta(token.Id, token.Key, -70)
	require.NoError(t, err)
	require.Equal(t, cacheQuotaOK, result)

	// 已存在的哈希只刷新 TTL：数据库快照不得覆盖已被原子预扣的余额。
	code, err := cacheInitToken(stale)
	require.NoError(t, err)
	assert.Equal(t, 2, code)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 30, cached.RemainQuota)

	// 变更期间：fence 删除缓存并拦截并发读者手中的过期快照。
	require.NoError(t, invalidateTokenCacheForMutation(token.Key))
	code, err = cacheInitToken(stale)
	require.NoError(t, err)
	assert.Zero(t, code, "the pre-mutation snapshot must not be published while fenced")
	_, err = cacheGetTokenByKey(token.Key)
	assert.Error(t, err)

	// fence 过期后可重新从数据库水合。
	server.FastForward(time.Duration(tokenCacheFenceSeconds+1) * time.Second)
	fresh, err := GetTokenByKey(token.Key, false)
	require.NoError(t, err)
	assert.Equal(t, 100, fresh.RemainQuota)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 100, cached.RemainQuota)
}

func TestAdjustTokenQuotaWithoutRedis(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)

	token := createReserveTestToken(t, 100)
	require.NoError(t, DB.Model(&token).Update("used_quota", 30).Error)

	adjustment, err := AdjustTokenQuota(1, token.Id, 50, 1000, "adjust-50")
	require.NoError(t, err)
	assert.Equal(t, 100, adjustment.Before)
	assert.Equal(t, 150, adjustment.After)
	reloaded := getTokenFromDB(t, token.Id)
	assert.Equal(t, 150, reloaded.RemainQuota)
	assert.Equal(t, 30, reloaded.UsedQuota)

	_, err = AdjustTokenQuota(1, token.Id, -151, 1000, "adjust--151")
	require.ErrorIs(t, err, ErrTokenQuotaInsufficient)
	assert.Equal(t, 150, getTokenFromDB(t, token.Id).RemainQuota)

	_, err = AdjustTokenQuota(1, token.Id, 900, 1000, "adjust-900")
	require.ErrorIs(t, err, ErrTokenQuotaLimitExceeded)
	assert.Equal(t, 150, getTokenFromDB(t, token.Id).RemainQuota)

	_, err = AdjustTokenQuota(2, token.Id, 10, 1000, "adjust-10")
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	assert.Equal(t, 150, getTokenFromDB(t, token.Id).RemainQuota)

	require.NoError(t, DB.Model(&token).Update("unlimited_quota", true).Error)
	_, err = AdjustTokenQuota(1, token.Id, 10, 1000, "adjust-10")
	require.ErrorIs(t, err, ErrTokenUnlimitedQuota)
	assert.Equal(t, 150, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestAdjustTokenQuotaWritesDatabaseDirectlyInBatchMode(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	common.BatchUpdateEnabled = true

	token := createReserveTestToken(t, 100)
	adjustment, err := AdjustTokenQuota(1, token.Id, 20, 1000, "adjust-20")
	require.NoError(t, err)
	assert.Equal(t, 120, adjustment.After)
	assert.Equal(t, 120, getTokenFromDB(t, token.Id).RemainQuota)

	batchUpdateLocks[BatchUpdateTypeTokenQuota].Lock()
	assert.Empty(t, batchUpdateStores[BatchUpdateTypeTokenQuota])
	batchUpdateLocks[BatchUpdateTypeTokenQuota].Unlock()
}

func TestAdjustTokenQuotaWithRedis(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)

	token := createReserveTestToken(t, 100)
	require.NoError(t, DB.Model(&token).Update("used_quota", 25).Error)
	_, err := GetTokenByKey(token.Key, true)
	require.NoError(t, err)

	adjustment, err := AdjustTokenQuota(1, token.Id, 50, 1000, "adjust-50")
	require.NoError(t, err)
	assert.Equal(t, 150, adjustment.After)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 150, cached.RemainQuota)
	assert.Equal(t, 25, cached.UsedQuota)
	reloaded := getTokenFromDB(t, token.Id)
	assert.Equal(t, 150, reloaded.RemainQuota)
	assert.Equal(t, 25, reloaded.UsedQuota)

	adjustment, err = AdjustTokenQuota(1, token.Id, -80, 1000, "adjust--80")
	require.NoError(t, err)
	assert.Equal(t, 70, adjustment.After)

	_, err = AdjustTokenQuota(1, token.Id, -71, 1000, "adjust--71")
	require.ErrorIs(t, err, ErrTokenQuotaInsufficient)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 70, cached.RemainQuota)
	assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)

	_, err = AdjustTokenQuota(1, token.Id, 200, 200, "adjust-200")
	require.ErrorIs(t, err, ErrTokenQuotaLimitExceeded)
	assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
}

type loseQuotaReplyHook struct{ lost bool }

func (*loseQuotaReplyHook) BeforeProcess(ctx context.Context, _ redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (h *loseQuotaReplyHook) AfterProcess(_ context.Context, cmd redis.Cmder) error {
	if !h.lost && cmd.Name() == "eval" && cmd.Args()[1] == adjustTokenQuotaScript && cmd.Err() == nil {
		h.lost = true
		return context.DeadlineExceeded
	}
	return nil
}

func (*loseQuotaReplyHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (*loseQuotaReplyHook) AfterProcessPipeline(context.Context, []redis.Cmder) error { return nil }

func TestAdjustTokenQuotaLostRedisReply(t *testing.T) {
	for _, delta := range []int{25, -25} {
		t.Run(strconv.Itoa(delta), func(t *testing.T) {
			truncateTables(t)
			resetBatchUpdateTestState(t)
			server := useUserCacheMiniRedis(t)
			token := createReserveTestToken(t, 100)
			_, err := cacheInitToken(token)
			require.NoError(t, err)
			// Pending consumption makes the SQL snapshot stale.
			server.HSet(getTokenCacheKey(token.Key), "RemainQuota", "80")
			common.RDB.AddHook(&loseQuotaReplyHook{})
			_, err = AdjustTokenQuota(1, token.Id, delta, 1000, "lost-reply")
			require.ErrorIs(t, err, ErrTokenQuotaUnavailable)
			assert.Equal(t, "80", server.HGet(getTokenCacheKey(token.Key), "RemainQuota"))
			assert.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)

			result, err := AdjustTokenQuota(1, token.Id, delta, 1000, "lost-reply")
			require.NoError(t, err)
			assert.Equal(t, 80+delta, result.After)
			assert.Equal(t, strconv.Itoa(80+delta), server.HGet(getTokenCacheKey(token.Key), "RemainQuota"))
			assert.Equal(t, 100+delta, getTokenFromDB(t, token.Id).RemainQuota)
		})
	}
}

func TestAdjustTokenQuotaCompensatesCacheOnPersistenceFailure(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)

	token := createReserveTestToken(t, 100)
	_, err := GetTokenByKey(token.Key, true)
	require.NoError(t, err)

	const callbackName = "token-quota-adjust-test:fail-update"
	require.NoError(t, DB.Callback().Update().Before("gorm:update").Register(callbackName, func(tx *gorm.DB) {
		if tx.Statement.Table == "tokens" {
			_ = tx.AddError(errors.New("forced token update failure"))
		}
	}))
	t.Cleanup(func() {
		require.NoError(t, DB.Callback().Update().Remove(callbackName))
	})

	_, err = AdjustTokenQuota(1, token.Id, -25, 1000, "adjust-25")
	require.Error(t, err)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 100, cached.RemainQuota)
	assert.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestAdjustTokenQuotaRejectsStaleDatabaseWhenRedisIsUnavailable(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	server := useUserCacheMiniRedis(t)

	token := createReserveTestToken(t, 100)
	_, err := GetTokenByKey(token.Key, true)
	require.NoError(t, err)
	server.Close()

	adjustment, err := AdjustTokenQuota(1, token.Id, 30, 1000, "adjust-30")
	require.ErrorIs(t, err, ErrTokenQuotaUnavailable)
	assert.Nil(t, adjustment)
	assert.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestAdjustTokenQuotaBatchPreservesUsage(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	common.BatchUpdateEnabled = true
	server := useUserCacheMiniRedis(t)
	token := createReserveTestToken(t, 1000)
	ok, err := TryReserveTokenQuota(token.Id, token.Key, 100, false)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = AdjustTokenQuota(1, token.Id, 101, 1000, "max")
	require.ErrorIs(t, err, ErrTokenQuotaLimitExceeded)
	_, err = AdjustTokenQuota(1, token.Id, -901, 1000, "overdraw")
	require.ErrorIs(t, err, ErrTokenQuotaInsufficient)
	result, err := AdjustTokenQuota(1, token.Id, 100, 1000, "refill")
	require.NoError(t, err)
	assert.Equal(t, 900, result.Before)
	assert.Equal(t, 1000, result.After)
	stored := getTokenFromDB(t, token.Id)
	assert.Equal(t, 1100, stored.RemainQuota)
	assert.Zero(t, stored.UsedQuota)
	ok, err = TryReserveTokenQuota(token.Id, token.Key, 100, false)
	require.NoError(t, err)
	require.True(t, ok)
	server.Close()
	replay, err := AdjustTokenQuota(1, token.Id, 100, 1000, "refill")
	require.NoError(t, err)
	assert.True(t, replay.Replayed)
	assert.Equal(t, 1000, replay.After)
	batchUpdate()
	stored = getTokenFromDB(t, token.Id)
	assert.Equal(t, 900, stored.RemainQuota)
	assert.Equal(t, 200, stored.UsedQuota)
}

func TestAdjustTokenQuotaLiveReservations(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)
	token := createReserveTestToken(t, 100)
	_, err := cacheInitToken(token)
	require.NoError(t, err)
	// A reservation on a different instance hasn't reached SQL yet.
	result, err := cacheTryReserveTokenQuota(token.Id, token.Key, 70)
	require.NoError(t, err)
	require.Equal(t, cacheQuotaOK, result)
	_, err = AdjustTokenQuota(1, token.Id, -31, 1000, "debit")
	require.ErrorIs(t, err, ErrTokenQuotaInsufficient)
	adjustment, err := AdjustTokenQuota(1, token.Id, 20, 1000, "credit")
	require.NoError(t, err)
	assert.Equal(t, 30, adjustment.Before)
	assert.Equal(t, 50, adjustment.After)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 50, cached.RemainQuota)
	assert.Equal(t, 70, cached.UsedQuota)
	assert.Equal(t, 120, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestAdjustTokenQuotaConcurrentReplay(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	token := createReserveTestToken(t, 100)
	var wg sync.WaitGroup
	var results [2]*TokenQuotaAdjustment
	var errs [2]error
	for i := range results {
		wg.Go(func() { results[i], errs[i] = AdjustTokenQuota(1, token.Id, -60, 1000, "same") })
	}
	wg.Wait()
	for i, err := range errs {
		require.NoError(t, err)
		assert.Equal(t, 40, results[i].After)
	}
	assert.NotEqual(t, results[0].Replayed, results[1].Replayed)
	other := createReserveTestToken(t, 100)
	_, err := AdjustTokenQuota(1, other.Id, -60, 1000, "same")
	require.ErrorIs(t, err, ErrTokenQuotaAdjustmentConflict)
	assert.Equal(t, 100, getTokenFromDB(t, other.Id).RemainQuota)
}

type quotaCommitPool struct {
	*sql.DB
	rollback bool
}
type quotaCommitTx struct {
	*sql.Tx
	rollback bool
}

func (p quotaCommitPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &quotaCommitTx{tx, p.rollback}, nil
}
func (tx quotaCommitTx) Commit() error {
	if tx.rollback {
		if err := tx.Tx.Rollback(); err != nil {
			return err
		}
	} else if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return errors.New("commit acknowledgement lost")
}

func TestAdjustTokenQuotaRedisReplay(t *testing.T) {
	truncateTables(t)
	server := useUserCacheMiniRedis(t)
	token := createReserveTestToken(t, 100)
	first := TokenQuotaAdjustmentRecord{RequestHash: "retry", AttemptID: common.GetUUID(), Delta: -30}
	// A lost Redis reply can cause the same script to run twice.
	for range 2 {
		require.NoError(t, adjustCachedTokenQuota(&token, &first, 1000))
		assert.Equal(t, 100, first.Before)
	}
	second := first
	second.AttemptID = common.GetUUID()
	second.Delta = 30
	require.ErrorIs(t, adjustCachedTokenQuota(&token, &second, 1000), ErrTokenQuotaAdjustmentConflict)
	second.Delta = first.Delta
	require.NoError(t, adjustCachedTokenQuota(&token, &second, 1000))
	// The retry owns the debit before the first transaction can compensate.
	undoCachedTokenQuota(&token, &first)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 70, cached.RemainQuota)
	undoCachedTokenQuota(&token, &second)
	undoCachedTokenQuota(&token, &second)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 100, cached.RemainQuota)

	// After expiry a fresh balance needs a fresh debit, not the old receipt.
	require.NoError(t, adjustCachedTokenQuota(&token, &first, 1000))
	server.FastForward(time.Duration(tokenCacheTTLSeconds()+1) * time.Second)
	token.RemainQuota = 80
	require.NoError(t, adjustCachedTokenQuota(&token, &second, 1000))
	assert.Equal(t, 80, second.Before)
	undoCachedTokenQuota(&token, &first)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 50, cached.RemainQuota)
}

func TestAdjustTokenQuotaCommitUnknown(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run("rollback="+strconv.FormatBool(rollback), func(t *testing.T) {
			truncateTables(t)
			resetBatchUpdateTestState(t)
			server := useUserCacheMiniRedis(t)
			common.SyncFrequency = 240
			common.BatchUpdateEnabled = true
			token := createReserveTestToken(t, 100)
			ok, err := TryReserveTokenQuota(token.Id, token.Key, 20, false)
			require.NoError(t, err)
			require.True(t, ok)
			pool, err := DB.DB()
			require.NoError(t, err)
			original := DB.Statement.ConnPool
			DB.Statement.ConnPool = &quotaCommitPool{pool, rollback}
			_, err = AdjustTokenQuota(1, token.Id, -10, 1000, "lost")
			DB.Statement.ConnPool = original
			require.ErrorIs(t, err, ErrSettlementCommitUnknown)
			// Refresh the live counters across the former five-minute receipt limit.
			server.FastForward(3 * time.Minute)
			_, err = cacheInitToken(token)
			require.NoError(t, err)
			server.FastForward(3 * time.Minute)
			ok, err = TryReserveTokenQuota(token.Id, token.Key, 5, false)
			require.NoError(t, err)
			require.True(t, ok)
			batchUpdate()
			adjustment, err := AdjustTokenQuota(1, token.Id, -10, 1000, "lost")
			require.NoError(t, err)
			assert.Equal(t, !rollback, adjustment.Replayed)
			stored := getTokenFromDB(t, token.Id)
			assert.Equal(t, 65, stored.RemainQuota)
			assert.Equal(t, 25, stored.UsedQuota)
			cached, err := cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, 65, cached.RemainQuota)
			assert.Equal(t, 25, cached.UsedQuota)
		})
	}
}

func TestAdjustTokenQuotaConcurrentReservation(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	common.BatchUpdateEnabled = true
	useUserCacheMiniRedis(t)
	token := createReserveTestToken(t, 100)
	_, err := cacheInitToken(token)
	require.NoError(t, err)
	var wg sync.WaitGroup
	var reserved bool
	var reserveErr error
	wg.Go(func() { reserved, reserveErr = TryReserveTokenQuota(token.Id, token.Key, 60, false) })
	_, err = AdjustTokenQuota(1, token.Id, -60, 1000, "debit")
	wg.Wait()
	require.NoError(t, reserveErr)
	if reserved {
		require.ErrorIs(t, err, ErrTokenQuotaInsufficient)
	} else {
		require.NoError(t, err)
	}
	batchUpdate()
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 40, cached.RemainQuota)
	assert.Equal(t, 40, getTokenFromDB(t, token.Id).RemainQuota)
}
