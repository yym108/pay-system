package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/yym108/pay-system/pkg/clock"
	"github.com/yym108/pay-system/pkg/errno"
)

const negativeCacheTTL = 10 * time.Second

type credCacheEntry struct {
	cred      Credential
	notFound  bool
	loadedAt  time.Time
	expiresAt time.Time
}

type cachedLookup struct {
	inner  MerchantLookup
	clk    clock.Clock
	ttl    time.Duration
	negTTL time.Duration

	mu      sync.RWMutex
	entries map[string]credCacheEntry
	sf      singleflight.Group
}

// NewCachedLookup 用进程内缓存和 singleflight 包装 MerchantLookup。
// ttl <= 0 时直接返回 inner，退回每次回源的基线路径。
// 正向缓存有效期为 ttl；不存在的 app_id（ErrMerchantInvalid）负缓存 min(ttl, 10s)；
// 瞬时故障（ErrUnavailable、ErrInternal、超时等）绝不缓存。
func NewCachedLookup(inner MerchantLookup, clk clock.Clock, ttl time.Duration) MerchantLookup {
	if ttl <= 0 || inner == nil {
		return inner
	}
	if clk == nil {
		clk = clock.Real{}
	}
	return &cachedLookup{
		inner:   inner,
		clk:     clk,
		ttl:     ttl,
		negTTL:  min(ttl, negativeCacheTTL),
		entries: make(map[string]credCacheEntry),
	}
}

func (c *cachedLookup) Lookup(ctx context.Context, appID string) (Credential, error) {
	if cred, err, ok := c.get(appID); ok {
		return cred, err
	}
	if err := ctx.Err(); err != nil {
		return Credential{}, err
	}

	// 使用 DoChan + WithoutCancel：首个请求取消时可立刻退出，同时不中断同批其他并发等待者的回源。
	ch := c.sf.DoChan(appID, func() (any, error) {
		if cred, err, ok := c.get(appID); ok {
			return cred, err
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), RPCTimeout("GetMerchantCredential"))
		defer cancel()

		cred, err := c.inner.Lookup(fetchCtx, appID)
		if err == nil {
			cloned := cloneCredential(cred)
			c.putPositive(appID, cloned)
			return cloned, nil
		}
		if errors.Is(err, errno.ErrMerchantInvalid) {
			c.putNegative(appID)
			return Credential{}, errno.ErrMerchantInvalid
		}
		return Credential{}, err
	})

	select {
	case <-ctx.Done():
		return Credential{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return Credential{}, res.Err
		}
		cred, ok := res.Val.(Credential)
		if !ok {
			return Credential{}, errno.ErrInternal
		}
		return cloneCredential(cred), nil
	}
}

func (c *cachedLookup) get(appID string) (Credential, error, bool) {
	c.mu.RLock()
	entry, ok := c.entries[appID]
	c.mu.RUnlock()
	if !ok {
		return Credential{}, nil, false
	}
	now := c.clk.Now()
	if now.Before(entry.loadedAt) || !now.Before(entry.expiresAt) {
		return Credential{}, nil, false
	}
	if entry.notFound {
		return Credential{}, errno.ErrMerchantInvalid, true
	}
	return cloneCredential(entry.cred), nil, true
}

func (c *cachedLookup) putPositive(appID string, cred Credential) {
	now := c.clk.Now()
	c.mu.Lock()
	c.entries[appID] = credCacheEntry{
		cred:      cloneCredential(cred),
		loadedAt:  now,
		expiresAt: now.Add(c.ttl),
	}
	c.mu.Unlock()
}

func (c *cachedLookup) putNegative(appID string) {
	now := c.clk.Now()
	c.mu.Lock()
	c.entries[appID] = credCacheEntry{
		notFound:  true,
		loadedAt:  now,
		expiresAt: now.Add(c.negTTL),
	}
	c.mu.Unlock()
}

func cloneCredential(cred Credential) Credential {
	return Credential{
		MerchantID: cred.MerchantID,
		Status:     cred.Status,
		Secret:     append([]byte(nil), cred.Secret...),
	}
}
