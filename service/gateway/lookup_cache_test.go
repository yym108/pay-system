package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yym108/pay-system/pkg/clock"
	"github.com/yym108/pay-system/pkg/errno"
)

type stubLookup struct {
	fn    func(ctx context.Context, appID string) (Credential, error)
	calls atomic.Int64
}

func (s *stubLookup) Lookup(ctx context.Context, appID string) (Credential, error) {
	s.calls.Add(1)
	return s.fn(ctx, appID)
}

// GW-08 验收 1：1000 个并发请求同一 app_id，只回源 1 次。
func TestCachedLookupSingleflight1000Concurrent(t *testing.T) {
	const concurrency = 1000
	clk := &clock.Fake{}
	clk.Set(time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC))

	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once

	inner := &stubLookup{
		fn: func(_ context.Context, appID string) (Credential, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return Credential{
				MerchantID: "M100001",
				Status:     merchantStatusActive,
				Secret:     []byte("secret-" + appID),
			}, nil
		},
	}

	lu := NewCachedLookup(inner, clk, 60*time.Second)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			cred, err := lu.Lookup(context.Background(), "app_hot")
			if err != nil {
				errCh <- err
				return
			}
			if cred.MerchantID != "M100001" || cred.Status != merchantStatusActive || string(cred.Secret) != "secret-app_hot" {
				errCh <- errors.New("unexpected credential")
				return
			}
			// 修改返回的 Secret，验证不同 goroutine 之间以及与缓存之间不共享底层数组。
			cred.Secret[0] = byte('A' + idx%26)
		}(i)
	}

	close(start)
	<-entered
	close(release)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent lookup failed: %v", err)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Fatalf("inner calls = %d, want 1", got)
	}

	// 再次读取验证缓存内密钥未被污染。
	cred, err := lu.Lookup(context.Background(), "app_hot")
	if err != nil {
		t.Fatalf("cached lookup failed: %v", err)
	}
	if string(cred.Secret) != "secret-app_hot" {
		t.Fatalf("cached secret mutated: %q", cred.Secret)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Fatalf("inner calls after cache hit = %d, want 1", got)
	}
}

func TestCachedLookupPositiveTTLAndDeepCopy(t *testing.T) {
	clk := &clock.Fake{}
	clk.Set(time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC))

	inner := &stubLookup{
		fn: func(_ context.Context, _ string) (Credential, error) {
			return Credential{
				MerchantID: "M100001",
				Status:     merchantStatusActive,
				Secret:     []byte("original-secret"),
			}, nil
		},
	}

	lu := NewCachedLookup(inner, clk, 60*time.Second)

	cred1, err := lu.Lookup(context.Background(), "app_1")
	if err != nil {
		t.Fatalf("first lookup: %v", err)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
	// 篡改返回的切片
	cred1.Secret[0] = 'X'

	// 59s 时仍命中缓存，且密钥未受篡改影响。
	clk.Advance(59 * time.Second)
	cred2, err := lu.Lookup(context.Background(), "app_1")
	if err != nil {
		t.Fatalf("second lookup: %v", err)
	}
	if string(cred2.Secret) != "original-secret" {
		t.Fatalf("secret = %q, want original-secret", cred2.Secret)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Fatalf("calls at 59s = %d, want 1", got)
	}

	// 60s 整过期（左闭右开 [loadedAt, loadedAt+ttl)），重新回源。
	clk.Advance(time.Second)
	cred3, err := lu.Lookup(context.Background(), "app_1")
	if err != nil {
		t.Fatalf("third lookup: %v", err)
	}
	if string(cred3.Secret) != "original-secret" {
		t.Fatalf("secret = %q, want original-secret", cred3.Secret)
	}
	if got := inner.calls.Load(); got != 2 {
		t.Fatalf("calls at 60s = %d, want 2", got)
	}

	// 时钟回拨视为过期，重新回源。
	clk.Advance(-time.Second)
	if _, err := lu.Lookup(context.Background(), "app_1"); err != nil {
		t.Fatalf("rollback lookup: %v", err)
	}
	if got := inner.calls.Load(); got != 3 {
		t.Fatalf("calls after clock rollback = %d, want 3", got)
	}
}

func TestCachedLookupNegativeCache(t *testing.T) {
	cases := []struct {
		name       string
		ttl        time.Duration
		wantNegTTL time.Duration
	}{
		{name: "ttl 60s caps negative cache at 10s", ttl: 60 * time.Second, wantNegTTL: 10 * time.Second},
		{name: "ttl 5s uses ttl for negative cache", ttl: 5 * time.Second, wantNegTTL: 5 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.Fake{}
			clk.Set(time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC))

			inner := &stubLookup{
				fn: func(_ context.Context, _ string) (Credential, error) {
					return Credential{}, errno.ErrMerchantInvalid
				},
			}
			lu := NewCachedLookup(inner, clk, tc.ttl)

			if _, err := lu.Lookup(context.Background(), "missing_app"); !errors.Is(err, errno.ErrMerchantInvalid) {
				t.Fatalf("first err = %v, want ErrMerchantInvalid", err)
			}
			if got := inner.calls.Load(); got != 1 {
				t.Fatalf("calls = %d, want 1", got)
			}

			// 有效期内只回源 1 次
			clk.Advance(tc.wantNegTTL - time.Second)
			if _, err := lu.Lookup(context.Background(), "missing_app"); !errors.Is(err, errno.ErrMerchantInvalid) {
				t.Fatalf("cached err = %v, want ErrMerchantInvalid", err)
			}
			if got := inner.calls.Load(); got != 1 {
				t.Fatalf("calls within negTTL = %d, want 1", got)
			}

			// 过期后重新回源
			clk.Advance(time.Second)
			if _, err := lu.Lookup(context.Background(), "missing_app"); !errors.Is(err, errno.ErrMerchantInvalid) {
				t.Fatalf("expired err = %v, want ErrMerchantInvalid", err)
			}
			if got := inner.calls.Load(); got != 2 {
				t.Fatalf("calls after negTTL = %d, want 2", got)
			}
		})
	}
}

func TestCachedLookupTransientErrorsNotCached(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "unavailable", err: errno.ErrUnavailable},
		{name: "internal", err: errno.ErrInternal},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.Fake{}
			clk.Set(time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC))

			var fail atomic.Bool
			fail.Store(true)
			inner := &stubLookup{
				fn: func(_ context.Context, _ string) (Credential, error) {
					if fail.Load() {
						return Credential{}, tc.err
					}
					return Credential{
						MerchantID: "M100001",
						Status:     merchantStatusActive,
						Secret:     []byte("recovered"),
					}, nil
				},
			}
			lu := NewCachedLookup(inner, clk, 60*time.Second)

			if _, err := lu.Lookup(context.Background(), "app_err"); !errors.Is(err, tc.err) {
				t.Fatalf("first err = %v, want %v", err, tc.err)
			}
			if _, err := lu.Lookup(context.Background(), "app_err"); !errors.Is(err, tc.err) {
				t.Fatalf("second err = %v, want %v", err, tc.err)
			}
			if got := inner.calls.Load(); got != 2 {
				t.Fatalf("calls = %d, want 2 (transient error must not be cached)", got)
			}

			// 恢复后应能正常回源并缓存
			fail.Store(false)
			cred, err := lu.Lookup(context.Background(), "app_err")
			if err != nil || string(cred.Secret) != "recovered" {
				t.Fatalf("recovered lookup: cred=%+v err=%v", cred, err)
			}
			if _, err := lu.Lookup(context.Background(), "app_err"); err != nil {
				t.Fatalf("cached after recovery: %v", err)
			}
			if got := inner.calls.Load(); got != 3 {
				t.Fatalf("calls after recovery = %d, want 3", got)
			}
		})
	}
}

func TestCachedLookupFirstCallerCancelDoesNotAffectPeers(t *testing.T) {
	clk := &clock.Fake{}
	clk.Set(time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC))

	entered := make(chan struct{})
	release := make(chan struct{})
	var innerCtxErr atomic.Value

	inner := &stubLookup{
		fn: func(ctx context.Context, _ string) (Credential, error) {
			close(entered)
			<-release
			if err := ctx.Err(); err != nil {
				innerCtxErr.Store(err)
				return Credential{}, err
			}
			return Credential{
				MerchantID: "M100001",
				Status:     merchantStatusActive,
				Secret:     []byte("peer-secret"),
			}, nil
		},
	}

	lu := NewCachedLookup(inner, clk, 60*time.Second)

	ctx1, cancel1 := context.WithCancel(context.Background())
	res1 := make(chan error, 1)
	go func() {
		_, err := lu.Lookup(ctx1, "app_cancel")
		res1 <- err
	}()

	// 等首个请求已进入回源
	<-entered

	// 启动同批其他并发等待者
	const peers = 5
	peerErrs := make(chan error, peers)
	peerCreds := make(chan Credential, peers)
	var peerWG sync.WaitGroup
	for i := 0; i < peers; i++ {
		peerWG.Add(1)
		go func() {
			defer peerWG.Done()
			cred, err := lu.Lookup(context.Background(), "app_cancel")
			if err != nil {
				peerErrs <- err
				return
			}
			peerCreds <- cred
		}()
	}

	// 取消首个请求的 ctx，验证它立刻返回 context.Canceled
	cancel1()
	select {
	case err := <-res1:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("first caller err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first caller did not return promptly after cancel")
	}

	// 放行回源，验证同批其他等待者正常拿到结果
	close(release)
	peerWG.Wait()
	close(peerErrs)
	close(peerCreds)

	if v := innerCtxErr.Load(); v != nil {
		t.Fatalf("inner fetch ctx was canceled: %v", v)
	}
	for err := range peerErrs {
		t.Fatalf("peer lookup failed: %v", err)
	}
	count := 0
	for cred := range peerCreds {
		if cred.MerchantID != "M100001" || string(cred.Secret) != "peer-secret" {
			t.Fatalf("peer cred = %+v", cred)
		}
		count++
	}
	if count != peers {
		t.Fatalf("peer creds count = %d, want %d", count, peers)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Fatalf("inner calls = %d, want 1", got)
	}
}

func TestCachedLookupDisabledWhenTTLNonPositive(t *testing.T) {
	cases := []struct {
		name string
		ttl  time.Duration
	}{
		{name: "zero ttl", ttl: 0},
		{name: "negative ttl", ttl: -5 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.Fake{}
			inner := &stubLookup{
				fn: func(_ context.Context, _ string) (Credential, error) {
					return Credential{
						MerchantID: "M100001",
						Status:     merchantStatusActive,
						Secret:     []byte("s"),
					}, nil
				},
			}
			lu := NewCachedLookup(inner, clk, tc.ttl)
			if lu != inner {
				t.Fatalf("NewCachedLookup with ttl=%s did not return inner directly", tc.ttl)
			}
			for i := 0; i < 3; i++ {
				if _, err := lu.Lookup(context.Background(), "app_nocache"); err != nil {
					t.Fatalf("lookup %d: %v", i, err)
				}
			}
			if got := inner.calls.Load(); got != 3 {
				t.Fatalf("calls = %d, want 3", got)
			}
		})
	}
}
