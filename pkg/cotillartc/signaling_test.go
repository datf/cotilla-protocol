//go:build !js && !wasip1

package cotillartc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/buildinfo"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
)

func TestDialSignalingWS_UserAgent(t *testing.T) {
	var gotUA atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA.Store(r.Header.Get("User-Agent"))
		http.Error(w, "inspect only", http.StatusTeapot)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	id, err := cot.NewIdentity()
	if err != nil {
		t.Fatalf("NewIdentity: %v", err)
	}
	tr := New(id.Address(), nil, nil)
	defer tr.Close()

	origVersion := buildinfo.Version
	t.Cleanup(func() { buildinfo.Version = origVersion })
	buildinfo.Version = "v0.0.2"

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 1. Default User-Agent uses buildinfo.UserAgent("cotilla-go").
	_, _ = DialSignalingWS(ctx, wsURL, id, tr, nil)
	if ua, _ := gotUA.Load().(string); ua != "cotilla-go/0.0.2" {
		t.Fatalf("default User-Agent = %q, want %q", ua, "cotilla-go/0.0.2")
	}

	// 2. Explicit WithUserAgent overrides header (e.g. cotilla-seeder/0.0.2).
	_, _ = DialSignalingWS(ctx, wsURL, id, tr, nil, WithUserAgent(buildinfo.UserAgent("cotilla-seeder")))
	if ua, _ := gotUA.Load().(string); ua != "cotilla-seeder/0.0.2" {
		t.Fatalf("custom User-Agent = %q, want %q", ua, "cotilla-seeder/0.0.2")
	}
}
