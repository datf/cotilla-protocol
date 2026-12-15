package daemon

import (
	"sync"
	"testing"

	"github.com/datf/cotilla-protocol/internal/signaling"
)

// TestRepro_SignalingHub_CloseAllVsPeerCloseRace deterministically reproduces the
// WaitGroup Add/Wait data race between HandlePeerClose (invoked asynchronously by
// PionTransport.OnClose) and hub.Close().
func TestRepro_SignalingHub_CloseAllVsPeerCloseRace(t *testing.T) {
	for i := 0; i < 64; i++ {
		hub := signaling.NewHubWithTarget(3)
		hub.SeedAnchor("peer-a")

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			hub.HandlePeerClose("peer-a")
		}()
		go func() {
			defer wg.Done()
			<-start
			hub.Close()
		}()
		close(start)
		wg.Wait()
	}
}
