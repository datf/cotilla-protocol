package main

import (
	"sync"
	"testing"
)

// TestRepro_SignalingHub_CloseAllVsPeerCloseRace deterministically reproduces the
// WaitGroup Add/Wait data race between handlePeerClose (invoked asynchronously by
// PionTransport.OnClose) and hub.closeAll().
func TestRepro_SignalingHub_CloseAllVsPeerCloseRace(t *testing.T) {
	for i := 0; i < 64; i++ {
		hub := newSignalingHubWithTarget(3)
		hub.mu.Lock()
		hub.anchorPool["peer-a"] = true
		hub.mu.Unlock()

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			hub.handlePeerClose("peer-a")
		}()
		go func() {
			defer wg.Done()
			<-start
			hub.closeAll()
		}()
		close(start)
		wg.Wait()
	}
}
