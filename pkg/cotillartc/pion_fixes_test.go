//go:build !js && !wasip1

package cotillartc

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// TestPionTransport_ConcurrentCallbackAndGlare checks across a 3-peer mesh:
//  1. Concurrent OnOpen/OnClose/OnStateChange registration WHILE live WebRTC DataChannels
//     are opening, transitioning state, and closing is data-race free (-race).
//  2. Duplicate CreateOffer while a handshake/open connection already exists is rejected by glare guard.
func TestPionTransport_ConcurrentCallbackAndGlare(t *testing.T) {
	tr1 := New("peer-1", nil, nil)
	tr2 := New("peer-2", nil, nil)
	tr3 := New("peer-3", nil, nil)
	defer tr1.Close()
	defer tr2.Close()
	defer tr3.Close()

	stop := make(chan struct{})
	var regWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		regWG.Add(1)
		go func() {
			defer regWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					tr1.OnOpen(func(addr string) {})
					tr1.OnClose(func(addr string) {})
					tr1.OnStateChange(func(addr string, s webrtc.PeerConnectionState) {})
				}
			}
		}()
	}

	// Perform live WebRTC handshakes (1<->2 and 1<->3) concurrently with callback mutation.
	connectPair := func(a, b *PionTransport, aAddr, bAddr string) {
		t.Helper()
		offer, err := a.CreateOffer(bAddr)
		if err != nil {
			t.Fatalf("CreateOffer %s->%s: %v", aAddr, bAddr, err)
		}
		if offer == "" {
			t.Fatalf("empty offer SDP")
		}
		ans, err := b.AcceptOffer(aAddr, offer)
		if err != nil {
			t.Fatalf("AcceptOffer %s<-%s: %v", bAddr, aAddr, err)
		}
		if err := a.AcceptAnswer(bAddr, ans); err != nil {
			t.Fatalf("AcceptAnswer %s<-%s: %v", aAddr, bAddr, err)
		}
	}

	connectPair(tr1, tr2, "peer-1", "peer-2")
	connectPair(tr1, tr3, "peer-1", "peer-3")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(tr1.Peers()) >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(tr1.Peers()) < 2 {
		close(stop)
		regWG.Wait()
		t.Fatalf("expected tr1 to open 2 DataChannels, got %d", len(tr1.Peers()))
	}

	// Duplicate CreateOffer to active peer must be rejected without tearing down the live PC.
	if _, err := tr1.CreateOffer("peer-2"); err == nil {
		close(stop)
		regWG.Wait()
		t.Fatalf("expected duplicate CreateOffer to active peer to be rejected by glare guard")
	}

	// Close peer-2 while callback registration goroutines are still racing.
	tr1.ClosePeer("peer-2")
	time.Sleep(30 * time.Millisecond)

	close(stop)
	regWG.Wait()
}

func TestPionTransport_StaleOfferExpiryAllowsRetryAndGlareRecovery(t *testing.T) {
	trHigh := New("peer-z", nil, nil)
	trLow := New("peer-a", nil, nil)
	defer trHigh.Close()
	defer trLow.Close()

	// trHigh creates an initial offer to peer-a that is never answered (e.g. dropped offer or simultaneous glare).
	offerSDP, err := trHigh.CreateOffer("peer-a")
	if err != nil {
		t.Fatalf("initial CreateOffer failed: %v", err)
	}
	if pending := trHigh.PendingLocalOffer("peer-a"); pending == "" || len(pending) != len(offerSDP) {
		t.Fatalf("expected PendingLocalOffer to return active local offer SDP for glare re-transmission (got len=%d, want len=%d)", len(pending), len(offerSDP))
	}

	// Expire the pending offer past defaultPendingOfferTTL without sleeping.
	trHigh.mu.Lock()
	trHigh.conns["peer-a"].createdAt = time.Now().Add(-defaultPendingOfferTTL - time.Second)
	trHigh.mu.Unlock()

	if pending := trHigh.PendingLocalOffer("peer-a"); pending != "" {
		t.Fatalf("expected expired pending offer to return empty PendingLocalOffer")
	}

	// 1. After pending expiry, trHigh (even though impolite peer-z > peer-a) must accept a fresh remote offer cleanly.
	lowOffer, err := trLow.CreateOffer("peer-z")
	if err != nil {
		t.Fatalf("trLow CreateOffer failed: %v", err)
	}
	ans, err := trHigh.AcceptOffer("peer-a", lowOffer)
	if err != nil {
		t.Fatalf("expected stale HaveLocalOffer on impolite peer to expire and allow AcceptOffer recovery, got: %v", err)
	}
	if ans == "" {
		t.Fatalf("expected non-empty answer SDP after stale offer recovery")
	}

	// 2. Also verify a stale un-answered offer no longer blocks CreateOffer indefinitely.
	trRetry := New("peer-m", nil, nil)
	defer trRetry.Close()
	if _, err := trRetry.CreateOffer("peer-b"); err != nil {
		t.Fatalf("trRetry first CreateOffer failed: %v", err)
	}
	trRetry.mu.Lock()
	trRetry.conns["peer-b"].createdAt = time.Now().Add(-defaultPendingOfferTTL - time.Second)
	trRetry.mu.Unlock()
	if _, err := trRetry.CreateOffer("peer-b"); err != nil {
		t.Fatalf("expected stale HaveLocalOffer to expire so CreateOffer retry succeeds, got: %v", err)
	}
}

func TestPionTransport_AcceptAnswerRefreshesCreatedAt(t *testing.T) {
	trA := New("peer-a", nil, nil)
	trB := New("peer-b", nil, nil)
	defer trA.Close()
	defer trB.Close()

	offerSDP, err := trA.CreateOffer("peer-b")
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}

	// Simulate an offer that is close to expiring while remote ICE gather ran slowly.
	staleTime := time.Now().Add(-defaultPendingOfferTTL + 100*time.Millisecond)
	trA.mu.Lock()
	trA.conns["peer-b"].createdAt = staleTime
	trA.mu.Unlock()

	answerSDP, err := trB.AcceptOffer("peer-a", offerSDP)
	if err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	if err := trA.AcceptAnswer("peer-b", answerSDP); err != nil {
		t.Fatalf("AcceptAnswer: %v", err)
	}

	trA.mu.Lock()
	refreshed := trA.conns["peer-b"].createdAt
	trA.mu.Unlock()
	if !refreshed.After(staleTime) {
		t.Fatalf("expected AcceptAnswer to refresh createdAt (was %v, still %v)", staleTime, refreshed)
	}
	if !trA.HasActiveOrPending("peer-b") {
		t.Fatal("expected peer-b to remain active/pending after AcceptAnswer refresh")
	}
}

func TestPionTransport_PendingLocalOfferRequiresOfferReady(t *testing.T) {
	tr := New("peer-z", nil, nil)
	defer tr.Close()

	offerSDP, err := tr.CreateOffer("peer-a")
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}
	if got := tr.PendingLocalOffer("peer-a"); got == "" || len(got) != len(offerSDP) {
		t.Fatalf("expected PendingLocalOffer to return SDP once offerReady=true (got len=%d, want len=%d)", len(got), len(offerSDP))
	}

	// Simulate in-flight ICE gathering (offerReady == false) before CreateOffer returns.
	tr.mu.Lock()
	tr.conns["peer-a"].offerReady = false
	tr.mu.Unlock()

	if got := tr.PendingLocalOffer("peer-a"); got != "" {
		t.Fatalf("expected PendingLocalOffer to return empty while offerReady=false, got len=%d", len(got))
	}
}

func TestPionTransport_DuplicateAcceptOfferDoesNotTearDownPending(t *testing.T) {
	trA := New("peer-a", nil, nil)
	trB := New("peer-b", nil, nil)
	defer trA.Close()
	defer trB.Close()

	offerSDP, err := trA.CreateOffer("peer-b")
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}
	ans1, err := trB.AcceptOffer("peer-a", offerSDP)
	if err != nil || ans1 == "" {
		t.Fatalf("first AcceptOffer failed: err=%v len=%d", err, len(ans1))
	}

	trB.mu.Lock()
	firstConn := trB.conns["peer-a"]
	trB.mu.Unlock()

	// Re-delivering the exact same offer (e.g., impolite glare re-transmission) while the first
	// answer handshake is still in progress must reuse the existing PC and return its answer SDP
	// without tearing down the live handshake.
	ans2, err := trB.AcceptOffer("peer-a", offerSDP)
	if err != nil || ans2 == "" {
		t.Fatalf("expected duplicate AcceptOffer to return existing ready answer SDP, got err=%v len=%d", err, len(ans2))
	}
	trB.mu.Lock()
	sameConn := trB.conns["peer-a"] == firstConn
	trB.mu.Unlock()
	if !sameConn {
		t.Fatal("duplicate AcceptOffer replaced the existing pending PeerConnection")
	}

	if err := trA.AcceptAnswer("peer-b", ans1); err != nil {
		t.Fatalf("AcceptAnswer failed after duplicate offer: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(trA.Peers()) == 1 && len(trB.Peers()) == 1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected DataChannel to open cleanly after duplicate offer was ignored (A=%d B=%d)", len(trA.Peers()), len(trB.Peers()))
}

func TestPionTransport_LateGlareOfferDoesNotTearDownStableHandshake(t *testing.T) {
	trHigh := New("peer-z", nil, nil)
	trLow := New("peer-a", nil, nil)
	trStale := New("peer-a-stale", nil, nil)
	defer trHigh.Close()
	defer trLow.Close()
	defer trStale.Close()

	// Simulate simultaneous glare: trHigh offers to trLow, trLow accepts and answers,
	// trHigh applies the answer (entering SignalingStateStable while ICE/DTLS is connecting),
	// and THEN an older glare offer from trLow arrives at trHigh.
	offerHigh, err := trHigh.CreateOffer("peer-a")
	if err != nil {
		t.Fatalf("trHigh CreateOffer: %v", err)
	}
	staleOfferLow, err := trStale.CreateOffer("peer-z")
	if err != nil {
		t.Fatalf("trStale CreateOffer: %v", err)
	}
	ansLow, err := trLow.AcceptOffer("peer-z", offerHigh)
	if err != nil {
		t.Fatalf("trLow AcceptOffer: %v", err)
	}
	if err := trHigh.AcceptAnswer("peer-a", ansLow); err != nil {
		t.Fatalf("trHigh AcceptAnswer: %v", err)
	}

	// Late glare offer must be rejected while trHigh is already in Stable finishing DTLS/SCTP.
	if _, err := trHigh.AcceptOffer("peer-a", staleOfferLow); err == nil {
		t.Fatal("expected late glare offer to be rejected while PeerConnection is already in Stable state")
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(trHigh.Peers()) == 1 && len(trLow.Peers()) == 1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected DataChannel to open cleanly after late glare offer was rejected (high=%d low=%d)", len(trHigh.Peers()), len(trLow.Peers()))
}
