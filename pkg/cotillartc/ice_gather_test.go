//go:build !js && !wasip1

package cotillartc

import (
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/pion/webrtc/v4"
)

func TestWaitICEGather_SrflxSettlesEarlyWithoutComplete(t *testing.T) {
	completeCh := make(chan struct{})
	srflxCh := make(chan struct{}, 1)
	relayCh := make(chan struct{}, 1)
	stopCh := make(chan struct{})

	// Simulate IPv4 srflx arriving at 20ms while IPv6 STUN never completes.
	go func() {
		time.Sleep(20 * time.Millisecond)
		srflxCh <- struct{}{}
	}()

	start := time.Now()
	waitICEGather(completeCh, srflxCh, relayCh, stopCh, false, 5*time.Second, 150*time.Millisecond, 1*time.Second)
	elapsed := time.Since(start)

	if elapsed < 140*time.Millisecond {
		t.Fatalf("returned too early (%v), expected >= ~150ms settle after srflx", elapsed)
	}
	if elapsed >= 1*time.Second {
		t.Fatalf("stalled too long (%v), expected early return well below 5s hard timeout", elapsed)
	}
}

func TestWaitICEGather_TURNSettleAndRelayShorten(t *testing.T) {
	t.Run("waits turnSettle when no relay arrives", func(t *testing.T) {
		completeCh := make(chan struct{})
		srflxCh := make(chan struct{}, 1)
		relayCh := make(chan struct{}, 1)
		stopCh := make(chan struct{})

		srflxCh <- struct{}{}

		start := time.Now()
		waitICEGather(completeCh, srflxCh, relayCh, stopCh, true, 5*time.Second, 80*time.Millisecond, 300*time.Millisecond)
		elapsed := time.Since(start)

		if elapsed < 260*time.Millisecond {
			t.Fatalf("returned too early (%v), expected ~300ms TURN settle", elapsed)
		}
		if elapsed >= 1*time.Second {
			t.Fatalf("stalled too long (%v), expected return after TURN settle", elapsed)
		}
	})

	t.Run("shortens to settle when relay arrives after srflx", func(t *testing.T) {
		completeCh := make(chan struct{})
		srflxCh := make(chan struct{}, 1)
		relayCh := make(chan struct{}, 1)
		stopCh := make(chan struct{})

		srflxCh <- struct{}{}
		go func() {
			time.Sleep(40 * time.Millisecond)
			relayCh <- struct{}{}
		}()

		start := time.Now()
		waitICEGather(completeCh, srflxCh, relayCh, stopCh, true, 5*time.Second, 80*time.Millisecond, 2*time.Second)
		elapsed := time.Since(start)

		if elapsed < 100*time.Millisecond {
			t.Fatalf("returned too early (%v), expected relay + 80ms settle", elapsed)
		}
		if elapsed >= 500*time.Millisecond {
			t.Fatalf("did not shorten TURN wait on relay arrival (%v)", elapsed)
		}
	})

	t.Run("srflx after relay does not extend settle timer", func(t *testing.T) {
		completeCh := make(chan struct{})
		srflxCh := make(chan struct{}, 1)
		relayCh := make(chan struct{}, 1)
		stopCh := make(chan struct{})

		relayCh <- struct{}{}
		go func() {
			time.Sleep(20 * time.Millisecond)
			srflxCh <- struct{}{}
		}()

		start := time.Now()
		waitICEGather(completeCh, srflxCh, relayCh, stopCh, true, 5*time.Second, 80*time.Millisecond, 2*time.Second)
		elapsed := time.Since(start)

		if elapsed >= 500*time.Millisecond {
			t.Fatalf("srflx after relay extended TURN settle (%v)", elapsed)
		}
	})
}

func TestWaitICEGather_AbortOnStopChZeroLeaks(t *testing.T) {
	completeCh := make(chan struct{})
	srflxCh := make(chan struct{}, 1)
	relayCh := make(chan struct{}, 1)
	stopCh := make(chan struct{})

	go func() {
		time.Sleep(25 * time.Millisecond)
		close(stopCh)
	}()

	start := time.Now()
	waitICEGather(completeCh, srflxCh, relayCh, stopCh, false, 5*time.Second, 300*time.Millisecond, 1*time.Second)
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("stopCh did not abort promptly: %v", elapsed)
	}
	perfcheck.AssertNoGoroutineLeaks(t)
}

func TestGatherLocalDescription_LoopbackFastPath(t *testing.T) {
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("NewPeerConnection: %v", err)
	}
	defer pc.Close()

	if _, err := pc.CreateDataChannel("cotilla", nil); err != nil {
		t.Fatalf("CreateDataChannel: %v", err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}

	stopCh := make(chan struct{})
	start := time.Now()
	if err := gatherLocalDescription(pc, offer, stopCh, false, defaultICEGatherTimeout); err != nil {
		t.Fatalf("gatherLocalDescription: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 1*time.Second {
		t.Fatalf("loopback gather took too long: %v", elapsed)
	}
	if pc.LocalDescription() == nil || pc.LocalDescription().SDP == "" {
		t.Fatal("expected non-empty LocalDescription after gather")
	}
}

func TestHasTURNServer(t *testing.T) {
	if hasTURNServer(nil) {
		t.Fatal("nil servers should not report TURN")
	}
	if hasTURNServer([]ICEServer{{URLs: []string{"stun:stun.example.com:3478"}}}) {
		t.Fatal("STUN-only servers should not report TURN")
	}
	if !hasTURNServer([]ICEServer{{URLs: []string{"turn:turn.example.com:3478"}}}) {
		t.Fatal("turn: URL should report TURN")
	}
	if !hasTURNServer([]ICEServer{{URLs: []string{"TURNS:turn.example.com:5349"}}}) {
		t.Fatal("TURNS: URL should report TURN case-insensitively")
	}
	if !hasWebRTCTURNServer([]webrtc.ICEServer{{URLs: []string{"turns:turn.example.com:5349"}}}) {
		t.Fatal("webrtc turns: URL should report TURN")
	}
}
