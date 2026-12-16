package peer

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestPC92V14RetryTimerReusedAcrossAttemptsAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, old, _, _, _ := recoveryV12Owner(t)
		base := time.Now()
		m := p.manager
		m.retryRefused(old, admissionAuthority, base)
		time.Sleep(time.Second) // Make the retry due on the same clock as the waiter.
		var timer *time.Timer
		for range 3 {
			next := retryV14Ready(t, p, old, time.Now(), true)
			deadline := time.Now().Add(time.Millisecond)
			err := m.waitRetryStartup(next, deadline)
			if !errors.Is(err, context.DeadlineExceeded) || !time.Now().Equal(deadline) {
				t.Fatalf("reused timer expiry at %v, want %v: %v", time.Now(), deadline, err)
			}
			r := m.retryIdentityLocked(old.remoteCall)
			if timer == nil {
				timer = r.waitTimer
			}
			if timer == nil || r.waitTimer != timer {
				t.Fatal("retry wait allocated another retained timer generation")
			}
			old = next
		}
		next := retryV14Ready(t, p, old, time.Now(), true)
		p.serviceAdmissionRecovery(time.Now())
		if !m.retrySessionAllowed(next) {
			t.Fatal("fresh timer owner was not granted recovery")
		}
		m.retryEstablished(next, base.Add(2*time.Second))
		m.retryRecoveryFlushed(next, base.Add(2*time.Second))
		p.serviceAdmissionRecovery(base.Add(62 * time.Second))
		r := m.retryIdentityLocked(old.remoteCall)
		if r.active || r.waitTimer != timer {
			t.Fatal("healthy reset lost bounded timer ownership")
		}
		m.sessions.Set(next.id, next)
		m.retryRefused(next, admissionAuthority, base.Add(63*time.Second))
		if r.waitTimer != timer {
			t.Fatal("later overload episode allocated a new timer generation")
		}
	})
}
