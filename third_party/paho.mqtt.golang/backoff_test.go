/*
 * Copyright (c) 2021 IBM Corp and others.
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0/
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Matt Brittan
 *    Daichi Tomaru
 */

package mqtt

import (
	"testing"
	"time"
)

func TestGetBackoffSleepTime(t *testing.T) {
	runMQTTClock(t, checkBackoffSleepTime)
}

func checkBackoffSleepTime(t *testing.T) {
	// Test for adding new situation
	controller := newBackoffController()
	if s, c := controller.getBackoffSleepTime("not-exist", 1 * time.Second, 5 * time.Second, 1 * time.Second, false); !((s == 1 * time.Second) && !c) {
		t.Errorf("When new situation is added, period should be initSleepPeriod and naturally it shouldn't be continual error. s:%d c%t", s, c)
	}

	// Test for the continual error in the same situation and suppression of sleep period by maxSleepPeriod
	controller.getBackoffSleepTime("multi", 10 * time.Second, 30 * time.Second, 1 * time.Second, false)
	if s, c := controller.getBackoffSleepTime("multi", 10 * time.Second, 30 * time.Second, 1 * time.Second, false); !((s == 20 * time.Second) && c) {
		t.Errorf("When same situation is called again, period should be increased and it should be regarded as a continual error. s:%d c%t", s, c)
	}
	if s, c := controller.getBackoffSleepTime("multi", 10 * time.Second, 30 * time.Second, 1 * time.Second, false); !((s == 30 * time.Second) && c) {
		t.Errorf("A same situation is called three times. 10 * 2 * 2 = 40 but maxSleepPeriod is 30. So the next period should be 30. s:%d c%t", s, c)
	}

	// After two failures the previous period is 2s. With 1s of process
	// time the window closes strictly after 2s + 2*1s. Keep the original
	// five-second observation and check both sides of the cutoff.
	for _, tc := range []struct {
		situation string
		elapsed   time.Duration
		want      time.Duration
		continual bool
	}{
		{"elapsed", 5 * time.Second, time.Second, false},
		{"inside", backoffInsideWindow, 4 * time.Second, true},
		{"after", 4*time.Second + time.Nanosecond, time.Second, false},
	} {
		step := func() (time.Duration, bool) {
			return controller.getBackoffSleepTime(tc.situation, time.Second, 128*time.Second, time.Second, false)
		}
		if s, c := step(); s != time.Second || c {
			t.Fatalf("first failure: period=%s continual=%t", s, c)
		}
		status := controller.statusMap[tc.situation]
		ageBackoff(status, time.Second)
		first := status.lastErrorTime
		if s, c := step(); s != 2*time.Second || !c {
			t.Fatalf("second failure: period=%s continual=%t", s, c)
		}
		if status.lastErrorTime.Sub(first) < time.Second {
			t.Fatal("second failure did not advance the last error timestamp")
		}
		ageBackoff(status, tc.elapsed)
		if s, c := step(); s != tc.want || c != tc.continual {
			t.Errorf("after %s: period=%s continual=%t, want %s/%t", tc.elapsed, s, c, tc.want, tc.continual)
		}
	}

	// Test when initial and max period is same.
	controller.getBackoffSleepTime("same", 2 * time.Second, 2 * time.Second, 1 * time.Second, false)
	if s, c := controller.getBackoffSleepTime("same", 2 * time.Second, 2 * time.Second, 1 * time.Second, false); !((s == 2 * time.Second) && c) {
		t.Errorf("Sleep time should be always 2. s:%d c%t", s, c)
	}

	// Test when initial period > max period.
	controller.getBackoffSleepTime("bigger", 5 * time.Second, 2 * time.Second, 1 * time.Second, false)
	if s, c := controller.getBackoffSleepTime("bigger", 5 * time.Second, 2 * time.Second, 1 * time.Second, false); !((s == 2 * time.Second) && c) {
		t.Errorf("Sleep time should be 2. s:%d c%t", s, c)
	}

	// Test when first sleep is skipped.
	if s, c := controller.getBackoffSleepTime("skip", 3 * time.Second, 12 * time.Second, 1 * time.Second, true); !((s == 0) && !c) {
		t.Errorf("Sleep time should be 0 because of skip. s:%d c%t", s, c)
	}
	if s, c := controller.getBackoffSleepTime("skip", 3 * time.Second, 12 * time.Second, 1 * time.Second, true); !((s == 3 * time.Second) && c) {
		t.Errorf("Sleep time should be 3. s:%d c%t", s, c)
	}
}
