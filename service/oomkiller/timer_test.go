package oomkiller

import "testing"

func newTestAdaptiveTimer(config timerConfig) *adaptiveTimer {
	return newAdaptiveTimer(nil, nil, config, nil)
}

func TestResetDueMemoryLimit(t *testing.T) {
	const mib = uint64(1 << 20)
	timer := newTestAdaptiveTimer(timerConfig{
		memoryLimit:     100 * mib,
		safetyMargin:    5 * mib,
		hasSafetyMargin: true,
		policyMode:      policyModeMemoryLimit,
	})
	// trigger=95MiB, armed=90MiB, resume=80MiB
	timer.hasReset = true
	timer.bestSinceReset = memorySample{usage: 95 * mib}
	if timer.resetDue(memorySample{usage: 97 * mib}) {
		t.Fatal("reset due below armed-to-trigger climb")
	}
	if !timer.resetDue(memorySample{usage: 100 * mib}) {
		t.Fatal("reset not due after climb of safety margin")
	}

	timer.state = pressureStateTriggered
	if got := timer.nextState(memorySample{usage: 85 * mib}); got != pressureStateTriggered {
		t.Fatalf("state=%v, want triggered while above resume", got)
	}
	if timer.resetDue(memorySample{usage: 85 * mib}) {
		t.Fatal("reset must not trigger below the trigger threshold")
	}
	if got := timer.nextState(memorySample{usage: 79 * mib}); got != pressureStateNormal {
		t.Fatalf("state=%v, want normal below resume", got)
	}

	timer.state = pressureStateArmed
	timer.hasReset = false
	if !timer.resetDue(memorySample{usage: 0}) {
		t.Fatal("first reset must always be due")
	}
}

func TestResetDueAvailable(t *testing.T) {
	const mib = uint64(1 << 20)
	timer := newTestAdaptiveTimer(timerConfig{
		safetyMargin:    5 * mib,
		hasSafetyMargin: true,
		policyMode:      policyModeAvailable,
	})
	// trigger=5MiB, armed=10MiB, resume=20MiB
	timer.hasReset = true
	timer.bestSinceReset = memorySample{available: 7 * mib, availableKnown: true}
	if timer.resetDue(memorySample{available: 3 * mib, availableKnown: true}) {
		t.Fatal("reset due below armed-to-trigger drop")
	}
	timer.bestSinceReset = memorySample{available: 12 * mib, availableKnown: true}
	if !timer.resetDue(memorySample{available: 3 * mib, availableKnown: true}) {
		t.Fatal("reset not due after drop of safety margin")
	}

	timer.state = pressureStateTriggered
	if got := timer.nextState(memorySample{available: 8 * mib, availableKnown: true}); got != pressureStateTriggered {
		t.Fatalf("state=%v, want triggered while below resume", got)
	}
	if timer.resetDue(memorySample{available: 8 * mib, availableKnown: true}) {
		t.Fatal("reset must not trigger above the trigger threshold")
	}
	if got := timer.nextState(memorySample{available: 21 * mib, availableKnown: true}); got != pressureStateNormal {
		t.Fatalf("state=%v, want normal above resume", got)
	}
}
