//go:build darwin && cgo

package oomkiller

import (
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
)

func testNetworkExtensionTimerConfig() timerConfig {
	// Keep the limit far above real usage so the timer never triggers during tests.
	return timerConfig{
		memoryLimit:     uint64(1) << 50,
		safetyMargin:    defaultSafetyMargin,
		hasSafetyMargin: true,
		minInterval:     time.Hour,
		armedInterval:   time.Hour,
		maxInterval:     time.Hour,
		policyMode:      policyModeNetworkExtension,
	}
}

func TestStartNetworkExtensionModeStartsAdaptiveTimer(t *testing.T) {
	service := &Service{
		ctx:         t.Context(),
		logger:      log.NewNOPFactory().Logger(),
		timerConfig: testNetworkExtensionTimerConfig(),
	}
	err := service.Start(adapter.StartStateStart)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = service.Close()
	})
	if service.adaptiveTimer == nil {
		t.Fatal("adaptive timer was not created")
	}
	service.adaptiveTimer.access.Lock()
	started := service.adaptiveTimer.timer != nil
	service.adaptiveTimer.access.Unlock()
	if !started {
		t.Fatal("adaptive timer was not started in network extension mode")
	}
}

func TestNotifyPressureDoesNotRestartStoppedTimer(t *testing.T) {
	timer := newTestAdaptiveTimer(testNetworkExtensionTimerConfig())
	timer.notifyPressure()
	timer.access.Lock()
	started := timer.timer != nil
	timer.access.Unlock()
	if started {
		t.Fatal("notifyPressure started a timer that was never started")
	}

	timer.start()
	timer.access.Lock()
	started = timer.timer != nil
	timer.access.Unlock()
	if !started {
		t.Fatal("timer was not started")
	}
	timer.notifyPressure()
	timer.access.Lock()
	started = timer.timer != nil
	timer.access.Unlock()
	if !started {
		t.Fatal("notifyPressure cleared a running timer")
	}

	timer.stop()
	timer.notifyPressure()
	timer.access.Lock()
	started = timer.timer != nil
	timer.access.Unlock()
	if started {
		t.Fatal("notifyPressure restarted a stopped timer")
	}
}
