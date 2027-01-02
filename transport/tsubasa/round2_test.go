package tsubasa

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestSenderStripeStartsWithSentPacket(t *testing.T) {
	var s sender
	s.initServer(serverMaxSendWindow)
	now := time.Now()
	full := func([]byte) error { return errSendWindow }
	if err := s.queue(streamFrame{kind: frameData, data: []byte("a")}, true, 1200, now, full); !errors.Is(err, errSendWindow) {
		t.Fatal(err)
	}
	var out sentFrames
	now = now.Add(stripeWait)
	if ok, err := s.tick(now, out.emit); !ok || err != nil || len(out) != 0 {
		t.Fatalf("repaired an empty stripe: ok=%v err=%v sent=%d", ok, err, len(out))
	}
	if err := s.queue(streamFrame{kind: frameData, data: []byte("b")}, true, 1200, now, out.emit); err != nil {
		t.Fatal(err)
	}
}

func TestSenderFullQueueIsNotFatal(t *testing.T) {
	var s sender
	s.initServer(serverMaxSendWindow)
	now := time.Now()
	var out sentFrames
	for i := range 3 {
		if err := s.queue(streamFrame{kind: frameData, offset: uint64(i), data: []byte{byte(i)}}, true, 1200, now, out.emit); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(stripeWait)
	sent := 0
	// The first repair still fits, the second does not.
	if ok, err := s.tick(now, func(own []byte) error {
		if sent++; sent > 1 {
			return errSendWindow
		}
		return out.emit(own)
	}); !ok || err != nil {
		t.Fatalf("a full queue ended the session: ok=%v err=%v", ok, err)
	}
	if s.first != 0 || len(s.sources) != 0 {
		t.Fatal("kept a stripe whose description no longer matches")
	}
}

func TestSenderProbeIsRetriedAfterFullQueue(t *testing.T) {
	var s sender
	s.initServer(serverMaxSendWindow)
	now := time.Now()
	if err := s.probe(now, func([]byte) error { return errSendWindow }, s.next); !errors.Is(err, errSendWindow) {
		t.Fatal(err)
	}
	if s.probeAck == s.acked || !s.probeAt.IsZero() {
		t.Fatal("recorded a probe that was not sent")
	}
}

func TestFirstConnectionLimitMayBeLower(t *testing.T) {
	c, _ := testStream(t)
	c.deliver(streamFrame{kind: frameLimit, value: 1000})
	if c.connMax != 1000 {
		t.Fatal("ignored the first limit: ", c.connMax)
	}
	c.deliver(streamFrame{kind: frameLimit, value: 500})
	if c.connMax != 1000 {
		t.Fatal("an old limit replaced a newer one: ", c.connMax)
	}
}

func TestEvictedStreamGivesNoCredit(t *testing.T) {
	c, s := testStream(t)
	c.retired = make(map[uint64]retiredStream)
	for i := range uint64(2 * maxStreams) {
		c.retired[1000+2*i] = retiredStream{limit: streamWindow}
	}
	consumed := c.consumed
	s.Close()
	if c.consumed != consumed {
		t.Fatal("credited bytes that never arrived: ", c.consumed-consumed)
	}
	if _, loaded := c.retired[1000]; loaded || len(c.retired) != 2*maxStreams {
		t.Fatal("did not evict the oldest stream")
	}
}

func TestQuicForgedInitialDoesNotReplaceServerHello(t *testing.T) {
	q, err := startQuicLookHandshake(derivePSK("forged-initial-test"), "example.org", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	build := func(pn uint64, crypto []byte) []byte {
		packet, buildErr := buildQuicInitialPacket(q.server, q.dcid, nil, nil, pn, 0, crypto)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		return packet
	}
	hello := []byte("real server hello")
	// An empty frame and a packet number far ahead, both from someone who only
	// saw the connection ID.
	q.receiveDatagram(build(200, nil))
	q.receiveDatagram(build(0, hello))
	q.consumeInitials()
	if !bytes.Equal(q.crypto[0], hello) {
		t.Fatalf("a forged packet blocked the handshake: %q", q.crypto[0])
	}
}
