package tsubasa

import (
	"bytes"
	"errors"
	"testing"
)

func TestPathJoinRequiresRequestedSession(t *testing.T) {
	yes, no := byte(1), byte(0)
	for _, test := range []struct {
		name     string
		join     *pathJoin
		answered *byte
		id       uint32
		rejected bool
	}{
		{name: "new session", id: 7},
		{name: "same session", join: &pathJoin{session: 7}, id: 7},
		{name: "confirmed", join: &pathJoin{session: 7}, answered: &yes, id: 8},
		{name: "other session", join: &pathJoin{session: 7}, id: 8, rejected: true},
		{name: "unknown session", join: &pathJoin{session: 7}, answered: &no, id: 7, rejected: true},
	} {
		h := &hybridInitiator{join: test.join, answered: test.answered}
		if err := h.checkJoin(&sessionKeys{id: test.id}); errors.Is(err, errJoinRejected) != test.rejected {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

func TestQuicForgedHelloIsNotPreferred(t *testing.T) {
	q := &quicLookHandshake{crypto: map[uint64][]byte{}, lateCrypto: map[uint64][]byte{}}
	q.crypto[0], q.lateCrypto[0] = []byte("forged"), []byte("real")
	if !bytes.Equal(joinCryptoStream(q.lateCrypto), []byte("real")) {
		t.Fatal("lost the later data")
	}
}
