package transport

import (
	"bytes"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type discardConn struct{}

func (c *discardConn) Read([]byte) (int, error)          { return 0, net.ErrClosed }
func (c *discardConn) Write(payload []byte) (int, error) { return len(payload), nil }
func (c *discardConn) Close() error                      { return nil }
func (c *discardConn) LocalAddr() net.Addr               { return &net.UDPAddr{} }
func (c *discardConn) RemoteAddr() net.Addr              { return &net.UDPAddr{} }
func (c *discardConn) SetDeadline(time.Time) error       { return nil }
func (c *discardConn) SetReadDeadline(time.Time) error   { return nil }
func (c *discardConn) SetWriteDeadline(time.Time) error  { return nil }

func newSharedEDNS0Message() *mDNS.Msg {
	message := new(mDNS.Msg)
	message.SetQuestion("copy.example.", mDNS.TypeA)
	message.Answer = append(message.Answer, &mDNS.A{
		Hdr: mDNS.RR_Header{Name: "copy.example.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 300},
		A:   net.IPv4(192, 0, 2, 1),
	})
	message.SetEdns0(1232, true)
	message.IsEdns0().SetExtendedRcode(1 << 4)
	return message
}

func TestConcurrentRequestPackingDoesNotMutateSharedMessage(t *testing.T) {
	t.Parallel()
	shared := newSharedEDNS0Message()
	snapshot := shared.Copy()
	originalTTL := shared.IsEdns0().Hdr.Ttl

	transport := &UDPTransport{}
	conn := &discardConn{}
	var group sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			for iteration := 0; iteration < 16; iteration++ {
				queryId := uint16(worker<<8 | iteration)
				err := transport.writeQuery(conn, shared, queryId)
				if err != nil {
					t.Errorf("writeQuery failed: %v", err)
					return
				}
				err = WriteMessage(conn, queryId, shared)
				if err != nil {
					t.Errorf("WriteMessage failed: %v", err)
					return
				}
			}
		}(worker)
	}
	group.Wait()

	require.True(t, reflect.DeepEqual(shared.Copy(), snapshot.Copy()), "shared message must not be mutated by request packing")
	require.Equal(t, originalTTL, shared.IsEdns0().Hdr.Ttl)
	require.Equal(t, snapshot.Rcode, shared.Rcode)
	require.Len(t, shared.Answer, 1)
	require.True(t, reflect.DeepEqual(shared.Answer, snapshot.Answer))
	var buffer bytes.Buffer
	require.NoError(t, WriteMessage(&buffer, 1, shared))
}
