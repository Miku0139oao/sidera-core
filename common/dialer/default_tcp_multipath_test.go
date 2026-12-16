package dialer

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
)

func TestTCPMultiPathAppliesToAllAddressFamilies(t *testing.T) {
	t.Parallel()
	defaultDialer, err := NewDefault(context.Background(), option.DialerOptions{TCPMultiPath: true})
	require.NoError(t, err)
	require.True(t, defaultDialer.dialer4.MultipathTCP())
	require.True(t, defaultDialer.dialer6.MultipathTCP())
}

func TestTCPMultiPathDisabledByDefault(t *testing.T) {
	t.Parallel()
	defaultDialer, err := NewDefault(context.Background(), option.DialerOptions{})
	require.NoError(t, err)
	require.False(t, defaultDialer.dialer4.MultipathTCP())
	require.False(t, defaultDialer.dialer6.MultipathTCP())
}
