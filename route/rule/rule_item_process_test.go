package rule

import (
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"

	"github.com/stretchr/testify/require"
)

func TestProcessItemsMatchEverySharedSocketPath(t *testing.T) {
	processInfo := &adapter.ConnectionOwner{
		ProcessPath:  "/usr/bin/helper",
		ProcessPaths: []string{"/usr/bin/helper", "/usr/bin/owner"},
	}
	metadata := &adapter.InboundContext{ProcessInfo: processInfo}

	pathItem := NewProcessPathItem([]string{"/usr/bin/owner"})
	require.True(t, pathItem.Match(metadata))

	nameItem := NewProcessItem([]string{"owner"})
	require.True(t, nameItem.Match(metadata))

	regexItem, err := NewProcessPathRegexItem([]string{`^/usr/bin/own`})
	require.NoError(t, err)
	require.True(t, regexItem.Match(metadata))

	require.False(t, pathItem.Match(&adapter.InboundContext{}))
	require.False(t, nameItem.Match(&adapter.InboundContext{}))
	require.False(t, regexItem.Match(&adapter.InboundContext{}))
}

func TestProcessItemsFallBackToSingularPath(t *testing.T) {
	metadata := &adapter.InboundContext{ProcessInfo: &adapter.ConnectionOwner{
		ProcessPath: "/usr/bin/legacy",
	}}

	require.True(t, NewProcessPathItem([]string{"/usr/bin/legacy"}).Match(metadata))
	require.True(t, NewProcessItem([]string{"legacy"}).Match(metadata))
	regexItem, err := NewProcessPathRegexItem([]string{`legacy$`})
	require.NoError(t, err)
	require.True(t, regexItem.Match(metadata))
}
