package group

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"

	"github.com/stretchr/testify/require"
)

func TestNewSelectorRejectsDuplicateTags(t *testing.T) {
	selector, err := NewSelector(context.Background(), nil, logger.NOP(), "select", option.SelectorOutboundOptions{
		Outbounds: []string{"a", "a"},
	})
	require.Nil(t, selector)
	require.ErrorContains(t, err, "duplicate tag: a")
	selector, err = NewSelector(context.Background(), nil, logger.NOP(), "select", option.SelectorOutboundOptions{
		Outbounds: []string{"a", "b"},
	})
	require.NoError(t, err)
	require.NotNil(t, selector)
}

func TestNewURLTestRejectsDuplicateTags(t *testing.T) {
	urlTest, err := NewURLTest(context.Background(), nil, logger.NOP(), "urltest", option.URLTestOutboundOptions{
		Outbounds: []string{"a", "a"},
	})
	require.Nil(t, urlTest)
	require.ErrorContains(t, err, "duplicate tag: a")
	urlTest, err = NewURLTest(context.Background(), nil, logger.NOP(), "urltest", option.URLTestOutboundOptions{
		Outbounds: []string{"a", "b"},
	})
	require.NoError(t, err)
	require.NotNil(t, urlTest)
}
