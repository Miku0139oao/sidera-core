package rule

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/Miku0139oao/sidera-core/common/srs"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
)

func TestBinaryRuleSetLimitsAcceptLargeDomainList(t *testing.T) {
	domains := make([]string, 600_000)
	for i := range domains {
		// Spread the digits so that the names share few labels.
		domains[i] = strconv.FormatUint(uint64(i)*0x9E3779B97F4A7C15, 36) + ".example" + strconv.Itoa(i%7) + ".com"
	}
	var content bytes.Buffer
	require.NoError(t, srs.Write(&content, option.PlainRuleSet{Rules: []option.HeadlessRule{{
		Type:           C.RuleTypeDefault,
		DefaultOptions: option.DefaultHeadlessRule{DomainSuffix: domains},
	}}}, C.RuleSetVersionCurrent))
	require.NoError(t, validateBinaryRuleSetLimits(content.Bytes()))
}

func TestBinaryRuleSetLimitsRejectOversizedDomainMatcher(t *testing.T) {
	var payload []byte
	payload = binary.AppendUvarint(payload, 1)     // rules
	payload = append(payload, 0, 2, 0)             // default rule, domain item, matcher version
	payload = binary.AppendUvarint(payload, 1<<60) // leaves
	var content bytes.Buffer
	content.WriteString("SRS")
	content.WriteByte(C.RuleSetVersionCurrent)
	writer := zlib.NewWriter(&content)
	_, err := writer.Write(payload)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	require.ErrorContains(t, validateBinaryRuleSetLimits(content.Bytes()), "exceeds limit")
}
