package srs

import (
	"bufio"
	"io"
	"testing"

	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"

	"github.com/stretchr/testify/require"
)

func TestWriteRuleUnknownType(t *testing.T) {
	t.Parallel()
	writer := bufio.NewWriter(io.Discard)
	err := writeRule(writer, option.HeadlessRule{Type: "unknown"}, C.RuleSetVersionCurrent)
	require.ErrorContains(t, err, "unknown rule type: unknown")
}

func TestWriteLogicalRuleUnknownMode(t *testing.T) {
	t.Parallel()
	writer := bufio.NewWriter(io.Discard)
	err := writeLogicalRule(writer, option.LogicalHeadlessRule{Mode: "xor"}, C.RuleSetVersionCurrent)
	require.ErrorContains(t, err, "unknown logical mode: xor")
}

func TestWriteRuleValidation(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		rule      option.HeadlessRule
		wantError string
	}{
		{
			name: "empty_domain",
			rule: option.HeadlessRule{
				Type: C.RuleTypeDefault,
				DefaultOptions: option.DefaultHeadlessRule{
					Domain: badoption.Listable[string]{"example.com", ""},
				},
			},
			wantError: "domain: empty item is not allowed",
		},
		{
			name: "empty_domain_suffix",
			rule: option.HeadlessRule{
				Type: C.RuleTypeDefault,
				DefaultOptions: option.DefaultHeadlessRule{
					DomainSuffix: badoption.Listable[string]{""},
				},
			},
			wantError: "domain_suffix: empty item is not allowed",
		},
		{
			name: "nested_logical_empty_domain_suffix",
			rule: option.HeadlessRule{
				Type: C.RuleTypeLogical,
				LogicalOptions: option.LogicalHeadlessRule{
					Mode: C.LogicalTypeAnd,
					Rules: []option.HeadlessRule{{
						Type: C.RuleTypeDefault,
						DefaultOptions: option.DefaultHeadlessRule{
							DomainSuffix: badoption.Listable[string]{"example.com", ""},
						},
					}},
				},
			},
			wantError: "domain_suffix: empty item is not allowed",
		},
		{
			name: "valid_domain",
			rule: option.HeadlessRule{
				Type: C.RuleTypeDefault,
				DefaultOptions: option.DefaultHeadlessRule{
					Domain:       badoption.Listable[string]{"example.com"},
					DomainSuffix: badoption.Listable[string]{"example.org"},
				},
			},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			ruleSet := option.PlainRuleSet{Rules: []option.HeadlessRule{testCase.rule}}
			err := Write(io.Discard, ruleSet, C.RuleSetVersionCurrent)
			if testCase.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testCase.wantError)
			}
		})
	}
}
