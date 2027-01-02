package dashboardstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadFallsBackOnlyForDamagedStore(t *testing.T) {
	const backup = `{"version":6}`
	for _, test := range []struct {
		name    string
		primary string // Empty if missing.
		backup  string
		source  Source
		err     bool
	}{
		{name: "no files", source: SourceNone},
		{name: "intact", primary: `{"version":5}`, backup: backup, source: SourcePrimary},
		{name: "missing", backup: backup, source: SourceBackup},
		{name: "damaged", primary: `{"version":`, backup: backup, source: SourceBackup},
		{name: "damaged without backup", primary: `{"version":`, err: true},
		{name: "both damaged", primary: `{"version":`, backup: `{`, err: true},
		{name: "newer version", primary: `{"version":1000}`, backup: backup, err: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dataPath := filepath.Join(t.TempDir(), "dashboard.json")
			if test.primary != "" {
				require.NoError(t, os.WriteFile(dataPath, []byte(test.primary), 0o600))
			}
			if test.backup != "" {
				require.NoError(t, os.WriteFile(dataPath+BackupSuffix, []byte(test.backup), 0o600))
			}
			content, source, err := Load(context.Background(), dataPath, func(content []byte) (string, error) {
				return string(content), CheckVersion(content)
			})
			require.Equal(t, test.source, source)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			switch source {
			case SourcePrimary:
				require.Equal(t, test.primary, content)
			case SourceBackup:
				require.Equal(t, test.backup, content)
			}
		})
	}
}

func TestLoadReportsReadError(t *testing.T) {
	dataPath := filepath.Join(t.TempDir(), "dashboard.json")
	require.NoError(t, os.Mkdir(dataPath, 0o700))
	require.NoError(t, os.WriteFile(dataPath+BackupSuffix, []byte(`{"version":6}`), 0o600))
	_, source, err := Load(context.Background(), dataPath, func(content []byte) (string, error) {
		return string(content), CheckVersion(content)
	})
	require.Error(t, err)
	require.Equal(t, SourceNone, source)
}
