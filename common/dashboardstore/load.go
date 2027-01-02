package dashboardstore

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"os"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service/filemanager"
)

// BackupSuffix is appended to the data path to locate the previous store.
const BackupSuffix = ".bak"

// ErrUnsupportedVersion reports an intact store written by another version.
var ErrUnsupportedVersion = E.New("unsupported dashboard data version")

// Source tells which file a store was loaded from.
type Source uint8

const (
	SourceNone Source = iota
	SourcePrimary
	SourceBackup
)

// CheckVersion rejects stores written by an incompatible version.
func CheckVersion(content []byte) error {
	var header struct {
		Version int `json:"version"`
	}
	if err := stdjson.Unmarshal(content, &header); err != nil {
		return E.Cause(err, "decode dashboard data")
	}
	if header.Version < 1 || header.Version > StoreVersion {
		return E.Extend(ErrUnsupportedVersion, header.Version)
	}
	return nil
}

// Load decodes the store, falling back to the backup only if the primary file is
// missing or damaged. A file that cannot be read, or that belongs to a newer
// version, is reported instead: continuing with the backup would silently revert
// the data and eventually overwrite the intact file.
func Load[T any](ctx context.Context, dataPath string, decode func(content []byte) (T, error)) (T, Source, error) {
	var empty T
	content, err := filemanager.ReadFile(ctx, dataPath)
	var primaryErr error
	switch {
	case err == nil:
		var stored T
		stored, err = decode(content)
		if err == nil {
			return stored, SourcePrimary, nil
		}
		primaryErr = E.Cause(err, "load dashboard data at ", dataPath)
		if errors.Is(err, ErrUnsupportedVersion) {
			return empty, SourceNone, primaryErr
		}
	case !errors.Is(err, os.ErrNotExist):
		return empty, SourceNone, E.Cause(err, "read dashboard data at ", dataPath)
	}
	backupPath := dataPath + BackupSuffix
	content, err = filemanager.ReadFile(ctx, backupPath)
	if errors.Is(err, os.ErrNotExist) {
		return empty, SourceNone, primaryErr
	}
	if err != nil {
		return empty, SourceNone, errors.Join(primaryErr, E.Cause(err, "read dashboard data at ", backupPath))
	}
	stored, err := decode(content)
	if err != nil {
		return empty, SourceNone, errors.Join(primaryErr, E.Cause(err, "load dashboard data at ", backupPath))
	}
	return stored, SourceBackup, nil
}
