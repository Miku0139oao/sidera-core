package clashapi

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

type zipTestEntry struct {
	name    string
	content string
}

func buildTestZIP(t *testing.T, entries ...zipTestEntry) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for _, entry := range entries {
		fileWriter, err := writer.Create(entry.name)
		if err != nil {
			t.Fatal(err)
		}
		if entry.content != "" {
			_, err = fileWriter.Write([]byte(entry.content))
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	err := writer.Close()
	if err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func openTestZIP(t *testing.T, entries ...zipTestEntry) []*zip.File {
	t.Helper()
	archive := buildTestZIP(t, entries...)
	reader, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatal(err)
	}
	return reader.File
}

func assertNoFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); err == nil {
		t.Fatalf("unexpected file created outside output: %s", path)
	}
}

func TestDownloadZIPRejectsEscapingEntries(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		entries []zipTestEntry
	}{
		{
			name:    "double-parent",
			entries: []zipTestEntry{{name: "../../escape.txt", content: "escaped"}},
		},
		{
			name:    "top-then-double-parent",
			entries: []zipTestEntry{{name: "top/../../escape.txt", content: "escaped"}},
		},
		{
			name:    "mixed-directories",
			entries: []zipTestEntry{{name: "a/ok.txt", content: "ok"}, {name: "../escape.txt", content: "escaped"}},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			root := t.TempDir()
			output := filepath.Join(root, "a", "b", "ui")
			server := &Server{ctx: context.Background()}
			err := server.downloadZIP(bytes.NewReader(buildTestZIP(t, testCase.entries...)), output)
			if err == nil {
				t.Fatal("expected error for escaping archive entry")
			}
			assertNoFile(t, filepath.Join(root, "escape.txt"))
			assertNoFile(t, filepath.Join(root, "a", "escape.txt"))
			assertNoFile(t, filepath.Join(root, "a", "b", "escape.txt"))
		})
	}
}

func TestDownloadZIPWritesLocalEntries(t *testing.T) {
	t.Run("root-level-file", func(t *testing.T) {
		output := t.TempDir()
		server := &Server{ctx: context.Background()}
		err := server.downloadZIP(bytes.NewReader(buildTestZIP(t, zipTestEntry{name: "index.html", content: "hello"})), output)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(filepath.Join(output, "index.html"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "hello" {
			t.Fatalf("content=%q", content)
		}
	})
	t.Run("single-entry-parent-prefix", func(t *testing.T) {
		output := t.TempDir()
		server := &Server{ctx: context.Background()}
		err := server.downloadZIP(bytes.NewReader(buildTestZIP(t, zipTestEntry{name: "../escape.txt", content: "escaped"})), output)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(filepath.Join(output, "escape.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "escaped" {
			t.Fatalf("content=%q", content)
		}
	})
	t.Run("rooted-entry", func(t *testing.T) {
		output := t.TempDir()
		server := &Server{ctx: context.Background()}
		err := server.downloadZIP(bytes.NewReader(buildTestZIP(t, zipTestEntry{name: "/abs.txt", content: "abs"})), output)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(filepath.Join(output, "abs.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "abs" {
			t.Fatalf("content=%q", content)
		}
	})
	t.Run("windows-volume-entry", func(t *testing.T) {
		output := t.TempDir()
		server := &Server{ctx: context.Background()}
		err := server.downloadZIP(bytes.NewReader(buildTestZIP(t, zipTestEntry{name: `C:\evil.txt`, content: "evil"})), output)
		if runtime.GOOS == "windows" {
			if err == nil {
				t.Fatal("expected error for volume-qualified entry on Windows")
			}
			if _, statErr := os.Stat(`C:\evil.txt`); statErr == nil {
				t.Fatal("volume-qualified entry escaped output")
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestZipIsInSingleDirectory(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		entries []zipTestEntry
		want    bool
	}{
		{
			name:    "root-level-file",
			entries: []zipTestEntry{{name: "index.html"}},
			want:    false,
		},
		{
			name:    "empty",
			entries: nil,
			want:    false,
		},
		{
			name:    "only-directories",
			entries: []zipTestEntry{{name: "top/"}, {name: "top/sub/"}},
			want:    false,
		},
		{
			name:    "single-directory",
			entries: []zipTestEntry{{name: "top/a.txt"}, {name: "top/b.txt"}},
			want:    true,
		},
		{
			name:    "multiple-directories",
			entries: []zipTestEntry{{name: "a/x"}, {name: "b/y"}},
			want:    false,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got := zipIsInSingleDirectory(openTestZIP(t, testCase.entries...))
			if got != testCase.want {
				t.Fatalf("got %v, want %v", got, testCase.want)
			}
		})
	}
}
