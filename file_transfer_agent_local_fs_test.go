package gosnowflake

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

type localFsStageDirs struct {
	source   string
	stage    string
	download string
}

func newLocalFsStageDirs(t *testing.T) localFsStageDirs {
	t.Helper()
	dirs := localFsStageDirs{
		source:   t.TempDir(),
		stage:    t.TempDir(),
		download: t.TempDir(),
	}
	assertNilF(t, os.WriteFile(filepath.Join(dirs.source, "data.csv"), []byte("1,2,3\n"), readWriteFileMode))
	assertNilF(t, os.WriteFile(filepath.Join(dirs.stage, "staged.csv"), []byte("4,5,6\n"), readWriteFileMode))
	return dirs
}

func newLocalFsStageAgent(command commandType, locationType string, dirs localFsStageDirs) *snowflakeFileTransferAgent {
	data := &execResponseData{
		Command:           string(command),
		SourceCompression: "none",
		Overwrite:         true,
		StageInfo: execResponseStageInfo{
			LocationType: locationType,
			Location:     dirs.stage,
		},
	}
	if command == uploadCommand {
		data.SrcLocations = []string{filepath.Join(dirs.source, "data.csv")}
	} else {
		data.SrcLocations = []string{"staged.csv"}
		data.LocalLocation = dirs.download
	}
	return &snowflakeFileTransferAgent{
		ctx:     context.Background(),
		sc:      &snowflakeConn{cfg: &Config{}},
		data:    data,
		options: &SnowflakeFileTransferOptions{},
	}
}

func assertLocalFsStageRejected(t *testing.T, err error) {
	t.Helper()
	assertNotNilF(t, err, "LOCAL_FS stage should be rejected")
	var se *SnowflakeError
	assertErrorsAsF(t, err, &se)
	assertEqualE(t, se.Number, ErrInvalidStageFs)
	assertStringContainsE(t, se.Error(), enableLocalFsStageEnv)
}

func assertDirEntries(t *testing.T, dir string, expected ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	assertNilF(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	assertDeepEqualE(t, names, append([]string{}, expected...))
}

func TestLocalFsStageRejectedWhenNotEnabled(t *testing.T) {
	for _, value := range []string{"", "false", "1", "yes", "on"} {
		for _, command := range []commandType{uploadCommand, downloadCommand} {
			t.Run(string(command)+"/"+value, func(t *testing.T) {
				t.Setenv(enableLocalFsStageEnv, value)
				dirs := newLocalFsStageDirs(t)

				err := newLocalFsStageAgent(command, "LOCAL_FS", dirs).execute()

				assertLocalFsStageRejected(t, err)
				assertDirEntries(t, dirs.stage, "staged.csv")
				assertDirEntries(t, dirs.download)
			})
		}
	}
}

func TestLocalFsStageRejectedWhenEnvUnset(t *testing.T) {
	t.Setenv(enableLocalFsStageEnv, "")
	assertNilF(t, os.Unsetenv(enableLocalFsStageEnv))
	dirs := newLocalFsStageDirs(t)

	err := newLocalFsStageAgent(uploadCommand, "LOCAL_FS", dirs).execute()

	assertLocalFsStageRejected(t, err)
	assertDirEntries(t, dirs.stage, "staged.csv")
}

func TestLowercaseLocalFsStageRejectedWhenNotEnabled(t *testing.T) {
	t.Setenv(enableLocalFsStageEnv, "")
	dirs := newLocalFsStageDirs(t)

	err := newLocalFsStageAgent(uploadCommand, "local_fs", dirs).execute()

	assertLocalFsStageRejected(t, err)
	assertDirEntries(t, dirs.stage, "staged.csv")
}

func TestLocalFsStageUploadAllowedWhenEnabled(t *testing.T) {
	for _, value := range []string{"true", "TRUE"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(enableLocalFsStageEnv, value)
			dirs := newLocalFsStageDirs(t)

			err := newLocalFsStageAgent(uploadCommand, "LOCAL_FS", dirs).execute()

			assertNilF(t, err)
			assertDirEntries(t, dirs.stage, "data.csv", "staged.csv")
		})
	}
}

func TestLocalFsStageDownloadAllowedWhenEnabled(t *testing.T) {
	t.Setenv(enableLocalFsStageEnv, "true")
	dirs := newLocalFsStageDirs(t)

	err := newLocalFsStageAgent(downloadCommand, "LOCAL_FS", dirs).execute()

	assertNilF(t, err)
	assertDirEntries(t, dirs.download, "staged.csv")
}
