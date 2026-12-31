package version

import (
	"encoding/json"
	"runtime"
	"testing"
)

func TestGetReportsBuildAndPlatform(t *testing.T) {
	info := Get()
	if info.GitVersion != gitVersion || info.String() != gitVersion || info.GitCommit != gitCommit || info.BuildDate != buildDate {
		t.Errorf("build information = %+v", info)
	}
	if info.GoVersion != runtime.Version() || info.Compiler != runtime.Compiler || info.Platform != runtime.GOOS+"/"+runtime.GOARCH {
		t.Errorf("platform information = %+v", info)
	}
	data, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]string
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"major", "minor", "gitVersion", "gitCommit", "gitTreeState", "buildDate", "goVersion", "compiler", "platform"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("JSON key %s is missing", key)
		}
	}
}
