package utils

import (
	"path/filepath"
	"runtime"
	"strings"

	"github.com/Velocidex/ordereddict"
)

func Metadata() *ordereddict.Dict {
	res := ordereddict.NewDict()

	// Report the location of our caller - this is usually the Info()
	// function of the plugin definition.
	pc, _, _, ok := runtime.Caller(1)
	if ok {
		fn := runtime.FuncForPC(pc)
		file, line := fn.FileLine(pc)
		res.Set("Line", line).
			Set("File", strings.TrimPrefix(file, ProjectRoot)).
			Set("Fn", fn.Name())
	}
	return res
}

var (
	ProjectRoot = projectRoot()
)

func projectRoot() string {
	_, file, _, _ := runtime.Caller(0)
	res := filepath.Dir(filepath.Dir(file)) + string(filepath.Separator)
	res = strings.ReplaceAll(res, "\\", "/")
	return res
}
