package types

import (
	"fmt"
	"io"
)

type Logger interface {
	Printf(scope Scope, fmt string, args ...interface{})
}

type WriteLogger struct {
	io.Writer
	Prefix string
}

func (self WriteLogger) Printf(scope Scope, format string, args ...interface{}) {
	msg := fmt.Sprintf(self.Prefix+format, args...)
	_, _ = self.Writer.Write([]byte(msg))
}
