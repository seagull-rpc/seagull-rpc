package label

import "strings"

type Module struct {
	prefix string
	copies int
}

func New(prefix string, copies int) *Module { return &Module{prefix, copies} }
func (m *Module) Format(value string) string {
	return m.prefix + strings.Repeat(value, m.copies)
}
