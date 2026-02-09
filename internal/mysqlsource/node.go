package mysqlsource

import (
	"fmt"
	"strings"
)

type Node struct {
	Name    string
	Address string
	Port    int
}

func (n Node) Key() string {
	return fmt.Sprintf("%s|%s|%d", strings.TrimSpace(n.Name), strings.TrimSpace(n.Address), n.Port)
}
