package workers

import (
	"cmp"
	"os"
	"strings"

	"github.com/google/uuid"
)

// NewGatewayID returns the name this process has as a gateway: name, or the hostname when it is
// empty, with a random end. The end is new in every process, so what a gateway left in the database
// never names the one that replaced it, and two gateways given one name never take each other's tasks.
func NewGatewayID(name string) string {
	if name == "" {
		name, _ = os.Hostname()
	}
	random := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	return cmp.Or(name, "gateway") + "-" + random
}
