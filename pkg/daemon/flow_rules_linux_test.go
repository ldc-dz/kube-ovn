package daemon

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildUnderlaySubnetSvcLocalFlow(t *testing.T) {
	t.Parallel()

	flow, err := buildUnderlaySubnetSvcLocalFlow(
		"10.104.97.208", 80, "TCP", "00:00:00:01:00:01",
		2, 5,
	)
	require.NoError(t, err)
	require.Equal(t,
		"cookie=0x1000,priority=10000,in_port=2,tcp,nw_dst=10.104.97.208,tp_dst=80 actions=mod_dl_dst:00:00:00:01:00:01,output:5",
		flow,
	)
}
