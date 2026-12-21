package control

import (
	"net"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInterfaceAddressTableMatchesNet(t *testing.T) {
	t.Parallel()
	addresses, err := interfaceAddressTable()
	require.NoError(t, err)
	netInterfaces, err := net.Interfaces()
	require.NoError(t, err)
	require.NotEmpty(t, netInterfaces)
	for _, netInterface := range netInterfaces {
		expected, err := InterfaceFromNet(netInterface)
		require.NoError(t, err)
		require.True(t, slices.Equal(expected.Addresses, addresses[netInterface.Index]),
			"%s: %v, want %v", netInterface.Name, addresses[netInterface.Index], expected.Addresses)
	}
}

func BenchmarkDefaultInterfaceFinderUpdate(b *testing.B) {
	finder := NewDefaultInterfaceFinder()
	b.ReportAllocs()
	for b.Loop() {
		if err := finder.Update(); err != nil {
			b.Fatal(err)
		}
	}
}
