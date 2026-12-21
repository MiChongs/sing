//go:build linux || netbsd

package bufio

import (
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func allocatedReadBuffers(waiter *syscallPacketBatchReadWaiter) int {
	var count int
	for _, buffer := range waiter.buffers {
		if buffer != nil {
			count++
		}
	}
	return count
}

func TestPacketBatchReadWindowFollowsTraffic(t *testing.T) {
	t.Parallel()
	inputConn, outputConn, _ := UDPPipe(t)
	defer inputConn.Close()
	defer outputConn.Close()
	require.NoError(t, inputConn.SetDeadline(time.Now().Add(5*time.Second)))
	reader, created := CreatePacketBatchReadWaiter(NewPacketConn(inputConn))
	if !created {
		t.Skip("packet batch syscall backend is not available on this platform")
	}
	waiter := reader.(*syscallPacketBatchReadWaiter)
	reader.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: DefaultPacketReadBatchSize})
	read := func() int {
		t.Helper()
		buffers, _, err := reader.WaitReadPackets()
		require.NoError(t, err)
		buf.ReleaseMulti(buffers)
		return len(buffers)
	}

	// A single datagram allocates the initial window, not the whole batch.
	_, err := outputConn.WriteTo([]byte("a"), inputConn.LocalAddr())
	require.NoError(t, err)
	require.Equal(t, 1, read())
	require.Equal(t, initialPacketReadBatchWindow, waiter.window)
	require.LessOrEqual(t, allocatedReadBuffers(waiter), initialPacketReadBatchWindow)

	// A backlog grows the window to the batch size.
	const backlog = 3 * DefaultPacketReadBatchSize
	for range backlog {
		_, err = outputConn.WriteTo([]byte("b"), inputConn.LocalAddr())
		require.NoError(t, err)
	}
	var received, largest int
	for received < backlog {
		n := read()
		received += n
		largest = max(largest, n)
	}
	require.Equal(t, DefaultPacketReadBatchSize, largest)

	// Sparse traffic shrinks it back and frees the buffers beyond it.
	for range 8 {
		_, err = outputConn.WriteTo([]byte("c"), inputConn.LocalAddr())
		require.NoError(t, err)
		require.Equal(t, 1, read())
	}
	require.Equal(t, initialPacketReadBatchWindow, waiter.window)
	require.LessOrEqual(t, allocatedReadBuffers(waiter), initialPacketReadBatchWindow)
}
