package bufio

import (
	"bytes"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestSplicePartialWriteCounters(t *testing.T) {
	t.Parallel()
	var connections [4]*net.UnixConn
	for i := range 2 {
		socketPair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		require.NoError(t, err)
		for j, descriptor := range socketPair {
			file := os.NewFile(uintptr(descriptor), "splice-test")
			conn, connErr := net.FileConn(file)
			file.Close()
			require.NoError(t, connErr)
			t.Cleanup(func() { conn.Close() })
			connErr = conn.SetDeadline(time.Now().Add(5 * time.Second))
			require.NoError(t, connErr)
			connections[i*2+j] = conn.(*net.UnixConn)
		}
	}
	input, source := connections[0], connections[1]
	destination, output := connections[2], connections[3]
	payload := bytes.Repeat([]byte{0x42}, 128*1024)
	err := input.SetWriteBuffer(len(payload) * 2)
	require.NoError(t, err)
	_, err = input.Write(payload)
	require.NoError(t, err)
	err = input.CloseWrite()
	require.NoError(t, err)
	err = destination.SetWriteBuffer(1024)
	require.NoError(t, err)
	sourceRaw, err := source.SyscallConn()
	require.NoError(t, err)
	destinationRaw, err := destination.SyscallConn()
	require.NoError(t, err)
	err = destination.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	require.NoError(t, err)
	var readBytes, writeBytes int64
	handled, n, err := splice(sourceRaw, nil, destinationRaw, nil, []N.CountFunc{
		func(n int64) { readBytes += n },
	}, []N.CountFunc{
		func(n int64) { writeBytes += n },
	})
	require.True(t, handled)
	require.Error(t, err)
	err = destination.CloseWrite()
	require.NoError(t, err)
	received, err := io.ReadAll(output)
	require.NoError(t, err)
	remaining, err := io.ReadAll(source)
	require.NoError(t, err)
	consumed := len(payload) - len(remaining)
	require.NotEmpty(t, received)
	require.Greater(t, consumed, len(received))
	require.Equal(t, payload[:len(received)], received)
	require.Equal(t, int64(consumed), readBytes)
	require.Equal(t, int64(len(received)), writeBytes)
	require.Equal(t, int64(len(received)), n)
}

func unixStreamPair(t *testing.T) (*net.UnixConn, *net.UnixConn) {
	socketPair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	var pair [2]*net.UnixConn
	for i, descriptor := range socketPair {
		file := os.NewFile(uintptr(descriptor), "splice-test")
		conn, err := net.FileConn(file)
		file.Close()
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		pair[i] = conn.(*net.UnixConn)
	}
	return pair[0], pair[1]
}

func TestSpliceKeepsNoPipeWhileWaiting(t *testing.T) {
	const connections = 64
	countPipes := func() (pipes int) {
		entries, err := os.ReadDir("/proc/self/fd")
		require.NoError(t, err)
		for _, entry := range entries {
			target, _ := os.Readlink("/proc/self/fd/" + entry.Name())
			if strings.HasPrefix(target, "pipe:") {
				pipes++
			}
		}
		return
	}
	before := countPipes()
	type relay struct{ input, output *net.UnixConn }
	var relays []relay
	results := make(chan error, connections)
	for range connections {
		input, source := unixStreamPair(t)
		destination, output := unixStreamPair(t)
		sourceRaw, err := source.SyscallConn()
		require.NoError(t, err)
		destinationRaw, err := destination.SyscallConn()
		require.NoError(t, err)
		relays = append(relays, relay{input, output})
		go func() {
			_, _, err := splice(sourceRaw, nil, destinationRaw, nil, nil, nil)
			destination.CloseWrite()
			results <- err
		}()
	}
	for round := range 3 {
		for index, relay := range relays {
			message := []byte{byte(round), byte(index)}
			_, err := relay.input.Write(message)
			require.NoError(t, err)
			received := make([]byte, len(message))
			_, err = io.ReadFull(relay.output, received)
			require.NoError(t, err)
			require.Equal(t, message, received)
		}
	}
	runtime.GC()
	runtime.GC()
	require.Eventually(t, func() bool {
		return countPipes()-before < connections
	}, 5*time.Second, 10*time.Millisecond, "every waiting relay holds a pipe")
	for _, relay := range relays {
		require.NoError(t, relay.input.CloseWrite())
		require.NoError(t, <-results)
		rest, err := io.ReadAll(relay.output)
		require.NoError(t, err)
		require.Empty(t, rest)
	}
}

func TestSplicePipeWithDataIsNotReused(t *testing.T) {
	pipe, err := getSplicePipe()
	require.NoError(t, err)
	_, err = unix.Write(pipe.writer, []byte("left over"))
	require.NoError(t, err)
	pipe.buffered = 9
	putSplicePipe(pipe)
	putSplicePipe(nil)
	for range 8 {
		next, err := getSplicePipe()
		require.NoError(t, err)
		require.NotSame(t, pipe, next)
		_, err = unix.Read(next.reader, make([]byte, 1))
		require.ErrorIs(t, err, unix.EAGAIN)
		defer putSplicePipe(next)
	}
}
