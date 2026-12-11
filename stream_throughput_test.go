package lksdk

import (
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestStreamBytesThroughput sends one byte stream between two participants
// and logs MiB/s. It needs a running livekit-server.
func TestStreamBytesThroughput(t *testing.T) {
	if apiKey == "" || apiSecret == "" {
		t.Skip("no LIVEKIT_KEYS; requires a running livekit-server")
	}

	const size = 32 << 20
	roomName := fmt.Sprintf("throughput-%d", time.Now().UnixNano())
	payload := make([]byte, size)
	_, err := rand.Read(payload)
	require.NoError(t, err)

	receiver, err := createAgent(roomName, nil, "receiver")
	require.NoError(t, err)
	defer receiver.Disconnect()

	received := make(chan []byte, 1)
	require.NoError(t, receiver.RegisterByteStreamHandler("bench", func(reader *ByteStreamReader, _ string) {
		received <- reader.ReadAll()
	}))

	sender, err := createAgent(roomName, nil, "sender")
	require.NoError(t, err)
	defer sender.Disconnect()

	writer := sender.LocalParticipant.StreamBytes(StreamBytesOptions{
		Topic:                 "bench",
		TotalSize:             size,
		DestinationIdentities: []string{"receiver"},
	})

	start := time.Now()
	done := make(chan struct{})
	onDone := func() { close(done) }
	writer.Write(payload, &onDone)
	<-done
	writer.Close()

	select {
	case got := <-received:
		require.Equal(t, payload, got)
	case <-time.After(5 * time.Minute):
		t.Fatal("receiver did not get the stream")
	}

	elapsed := time.Since(start)
	t.Logf("sent %d MiB in %s: %.2f MiB/s", size>>20, elapsed.Round(time.Millisecond), float64(size)/(1<<20)/elapsed.Seconds())
}
