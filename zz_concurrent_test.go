package lksdk

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStreamBytesConcurrent(t *testing.T) {
	if apiKey == "" {
		t.Skip()
	}
	parts, size := envInt("PARTS", 32), 1<<20
	roomName := fmt.Sprintf("conc-%d", time.Now().UnixNano())
	payloads := make([][]byte, parts)
	for i := range payloads {
		payloads[i] = make([]byte, size)
		_, _ = rand.Read(payloads[i])
	}
	receiver, err := createAgent(roomName, nil, "receiver")
	require.NoError(t, err)
	defer receiver.Disconnect()
	got := make(chan [2]int, parts)
	require.NoError(t, receiver.RegisterByteStreamHandler("bench", func(r *ByteStreamReader, _ string) {
		var idx int
		fmt.Sscan(r.Info.Attributes["part"], &idx)
		ok := 0
		if bytes.Equal(r.ReadAll(), payloads[idx]) {
			ok = 1
		}
		got <- [2]int{idx, ok}
	}))
	sender, err := createAgent(roomName, nil, "sender")
	require.NoError(t, err)
	defer sender.Disconnect()
	start := time.Now()
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for i := 0; i < parts; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			w := sender.LocalParticipant.StreamBytes(StreamBytesOptions{Topic: "bench", TotalSize: uint64(size), DestinationIdentities: []string{"receiver"}, Attributes: map[string]string{"part": fmt.Sprint(i)}})
			done := make(chan struct{})
			f := func() { close(done) }
			piece := envInt("PIECE", size)
			data := payloads[i]
			for len(data) > piece {
				w.Write(data[:piece], nil)
				data = data[piece:]
			}
			w.Write(data, &f)
			<-done
			w.Close()
		}(i)
	}
	wg.Wait()
	bad := 0
	for i := 0; i < parts; i++ {
		select {
		case r := <-got:
			if r[1] == 0 {
				bad++
			}
		case <-time.After(5 * time.Minute):
			t.Fatalf("only %d parts arrived", i)
		}
	}
	t.Logf("%d parts, %d corrupt, %.1f MiB/s", parts, bad, float64(parts*size)/(1<<20)/time.Since(start).Seconds())
	require.Zero(t, bad)
}

func envInt(name string, fallback int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return fallback
}
