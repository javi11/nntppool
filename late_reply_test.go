package nntppool

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func lateReplyFactory(delay time.Duration, reply []byte, calls *atomic.Int32) ConnFactory {
	return func(ctx context.Context) (net.Conn, error) {
		client, server := net.Pipe()
		stop := context.AfterFunc(ctx, func() { _ = server.Close() })
		go func() {
			defer stop()
			defer func() { _ = server.Close() }()
			if _, err := server.Write([]byte("200 ready\r\n")); err != nil {
				return
			}
			reader := bufio.NewReader(server)
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				if !strings.HasPrefix(line, "BODY ") {
					return
				}
				calls.Add(1)
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return
				}
				if _, err := server.Write(reply); err != nil {
					return
				}
			}
		}()
		return client, nil
	}
}

func TestAdaptiveFetchUsesOriginalLateMiss(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		lane Lane
	}{{"foreground", LaneNormal}, {"background", LaneBackground}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAdaptiveFetchOriginalLateMiss(t, tc.lane)
		})
	}
}

func testAdaptiveFetchOriginalLateMiss(t *testing.T, lane Lane) {
	t.Helper()
	var calls atomic.Int32
	c, err := NewClient(context.Background(), []Provider{
		{Factory: lateReplyFactory(minAttemptTimeout+250*time.Millisecond, noSuchArticle(), &calls), Connections: 1, SkipPing: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()

	_, err = c.Fetch(ctx, Req{MessageID: "aged@spool", Lane: lane})
	if !errors.Is(err, ErrArticleNotFound) {
		t.Fatalf("Fetch error = %v, want ErrArticleNotFound", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("BODY commands = %d, want one", got)
	}
	group := (*c.mainGroups.Load())[0]
	if sample := time.Duration(group.stats.lateTTFB.Load()); sample < minAttemptTimeout {
		t.Fatalf("late TTFB = %s, want a sample from the late miss", sample)
	}
	if window := group.attemptTimeout(); window != minAttemptTimeout {
		t.Fatalf("soft window = %s, want %s", window, minAttemptTimeout)
	}
}

func TestAdaptiveFetchStreamsLateBodyWhileFallbackWaits(t *testing.T) {
	t.Parallel()
	var primary, fallback atomic.Int32
	body := bytes.Repeat([]byte("A"), 256)
	c, err := NewClient(context.Background(), []Provider{
		{Factory: lateReplyFactory(minAttemptTimeout+250*time.Millisecond, yencSinglePart(body, "original.bin"), &primary), Connections: 1, SkipPing: true},
		{Factory: lateReplyFactory(400*time.Millisecond, yencSinglePart([]byte("fallback"), "fallback.bin"), &fallback), Connections: 1, SkipPing: true},
	}, WithDispatchStrategy(DispatchFIFO))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	var out bytes.Buffer
	var metadata []string
	_, err = c.Fetch(ctx, Req{MessageID: "aged@spool", Writer: &out, OnMeta: func(meta YEncMeta) {
		metadata = append(metadata, meta.FileName)
		if meta.FileName == "original.bin" {
			// Allow the fallback's reply to arrive while the primary
			// already owns delivery but has yet to write its body.
			time.Sleep(500 * time.Millisecond)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), body) || len(metadata) != 1 || metadata[0] != "original.bin" {
		t.Fatalf("got body %q and metadata %v", out.Bytes(), metadata)
	}
	if primary.Load() != 1 || fallback.Load() != 1 {
		t.Fatalf("BODY commands = %d primary and %d fallback, want one each", primary.Load(), fallback.Load())
	}
}

func TestAdaptiveFetchReturnsFastFallbackWithoutWaitingForLateMiss(t *testing.T) {
	t.Parallel()
	var primary, fallback atomic.Int32
	want := []byte("fallback body")
	c, err := NewClient(context.Background(), []Provider{
		{Factory: lateReplyFactory(6*time.Second, noSuchArticle(), &primary), Connections: 1, SkipPing: true},
		{Factory: lateReplyFactory(0, yencSinglePart(want, "fallback.bin"), &fallback), Connections: 1, SkipPing: true},
	}, WithDispatchStrategy(DispatchFIFO))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	body, err := c.Fetch(ctx, Req{MessageID: "aged@spool"})
	if err != nil || !bytes.Equal(body.Bytes, want) {
		t.Fatalf("Fetch = %v, %v, want the fallback body", body, err)
	}
	if primary.Load() != 1 || fallback.Load() != 1 {
		t.Fatalf("BODY commands = %d primary and %d fallback, want one each", primary.Load(), fallback.Load())
	}
}

func TestAdaptiveFetchSilentProviderLeavesMissUnconfirmed(t *testing.T) {
	t.Parallel()
	var primary, fallback atomic.Int32
	c, err := NewClient(context.Background(), []Provider{
		{Factory: lateReplyFactory(time.Minute, noSuchArticle(), &primary), Connections: 1, SkipPing: true},
		{Factory: lateReplyFactory(0, noSuchArticle(), &fallback), Connections: 1, SkipPing: true},
	}, WithDispatchStrategy(DispatchFIFO))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), maxAttemptTimeout+2*time.Second)
	defer cancel()

	_, err = c.Fetch(ctx, Req{MessageID: "aged@spool"})
	var timeout *AttemptTimeoutError
	if !errors.Is(err, ErrArticleUnconfirmed) || !errors.As(err, &timeout) || timeout.Phase != PhaseResponse {
		t.Fatalf("Fetch error = %v, want an unconfirmed miss with a response timeout", err)
	}
	if primary.Load() != 1 || fallback.Load() != 1 {
		t.Fatalf("BODY commands = %d primary and %d fallback, want one each", primary.Load(), fallback.Load())
	}
}
