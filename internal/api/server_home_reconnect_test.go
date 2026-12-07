package api

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/home"
)

func TestHomeHeartbeatWaitsForReconnect(t *testing.T) {
	previous := home.Current()
	t.Cleanup(func() { home.SetCurrent(previous) })
	client, _, _ := newReadyHomeCatalogClient(t, "{}")
	engine := newHomeHeartbeatTestEngine()

	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		defer close(stop)
		home.PublishCurrent(client, stop)
		defer home.ClearCurrent()
		home.ClearCurrentIf(client)
		result := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			rec := httptest.NewRecorder()
			engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
			result <- rec
		}()
		synctest.Wait()
		select {
		case rec := <-result:
			t.Fatalf("request returned %d before Home reconnected", rec.Code)
		default:
		}

		home.PublishCurrent(client, stop)
		if rec := <-result; rec.Code != http.StatusNoContent {
			t.Fatalf("status after reconnect = %d, want 204", rec.Code)
		}
	})
}

func TestHomeHeartbeatWaitExit(t *testing.T) {
	previous := home.Current()
	t.Cleanup(func() { home.SetCurrent(previous) })
	client, _, _ := newReadyHomeCatalogClient(t, "{}")
	for _, tc := range []struct {
		name string
		want int
		wait time.Duration
	}{
		{"deadline", http.StatusServiceUnavailable, 30 * time.Second},
		{"cancel", http.StatusServiceUnavailable, 0},
		{"subscriber stopped", http.StatusServiceUnavailable, 0},
		{"never connected", http.StatusServiceUnavailable, 0},
		{"connected", http.StatusNoContent, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stop, stopSubscriber := context.WithCancel(t.Context())
				defer stopSubscriber()
				defer home.ClearCurrent()
				if tc.name != "never connected" {
					home.PublishCurrent(client, stop.Done())
					if tc.name != "connected" {
						home.ClearCurrentIf(client)
					}
				}
				engine := newHomeHeartbeatTestEngine()
				start := time.Now()
				done := make(chan struct{})
				rec := httptest.NewRecorder()
				go func() {
					defer close(done)
					engine.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/models", nil))
				}()
				synctest.Wait()
				if tc.name == "cancel" || tc.name == "subscriber stopped" {
					select {
					case <-done:
						t.Fatal("request stopped before cancellation")
					default:
					}
					if tc.name == "cancel" {
						cancel()
					} else {
						stopSubscriber()
					}
				}
				<-done
				if rec.Code != tc.want || rec.Body.Len() != 0 || time.Since(start) != tc.wait {
					t.Fatalf("status=%d body=%q delay=%s; want %d, empty, %s", rec.Code, rec.Body.String(), time.Since(start), tc.want, tc.wait)
				}
			})
		})
	}
}

func TestHomeHeartbeatWaitHTTP1Body(t *testing.T) {
	previous := home.Current()
	t.Cleanup(func() { home.SetCurrent(previous) })
	client, _, _ := newReadyHomeCatalogClient(t, "{}")
	for _, name := range []string{"replay", "disconnect"} {
		t.Run(name, func(t *testing.T) {
			stop := make(chan struct{})
			defer close(stop)
			home.PublishCurrent(client, stop)
			home.ClearCurrentIf(client)
			bodyRead, done := make(chan struct{}), make(chan struct{})
			serve := wrapUnconsumedRequestBodyHandler(newHomeHeartbeatTestEngine())
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				r.Body = &notifyEOFBody{ReadCloser: r.Body, done: bodyRead}
				serve.ServeHTTP(w, r)
			}))
			defer server.Close()
			conn, errDial := net.DialTimeout("tcp", server.Listener.Addr().String(), 3*time.Second)
			if errDial != nil {
				t.Fatal(errDial)
			}
			defer func() { _ = conn.Close() }()
			if errDeadline := conn.SetDeadline(time.Now().Add(3 * time.Second)); errDeadline != nil {
				t.Fatal(errDeadline)
			}
			if _, errWrite := io.WriteString(conn, "POST /v1/messages HTTP/1.1\r\nHost: test\r\nContent-Length: 8\r\n\r\n{\"x\": 1}"); errWrite != nil {
				t.Fatal(errWrite)
			}
			select {
			case <-bodyRead:
			case <-done:
				t.Fatal("request returned before its body was read")
			case <-time.After(3 * time.Second):
				t.Fatal("request body was not read")
			}
			if name == "disconnect" {
				if errClose := conn.Close(); errClose != nil {
					t.Fatal(errClose)
				}
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("server did not observe the disconnected client")
				}
				return
			}
			home.PublishCurrent(client, stop)
			response, errResponse := http.ReadResponse(bufio.NewReader(conn), nil)
			if errResponse != nil {
				t.Fatal(errResponse)
			}
			defer func() { _ = response.Body.Close() }()
			body, errRead := io.ReadAll(response.Body)
			if response.StatusCode != http.StatusOK || errRead != nil || string(body) != `{"x": 1}` {
				t.Fatalf("status=%d body=%q error=%v; want 200 and original body", response.StatusCode, body, errRead)
			}
		})
	}
}

type notifyEOFBody struct {
	io.ReadCloser
	done chan struct{}
}

func (b *notifyEOFBody) Read(p []byte) (int, error) {
	n, errRead := b.ReadCloser.Read(p)
	if errRead == io.EOF && b.done != nil {
		close(b.done)
		b.done = nil
	}
	return n, errRead
}

func newHomeHeartbeatTestEngine() *gin.Engine {
	cfg := &config.Config{}
	cfg.Home.Enabled = true
	server := &Server{cfg: cfg}
	engine := gin.New()
	engine.Use(server.homeHeartbeatMiddleware())
	engine.GET("/v1/models", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	engine.POST("/v1/messages", func(c *gin.Context) {
		body, errRead := io.ReadAll(c.Request.Body)
		if errRead != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		c.Data(http.StatusOK, "application/json", body)
	})
	return engine
}
