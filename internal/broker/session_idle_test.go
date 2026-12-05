package broker

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Kuadrant/mcp-gateway/internal/config"
	"github.com/Kuadrant/mcp-gateway/internal/routing"
	"github.com/Kuadrant/mcp-gateway/internal/session"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

func TestSessionIdlePreservesRouterState(t *testing.T) {
	for _, resurrected := range []bool{false, true} {
		name := "sdk"
		if resurrected {
			name = "resurrected"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const idle = time.Minute
				ctx := t.Context()
				cache, err := session.NewCache()
				require.NoError(t, err)
				jwt, err := session.NewJWTManager("0123456789abcdef0123456789abcdef", 0, slog.Default(), cache)
				require.NoError(t, err)
				b := NewBroker(slog.Default(),
					WithDiscoveryToolsEnabled(false),
					WithSessionIDGenerator(jwt.Generate),
					WithSessionValidator(jwt.Validate),
					WithSessionTerminator(jwt.Terminate),
					WithSessionCache(cache),
				).(*mcpBrokerImpl)
				b.maxBodyBytes.Store(config.DefaultMaxBodyBytes)
				sdk := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
					return b.MCPServer()
				}, &mcp.StreamableHTTPOptions{SessionTimeout: idle, JSONResponse: true})
				wrapper := b.SessionResurrectionHandler(sdk).(*sessionResurrectionHandler)
				wrapper.idleTimeout = idle
				handler := &compatHandler{next: wrapper, broker: b}

				send := func(method, sid, body string) *httptest.ResponseRecorder {
					req := httptest.NewRequestWithContext(ctx, method, "/", strings.NewReader(body))
					req.Header.Set(gatewaySessionHeader, sid)
					req.Header.Set(protocolVersionHeader, "2025-11-25")
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Accept", "application/json, text/event-stream")
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, req)
					return w
				}
				const toolsList = `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
				var sid string
				if resurrected {
					sid = jwt.Generate()
				} else {
					w := send(http.MethodPost, "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					sid = w.Header().Get(gatewaySessionHeader)
					require.NotEmpty(t, sid)
					w = send(http.MethodPost, sid, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
					require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
				}
				require.Equal(t, http.StatusOK, send(http.MethodPost, sid, toolsList).Code)

				const server = "test-upstream"
				const token = "Bearer user-token"
				expiresAt, err := jwt.GetExpiresIn(sid)
				require.NoError(t, err)
				ttl := time.Until(expiresAt)
				_, err = cache.AddSession(ctx, sid, server, "upstream-session", ttl)
				require.NoError(t, err)
				require.NoError(t, cache.SetUserToken(ctx, sid, server, token, ttl))
				require.NoError(t, cache.SetClientElicitation(ctx, sid, ttl))

				time.Sleep(idle + time.Second)
				synctest.Wait()
				for ss := range b.MCPServer().Sessions() {
					require.NotEqual(t, sid, ss.ID(), "idle timeout must close the broker session")
				}
				invalid, err := jwt.Validate(sid)
				require.NoError(t, err)
				require.False(t, invalid)

				sessions, err := cache.GetSession(ctx, sid)
				require.NoError(t, err)
				require.Equal(t, "upstream-session", sessions[server])
				elicits, err := cache.GetClientElicitation(ctx, sid)
				require.NoError(t, err)
				require.True(t, elicits)

				routes := routing.NewTableBuilder().AddTool("test_tool", &routing.ServerRoute{
					Name:                server,
					Stateful:            true,
					TokenURLElicitation: &routing.TokenURLElicitationRoute{},
				}).Build()
				router := &routing.Router202511{
					RoutingConfig:      &atomic.Pointer[config.MCPServersConfig]{},
					Table:              func() routing.RoutingTable { return routes },
					SessionCache:       cache,
					JWTManager:         jwt,
					ElicitationEnabled: true,
					Logger:             slog.Default(),
				}
				decision := router.RouteRequest(ctx, &routing.Request{Parsed: &routing.MCPRequest{
					Method:  "tools/call",
					Params:  map[string]any{"name": "test_tool"},
					Headers: map[string]string{routing.SessionHeader: sid},
				}})
				require.Nil(t, decision.Error)
				require.Equal(t, "upstream-session", decision.SetHeaders[routing.SessionHeader])
				require.Equal(t, token, decision.SetHeaders[routing.AuthorizationHeader])

				w := send(http.MethodPost, sid, toolsList)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), `"tools"`)
				require.Equal(t, http.StatusOK, send(http.MethodDelete, sid, "").Code)

				sessions, err = cache.GetSession(ctx, sid)
				require.NoError(t, err)
				require.Empty(t, sessions)
				elicits, err = cache.GetClientElicitation(ctx, sid)
				require.NoError(t, err)
				require.False(t, elicits)
			})
		})
	}
}
