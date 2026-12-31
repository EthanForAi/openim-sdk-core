package cliconf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
)

const waitLimit = 3 * time.Second

// newConfigServer returns a context that points to a local server and the number of requests it got.
func newConfigServer(t *testing.T, handle func(n int64, userID string) string) (context.Context, *atomic.Int64) {
	t.Helper()
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			UserID string `json:"userID"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		_, _ = fmt.Fprint(w, handle(requests.Add(1), req.UserID))
	}))
	t.Cleanup(srv.Close)
	ctx := ccontext.WithInfo(context.Background(), &ccontext.GlobalConfig{IMConfig: &sdk_struct.IMConfig{ApiAddr: srv.URL}})
	return ccontext.WithOperationID(ctx, "test"), &requests
}

func configBody(value string) string {
	return fmt.Sprintf(`{"errCode":0,"data":{"configs":{"CONVERSATION_ACTIVE_NUM":%q}}}`, value)
}

func TestClientConfig_IsLoadedOnceUntilCleared(t *testing.T) {
	ctx, requests := newConfigServer(t, func(n int64, userID string) string {
		if userID != "alice" {
			return `{"errCode":1001,"errMsg":"wrong user"}`
		}
		return configBody(fmt.Sprint(n))
	})
	c := &clientConfig{userID: "alice"}
	for i := 0; i < 3; i++ {
		conf, err := c.GetConfig(ctx)
		if err != nil || conf.ConversationActiveNum != 1 || conf.RawConfig[ccConversationActiveNumKey] != "1" {
			t.Fatalf("config = %+v, %v", conf, err)
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("%d requests, want 1", requests.Load())
	}
	c.ClearConfig()
	if conf, err := c.GetConfig(ctx); err != nil || conf.ConversationActiveNum != 2 {
		t.Fatalf("after clearing: %+v, %v", conf, err)
	}
}

func TestClientConfig_ConcurrentCallersShareOneRequest(t *testing.T) {
	release := make(chan struct{})
	ctx, requests := newConfigServer(t, func(int64, string) string { <-release; return configBody("7") })
	c := &clientConfig{}
	res := make(chan error, 10)
	for i := 0; i < cap(res); i++ {
		go func() {
			conf, err := c.GetConfig(ctx)
			if err == nil && conf.ConversationActiveNum != 7 {
				err = fmt.Errorf("config = %+v", conf)
			}
			res <- err
		}()
	}
	close(release)
	for i := 0; i < cap(res); i++ {
		if err := <-res; err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("%d requests, want 1", requests.Load())
	}
}

func TestClientConfig_ActiveNumberFallsBackToTheDefault(t *testing.T) {
	for in, want := range map[string]int{"1": 1, "200": 200, "0": 50, "-3": 50, "abc": 50, "": 50} {
		conf, err := (&clientConfig{}).parseServerUserConfig(map[string]string{ccConversationActiveNumKey: in})
		if err != nil || conf.ConversationActiveNum != want {
			t.Fatalf("%q gives %+v, %v, want %d", in, conf, err, want)
		}
	}
	if conf, _ := (&clientConfig{}).parseServerUserConfig(nil); conf.ConversationActiveNum != 50 {
		t.Fatalf("missing key gives %d", conf.ConversationActiveNum)
	}
}

func TestClientConfig_CallerMayStopWaiting(t *testing.T) {
	release := make(chan struct{})
	ctx, _ := newConfigServer(t, func(int64, string) string { <-release; return configBody("7") })
	c := &clientConfig{}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.GetConfig(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	close(release) // the request goes on for the others
	if conf, err := c.GetConfig(ctx); err != nil || conf.ConversationActiveNum != 7 {
		t.Fatalf("config = %+v, %v", conf, err)
	}
}

// KNOWN ISSUE, current behavior. A failed request is cached like a result, so every later call gets the old error
// although the server works again. Only a new login or a lost connection clears it.
// Right behavior: ask again on the next call.
func TestKnownIssue_FailedConfigRequestIsCached(t *testing.T) {
	ctx, requests := newConfigServer(t, func(n int64, _ string) string {
		if n == 1 {
			return `{"errCode":500,"errMsg":"server busy"}`
		}
		return configBody("7")
	})
	c := &clientConfig{}
	for i := 0; i < 3; i++ {
		if _, err := c.GetConfig(ctx); err == nil {
			t.Fatal("the request was repeated, the issue is fixed")
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("%d requests", requests.Load())
	}
	c.ClearConfig()
	if _, err := c.GetConfig(ctx); err != nil {
		t.Fatal(err)
	}
}

// KNOWN ISSUE, current behavior. When the configuration is cleared while a request is running (a login or a lost
// connection), the loading goroutine sees that it is outdated and starts over, but it can never become current again.
// It requests without a pause for 10 s and then spins forever, and callers that already wait are never woken up.
// Right behavior: end the outdated load, and let its waiters use the new one.
func TestKnownIssue_ClearingDuringALoadRequestsForever(t *testing.T) {
	inFirst, release := make(chan struct{}), make(chan struct{})
	ctx, requests := newConfigServer(t, func(n int64, _ string) string {
		if n == 1 {
			close(inFirst)
			<-release
		}
		return configBody("7")
	})
	c := &clientConfig{}
	res := make(chan error, 1)
	go func() { _, err := c.GetConfig(ctx); res <- err }()
	<-inFirst
	outdated := c.config.Load()
	defer c.config.Store(outdated) // end the loop, otherwise it would never stop
	c.ClearConfig()
	close(release)
	for deadline := time.Now().Add(waitLimit); requests.Load() < 5; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("only %d requests, the issue is fixed", requests.Load())
		}
	}
	if len(res) != 0 {
		t.Fatal("the waiting caller was woken up, the issue is fixed")
	}
	c.config.Store(outdated)
	select {
	case <-res:
	case <-time.After(waitLimit):
		t.Fatal("the loop did not end")
	}
}

func TestGlobalConfig_LoginClearsTheConfigOfThePreviousUser(t *testing.T) {
	values := map[string]string{"alice": "11", "bob": "22"}
	ctx, _ := newConfigServer(t, func(_ int64, userID string) string { return configBody(values[userID]) })
	t.Cleanup(func() { SetLoginUserID("") })
	for user, want := range map[string]int{"alice": 11, "bob": 22} {
		SetLoginUserID(user)
		conf, err := GetClientConfig(ctx)
		if err != nil || conf.ConversationActiveNum != want {
			t.Fatalf("config of %s = %+v, %v", user, conf, err)
		}
	}
	ClearConfig()
	if globalClientConfig.config.Load() != nil {
		t.Fatal("the config was not cleared")
	}
}
