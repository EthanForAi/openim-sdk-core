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

func TestClientConfig_FailedRequestIsRepeatedByTheNextCall(t *testing.T) {
	ctx, requests := newConfigServer(t, func(n int64, _ string) string {
		if n == 1 {
			return `{"errCode":500,"errMsg":"server busy"}`
		}
		return configBody("7")
	})
	c := &clientConfig{}
	if _, err := c.GetConfig(ctx); err == nil {
		t.Fatal("the error was lost")
	}
	for i := 0; i < 3; i++ {
		if conf, err := c.GetConfig(ctx); err != nil || conf.ConversationActiveNum != 7 {
			t.Fatalf("config = %+v, %v", conf, err)
		}
	}
	if requests.Load() != 2 { // the result is cached, the failure is not
		t.Fatalf("%d requests, want 2", requests.Load())
	}
}

// A login or a lost connection clears the configuration, also while a request is running. The outdated load ends
// and its waiters use the new one.
func TestClientConfig_ClearingDuringALoadGivesTheNewConfig(t *testing.T) {
	inFirst, release := make(chan struct{}), make(chan struct{})
	ctx, requests := newConfigServer(t, func(n int64, _ string) string {
		if n == 1 {
			close(inFirst)
			<-release
			return configBody("7")
		}
		return configBody("8")
	})
	c := &clientConfig{}
	res := make(chan int, 1)
	go func() {
		conf, err := c.GetConfig(ctx)
		if err != nil {
			t.Error(err)
			conf = &ClientConfig{}
		}
		res <- conf.ConversationActiveNum
	}()
	<-inFirst
	outdated := c.config.Load()
	c.ClearConfig()
	close(release)
	select {
	case got := <-res:
		if got != 8 {
			t.Fatalf("active number = %d, want 8", got)
		}
	case <-time.After(waitLimit):
		c.config.Store(outdated) // end the loop
		t.Fatal("the waiting caller was not woken up")
	}
	if requests.Load() != 2 {
		t.Fatalf("%d requests, want 2", requests.Load())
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
