package cache

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/tools/errs"
)

func check(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func sorted(v []int) []int {
	slices.Sort(v)
	return v
}

func TestCache_StoreLoadDelete(t *testing.T) {
	c := NewCache[string, int]()
	v, ok := c.Load("a")
	check(t, "missing key", []any{v, ok}, []any{0, false})
	c.Store("a", 1)
	c.Store("a", 2)
	v, ok = c.Load("a")
	check(t, "overwritten key", []any{v, ok}, []any{2, true})
	v, ok = c.LoadOrStore("a", 9)
	check(t, "existing key", []any{v, ok}, []any{2, true})
	v, ok = c.LoadOrStore("b", 9)
	check(t, "new key", []any{v, ok}, []any{9, false})
	c.Delete("a")
	c.Delete("a")
	if _, ok := c.Load("a"); ok {
		t.Fatal("deleted key is still there")
	}
	check(t, "remaining", c.RangeAll(), []int{9})
}

func TestCache_ConditionsAndBulkOperations(t *testing.T) {
	c := NewCache[int, int]()
	check(t, "empty cache", len(c.RangeAll()), 0)
	c.StoreAll(func(v int) int { return v * 10 }, []int{1, 2, 3, 4})
	c.StoreAll(func(v int) int { return v }, nil)
	c.StoreWithFunc(50, 5, func(k, v int) bool { return k == 50 && v == 5 })
	c.StoreWithFunc(60, 6, func(int, int) bool { return false })
	check(t, "all", sorted(c.RangeAll()), []int{1, 2, 3, 4, 5})
	check(t, "even", sorted(c.RangeCon(func(_, v int) bool { return v%2 == 0 })), []int{2, 4})
	c.DeleteCon(func(k, _ int) bool { return k >= 40 })
	check(t, "after conditional delete", sorted(c.RangeAll()), []int{1, 2, 3})
	c.DeleteAll()
	check(t, "after delete all", len(c.RangeAll()), 0)
}

func TestCache_ConcurrentUse(t *testing.T) {
	c := NewCache[int, int]()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Store(i, i)
			c.Load(i)
			c.RangeAll()
			if i%2 == 0 {
				c.Delete(i)
			}
		}()
	}
	wg.Wait()
	check(t, "remaining", len(c.RangeAll()), 10)
}

func TestConversationSeqCache_ViewTypesAreSeparate(t *testing.T) {
	c := NewConversationSeqContextCache()
	c.Store("si_a", ViewHistory, 10)
	c.Store("si_a", ViewSearch, 20)
	c.Store("si_b", ViewHistory, 30)
	c.StoreWithFunc("si_b", ViewSearch, 40, func(_ string, seq int64) bool { return seq > 100 })
	load := func(id string, view int) []any {
		v, ok := c.Load(id, view)
		return []any{v, ok}
	}
	check(t, "history of a", load("si_a", ViewHistory), []any{int64(10), true})
	check(t, "search of a", load("si_a", ViewSearch), []any{int64(20), true})
	check(t, "rejected by the condition", load("si_b", ViewSearch), []any{int64(0), false})

	c.DeleteByViewType(ViewHistory)
	check(t, "history of a", load("si_a", ViewHistory), []any{int64(0), false})
	check(t, "history of b", load("si_b", ViewHistory), []any{int64(0), false})
	check(t, "search of a", load("si_a", ViewSearch), []any{int64(20), true})
	c.Delete("si_a", ViewSearch)
	check(t, "search of a after deleting", load("si_a", ViewSearch), []any{int64(0), false})
}

type cachedUser struct{ ID, Name string }

type userSource struct {
	db, server          map[string]string
	dbErr, serverErr    error
	dbCalls, srvCalls   [][]string
	withoutDB, noServer bool
}

func (s *userSource) pick(from map[string]string, keys []string) (res []cachedUser) {
	for _, k := range keys {
		if n, ok := from[k]; ok {
			res = append(res, cachedUser{k, n})
		}
	}
	return res
}

func (s *userSource) cache() *UserCache[string, cachedUser] {
	batch := func(_ context.Context, keys []string) ([]cachedUser, error) {
		s.dbCalls = append(s.dbCalls, keys)
		return s.pick(s.db, keys), s.dbErr
	}
	single := func(_ context.Context, key string) (cachedUser, error) {
		s.dbCalls = append(s.dbCalls, []string{key})
		if n, ok := s.db[key]; ok && s.dbErr == nil {
			return cachedUser{key, n}, nil
		}
		return cachedUser{}, errors.New("record not found")
	}
	query := func(_ context.Context, keys []string) ([]cachedUser, error) {
		s.srvCalls = append(s.srvCalls, keys)
		return s.pick(s.server, keys), s.serverErr
	}
	if s.withoutDB {
		batch, single = nil, nil
	}
	if s.noServer {
		query = nil
	}
	return NewUserCache(func(u cachedUser) string { return u.ID }, batch, single, query)
}

func isUserNotFound(err error) bool {
	c, ok := errs.Unwrap(err).(errs.CodeError)
	return ok && c.Code() == sdkerrs.UserIDNotFoundError
}

func TestUserCache_FetchUsesCacheThenDatabaseThenServer(t *testing.T) {
	s := &userSource{db: map[string]string{"local": "L"}, server: map[string]string{"remote": "R", "local": "newer"}}
	c := s.cache()
	for i := 0; i < 2; i++ {
		for id, name := range map[string]string{"local": "L", "remote": "R"} {
			u, err := c.Fetch(context.Background(), id)
			if err != nil || u.Name != name {
				t.Fatalf("Fetch(%s) = %v, %v", id, u, err)
			}
		}
	}
	check(t, "database and server calls", []int{len(s.dbCalls), len(s.srvCalls)}, []int{2, 1})
}

func TestUserCache_FetchFailuresAreNotCached(t *testing.T) {
	s := &userSource{server: map[string]string{}}
	c := s.cache()
	if _, err := c.Fetch(context.Background(), "x"); !isUserNotFound(err) {
		t.Fatalf("unknown user: %v", err)
	}
	s.serverErr = errors.New("offline")
	if _, err := c.Fetch(context.Background(), "x"); !errors.Is(err, s.serverErr) {
		t.Fatalf("server failure: %v", err)
	}
	s.serverErr, s.server["x"] = nil, "X"
	if u, err := c.Fetch(context.Background(), "x"); err != nil || u.Name != "X" {
		t.Fatalf("after the failure: %v, %v", u, err)
	}
}

func TestUserCache_BatchFetchCombinesAllSources(t *testing.T) {
	s := &userSource{db: map[string]string{"local": "L"}, server: map[string]string{"remote": "R"}}
	c := s.cache()
	c.Store("cached", cachedUser{"cached", "C"})
	keys := []string{"cached", "local", "remote"}
	got, err := c.BatchFetch(context.Background(), keys)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]cachedUser{"cached": {"cached", "C"}, "local": {"local", "L"}, "remote": {"remote", "R"}}
	check(t, "users", got, want)
	calls := len(s.dbCalls) + len(s.srvCalls)
	if got, err = c.BatchFetch(context.Background(), keys); err != nil {
		t.Fatal(err)
	}
	check(t, "users from the cache", got, want)
	check(t, "further calls", len(s.dbCalls)+len(s.srvCalls)-calls, 0)
	got, err = c.BatchFetch(context.Background(), nil)
	check(t, "no keys", []any{len(got), err}, []any{0, nil})
}

func TestUserCache_BatchFetchFailures(t *testing.T) {
	boom := errors.New("boom")
	for name, s := range map[string]*userSource{"database": {dbErr: boom}, "server": {serverErr: boom}} {
		t.Run(name, func(t *testing.T) {
			c := s.cache()
			if _, err := c.BatchFetch(context.Background(), []string{"x"}); !errors.Is(err, boom) {
				t.Fatalf("error = %v", err)
			}
			check(t, "cached", len(c.RangeAll()), 0)
		})
	}
	if _, err := (&userSource{}).cache().BatchFetch(context.Background(), []string{"x"}); !isUserNotFound(err) {
		t.Fatalf("unknown user: %v", err)
	}
}

func TestUserCache_SourcesAreOptional(t *testing.T) {
	s := &userSource{withoutDB: true, server: map[string]string{"a": "A"}}
	if got, err := s.cache().BatchFetch(context.Background(), []string{"a"}); err != nil || got["a"].Name != "A" {
		t.Fatalf("server only: %v, %v", got, err)
	}
	s = &userSource{noServer: true, db: map[string]string{"a": "A"}}
	if got, err := s.cache().BatchFetch(context.Background(), []string{"a", "b"}); err != nil || len(got) != 1 {
		t.Fatalf("database only: %v, %v", got, err)
	}
}

// KNOWN ISSUE, current behavior. For every key that is not cached, the whole key list is added to the query, cached keys
// included. Three keys of which two are missing become six. The result is still correct, but a list of n unknown users
// sends n*n IDs to the server. Right behavior: ask for the two missing keys once.
func TestKnownIssue_BatchFetchAsksForAllKeysOncePerMissingKey(t *testing.T) {
	s := &userSource{withoutDB: true, server: map[string]string{"cached": "C", "a": "A", "b": "B"}}
	c := s.cache()
	c.Store("cached", cachedUser{"cached", "C"})
	if _, err := c.BatchFetch(context.Background(), []string{"cached", "a", "b"}); err != nil {
		t.Fatal(err)
	}
	check(t, "queried keys", s.srvCalls, [][]string{{"cached", "a", "b", "cached", "a", "b"}})
}

// KNOWN ISSUE, current behavior. When the server knows none of the users that are missing locally, the whole batch
// fails and the users that were found are thrown away. If it knows at least one, the unknown ones are just left out.
// Right behavior: return the users that were found in both cases.
func TestKnownIssue_OneUnknownUserFailsTheWholeBatch(t *testing.T) {
	s := &userSource{db: map[string]string{"local": "L"}, server: map[string]string{"remote": "R"}}
	got, err := s.cache().BatchFetch(context.Background(), []string{"local", "deleted"})
	if !isUserNotFound(err) || got != nil {
		t.Fatalf("got %v, %v", got, err)
	}
	got, err = s.cache().BatchFetch(context.Background(), []string{"local", "remote", "deleted"})
	if err != nil || len(got) != 2 {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestUserCache_SpecialUsersAreKeptApart(t *testing.T) {
	c := (&userSource{}).cache()
	c.BatchAddSpecialUser(map[string]cachedUser{"a": {"a", "special"}})
	found, missing := c.BatchGetSpecialUser(context.Background(), []string{"a", "b"})
	check(t, "found", found, map[string]cachedUser{"a": {"a", "special"}})
	check(t, "missing", missing, []string{"b"})
	if _, ok := c.Load("a"); ok {
		t.Fatal("a special user must not be served as a normal one")
	}
}
