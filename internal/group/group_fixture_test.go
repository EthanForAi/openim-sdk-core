package group

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// The group module runs against a real SQLite file, a fake HTTP API and a recording listener.

const (
	grpMe      = "me"
	grpErrCode = 1501 // an error code of the fake server
)

type grpCall struct {
	route string
	body  []byte
}

type grpAPI struct {
	t        *testing.T
	srv      *httptest.Server
	mu       sync.Mutex
	handlers map[string]func(body []byte) (any, int)
	calls    []grpCall
}

func newGrpAPI(t *testing.T) *grpAPI {
	a := &grpAPI{t: t, handlers: map[string]func([]byte) (any, int){}}
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.calls = append(a.calls, grpCall{r.URL.Path, body})
		h := a.handlers[r.URL.Path]
		a.mu.Unlock()
		if h == nil {
			t.Errorf("unexpected request %s %s", r.URL.Path, body)
			_, _ = w.Write([]byte(`{"errCode":404,"errMsg":"not expected"}`))
			return
		}
		resp, code := h(body)
		if code != 0 {
			_, _ = fmt.Fprintf(w, `{"errCode":%d,"errMsg":"refused"}`, code)
			return
		}
		data, err := json.Marshal(resp)
		if err != nil {
			t.Errorf("marshal response: %v", err)
		}
		_, _ = fmt.Fprintf(w, `{"errCode":0,"data":%s}`, data)
	}))
	t.Cleanup(a.srv.Close)
	return a
}

func grpHandle[Req, Resp any](a *grpAPI, ep api.Api[Req, Resp], fn func(req *Req) *Resp) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[ep.Route()] = func(body []byte) (any, int) {
		var req Req
		if err := json.Unmarshal(body, &req); err != nil {
			a.t.Errorf("bad request body for %s: %v", ep.Route(), err)
		}
		return fn(&req), 0
	}
}

// grpReply always answers with resp.
func grpReply[Req, Resp any](a *grpAPI, ep api.Api[Req, Resp], resp *Resp) {
	grpHandle(a, ep, func(*Req) *Resp { return resp })
}

func (a *grpAPI) fail(route string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[route] = func([]byte) (any, int) { return nil, grpErrCode }
}

func (a *grpAPI) count(route string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, c := range a.calls {
		if c.route == route {
			n++
		}
	}
	return n
}

func (a *grpAPI) routes() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var routes []string
	for _, c := range a.calls {
		routes = append(routes, c.route)
	}
	return routes
}

// grpSent returns the last request that was sent to ep.
func grpSent[Req, Resp any](a *grpAPI, ep api.Api[Req, Resp]) *Req {
	a.t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := len(a.calls) - 1; i >= 0; i-- {
		if a.calls[i].route == ep.Route() {
			var req Req
			if err := json.Unmarshal(a.calls[i].body, &req); err != nil {
				a.t.Fatal(err)
			}
			return &req
		}
	}
	a.t.Fatalf("no request to %s", ep.Route())
	return nil
}

type grpListener struct {
	mu     sync.Mutex
	events []string // "callback id"
	last   map[string]string
}

func (l *grpListener) add(name, data string) {
	var v struct{ GroupID, UserID string }
	_ = json.Unmarshal([]byte(data), &v)
	id := v.GroupID
	if v.UserID != "" {
		id += "/" + v.UserID
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, name+" "+id)
	l.last[name] = data
}

func (l *grpListener) OnJoinedGroupAdded(s string)         { l.add("JoinedGroupAdded", s) }
func (l *grpListener) OnJoinedGroupDeleted(s string)       { l.add("JoinedGroupDeleted", s) }
func (l *grpListener) OnGroupMemberAdded(s string)         { l.add("GroupMemberAdded", s) }
func (l *grpListener) OnGroupMemberDeleted(s string)       { l.add("GroupMemberDeleted", s) }
func (l *grpListener) OnGroupApplicationAdded(s string)    { l.add("GroupApplicationAdded", s) }
func (l *grpListener) OnGroupApplicationDeleted(s string)  { l.add("GroupApplicationDeleted", s) }
func (l *grpListener) OnGroupInfoChanged(s string)         { l.add("GroupInfoChanged", s) }
func (l *grpListener) OnGroupDismissed(s string)           { l.add("GroupDismissed", s) }
func (l *grpListener) OnGroupMemberInfoChanged(s string)   { l.add("GroupMemberInfoChanged", s) }
func (l *grpListener) OnGroupApplicationAccepted(s string) { l.add("GroupApplicationAccepted", s) }
func (l *grpListener) OnGroupApplicationRejected(s string) { l.add("GroupApplicationRejected", s) }

type grpFixture struct {
	t        *testing.T
	ctx      context.Context
	g        *Group
	db       *db.DataBase
	api      *grpAPI
	listener *grpListener
	queue    chan common.Cmd2Value
}

// grpDBFile is an empty database with all tables. Copying it is much faster than creating the tables for
// every test, which waits for the disk about twenty times.
var grpDBFile = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "openim-test")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	database, err := db.NewDataBase(context.Background(), grpMe, dir, 1)
	if err != nil {
		return nil, err
	}
	if err := database.Close(context.Background()); err != nil {
		return nil, err
	}
	return os.ReadFile(grpDBPath(dir))
})

func grpDBPath(dir string) string {
	return filepath.Join(dir, "OpenIM_"+constant.BigVersion+"_"+grpMe+".db")
}

func grpOpenDB(t *testing.T) *db.DataBase {
	t.Helper()
	file, err := grpDBFile()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(grpDBPath(dir), file, 0o600); err != nil {
		t.Fatal(err)
	}
	database, err := db.NewDataBase(context.Background(), grpMe, dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func newGrpFixture(t *testing.T) *grpFixture {
	t.Helper()
	database := grpOpenDB(t)
	f := &grpFixture{t: t, db: database, api: newGrpAPI(t), listener: &grpListener{last: map[string]string{}}, queue: make(chan common.Cmd2Value, 1000)}
	conf := &ccontext.GlobalConfig{UserID: grpMe, IMConfig: &sdk_struct.IMConfig{ApiAddr: f.api.srv.URL}}
	f.ctx = ccontext.WithOperationID(ccontext.WithInfo(context.Background(), conf), "group-test")
	f.g = NewGroup(f.queue)
	f.g.SetDataBase(database)
	f.g.SetLoginUserID(grpMe)
	f.g.SetGroupListener(func() open_im_sdk_callback.OnGroupListener { return f.listener })
	// By default the server has nothing new.
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 1})
	grpHandle(f.api, api.GetIncrementalGroupMemberBatch, func(req *group.BatchGetIncrementalGroupMemberReq) *group.BatchGetIncrementalGroupMemberResp {
		list := map[string]*group.GetIncrementalGroupMemberResp{}
		for _, r := range req.ReqList {
			list[r.GroupID] = &group.GetIncrementalGroupMemberResp{VersionID: r.VersionID, Version: r.Version}
		}
		return &group.BatchGetIncrementalGroupMemberResp{RespList: list}
	})
	return f
}

func (f *grpFixture) joinedResp(resp *group.GetIncrementalJoinGroupResp) {
	grpReply(f.api, api.GetIncrementalJoinGroup, resp)
}

func (f *grpFixture) memberResp(list map[string]*group.GetIncrementalGroupMemberResp) {
	grpHandle(f.api, api.GetIncrementalGroupMemberBatch, func(req *group.BatchGetIncrementalGroupMemberReq) *group.BatchGetIncrementalGroupMemberResp {
		out := map[string]*group.GetIncrementalGroupMemberResp{}
		for _, r := range req.ReqList {
			if resp := list[r.GroupID]; resp != nil {
				out[r.GroupID] = resp
			}
		}
		return &group.BatchGetIncrementalGroupMemberResp{RespList: out}
	})
}

// allGroups makes the server answer a full download of the joined groups.
func (f *grpFixture) allGroups(groups ...*sdkws.GroupInfo) {
	grpHandle(f.api, api.GetJoinedGroupList, func(req *group.GetJoinedGroupListReq) *group.GetJoinedGroupListResp {
		return &group.GetJoinedGroupListResp{Groups: grpPage(groups, req.Pagination)}
	})
	var ids []string
	for _, g := range groups {
		ids = append(ids, g.GroupID)
	}
	grpReply(f.api, api.GetFullJoinedGroupIDs, &group.GetFullJoinGroupIDsResp{GroupIDs: ids})
}

// allMembers makes the server answer a full download of the members of any group.
func (f *grpFixture) allMembers(members ...*sdkws.GroupMemberFullInfo) {
	of := func(groupID string) (list []*sdkws.GroupMemberFullInfo) {
		for _, m := range members {
			if m.GroupID == groupID {
				list = append(list, m)
			}
		}
		return list
	}
	grpHandle(f.api, api.GetGroupMemberList, func(req *group.GetGroupMemberListReq) *group.GetGroupMemberListResp {
		return &group.GetGroupMemberListResp{Members: grpPage(of(req.GroupID), req.Pagination)}
	})
	grpHandle(f.api, api.GetFullGroupMemberUserIDs, func(req *group.GetFullGroupMemberUserIDsReq) *group.GetFullGroupMemberUserIDsResp {
		return &group.GetFullGroupMemberUserIDsResp{UserIDs: grpMemberIDs(of(req.GroupID))}
	})
	grpHandle(f.api, api.GetGroupMembersInfo, func(req *group.GetGroupMembersInfoReq) *group.GetGroupMembersInfoResp {
		var found []*sdkws.GroupMemberFullInfo
		for _, id := range req.UserIDs {
			for _, m := range of(req.GroupID) {
				if m.UserID == id {
					found = append(found, m)
				}
			}
		}
		return &group.GetGroupMembersInfoResp{Members: found}
	})
}

func grpPage[T any](all []T, p *sdkws.RequestPagination) []T {
	first := int(p.PageNumber-1) * int(p.ShowNumber)
	if first >= len(all) {
		return nil
	}
	return all[first:min(first+int(p.ShowNumber), len(all))]
}

func grpInfo(id string, edit ...func(*sdkws.GroupInfo)) *sdkws.GroupInfo {
	g := &sdkws.GroupInfo{GroupID: id, GroupName: "name-" + id, FaceURL: "face-" + id, GroupType: constant.WorkingGroup, OwnerUserID: "owner", MemberCount: 3}
	for _, e := range edit {
		e(g)
	}
	return g
}

func grpMember(groupID, userID string, role int32, edit ...func(*sdkws.GroupMemberFullInfo)) *sdkws.GroupMemberFullInfo {
	m := &sdkws.GroupMemberFullInfo{GroupID: groupID, UserID: userID, Nickname: "nick-" + userID, FaceURL: "face-" + userID, RoleLevel: role, JoinTime: 100}
	for _, e := range edit {
		e(m)
	}
	return m
}

func grpMemberIDs(members []*sdkws.GroupMemberFullInfo) []string {
	var ids []string
	for _, m := range members {
		ids = append(ids, m.UserID)
	}
	return ids
}

// seedGroups stores joined groups with version j1/1 as an earlier sync would have done.
func (f *grpFixture) seedGroups(groups ...*sdkws.GroupInfo) {
	f.t.Helper()
	var ids []string
	for _, g := range groups {
		f.must(f.db.InsertGroup(f.ctx, ServerGroupToLocalGroup(g)))
		ids = append(ids, g.GroupID)
	}
	f.must(f.db.SetVersionSync(f.ctx, &model_struct.LocalVersionSync{Table: f.g.groupTableName(), EntityID: grpMe, VersionID: "j1", Version: 1, UIDList: ids}))
}

// seedMembers stores the members of one group with version m1/1, in the order given by the server.
func (f *grpFixture) seedMembers(members ...*sdkws.GroupMemberFullInfo) {
	f.t.Helper()
	for _, m := range members {
		f.must(f.db.InsertGroupMember(f.ctx, ServerGroupMemberToLocalGroupMember(m)))
	}
	f.setMemberIDs(members[0].GroupID, grpMemberIDs(members)...)
}

func (f *grpFixture) setMemberIDs(groupID string, ids ...string) {
	f.t.Helper()
	f.must(f.db.SetVersionSync(f.ctx, &model_struct.LocalVersionSync{Table: f.g.groupAndMemberVersionTableName(), EntityID: groupID, VersionID: "m1", Version: 1, UIDList: ids}))
}

// seedTeam is a joined group g1 with an owner, one admin, me and one more member.
func (f *grpFixture) seedTeam() {
	f.t.Helper()
	f.seedGroups(grpInfo("g1"))
	f.seedMembers(grpMember("g1", "owner", constant.GroupOwner), grpMember("g1", "admin", constant.GroupAdmin),
		grpMember("g1", grpMe, constant.GroupOrdinaryUsers), grpMember("g1", "bob", constant.GroupOrdinaryUsers))
}

func (f *grpFixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *grpFixture) equal(what string, got, want any) {
	f.t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		f.t.Fatalf("%s (-want +got)\n%s", what, diff)
	}
}

func (f *grpFixture) wantCode(err error, code int) {
	f.t.Helper()
	var codeErr errs.CodeError
	if !errors.As(err, &codeErr) || codeErr.Code() != code {
		f.t.Fatalf("got error %v, want code %d", err, code)
	}
}

// events returns the callbacks since the last call, sorted because a sync has no fixed order.
func (f *grpFixture) events() []string {
	f.listener.mu.Lock()
	defer f.listener.mu.Unlock()
	events := f.listener.events
	f.listener.events = nil
	sort.Strings(events)
	return events
}

func (f *grpFixture) lastEvent(name string) (v map[string]any) {
	f.t.Helper()
	f.listener.mu.Lock()
	defer f.listener.mu.Unlock()
	f.must(json.Unmarshal([]byte(f.listener.last[name]), &v))
	return v
}

// commands returns what was sent to the conversation module since the last call.
func (f *grpFixture) commands() []any {
	var values []any
	for {
		select {
		case c := <-f.queue:
			values = append(values, c.Value)
		default:
			return values
		}
	}
}

// storedVersion returns the version record as "versionID/version" and its ID list.
func (f *grpFixture) storedVersion(table, entity string) (string, []string) {
	f.t.Helper()
	lvs, err := f.db.GetVersionSync(f.ctx, table, entity)
	if errs.ErrRecordNotFound.Is(err) {
		return "none", nil
	}
	f.must(err)
	return fmt.Sprintf("%s/%d", lvs.VersionID, lvs.Version), lvs.UIDList
}

func (f *grpFixture) wantGroupVersion(version string, ids ...string) {
	f.t.Helper()
	got, gotIDs := f.storedVersion(f.g.groupTableName(), grpMe)
	f.equal("joined group version", got, version)
	f.equal("joined group IDs", append([]string{}, gotIDs...), append([]string{}, ids...))
}

func (f *grpFixture) wantMemberVersion(groupID, version string, ids ...string) {
	f.t.Helper()
	got, gotIDs := f.storedVersion(f.g.groupAndMemberVersionTableName(), groupID)
	f.equal("member version", got, version)
	f.equal("member IDs", append([]string{}, gotIDs...), append([]string{}, ids...))
}

func (f *grpFixture) storedMembers(groupID string) map[string]string {
	f.t.Helper()
	members, err := f.db.GetGroupMemberListByGroupID(f.ctx, groupID)
	f.must(err)
	got := map[string]string{}
	for _, m := range members {
		got[m.UserID] = m.Nickname
	}
	return got
}

func (f *grpFixture) storedGroups() map[string]string {
	f.t.Helper()
	groups, err := f.db.GetJoinedGroupListDB(f.ctx)
	f.must(err)
	got := map[string]string{}
	for _, g := range groups {
		got[g.GroupID] = g.GroupName
	}
	return got
}

// notify handles a notification that carries tips.
func (f *grpFixture) notify(contentType int32, tips any) error {
	f.t.Helper()
	detail, err := json.Marshal(tips)
	f.must(err)
	content, err := json.Marshal(sdk_struct.NotificationElem{Detail: string(detail)})
	f.must(err)
	return f.g.doNotification(f.ctx, &sdkws.MsgData{ContentType: contentType, Content: content})
}

func grpLocalIDs(members []*model_struct.LocalGroupMember) []string {
	ids := []string{}
	for _, m := range members {
		ids = append(ids, m.UserID)
	}
	return ids
}

func grpGroupIDs(groups []*model_struct.LocalGroup) []string {
	ids := []string{}
	for _, g := range groups {
		ids = append(ids, g.GroupID)
	}
	return ids
}
