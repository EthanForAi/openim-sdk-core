package open_im_sdk_callback

import (
	"encoding/json"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
)

type friendRecorder struct{ name, data string }

func (r *friendRecorder) OnFriendApplicationAdded(s string) { r.name, r.data = "application added", s }
func (r *friendRecorder) OnFriendApplicationDeleted(s string) {
	r.name, r.data = "application deleted", s
}
func (r *friendRecorder) OnFriendApplicationAccepted(s string) { r.name, r.data = "accepted", s }
func (r *friendRecorder) OnFriendApplicationRejected(s string) { r.name, r.data = "rejected", s }
func (r *friendRecorder) OnFriendAdded(s string)               { r.name, r.data = "friend added", s }
func (r *friendRecorder) OnFriendDeleted(s string)             { r.name, r.data = "friend deleted", s }
func (r *friendRecorder) OnFriendInfoChanged(s string)         { r.name, r.data = "friend changed", s }
func (r *friendRecorder) OnBlackAdded(s string)                { r.name, r.data = "black added", s }
func (r *friendRecorder) OnBlackDeleted(s string)              { r.name, r.data = "black deleted", s }

func TestFriendshipListener_ForwardsEachEventAsJSON(t *testing.T) {
	current := &friendRecorder{}
	l := NewOnFriendshipListenerSdk(func() OnFriendshipListener { return current })
	req := model_struct.LocalFriendRequest{FromUserID: "alice", ToUserID: "bob", ReqMsg: "hi \"bob\""}
	friend := model_struct.LocalFriend{FriendUserID: "bob", Remark: "B"}
	black := model_struct.LocalBlack{BlockUserID: "carol"}
	for name, c := range map[string]struct {
		call        func()
		field, want string
	}{
		"application added":   {func() { l.OnFriendApplicationAdded(req) }, "reqMsg", req.ReqMsg},
		"application deleted": {func() { l.OnFriendApplicationDeleted(req) }, "fromUserID", "alice"},
		"accepted":            {func() { l.OnFriendApplicationAccepted(req) }, "toUserID", "bob"},
		"rejected":            {func() { l.OnFriendApplicationRejected(req) }, "toUserID", "bob"},
		"friend added":        {func() { l.OnFriendAdded(friend) }, "userID", "bob"},
		"friend deleted":      {func() { l.OnFriendDeleted(friend) }, "userID", "bob"},
		"friend changed":      {func() { l.OnFriendInfoChanged(friend) }, "remark", "B"},
		"black added":         {func() { l.OnBlackAdded(black) }, "blockUserID", "carol"},
		"black deleted":       {func() { l.OnBlackDeleted(black) }, "blockUserID", "carol"},
	} {
		t.Run(name, func(t *testing.T) {
			current = &friendRecorder{} // a listener set later is used at once
			c.call()
			var data map[string]any
			if err := json.Unmarshal([]byte(current.data), &data); err != nil {
				t.Fatal(err)
			}
			if current.name != name || data[c.field] != c.want {
				t.Fatalf("event %q with %v, want %s = %q", current.name, data, c.field, c.want)
			}
		})
	}
}
