package sdkerrs

import (
	"errors"
	"testing"

	"github.com/openimsdk/tools/errs"
)

// The numbers are part of the public interface: apps compare them.
func TestPredefinedErrorCodes(t *testing.T) {
	seen := map[int]string{}
	for _, tc := range []struct {
		err  errs.CodeError
		code int
	}{
		{ErrNetwork, 10000}, {ErrNetworkTimeOut, 10001}, {ErrArgs, 10002}, {ErrCtxDeadline, 10003}, {ErrSdkInternal, 10006}, {ErrSDKNotInit, 10008},
		{ErrSDKNotLogin, 10009}, {ErrUserIDNotFound, 10100}, {ErrLoginOut, 10101}, {ErrLoginRepeat, 10102}, {ErrFileNotFound, 10200},
		{ErrMsgDeCompression, 10201}, {ErrMsgDecodeBinaryWs, 10202}, {ErrMsgBinaryTypeNotSupport, 10203}, {ErrMsgRepeated, 10204},
		{ErrMsgContentTypeNotSupport, 10205}, {ErrMsgHasNoSeq, 10206}, {ErrMsgHasDeleted, 10207}, {ErrNotSupportOpt, 10301}, {ErrNotSupportType, 10302},
		{ErrUnreadCount, 10303}, {ErrGroupIDNotFound, 10400}, {ErrGroupType, 10401}, {ErrCancelUploadingFile, 10500},
	} {
		if tc.err.Code() != tc.code || tc.err.Msg() == "" {
			t.Errorf("%q has code %d, want %d", tc.err.Msg(), tc.err.Code(), tc.code)
		}
		if other, ok := seen[tc.err.Code()]; ok {
			t.Errorf("%q and %q share code %d", other, tc.err.Msg(), tc.err.Code())
		}
		seen[tc.err.Code()] = tc.err.Msg()
	}
}

func TestNewAndWrapKeepCode(t *testing.T) {
	err := New(1234, "message", "detail")
	if err.Code() != 1234 || err.Msg() != "message" || err.Detail() != "detail" {
		t.Errorf("error = %v", err)
	}
	for _, wrapped := range []error{Wrap(err), WrapMsg(err, "while testing", "key", 1), ErrArgs.WrapMsg("empty ID")} {
		var code errs.CodeError
		if !errors.As(wrapped, &code) {
			t.Errorf("%v lost its code", wrapped)
		}
	}
	if !ErrArgs.Is(ErrArgs.WrapMsg("empty ID")) || ErrArgs.Is(ErrNetwork.WrapMsg("down")) {
		t.Error("Is must compare the code")
	}
	if Wrap(nil) != nil || WrapMsg(nil, "x") != nil {
		t.Error("wrapping nil must stay nil")
	}
}
