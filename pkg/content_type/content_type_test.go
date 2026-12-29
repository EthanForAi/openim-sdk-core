package content_type

import "testing"

func TestGetType(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   []string
		want string
	}{
		{"extension", []string{"png"}, "image/png"}, {"with dot", []string{".jpg"}, "image/jpeg"}, {"upper case", []string{".PNG"}, "image/png"},
		{"single letter with dot", []string{".c"}, "text/x-csrc"}, {"ready made type", []string{"image/custom"}, "image/custom"},
		{"first known value wins", []string{"", "unknown", "mp4", "png"}, "video/mp4"}, {"type before extension", []string{"a/b", "png"}, "a/b"},
		{"slash at the start", []string{"/png"}, ""}, {"slash at the end", []string{"png/"}, ""}, {"unknown", []string{"xyz"}, ""},
		{"file name is not an extension", []string{"a.png"}, ""}, {"double dot", []string{"..png"}, ""}, {"only dot", []string{"."}, ""}, {"none", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetType(tc.in...); got != tc.want {
				t.Errorf("GetType(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// KNOWN ISSUE, current behavior. Values of one character are skipped, so the table entries "c" and "h" only work with a dot.
// Right behavior: "c" and ".c" give the same type.
func TestKnownIssue_GetTypeIgnoresSingleLetterExtension(t *testing.T) {
	if c, h := GetType("c"), GetType("h"); c != "" || h != "" {
		t.Errorf("c = %q, h = %q, the issue is fixed", c, h)
	}
}
