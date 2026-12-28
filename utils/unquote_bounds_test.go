package utils

import "testing"

func TestUnquoteBoundsAndInvalidHex(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"", ""},
		{`"`, `"`},
		{"'", "'"},
		{"'''", "'''"},
		{"''''", "''''"},
		{"'''''", "'''''"},
		{"''''''", ""},
		// Invalid \x escape after an earlier escape must copy in[i] ('\'), not in[j].
		{`"\n\xZZ"`, "\n\\xZZ"},
	} {
		if got := Unquote(tc.in); got != tc.want {
			t.Errorf("Unquote(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	if got := Unquote_ident("`"); got != "`" {
		t.Errorf("Unquote_ident(%q) = %q, want %q", "`", got, "`")
	}
}
