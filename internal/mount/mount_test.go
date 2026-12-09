package mount

import "testing"

func TestClaim(t *testing.T) {
	first, second := new(State), new(State)
	if !Claim(first) || Claim(first) || !Claim(second) {
		t.Fatal("each state allows exactly one claim")
	}
}
