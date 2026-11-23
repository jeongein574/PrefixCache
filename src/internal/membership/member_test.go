package membership

import "testing"

func TestNewerRules(t *testing.T) {
	alive5 := Member{"a", 5, Alive, ""}
	cases := []struct {
		update Member
		want   bool
	}{
		{Member{"a", 5, Suspect, ""}, true}, // worse state
		{Member{"a", 5, Dead, ""}, true},
		{Member{"a", 5, Alive, ""}, false}, // same
		{Member{"a", 4, Dead, ""}, false},  // old inc
		{Member{"a", 6, Alive, ""}, true},  // refute
	}
	for _, c := range cases {
		if got := newer(alive5, c.update); got != c.want {
			t.Errorf("%v -> %v: got %v", alive5, c.update, got)
		}
	}
	if !newer(Member{"a", 5, Dead, ""}, Member{"a", 6, Alive, ""}) {
		t.Error("restart should beat dead")
	}
}
