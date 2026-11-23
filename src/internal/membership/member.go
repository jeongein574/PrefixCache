// swim member state, higher incarnation wins, then alive < suspect < dead

package membership

type State int

const (
	Alive State = iota
	Suspect
	Dead
)

func (s State) String() string {
	return [...]string{"alive", "suspect", "dead"}[s]
}

type Member struct {
	Addr        string
	Incarnation uint64
	State       State
	Role        string
}

func newer(a, b Member) bool {
	if a.Incarnation != b.Incarnation {
		return b.Incarnation > a.Incarnation
	}
	return b.State > a.State
}
