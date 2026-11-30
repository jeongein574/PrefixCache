package history

import "fmt"

// K1 a found get returns exactly the bytes put under that key
func CheckIntegrity(evs []Event) []string {
	put := map[[32]byte]map[[32]byte]bool{} // key to checksums put
	var bad []string
	for _, e := range evs {
		switch e.Op {
		case "write", "put":
			if put[e.Key] == nil {
				put[e.Key] = map[[32]byte]bool{}
			}
			put[e.Key][e.Sum] = true
		case "get":
			if e.Found && !put[e.Key][e.Sum] {
				bad = append(bad, fmt.Sprintf("K1 get %v returned bytes never put", e.Key))
			}
		}
	}
	return bad
}

// K2 prefix n means a put of each of the first n keys started before it ran
func CheckPrefix(evs []Event) []string {
	stored := map[[32]byte]bool{}
	var bad []string
	for _, e := range evs {
		switch e.Op {
		case "write":
			stored[e.Key] = true
		case "put":
			if e.N > 0 {
				stored[e.Key] = true
			}
		case "prefix":
			for i := 0; i < e.N && i < len(e.Keys); i++ {
				if !stored[e.Keys[i]] {
					bad = append(bad, fmt.Sprintf("K2 prefix said %d but block %d was never stored", e.N, i))
					break
				}
			}
		}
	}
	return bad
}

// K3 a block on both replicas isn't reported missing by a replica after at most one crash
// timeouts, drops and partitions can still cause misses (allowed by K4)
func CheckDurability(evs []Event) []string {
	type info struct{ crashes, faults int }
	since := map[[32]byte]*info{} // fully replicated keys
	var bad []string
	for _, e := range evs {
		switch e.Op {
		case "put":
			if e.N >= 2 {
				since[e.Key] = &info{}
			}
		case "crash":
			for _, s := range since {
				s.crashes++
			}
		case "fault":
			for _, s := range since {
				s.faults++
			}
		case "get":
			s := since[e.Key]
			if s != nil && !e.Found && e.N > 0 && s.crashes <= 1 && s.faults == 0 {
				bad = append(bad, fmt.Sprintf("K3 lost %v after %d crash", e.Key, s.crashes))
			}
		}
	}
	return bad
}

// K5 the same prompt always gives the same output
func CheckSameOutput(evs []Event) []string {
	first := map[string][32]byte{}
	var bad []string
	for _, e := range evs {
		if e.Op != "prefill" {
			continue
		}
		prompt := fmt.Sprint(e.Keys)
		if want, ok := first[prompt]; !ok {
			first[prompt] = e.Sum
		} else if want != e.Sum {
			bad = append(bad, "K5 same prompt gave different output")
		}
	}
	return bad
}

func CheckAll(evs []Event) []string {
	var bad []string
	bad = append(bad, CheckIntegrity(evs)...)
	bad = append(bad, CheckPrefix(evs)...)
	bad = append(bad, CheckDurability(evs)...)
	bad = append(bad, CheckSameOutput(evs)...)
	return bad
}