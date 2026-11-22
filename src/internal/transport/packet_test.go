package transport

import (
	"net"
	"sort"
	"testing"
	"time"
)

// two udp conns going through the same faults
func packetPair(t *testing.T, f *Faults) (net.PacketConn, net.PacketConn) {
	a, err := f.ListenPacket("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.ListenPacket("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// read packets until nothing arrives for 100ms
func readAll(c net.PacketConn) []byte {
	var got []byte
	buf := make([]byte, 16)
	for {
		c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		n, _, err := c.ReadFrom(buf)
		if err != nil {
			return got
		}
		got = append(got, buf[:n]...)
	}
}

// dup 100% -> every packet arrives twice
func TestPacketDuplicate(t *testing.T) {
	f := New(4)
	a, b := packetPair(t, f)
	f.SetDuplicate(1.0)

	for i := 0; i < 20; i++ {
		a.WriteTo([]byte{byte(i)}, b.LocalAddr())
	}
	if got := readAll(b); len(got) != 40 {
		t.Fatalf("got %d packets, want 40", len(got))
	}
}

// reorder -> all packets arrive, but not in send order
func TestPacketReorder(t *testing.T) {
	f := New(5)
	a, b := packetPair(t, f)
	f.SetReorder(0.5, 20*time.Millisecond)

	for i := 0; i < 50; i++ {
		a.WriteTo([]byte{byte(i)}, b.LocalAddr())
	}
	got := readAll(b)
	if len(got) != 50 {
		t.Fatalf("got %d packets, want 50", len(got))
	}
	if sort.SliceIsSorted(got, func(i, j int) bool { return got[i] < got[j] }) {
		t.Fatal("packets still in order")
	}
}

// partition b -> nothing gets through either way
func TestPacketPartition(t *testing.T) {
	f := New(6)
	a, b := packetPair(t, f)
	f.Partition(b.LocalAddr().String())

	a.WriteTo([]byte{1}, b.LocalAddr())
	b.WriteTo([]byte{2}, a.LocalAddr())
	if got := readAll(b); len(got) != 0 {
		t.Fatal("packet reached partitioned node")
	}
	if got := readAll(a); len(got) != 0 {
		t.Fatal("packet from partitioned node got through")
	}
}