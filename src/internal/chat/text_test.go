package chat

import "testing"

// TestTextKeepsOrder checks that Text joins contents in order and UserText returns the latest user message.
func TestTextKeepsOrder(t *testing.T) {
	messages := []Message{
		{Role: "system", Content: "sys"},
		{Role: "user", Content: "one"},
		{Role: "assistant", Content: "two"},
	}
	if got := Text(messages); got != "sysonetwo" {
		t.Fatalf("Text = %q", got)
	}
	if got := UserText(messages); got != "one" {
		t.Fatalf("UserText = %q", got)
	}
}
