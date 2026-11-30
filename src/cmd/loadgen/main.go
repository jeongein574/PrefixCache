package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"p3/internal/chat"
)

// main replays several multi-turn chats against the gateway and prints TTFT plus prefill counts.
func main() {
	url := flag.String("url", "http://127.0.0.1:8080/v1/chat/completions", "gateway chat completions URL")
	conversations := flag.Int("conversations", 4, "conversations that share one system prompt")
	turns := flag.Int("turns", 2, "user turns per conversation")
	prompts := flag.Int("prompts", 1, "different system prompts, picked with zipf")
	rate := flag.Float64("rate", 0, "new conversations per second (poisson), 0 runs them one at a time")
	seed := flag.Int64("seed", 1, "random seed so runs repeat")
	flag.Parse()

	rng := rand.New(rand.NewSource(*seed))
	var zipf *rand.Zipf
	if *prompts > 1 {
		zipf = rand.NewZipf(rng, 1.1, 1, uint64(*prompts-1))
	}
	client := &http.Client{Timeout: 30 * time.Second}

	var mu sync.Mutex
	var wg sync.WaitGroup
	var requests int
	var sumTTFT time.Duration
	var sumRecomputed int

	run := func(c, p int) {
		history := []chat.Message{{Role: "system", Content: systemPrompt(p)}}
		for turn := 1; turn <= *turns; turn++ {
			// Each turn keeps the earlier messages, so later requests share a longer prefix.
			history = append(history, chat.Message{
				Role:    "user",
				Content: pad(fmt.Sprintf("c%dt%d", c, turn), 64),
			})
			line, err := one(client, *url, c, turn, history)
			if err != nil {
				mu.Lock()
				fmt.Printf("{\"conv\":%d,\"turn\":%d,\"error\":%q,\"t_ms\":%d}\n", c, turn, err.Error(), time.Since(begin).Milliseconds())
				mu.Unlock()
				continue
			}
			mu.Lock()
			fmt.Println(line.json)
			requests++
			sumTTFT += line.ttft
			sumRecomputed += line.recomputed
			mu.Unlock()
		}
	}

	for c := 0; c < *conversations; c++ {
		p := 0
		if zipf != nil {
			p = int(zipf.Uint64())
		}
		if *rate <= 0 {
			run(c, p)
			continue
		}
		wg.Add(1)
		go func(c, p int) {
			defer wg.Done()
			run(c, p)
		}(c, p)
		time.Sleep(time.Duration(rng.ExpFloat64() / *rate * float64(time.Second)))
	}
	wg.Wait()

	avg := time.Duration(0)
	if requests > 0 {
		avg = sumTTFT / time.Duration(requests)
	}
	summary, err := json.Marshal(map[string]any{
		"summary":     true,
		"requests":    requests,
		"ttft_ms_avg": avg.Milliseconds(),
		"recomputed":  sumRecomputed,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(summary))
}

// different text per prompt id, 8 blocks long
func systemPrompt(p int) string {
	return strings.Repeat(fmt.Sprintf("sys%04d|", p), 64)
}

var begin = time.Now()

type result struct {
	json       string
	ttft       time.Duration
	recomputed int
}

// one posts one chat completion, measures time until the first byte, then drains the rest of the stream.
func one(client *http.Client, url string, conv, turn int, messages []chat.Message) (result, error) {
	body, err := json.Marshal(chat.Request{Messages: messages})
	if err != nil {
		return result{}, err
	}
	start := time.Now()
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return result{}, err
	}
	defer resp.Body.Close()
	// TTFT stops at the first byte. Later tokens are discarded; only the prefill headers are kept.
	buf := make([]byte, 1)
	if _, err := resp.Body.Read(buf); err != nil && err != io.EOF {
		return result{}, err
	}
	ttft := time.Since(start)
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return result{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return result{}, fmt.Errorf("status %d", resp.StatusCode)
	}
	memory := atoiHeader(resp.Header.Get(chat.HeaderMemory))
	store := atoiHeader(resp.Header.Get(chat.HeaderStore))
	recomputed := atoiHeader(resp.Header.Get(chat.HeaderRecomputed))
	encoded, err := json.Marshal(map[string]any{
		"conv":       conv,
		"turn":       turn,
		"t_ms":       start.Sub(begin).Milliseconds(),
		"ttft_ms":    ttft.Milliseconds(),
		"memory":     memory,
		"store":      store,
		"recomputed": recomputed,
	})
	if err != nil {
		return result{}, err
	}
	return result{json: string(encoded), ttft: ttft, recomputed: recomputed}, nil
}

// pad grows text to n bytes so each user turn hashes as one full block.
func pad(text string, n int) string {
	if len(text) >= n {
		return text[:n]
	}
	return text + strings.Repeat("x", n-len(text))
}

// atoiHeader parses a prefill count header. A missing or bad value counts as zero.
func atoiHeader(v string) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0
	}
	return n
}
