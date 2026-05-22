// Command agent is M11's Knowledge Twin demo: fetch /entities/{id}/context from
// the running Chronograph API, hand the payload to Gemini 2.5 Flash-Lite, and
// ask which downstream services should be paused to limit blast radius.
//
// The value isn't the LLM glue — it's that one /context call gives the model
// everything it needs (live state, relationships, causal chain, rules fired)
// in a single JSON document.
//
// Why Gemini 2.5 Flash-Lite: free tier via AI Studio is generous enough that a
// portfolio demo costs $0 to run. The agent loop itself is provider-agnostic;
// swapping for Claude/GPT is a 5-line change.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"google.golang.org/genai"
)

const systemPrompt = `You are an SRE assistant analyzing a Knowledge Twin payload from
ChronoGraph, an event-sourced system that tracks live state, relationships, and the
causal chain of incidents.

Given the JSON context for one entity, identify which downstream services (if any)
should be paused or throttled to limit blast radius. Be concrete: cite the entity
IDs, the relationship that connects them, and the rule firing or state field that
motivates the recommendation. If no action is warranted, say so.

Respond in under 200 words, plain text, no markdown headers.`

func main() {
	entity := flag.String("entity", "payment-api", "entity id to inspect")
	apiURL := flag.String("api", "http://localhost:8080", "chronograph base url")
	flag.Parse()

	apiKey := os.Getenv("GEMINI_API_KEY")
	if apiKey == "" {
		log.Fatal("GEMINI_API_KEY is not set (get one free at https://aistudio.google.com/apikey)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	payload, err := fetchContext(ctx, *apiURL, *entity)
	if err != nil {
		log.Fatalf("fetch /context: %v", err)
	}
	fmt.Printf("=== ChronoGraph context for %q (%d bytes) ===\n\n", *entity, len(payload))

	client, err := genai.NewClient(ctx, &genai.ClientConfig{
		APIKey:  apiKey,
		Backend: genai.BackendGeminiAPI,
	})
	if err != nil {
		log.Fatalf("gemini client: %v", err)
	}

	resp, err := client.Models.GenerateContent(
		ctx,
		"gemini-2.5-flash-lite",
		genai.Text("Knowledge Twin context (JSON):\n\n"+string(payload)),
		&genai.GenerateContentConfig{
			SystemInstruction: &genai.Content{Parts: []*genai.Part{{Text: systemPrompt}}},
		},
	)
	if err != nil {
		log.Fatalf("gemini: %v", err)
	}

	fmt.Println("=== Gemini's recommendation ===")
	fmt.Println(resp.Text())
	if u := resp.UsageMetadata; u != nil {
		fmt.Printf("\n[tokens: in=%d out=%d]\n", u.PromptTokenCount, u.CandidatesTokenCount)
	}
}

func fetchContext(ctx context.Context, base, entity string) ([]byte, error) {
	url := fmt.Sprintf("%s/entities/%s/context", base, entity)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}
	return body, nil
}
