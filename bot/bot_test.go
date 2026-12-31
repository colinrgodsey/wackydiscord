package bot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	agentv1 "github.com/colinrgodsey/wackypub/pkg/agent/v1"
	"google.golang.org/genai"
)

func TestSplitDiscordMessage(t *testing.T) {
	t.Run("empty or whitespace", func(t *testing.T) {
		if chunks := SplitDiscordMessage(""); len(chunks) != 0 {
			t.Errorf("expected 0 chunks for empty string, got %d", len(chunks))
		}
		if chunks := SplitDiscordMessage("   \n\n  "); len(chunks) != 0 {
			t.Errorf("expected 0 chunks for whitespace, got %d", len(chunks))
		}
	})

	t.Run("short message", func(t *testing.T) {
		msg := "Hello world"
		chunks := SplitDiscordMessage(msg)
		if len(chunks) != 1 || chunks[0] != msg {
			t.Errorf("expected 1 chunk %q, got %+v", msg, chunks)
		}
	})

	t.Run("splits on paragraph break", func(t *testing.T) {
		p1 := strings.Repeat("A", 1200)
		p2 := strings.Repeat("B", 1200)
		full := p1 + "\n\n" + p2
		chunks := SplitDiscordMessage(full, 2000)
		if len(chunks) != 2 {
			t.Fatalf("expected 2 chunks, got %d", len(chunks))
		}
		if chunks[0] != p1 {
			t.Errorf("chunk 0 mismatch: len %d vs %d", len(chunks[0]), len(p1))
		}
		if chunks[1] != p2 {
			t.Errorf("chunk 1 mismatch: len %d vs %d", len(chunks[1]), len(p2))
		}
	})

	t.Run("splits on line break", func(t *testing.T) {
		l1 := strings.Repeat("X", 1500)
		l2 := strings.Repeat("Y", 1000)
		full := l1 + "\n" + l2
		chunks := SplitDiscordMessage(full, 2000)
		if len(chunks) != 2 {
			t.Fatalf("expected 2 chunks, got %d", len(chunks))
		}
		if chunks[0] != l1 {
			t.Errorf("chunk 0 mismatch")
		}
		if chunks[1] != l2 {
			t.Errorf("chunk 1 mismatch")
		}
	})

	t.Run("splits continuous word when exceeding limit", func(t *testing.T) {
		huge := strings.Repeat("Z", 4500)
		chunks := SplitDiscordMessage(huge, 2000)
		if len(chunks) != 3 {
			t.Fatalf("expected 3 chunks, got %d", len(chunks))
		}
		for i, c := range chunks {
			if len(c) > 2000 {
				t.Errorf("chunk %d exceeded limit: len %d", i, len(c))
			}
		}
	})
}

func TestStatePersistenceAndConcurrency(t *testing.T) {
	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")

	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b1 := &ChannelBinding{
		ChannelID:    "chan_100",
		AgentID:      "bob",
		GuildID:      "guild_1",
		Verbose:      true,
		WebhookID:    "wh_1",
		WebhookToken: "tok_1",
		LastSeq:      7,
	}

	if err := st.SetBinding(b1); err != nil {
		t.Fatalf("SetBinding failed: %v", err)
	}

	// Verify lookup
	got := st.GetBinding("chan_100")
	if got == nil || got.AgentID != "bob" || !got.Verbose {
		t.Fatalf("unexpected binding retrieved: %+v", got)
	}

	// Verify persistence to disk by reading with new instance
	st2, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState re-read failed: %v", err)
	}
	got2 := st2.GetBinding("chan_100")
	if got2 == nil || got2.AgentID != "bob" || got2.LastSeq != 7 {
		t.Fatalf("re-read state mismatch: %+v", got2)
	}

	// Concurrent writes
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			chanID := filepath.Join("chan", string(rune('0'+idx)))
			_ = st.SetBinding(&ChannelBinding{
				ChannelID: chanID,
				AgentID:   "bob",
			})
		}(i)
	}
	wg.Wait()

	if len(st.GetAllBindings()) < 20 {
		t.Errorf("expected at least 20 bindings, got %d", len(st.GetAllBindings()))
	}

	// Remove binding
	if err := st.RemoveBinding("chan_100"); err != nil {
		t.Fatalf("RemoveBinding failed: %v", err)
	}
	if st.GetBinding("chan_100") != nil {
		t.Errorf("expected chan_100 to be removed")
	}
}

func TestState_ChannelLocks(t *testing.T) {
	st, err := NewState(filepath.Join(t.TempDir(), ".wackydiscord.json"))
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	// 1. Lazy creation & unlock execution for LockChannelSync
	unlock1 := st.LockChannelSync("chan_a")
	if unlock1 == nil {
		t.Fatal("expected non-nil unlock function")
	}
	unlock1()

	// 2. Different channels get independent locks and can be acquired concurrently
	unlockA := st.LockChannelSync("chan_a")
	unlockB := st.LockChannelSync("chan_b")

	// Both chan_a and chan_b held simultaneously without deadlock
	unlockA()
	unlockB()

	// 3. Same channel blocks until unlocked
	locked := make(chan struct{})
	unlocked := make(chan struct{})
	done := make(chan struct{})

	unlockMain := st.LockChannelSync("chan_c")
	go func() {
		close(locked)
		unlockSecond := st.LockChannelSync("chan_c")
		close(unlocked)
		unlockSecond()
		close(done)
	}()

	<-locked
	select {
	case <-unlocked:
		t.Fatal("second LockChannelSync should have blocked while chan_c was held")
	case <-time.After(50 * time.Millisecond):
		// Expected to still be blocked
	}

	unlockMain()

	select {
	case <-done:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for second LockChannelSync to acquire lock after unlock")
	}

	// 4. Decoupled locks: LockChannelTurn and LockChannelSync for the same channel can be acquired concurrently
	unlockTurn := st.LockChannelTurn("chan_d")
	unlockSync := st.LockChannelSync("chan_d")
	unlockTurn()
	unlockSync()

	// 5. Lazy creation & unlock execution for LockChannelDrain
	unlockDrain := st.LockChannelDrain("chan_e")
	if unlockDrain == nil {
		t.Fatal("expected non-nil drain unlock function")
	}
	unlockDrain()

	// 6. Decoupled locks: LockChannelTurn, LockChannelSync, and LockChannelDrain can be acquired concurrently
	unlockTurn = st.LockChannelTurn("chan_f")
	unlockSync = st.LockChannelSync("chan_f")
	unlockDrain = st.LockChannelDrain("chan_f")
	unlockTurn()
	unlockSync()
	unlockDrain()

	// 7. LockChannelDrain blocks concurrently on same channel
	drainLocked := make(chan struct{})
	drainUnlocked := make(chan struct{})
	drainDone := make(chan struct{})

	drainMain := st.LockChannelDrain("chan_g")
	go func() {
		close(drainLocked)
		drainSecond := st.LockChannelDrain("chan_g")
		close(drainUnlocked)
		drainSecond()
		close(drainDone)
	}()

	<-drainLocked
	select {
	case <-drainUnlocked:
		t.Fatal("second LockChannelDrain should have blocked while chan_g was held")
	case <-time.After(50 * time.Millisecond):
	}

	drainMain()
	select {
	case <-drainDone:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for second LockChannelDrain to acquire lock after unlock")
	}
}

func TestComputeTurnHash(t *testing.T) {
	t1 := &genai.Content{
		Role: "user",
		Parts: []*genai.Part{
			{Text: "hello world"},
		},
	}
	t2 := &genai.Content{
		Role: "user",
		Parts: []*genai.Part{
			{Text: "hello world"},
		},
	}
	t3 := &genai.Content{
		Role: "model",
		Parts: []*genai.Part{
			{Text: "hello world"},
		},
	}

	h1 := ComputeTurnHash(t1)
	h2 := ComputeTurnHash(t2)
	h3 := ComputeTurnHash(t3)

	if h1 == "" || h2 == "" || h3 == "" {
		t.Fatalf("hashes should not be empty")
	}
	if h1 != h2 {
		t.Errorf("identical turns should have identical hashes: %q vs %q", h1, h2)
	}
	if h1 == h3 {
		t.Errorf("different roles should produce different hashes")
	}
}

func TestDiffUnsyncedTurns(t *testing.T) {
	turn := func(role, text string, seq int64) TurnWithSeq {
		return TurnWithSeq{Content: &genai.Content{Role: role, Parts: []*genai.Part{{Text: text}}}, Seq: seq}
	}
	t1, t2 := turn("user", "t1", 1), turn("model", "t2", 2)
	t3, t4 := turn("user", "t3", 3), turn("model", "t4", 4)
	full := []TurnWithSeq{t1, t2, t3, t4}

	t.Run("empty session leaves the cursor where it was", func(t *testing.T) {
		unsynced, seq, gap := DiffUnsyncedTurns(nil, 9)
		if len(unsynced) != 0 || seq != 9 || gap != 0 {
			t.Errorf("empty session: unsynced=%d seq=%d gap=%d", len(unsynced), seq, gap)
		}
	})

	t.Run("no cursor adopts the newest seq and posts nothing", func(t *testing.T) {
		unsynced, seq, gap := DiffUnsyncedTurns(full, 0)
		if len(unsynced) != 0 || seq != 4 || gap != 0 {
			t.Errorf("cold start must not replay: unsynced=%d seq=%d gap=%d", len(unsynced), seq, gap)
		}
	})

	t.Run("turns past the cursor are returned oldest first", func(t *testing.T) {
		unsynced, seq, gap := DiffUnsyncedTurns(full, 2)
		if len(unsynced) != 2 || unsynced[0].Seq != 3 || unsynced[1].Seq != 4 || seq != 4 || gap != 0 {
			t.Errorf("expected t3,t4 then seq=4 gap=0, got %v seq=%d gap=%d", unsynced, seq, gap)
		}
	})

	t.Run("rewritten prefix is reported as a gap not replayed", func(t *testing.T) {
		// Compaction replaced the head of the session: only seq 3 and 4 survive.
		unsynced, seq, gap := DiffUnsyncedTurns([]TurnWithSeq{t3, t4}, 1)
		if gap != 1 {
			t.Errorf("expected a one-turn gap for the vanished seq 2, got %d", gap)
		}
		if len(unsynced) != 2 || seq != 4 {
			t.Errorf("surviving turns must still sync: unsynced=%d seq=%d", len(unsynced), seq)
		}
	})

	t.Run("a session shorter than the cursor posts nothing and holds it", func(t *testing.T) {
		unsynced, seq, gap := DiffUnsyncedTurns([]TurnWithSeq{t1, t2}, 4)
		if len(unsynced) != 0 || seq != 4 || gap != 0 {
			t.Errorf("rollback must not lower the cursor: unsynced=%d seq=%d gap=%d", len(unsynced), seq, gap)
		}
	})
}

func TestFormattingHelpers(t *testing.T) {
	t.Run("FormatUserBackfillMessage", func(t *testing.T) {
		turn := &genai.Content{
			Role: "user",
			Parts: []*genai.Part{
				{Text: "Line 1\nLine 2"},
			},
		}
		formatted := FormatUserBackfillMessage(turn)
		expected := "> 👤 **[User Turn]**\n> Line 1\n> Line 2"
		if formatted != expected {
			t.Errorf("expected %q, got %q", expected, formatted)
		}
	})

	t.Run("FormatAssistantBackfillMessage ignores thoughts", func(t *testing.T) {
		turn := &genai.Content{
			Role: "model",
			Parts: []*genai.Part{
				{Text: "Internal thought process", Thought: true},
				{Text: "Hello there!"},
			},
		}
		formatted := FormatAssistantBackfillMessage(turn)
		if formatted != "Hello there!" {
			t.Errorf("expected %q, got %q", "Hello there!", formatted)
		}
	})

	t.Run("ExpandScratchpadSentinels", func(t *testing.T) {
		wsDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(wsDir, RootMarkerFile), []byte(""), 0644); err != nil {
			t.Fatalf("failed writing root marker: %v", err)
		}
		bobDir := filepath.Join(wsDir, "bob")
		if err := os.MkdirAll(bobDir, 0755); err != nil {
			t.Fatalf("failed creating bobDir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
			t.Fatalf("failed writing AGENTS.md: %v", err)
		}

		origCwd, _ := os.Getwd()
		if err := os.Chdir(wsDir); err != nil {
			t.Fatalf("failed to chdir to wsDir: %v", err)
		}
		defer os.Chdir(origCwd)

		sdk := newFakeAgent(wsDir)

		// Create scratchpad entries
		resp1, err := sdk.CreateScratchpad(context.Background(), &agentv1.CreateScratchpadRequest{
			AgentId:   "bob",
			Text:      "The rain fell heavily across Neo-Tokyo.",
			CreatedBy: "test",
		})
		if err != nil {
			t.Fatalf("CreateScratchpad failed: %v", err)
		}
		entry1 := resp1.GetEntry()
		resp2, err := sdk.CreateScratchpad(context.Background(), &agentv1.CreateScratchpadRequest{
			AgentId:   "bob",
			Text:      "A shadow stepped out from the alley.",
			CreatedBy: "test",
		})
		if err != nil {
			t.Fatalf("CreateScratchpad failed: %v", err)
		}
		entry2 := resp2.GetEntry()

		// 1. Single sentinel expansion
		rawText1 := fmt.Sprintf("Prologue:\n<SCRATCHPAD_EXPAND id=%q />", entry1.GetEntryId())
		expanded1 := ExpandScratchpadSentinels(sdk, "bob", "", rawText1)
		expected1 := fmt.Sprintf("Prologue:\n%s", "The rain fell heavily across Neo-Tokyo.")
		if expanded1 != expected1 {
			t.Errorf("expected %q, got %q", expected1, expanded1)
		}

		// 2. Multiple sentinels with mixed case and quote styles
		rawText2 := fmt.Sprintf("Chapter 1:\n<SCRATCHPAD_EXPAND id=%q/>\nChapter 2:\n<scratchpad_expand id='%s' />", entry1.GetEntryId(), entry2.GetEntryId())
		expanded2 := ExpandScratchpadSentinels(sdk, "bob", "", rawText2)
		expected2 := "Chapter 1:\nThe rain fell heavily across Neo-Tokyo.\nChapter 2:\nA shadow stepped out from the alley."
		if expanded2 != expected2 {
			t.Errorf("expected %q, got %q", expected2, expanded2)
		}

		// 3. Graceful fallback on missing/invalid ID
		rawText3 := "Unknown entry: <SCRATCHPAD_EXPAND id=\"nonexistent\" />"
		expanded3 := ExpandScratchpadSentinels(sdk, "bob", "", rawText3)
		if expanded3 != rawText3 {
			t.Errorf("expected missing ID to remain unexpanded %q, got %q", rawText3, expanded3)
		}

		// 4. Pass-through for text without sentinels
		plainText := "Just a normal conversational turn."
		if s := ExpandScratchpadSentinels(sdk, "bob", "", plainText); s != plainText {
			t.Errorf("expected unchanged text, got %q", s)
		}

		// 5. Mixed-case sentinel: the gate used to check only two exact spellings
		// while the regex was (?i) - <Scratchpad_Expand> slipped the gate and never
		// expanded. The gate is now case-insensitive.
		rawText4 := fmt.Sprintf("Mixed case: <Scratchpad_Expand id=%q />", entry1.GetEntryId())
		expanded4 := ExpandScratchpadSentinels(sdk, "bob", "", rawText4)
		expected4 := "Mixed case: The rain fell heavily across Neo-Tokyo."
		if expanded4 != expected4 {
			t.Errorf("expected mixed-case sentinel to expand: got %q, want %q", expanded4, expected4)
		}
	})
}

func TestSessionFeedWatchLifecycle(t *testing.T) {
	tmpDir := t.TempDir()
	agentDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(agentDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")

	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}
	if err := st.SetBinding(&ChannelBinding{ChannelID: "chan_1", AgentID: "bob"}); err != nil {
		t.Fatalf("SetBinding failed: %v", err)
	}

	b := &Bot{WsDir: tmpDir, State: st, Client: newFakeAgent(tmpDir)}
	feed := newSessionFeed(b)
	defer feed.close()

	feed.watch("bob")
	feed.watch("bob")
	feed.mu.Lock()
	watched := feed.want["bob"]
	feed.mu.Unlock()
	if !watched {
		t.Errorf("expected bob to be watched after binding")
	}

	// Unwatching something never watched must not disturb the agents that are.
	feed.unwatch("nonexistent")
	feed.mu.Lock()
	stillWatched := feed.want["bob"]
	feed.mu.Unlock()
	if !stillWatched {
		t.Errorf("expected bob to still be watched")
	}

	_ = st.RemoveBinding("chan_1")
	feed.unwatch("bob")
	feed.mu.Lock()
	watchedAfter := feed.want["bob"]
	feed.mu.Unlock()
	if watchedAfter {
		t.Errorf("expected bob to be unwatched after removing binding")
	}
}

func TestPendingUserEchoSuppression(t *testing.T) {
	prevTurn := genai.NewContentFromText("prev message", "model")

	userMsg := "What is the status of sector 7?"
	userTurn := genai.NewContentFromText(userMsg, "user")
	userHash := ComputeTurnHash(userTurn)

	binding := &ChannelBinding{
		ChannelID: "chan_10",
		AgentID:   "bob",
	}
	binding.AddPendingUserHash(userHash)

	turns := []TurnWithSeq{{Content: prevTurn, Seq: 1}, {Content: userTurn, Seq: 2}}
	unsynced, _, _ := DiffUnsyncedTurns(turns, 1)
	if len(unsynced) != 1 {
		t.Fatalf("expected 1 unsynced turn, got %d", len(unsynced))
	}

	// Verify matching and consumption
	turnHash := ComputeTurnHash(unsynced[0].Content)
	if !binding.ConsumePendingUserHash(turnHash) {
		t.Errorf("expected turnHash to match and be consumed from PendingUserHashes")
	}
	if binding.ConsumePendingUserHash(turnHash) {
		t.Errorf("expected second consumption of same turnHash to fail")
	}
}

func TestNewBot_WorkspaceValidation(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Missing WACKYPUB_ROOT -> should fail
	_, err := NewBot(Config{
		Token:        "dummy_token",
		WorkspaceDir: tmpDir,
	})
	if err == nil {
		t.Fatalf("expected NewBot to fail on workspace missing WACKYPUB_ROOT marker file")
	}
	if !strings.Contains(err.Error(), "missing WACKYPUB_ROOT marker file") {
		t.Errorf("unexpected error message: %v", err)
	}

	// 2. Create WACKYPUB_ROOT marker file -> should succeed
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT marker file: %v", err)
	}

	b, err := NewBot(Config{
		Token:        "dummy_token",
		WorkspaceDir: tmpDir,
	})
	if err != nil {
		t.Fatalf("expected NewBot to succeed with WACKYPUB_ROOT marker file, got: %v", err)
	}
	if b == nil || b.WsDir != tmpDir {
		t.Errorf("unexpected bot instance: %+v", b)
	}
}

func TestValidateBindings(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	// Create valid agent 'charlie'
	charlieDir := filepath.Join(tmpDir, "charlie")
	_ = os.MkdirAll(charlieDir, 0755)
	_ = os.WriteFile(filepath.Join(charlieDir, "AGENTS.md"), []byte("I am Charlie"), 0644)
	_ = os.WriteFile(filepath.Join(charlieDir, "runtime.json"), []byte(`{"model":"dummy"}`), 0644)

	// Create broken agent 'bob' with invalid runtime.json
	bobDir := filepath.Join(tmpDir, "bob")
	_ = os.MkdirAll(bobDir, 0755)
	_ = os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("I am Bob"), 0644)
	_ = os.WriteFile(filepath.Join(bobDir, "runtime.json"), []byte(`{invalid json`), 0644)

	b, err := NewBot(Config{
		Token:        "dummy_token",
		WorkspaceDir: tmpDir,
	})
	if err != nil {
		t.Fatalf("NewBot failed: %v", err)
	}

	// 1. Bind to missing agent 'alice'
	_ = b.State.SetBinding(&ChannelBinding{ChannelID: "c1", AgentID: "alice"})
	// 2. Bind to broken agent 'bob'
	_ = b.State.SetBinding(&ChannelBinding{ChannelID: "c2", AgentID: "bob"})
	// 3. Bind to valid agent 'charlie'
	_ = b.State.SetBinding(&ChannelBinding{ChannelID: "c3", AgentID: "charlie"})

	warnings := b.ValidateBindings()
	if len(warnings) != 2 {
		t.Fatalf("expected 2 warnings, got %d: %v", len(warnings), warnings)
	}

	var foundMissing, foundInvalid bool
	for _, w := range warnings {
		if strings.Contains(w, "missing agent \"alice\"") {
			foundMissing = true
		}
		if strings.Contains(w, "invalid runtime.json") && strings.Contains(w, "bob") {
			foundInvalid = true
		}
	}
	if !foundMissing {
		t.Errorf("expected warning for missing agent alice, got: %v", warnings)
	}
	if !foundInvalid {
		t.Errorf("expected warning for invalid runtime.json bob, got: %v", warnings)
	}
}

func TestHandleMessageCreate_UnbindingRaceAndNilCheck(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	// 1. Unbound channel -> fast pre-lock check returns cleanly
	b.HandleMessageCreate(nil, &discordgo.MessageCreate{
		Message: &discordgo.Message{
			ChannelID: "unbound_chan",
			Content:   "hello",
			Author:    &discordgo.User{ID: "user1", Bot: false},
		},
	})

	// 2. Bound channel: hold channel lock, launch HandleMessageCreate on background goroutine.
	// It passes the pre-lock check (binding exists), then blocks on LockChannel.
	// Remove the binding while it's blocked, then release the lock.
	// Assert it unblocks, sees nil binding post-lock, and exits cleanly without panicking or recreating the binding.
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_race",
		AgentID:   "bob",
	})

	unlock := st.LockChannelTurn("chan_race")
	done := make(chan struct{})

	go func() {
		b.HandleMessageCreate(nil, &discordgo.MessageCreate{
			Message: &discordgo.Message{
				ChannelID: "chan_race",
				Content:   "hello",
				Author:    &discordgo.User{ID: "user1", Bot: false},
			},
		})
		close(done)
	}()

	// Ensure HandleMessageCreate has started and is blocked on LockChannel
	select {
	case <-done:
		t.Fatal("HandleMessageCreate should have blocked while channel lock was held")
	case <-time.After(50 * time.Millisecond):
		// Expected to be blocked
	}

	// Remove binding while HandleMessageCreate is waiting on the lock
	if err := st.RemoveBinding("chan_race"); err != nil {
		t.Fatalf("RemoveBinding failed: %v", err)
	}

	// Release channel lock
	unlock()

	select {
	case <-done:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for HandleMessageCreate to return after unbinding")
	}

	// Confirm channel remains unbound (no resurrection write)
	if remaining := st.GetBinding("chan_race"); remaining != nil {
		t.Errorf("expected chan_race to remain unbound, got: %+v", remaining)
	}
}

func TestAutoFillUnsyncedTurns_Limit(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	origCwd, _ := os.Getwd()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("failed to chdir to tmpDir: %v", err)
	}
	defer os.Chdir(origCwd)

	sdk := newFakeAgent(tmpDir)

	// Append 4 turns: user1, model1, user2, model2
	t1 := genai.NewContentFromText("user msg 1", "user")
	t2 := genai.NewContentFromText("model resp 1", "model")
	t3 := genai.NewContentFromText("user msg 2", "user")
	t4 := genai.NewContentFromText("model resp 2", "model")

	_ = appendSessionContent(bobDir, t1)
	_ = appendSessionContent(bobDir, t2)
	_ = appendSessionContent(bobDir, t3)
	_ = appendSessionContent(bobDir, t4)

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: sdk,
	}

	// 1. limit = 2 on a fully synced session (simulating /fill limit:2)
	binding := &ChannelBinding{
		ChannelID: "chan_test",
		AgentID:   "bob",
	}
	_ = st.SetBinding(binding)

	count, err := b.autoFillUnsyncedTurns(nil, binding, "chan_test", 2, binding.LastSeq)
	if err != nil {
		t.Fatalf("autoFillUnsyncedTurns failed: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 turns backfilled, got %d", count)
	}

	// 2. limit = 10 on unsynced session (caps at total 4 turns)
	binding.LastSeq = 0
	_ = st.SetBinding(binding)

	count, err = b.autoFillUnsyncedTurns(nil, binding, "chan_test", 10, binding.LastSeq)
	if err != nil {
		t.Fatalf("autoFillUnsyncedTurns failed: %v", err)
	}
	if count != 4 {
		t.Errorf("expected 4 turns backfilled when limit exceeds count, got %d", count)
	}

	// 3. Under D89, autoFillUnsyncedTurns does NOT block when IsGenerating is true
	binding.LastSeq = 2
	binding.IsGenerating = true
	_ = st.SetBinding(binding)

	count, err = b.autoFillUnsyncedTurns(nil, binding, "chan_test", 0, binding.LastSeq)
	if err != nil {
		t.Fatalf("autoFillUnsyncedTurns with IsGenerating true failed: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 turns backfilled when IsGenerating is true under D89, got %d", count)
	}
}

func TestHandleFillCommand_Locking(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	// 1. /fill on unbound channel
	iUnbound := &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ChannelID: "unbound_chan",
			Type:      discordgo.InteractionApplicationCommand,
		},
	}
	b.handleFillCommand(nil, iUnbound)

	// 2. /fill on bound channel while generating
	_ = st.SetBinding(&ChannelBinding{
		ChannelID:    "chan_gen",
		AgentID:      "bob",
		IsGenerating: true,
	})

	iGen := &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ChannelID: "chan_gen",
			Type:      discordgo.InteractionApplicationCommand,
		},
	}
	b.handleFillCommand(nil, iGen)

	// 3. /fill acquires channel lock during operation
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_lock_test",
		AgentID:   "bob",
	})

	unlock := st.LockChannelSync("chan_lock_test")
	lockAcquiredByFill := make(chan struct{})
	go func() {
		b.handleFillCommand(nil, &discordgo.InteractionCreate{
			Interaction: &discordgo.Interaction{
				ChannelID: "chan_lock_test",
				Type:      discordgo.InteractionApplicationCommand,
			},
		})
		close(lockAcquiredByFill)
	}()

	// Since we hold the lock, handleFillCommand must be blocked
	select {
	case <-lockAcquiredByFill:
		t.Fatal("handleFillCommand should have blocked while channel lock was held")
	case <-time.After(50 * time.Millisecond):
		// Expected
	}

	unlock()

	select {
	case <-lockAcquiredByFill:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for handleFillCommand after unlocking channel")
	}
}

func TestHandleUnbindCommand_Locking(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	// 1. /unbind on unbound channel
	iUnbound := &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ChannelID: "unbound_chan",
			Type:      discordgo.InteractionApplicationCommand,
		},
	}
	b.handleUnbindCommand(nil, iUnbound)

	// 2. /unbind acquires channel lock during operation
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_unbind_lock",
		AgentID:   "bob",
	})

	unlock := st.LockChannelTurn("chan_unbind_lock")
	lockAcquiredByUnbind := make(chan struct{})
	go func() {
		b.handleUnbindCommand(nil, &discordgo.InteractionCreate{
			Interaction: &discordgo.Interaction{
				ChannelID: "chan_unbind_lock",
				Type:      discordgo.InteractionApplicationCommand,
			},
		})
		close(lockAcquiredByUnbind)
	}()

	// Since we hold the lock, handleUnbindCommand must be blocked
	select {
	case <-lockAcquiredByUnbind:
		t.Fatal("handleUnbindCommand should have blocked while channel lock was held")
	case <-time.After(50 * time.Millisecond):
		// Expected
	}

	unlock()

	select {
	case <-lockAcquiredByUnbind:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for handleUnbindCommand after unlocking channel")
	}

	// Verify binding was removed
	if st.GetBinding("chan_unbind_lock") != nil {
		t.Errorf("expected chan_unbind_lock to be removed")
	}
}

func TestHandleBindCommand_Locking(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	// AuthorizeAgentTarget (behind ReadSession) walks up from the process's actual CWD
	// looking for WACKYPUB_ROOT/WACKYPUB_ALLOWED_AGENTS, not from WsDir. The WACKYPUB_ROOT
	// marker written above is inert unless the process is actually inside tmpDir - without
	// this Chdir, whether the bind succeeds depends on whatever happens to sit above the
	// test binary's ambient working directory (harmless locally, but this is exactly what
	// went red in CI's parent-checkout layout).
	origCwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd failed: %v", err)
	}
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir failed: %v", err)
	}
	defer os.Chdir(origCwd)

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	// 1. handleBindCommand blocks when LockChannelTurn is held
	channelID := "chan_bind_lock"
	turnUnlock := st.LockChannelTurn(channelID)

	lockAcquiredByBind := make(chan struct{})
	go func() {
		b.handleBindCommand(nil, &discordgo.InteractionCreate{
			Interaction: &discordgo.Interaction{
				ChannelID: channelID,
				Type:      discordgo.InteractionApplicationCommand,
				Data: discordgo.ApplicationCommandInteractionData{
					Options: []*discordgo.ApplicationCommandInteractionDataOption{
						{
							Name:  "agent",
							Value: "bob",
							Type:  discordgo.ApplicationCommandOptionString,
						},
					},
				},
			},
		})
		close(lockAcquiredByBind)
	}()

	select {
	case <-lockAcquiredByBind:
		t.Fatal("handleBindCommand should have blocked while LockChannelTurn was held")
	case <-time.After(50 * time.Millisecond):
		// Expected to be blocked on LockChannelTurn
	}

	// LockChannelSync should NOT be blocked while handleBindCommand is waiting on LockChannelTurn
	syncUnlock := st.LockChannelSync(channelID)
	syncUnlock()

	turnUnlock()

	select {
	case <-lockAcquiredByBind:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for handleBindCommand after unlocking LockChannelTurn")
	}

	if st.GetBinding(channelID) == nil {
		t.Errorf("expected %s to be bound to bob", channelID)
	}
}

// TestHandleBindCommand_RejectsBindOnReadSessionError pins the fix for
// bind-ignores-session-read-error: a failed ReadSession must refuse the bind rather than
// seed an empty sync baseline (lastIdx -1), which would be indistinguishable from "nothing
// synced yet" and cause the next sync pass to replay the whole session into the channel.
// ReadSession fails here via a WACKYPUB_ALLOWED_AGENTS allowlist that does not list "bob" -
// a deterministic, environment-independent way to fail AuthorizeAgentTarget without relying
// on ambient filesystem state above the test's own tmpDir.
func TestHandleBindCommand_RejectsBindOnReadSessionError(t *testing.T) {
	tmpDir := t.TempDir()

	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("Prompt"), 0644); err != nil {
		t.Fatalf("failed writing AGENTS.md: %v", err)
	}

	// Deliberately no WACKYPUB_ROOT at tmpDir: AuthorizeAgentTarget checks for the root
	// marker before the allowlist at each directory, and finding one first would skip the
	// allowlist check entirely, making the bind succeed instead of exercising this path.
	allowlistPath := filepath.Join(tmpDir, "WACKYPUB_ALLOWED_AGENTS")
	if err := os.WriteFile(allowlistPath, []byte("someone-else\n"), 0644); err != nil {
		t.Fatalf("failed writing WACKYPUB_ALLOWED_AGENTS: %v", err)
	}

	origCwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd failed: %v", err)
	}
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir failed: %v", err)
	}
	defer os.Chdir(origCwd)

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	channelID := "chan_bind_rejected"
	b.handleBindCommand(nil, &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ChannelID: channelID,
			Type:      discordgo.InteractionApplicationCommand,
			Data: discordgo.ApplicationCommandInteractionData{
				Options: []*discordgo.ApplicationCommandInteractionDataOption{
					{
						Name:  "agent",
						Value: "bob",
						Type:  discordgo.ApplicationCommandOptionString,
					},
				},
			},
		},
	})

	if binding := st.GetBinding(channelID); binding != nil {
		t.Fatalf("expected no binding after a failed ReadSession, got %+v", binding)
	}
}

func TestHandleMessageCreate_AgentIDGuardMidGeneration(t *testing.T) {
	tmpDir := t.TempDir()
	markerPath := filepath.Join(tmpDir, "WACKYPUB_ROOT")
	if err := os.WriteFile(markerPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write WACKYPUB_ROOT: %v", err)
	}

	// 1. Create agent 'bob' with 2 session turns
	bobDir := filepath.Join(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bobDir, "AGENTS.md"), []byte("I am Bob"), 0644); err != nil {
		t.Fatalf("failed writing bob AGENTS.md: %v", err)
	}
	_ = appendSessionContent(bobDir, genai.NewContentFromText("bob turn 1", "user"))
	_ = appendSessionContent(bobDir, genai.NewContentFromText("bob turn 2", "model"))

	// 2. Create agent 'alice' with 5 session turns
	aliceDir := filepath.Join(tmpDir, "alice")
	if err := os.MkdirAll(aliceDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(aliceDir, "AGENTS.md"), []byte("I am Alice"), 0644); err != nil {
		t.Fatalf("failed writing alice AGENTS.md: %v", err)
	}
	for j := 0; j < 5; j++ {
		_ = appendSessionContent(aliceDir, genai.NewContentFromText(fmt.Sprintf("alice turn %d", j), "user"))
	}

	origCwd, _ := os.Getwd()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("failed to chdir to tmpDir: %v", err)
	}
	defer os.Chdir(origCwd)

	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: newFakeAgent(tmpDir),
	}

	// Channel initially bound to bob
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_rebind",
		AgentID:   "bob",
	})

	// Hold session lock on bobDir so HandleMessageCreate pauses while IsGenerating is true,
	// allowing us to deterministically simulate a concurrent rebind to alice mid-generation.
	lock, err := acquireSessionLock(bobDir)
	if err != nil {
		t.Fatalf("AcquireSessionLock failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		b.HandleMessageCreate(nil, &discordgo.MessageCreate{
			Message: &discordgo.Message{
				ChannelID: "chan_rebind",
				Content:   "hello bob",
				Author:    &discordgo.User{ID: "user1", Bot: false},
			},
		})
		close(done)
	}()

	// Wait for HandleMessageCreate to mark the channel as actively generating
	for {
		bnd := st.GetBinding("chan_rebind")
		if bnd != nil && bnd.IsGenerating && bnd.AgentID == "bob" {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}

	// Rebind channel to alice while bob is mid-generation
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_rebind",
		AgentID:   "alice",
		LastSeq:   4,
	})

	// Release bob's lock so HandleMessageCreate can proceed and finish
	lock.Release()

	select {
	case <-done:
		// Succeeded
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for HandleMessageCreate to complete")
	}

	// Verify alice's binding was NOT corrupted with bob's sync markers
	finalBnd := st.GetBinding("chan_rebind")
	if finalBnd == nil {
		t.Fatalf("expected chan_rebind to still be bound")
	}
	if finalBnd.AgentID != "alice" {
		t.Errorf("expected AgentID to be alice, got %q", finalBnd.AgentID)
	}
	if finalBnd.LastSeq != 4 {
		t.Errorf("expected LastSeq to remain 4 (alice), got %d (corrupted by bob's generation)", finalBnd.LastSeq)
	}
}

type fakeRoundTripper func(*http.Request) (*http.Response, error)

func (f fakeRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestStopCommand(t *testing.T) {
	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	sdk := newFakeAgent(tmpDir)
	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: sdk,
	}

	var capturedResponse string
	s, err := discordgo.New("Bot fake-token")
	if err != nil {
		t.Fatalf("discordgo.New failed: %v", err)
	}
	s.Client.Transport = fakeRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		var resp discordgo.InteractionResponse
		_ = json.Unmarshal(body, &resp)
		if resp.Data != nil {
			capturedResponse = resp.Data.Content
		}
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader("{}")),
			Header:     make(http.Header),
		}, nil
	})

	// 1. Unbound channel
	iUnbound := &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ID:        "int_1",
			Token:     "tok_1",
			ChannelID: "chan_unbound",
			Type:      discordgo.InteractionApplicationCommand,
		},
	}
	b.handleStopCommand(s, iUnbound)
	if !strings.Contains(capturedResponse, "not currently bound") {
		t.Errorf("expected unbound message, got: %q", capturedResponse)
	}

	// 2. Bound channel, but no in-flight turn
	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_bound",
		AgentID:   "bob",
	})
	iBound := &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ID:        "int_2",
			Token:     "tok_2",
			ChannelID: "chan_bound",
			Type:      discordgo.InteractionApplicationCommand,
		},
	}
	capturedResponse = ""
	b.handleStopCommand(s, iBound)
	if !strings.Contains(capturedResponse, "No in-flight turn for agent") || !strings.Contains(capturedResponse, "bob") {
		t.Errorf("expected no in-flight turn message mentioning bob, got: %q", capturedResponse)
	}

	// 3. Bound channel with an in-flight turn:
	sdk.hold = make(chan struct{})
	sdk.started = make(chan struct{})

	streamDone := make(chan struct{})
	go func() {
		defer close(streamDone)
		stream, err := sdk.GenerateTurnStream(context.Background(), &agentv1.GenerateTurnStreamRequest{
			AgentId:      "bob",
			WorkspaceDir: tmpDir,
		})
		if err != nil {
			return
		}
		for {
			_, err := stream.Recv()
			if err != nil {
				return
			}
		}
	}()

	select {
	case <-sdk.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for request to start")
	}

	// Invoke /stop while turn is in-flight
	capturedResponse = ""
	b.handleStopCommand(s, iBound)
	if !strings.Contains(capturedResponse, "Turn cancelled for agent") || !strings.Contains(capturedResponse, "bob") {
		t.Errorf("expected turn cancelled message mentioning bob, got: %q", capturedResponse)
	}

	select {
	case <-streamDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish after stop")
	}
}

func TestHandleMessageCreate_TurnStoppedOnCancel(t *testing.T) {
	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState failed: %v", err)
	}

	bobDir := agentDirIn(tmpDir, "bob")
	if err := os.MkdirAll(bobDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	_ = st.SetBinding(&ChannelBinding{
		ChannelID: "chan_stop_msg",
		AgentID:   "bob",
	})

	var mu sync.Mutex
	var sentMessages []string
	s, _ := discordgo.New("Bot fake-token")
	s.Client.Transport = fakeRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		var msg discordgo.MessageSend
		_ = json.Unmarshal(body, &msg)
		mu.Lock()
		sentMessages = append(sentMessages, msg.Content)
		mu.Unlock()
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1"}`)),
			Header:     make(http.Header),
		}, nil
	})

	sdk := newFakeAgent(tmpDir)
	sdk.hold = make(chan struct{})
	sdk.started = make(chan struct{})
	b := &Bot{
		WsDir:  tmpDir,
		State:  st,
		Client: sdk,
	}

	go func() {
		b.HandleMessageCreate(s, &discordgo.MessageCreate{
			Message: &discordgo.Message{
				ID:        "user_msg_1",
				ChannelID: "chan_stop_msg",
				Content:   "Start turn",
				Author:    &discordgo.User{ID: "u1", Bot: false},
			},
		})
	}()

	select {
	case <-sdk.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn to start")
	}

	// Cancel the turn via SDK
	if _, err := b.Client.CancelTurn(context.Background(), &agentv1.CancelTurnRequest{AgentId: "bob"}); err != nil {
		t.Fatalf("CancelTurn failed: %v", err)
	}

	waitQueueIdle(t, b, "chan_stop_msg")

	mu.Lock()
	msgs := append([]string{}, sentMessages...)
	mu.Unlock()

	foundStopped := false
	foundError := false
	for _, m := range msgs {
		if strings.Contains(m, "Turn stopped") {
			foundStopped = true
		}
		if strings.Contains(m, "Agent error") {
			foundError = true
		}
	}

	if !foundStopped {
		t.Errorf("expected 'Turn stopped' message in sent messages, got: %v", msgs)
	}
	if foundError {
		t.Errorf("expected NO 'Agent error' message for cancelled turn, got: %v", msgs)
	}
}

// TestSessionTurnsWithSeqDropsLegacyUnnumberedTurns pins the migration shape the cursor has
// to survive: a session whose oldest turns predate sequence numbering. The fixture writer
// always stamps a seq, so this is the only way to produce the line shape in question, and
// without it the drop rule in SessionTurnsWithSeq has no coverage at all.
func TestSessionTurnsWithSeqDropsLegacyUnnumberedTurns(t *testing.T) {
	ws := t.TempDir()
	agentDir := filepath.Join(ws, "bob")
	if err := os.MkdirAll(agentDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	session := "{\"role\":\"user\",\"parts\":[{\"text\":\"written before seq existed\"}]}\n" +
		"{\"role\":\"model\",\"parts\":[{\"text\":\"legacy reply\"}]}\n" +
		"{\"role\":\"user\",\"parts\":[{\"text\":\"stamped question\"}],\"seq\":7}\n" +
		"{\"role\":\"model\",\"parts\":[{\"text\":\"stamped answer\"}],\"seq\":8}\n"
	if err := os.WriteFile(filepath.Join(agentDir, "session.jsonl"), []byte(session), 0o644); err != nil {
		t.Fatalf("seed session: %v", err)
	}

	fake := newFakeAgent(ws)
	resp, err := fake.ReadSession(context.Background(), &agentv1.ReadSessionRequest{AgentId: "bob"})
	if err != nil {
		t.Fatalf("ReadSession: %v", err)
	}
	if len(resp.GetTurns()) != 4 {
		t.Fatalf("expected the server to return all four turns, got %d", len(resp.GetTurns()))
	}

	renderable := SessionTurnsWithSeq(resp.GetTurns())
	if len(renderable) != 2 {
		t.Fatalf("expected the two unnumbered legacy turns dropped, got %d renderable", len(renderable))
	}
	if renderable[0].Seq != 7 || renderable[1].Seq != 8 {
		t.Errorf("expected seqs 7 and 8, got %d and %d", renderable[0].Seq, renderable[1].Seq)
	}
	for _, tr := range renderable {
		if contentText(tr.Content) == "" {
			t.Errorf("dropped turn carried no text, so the drop cannot be attributed to seq")
		}
	}

	// A cursor mid-range must render only the newer stamped turn, and must not be pulled
	// backwards by the legacy prefix sitting below it.
	unsynced, newest, gap := DiffUnsyncedTurns(renderable, 7)
	if len(unsynced) != 1 || unsynced[0].Seq != 8 || newest != 8 || gap != 0 {
		t.Errorf("cursor 7: unsynced=%d newest=%d gap=%d", len(unsynced), newest, gap)
	}

	// A legacy-only session has nothing renderable, so the cursor stays unset and the first
	// numbered turn the agent writes is what posts.
	legacyOnly := filepath.Join(ws, "legacyonly")
	if err := os.MkdirAll(legacyOnly, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(legacyOnly, "session.jsonl"),
		[]byte("{\"role\":\"user\",\"parts\":[{\"text\":\"old\"}]}\n"), 0o644); err != nil {
		t.Fatalf("seed legacy-only: %v", err)
	}
	legacyResp, err := newFakeAgent(ws).ReadSession(context.Background(), &agentv1.ReadSessionRequest{AgentId: "legacyonly"})
	if err != nil {
		t.Fatalf("ReadSession legacy-only: %v", err)
	}
	got := SessionTurnsWithSeq(legacyResp.GetTurns())
	if len(got) != 0 {
		t.Fatalf("legacy-only session must render nothing, got %d", len(got))
	}
	u, n, g := DiffUnsyncedTurns(got, 0)
	if len(u) != 0 || n != 0 || g != 0 {
		t.Errorf("legacy-only session must hold the cursor empty: unsynced=%d newest=%d gap=%d", len(u), n, g)
	}
}

func TestSessionTurnToContent_ContentJSONFaithfulRoundTrip(t *testing.T) {
	origContent := &genai.Content{
		Role: "model",
		Parts: []*genai.Part{
			{Text: "Internal deliberation", Thought: true},
			{FunctionCall: &genai.FunctionCall{Name: "bash", ID: "call_456"}},
			{Text: "Clean answer for Discord."},
		},
	}
	rawJSON, err := json.Marshal(origContent)
	if err != nil {
		t.Fatalf("marshal origContent: %v", err)
	}

	protoTurn := &agentv1.SessionTurn{
		Role:        "model",
		ContentJson: string(rawJSON),
		// Legacy parts populated too (omitting non-text parts)
		//lint:ignore SA1019 legacy Parts fallback
		Parts: []*agentv1.SessionPart{
			{Text: "Clean answer for Discord."},
		},
		Seq: 42,
	}

	converted := SessionTurnToContent(protoTurn)
	if converted == nil {
		t.Fatal("expected non-nil genai.Content from SessionTurnToContent")
	}
	if converted.Role != "model" {
		t.Errorf("role mismatch: got %q, want 'model'", converted.Role)
	}
	if len(converted.Parts) != 3 {
		t.Fatalf("expected 3 parts preserved 1:1, got %d", len(converted.Parts))
	}

	// 1. Thought flag preserved 1:1
	if !converted.Parts[0].Thought || converted.Parts[0].Text != "Internal deliberation" {
		t.Errorf("thought part mismatch: %+v", converted.Parts[0])
	}

	// 2. Function call part preserved 1:1 (now visible to bot for the first time)
	if converted.Parts[1].FunctionCall == nil || converted.Parts[1].FunctionCall.Name != "bash" || converted.Parts[1].FunctionCall.ID != "call_456" {
		t.Errorf("function call part mismatch: %+v", converted.Parts[1])
	}

	// 3. User text part preserved
	if converted.Parts[2].Thought || converted.Parts[2].Text != "Clean answer for Discord." {
		t.Errorf("text part mismatch: %+v", converted.Parts[2])
	}

	// 4. Render filter: FormatAssistantBackfillMessage drops thoughts and non-text parts
	formatted := FormatAssistantBackfillMessage(converted)
	if formatted != "Clean answer for Discord." {
		t.Errorf("FormatAssistantBackfillMessage leaked thought or tool: got %q, want %q", formatted, "Clean answer for Discord.")
	}

	// 5. Render filter: contentText (!p.Thought at sync.go:118) drops thoughts and non-text parts
	filteredText := contentText(converted)
	if filteredText != "Clean answer for Discord." {
		t.Errorf("contentText leaked thought or tool: got %q, want %q", filteredText, "Clean answer for Discord.")
	}

	// 6. Fallback test: when ContentJson is empty, falls back to legacy parts
	legacyProtoTurn := &agentv1.SessionTurn{
		Role: "user",
		//lint:ignore SA1019 legacy Parts fallback for pre-content_json sessions
		Parts: []*agentv1.SessionPart{
			{Text: "legacy text"},
		},
	}
	legacyConverted := SessionTurnToContent(legacyProtoTurn)
	if legacyConverted == nil || len(legacyConverted.Parts) != 1 || legacyConverted.Parts[0].Text != "legacy text" {
		t.Fatalf("legacy fallback mismatch: %+v", legacyConverted)
	}
}

// TestLiveTurn_ExpandsScratchpadSentinelBeforePost pins the D112 live-delivery
// regression: the backfill path expands scratchpad sentinels, but the LIVE
// bridged-turn reply used to post raw. D61 originally expanded on both paths;
// the D112 protocol change (#17) dropped the live side. A sentinel in a
// streamed bridged reply must expand before b.say posts it.
func TestLiveTurn_ExpandsScratchpadSentinelBeforePost(t *testing.T) {
	b, sdk, spy, _ := setupBridgedBot(t)
	_ = b.State.SetBinding(&ChannelBinding{ChannelID: "chan_bridged", AgentID: "agy"})

	// Create the scratchpad the sentinel will reference.
	resp, err := sdk.CreateScratchpad(context.Background(), &agentv1.CreateScratchpadRequest{
		AgentId:   "agy",
		Text:      "LIVE-EXPANDED-CONTENT",
		CreatedBy: "test",
	})
	if err != nil {
		t.Fatalf("CreateScratchpad failed: %v", err)
	}
	entry := resp.GetEntry()

	// The streamed live reply carries the sentinel - exactly what a bridged model
	// turn emits in streaming mode. The bridged path posts this reply directly
	// (runBridgedTurn -> b.say), unlike the native path which renders via the feed.
	rawReply := fmt.Sprintf("Prologue: <SCRATCHPAD_EXPAND id=%q />", entry.GetEntryId())
	sdk.mu.Lock()
	sdk.addAndGenStreams = []func(*agentv1.AddAndGenerateTurnStreamResponse){
		func(r *agentv1.AddAndGenerateTurnStreamResponse) { r.Text = rawReply },
	}
	sdk.mu.Unlock()

	b.HandleMessageCreate(b.Session, makeMessage("tell the story"))
	waitQueueIdle(t, b, "chan_bridged")

	output := spy.allOutput()
	if strings.Contains(output, "<SCRATCHPAD_EXPAND") {
		t.Errorf("live bridged reply posted the raw sentinel: %q", output)
	}
	if !strings.Contains(output, "LIVE-EXPANDED-CONTENT") {
		t.Errorf("live bridged reply should have expanded the sentinel, got: %q", output)
	}
}
