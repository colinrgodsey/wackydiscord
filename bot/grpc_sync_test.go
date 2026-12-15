package bot

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/genai"
)

// TestAutoSyncRequestsOnlyTheDeltaSinceCursor pins the wire contract: the sync pass
// forwards the channel's cursor to ReadSession, and only the delta since that cursor
// is rendered - not the whole session.
func TestAutoSyncRequestsOnlyTheDeltaSinceCursor(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "WACKYPUB_ROOT"), []byte(""), 0644); err != nil {
		t.Fatalf("marker: %v", err)
	}
	agentID := "delta_agent"
	agentDir := filepath.Join(tmpDir, agentID)
	if err := os.MkdirAll(agentDir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(agentDir, "AGENTS.md"), []byte("prompt"), 0644); err != nil {
		t.Fatalf("agents.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(agentDir, allowedAgentsFileName), []byte(agentID+"\n"), 0644); err != nil {
		t.Fatalf("allowlist: %v", err)
	}
	origCwd, _ := os.Getwd()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origCwd) })

	fake := newFakeAgent(tmpDir)
	for _, m := range []string{"one", "two", "three", "four", "five"} {
		if err := appendSessionContent(agentDir, genai.NewContentFromText(m, "user")); err != nil {
			t.Fatalf("append %s: %v", m, err)
		}
	}
	st, err := NewState(filepath.Join(tmpDir, ".wackydiscord.json"))
	if err != nil {
		t.Fatalf("NewState: %v", err)
	}
	channelID := "chan_delta"
	if err := st.SetBinding(&ChannelBinding{ChannelID: channelID, AgentID: agentID, LastSeq: 3}); err != nil {
		t.Fatalf("SetBinding: %v", err)
	}

	b := &Bot{WsDir: tmpDir, State: st, Client: fake}
	var mu sync.Mutex
	var sentMessages []string
	s := createMockDiscordSession(&mu, &sentMessages)
	b.Session = s

	count, err := b.autoFillUnsyncedTurns(s, nil, channelID, 0, 3)
	if err != nil {
		t.Fatalf("autoFillUnsyncedTurns: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected the 2-turn delta to render, got %d", count)
	}
	if fake.lastReadAfterSeq != 3 {
		t.Fatalf("ReadSession AfterSeq = %d, want 3 (the cursor must be forwarded)", fake.lastReadAfterSeq)
	}
	bnd := st.GetBinding(channelID)
	if bnd == nil || bnd.LastSeq != 5 {
		t.Fatalf("cursor not advanced to the newest turn: %+v", bnd)
	}
	mu.Lock()
	body := strings.Join(sentMessages, "\n")
	mu.Unlock()
	for _, want := range []string{"four", "five"} {
		if !strings.Contains(body, want) {
			t.Errorf("delta turn %q was not rendered: %q", want, body)
		}
	}
	if strings.Contains(body, "three") {
		t.Errorf("already-synced turn leaked into the backfill: %q", body)
	}
}

// TestSyncCursorSurvivesRestart pins the restart contract: a cursor persisted by one
// State instance is loaded by the next, so a bot restart does not re-read from zero.
func TestSyncCursorSurvivesRestart(t *testing.T) {
	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, ".wackydiscord.json")
	st, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState: %v", err)
	}
	if err := st.SetBinding(&ChannelBinding{ChannelID: "chan_reboot", AgentID: "agent_reboot", LastSeq: 7}); err != nil {
		t.Fatalf("SetBinding: %v", err)
	}

	st2, err := NewState(stateFile)
	if err != nil {
		t.Fatalf("NewState reload: %v", err)
	}
	bnd := st2.GetBinding("chan_reboot")
	if bnd == nil {
		t.Fatal("binding did not survive the restart")
	}
	if bnd.LastSeq != 7 {
		t.Fatalf("cursor reset on restart: LastSeq = %d, want 7", bnd.LastSeq)
	}
}
