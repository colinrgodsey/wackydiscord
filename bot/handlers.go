package bot

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"io"

	"github.com/bwmarrin/discordgo"
	agentv1 "github.com/colinrgodsey/wackypub/pkg/agent/v1"
	"google.golang.org/genai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// HandleMessageCreate processes regular messages sent to bound Discord channels.
func (b *Bot) HandleMessageCreate(s *discordgo.Session, m *discordgo.MessageCreate) {
	// Ignore bot messages and webhook messages to prevent infinite reply loops
	if m.Author == nil || m.Author.Bot || m.WebhookID != "" {
		return
	}

	if !b.State.IsAllowedUser(m.Author.ID) {
		return
	}

	// Pre-lock existence check: fast path to skip unbound channels without allocating a channel mutex
	if b.State.GetBinding(m.ChannelID) == nil {
		return
	}

	turnUnlock := b.State.LockChannelTurn(m.ChannelID)
	defer turnUnlock()

	binding, ok := b.resolveMessageContext(s, m.ChannelID)
	if !ok {
		return
	}

	// 1. Auto-fill check: replay any background session turns that occurred since last sync
	if _, err := b.autoFillUnsyncedTurns(s, binding, m.ChannelID, 0, binding.LastSeq); err != nil {
		log.Printf("⚠️ auto-fill unsynced turns error in channel %s: %v", m.ChannelID, err)
	}

	// 2. Prepare user message text & attachments
	userText := b.prepareUserText(s, m, binding.AgentID)
	if userText == "" {
		return
	}

	// Enqueue instead of running the turn synchronously: the per-channel
	// worker drains the queue (coalescing everything currently queued into
	// one turn) off the Discord event loop.
	b.queueForChannel(m.ChannelID).enqueue(&turnItem{
		s:        s,
		userText: userText,
		message:  m,
		agentID:  binding.AgentID,
	})
}

// resolveMessageContext re-reads the channel binding under the already-held turn lock
// (guarding the unbinding race) and validates that the bound agent still exists with a
// valid runtime configuration. It sends the appropriate error notice itself when
// validation fails, so callers only need to check the returned bool before continuing.
func (b *Bot) resolveMessageContext(s *discordgo.Session, channelID string) (*ChannelBinding, bool) {
	// Post-lock fresh read: guarantees up-to-date binding snapshot under lock and guards unbinding race
	binding := b.State.GetBinding(channelID)
	if binding == nil {
		return nil, false
	}

	// Verify bound agent exists and has valid configuration
	presence, insp, err := b.classifyAgentWithRetry(context.Background(), binding.AgentID)
	switch presence {
	case agentAbsent:
		b.say(s, channelID, "System", fmt.Sprintf("❌ **Binding Error:** Bound agent %q does not exist in workspace `%s`. Use `/bind <agent_id>` to connect a valid agent.", binding.AgentID, b.WsDir), nil)
		return nil, false
	case agentServiceUnreachable:
		if b.isBridged(binding.AgentID) {
			b.say(s, channelID, "System", fmt.Sprintf("❌ **Bridge error (%s):** %v", binding.AgentID, err), nil)
		} else {
			b.say(s, channelID, "System", fmt.Sprintf("⏳ **Not ready:** the agent service is not answering yet, so the binding for **%s** could not be verified. This is not a problem with the binding - try again in a moment.", binding.AgentID), nil)
		}
		return nil, false
	case agentAvailable:
		if !b.isBridged(binding.AgentID) && insp.GetRuntimeJsonExists() && !insp.GetRuntimeJsonValid() {
			b.say(s, channelID, "System", fmt.Sprintf("⚠️ **Agent Configuration Error:** Agent %q has an invalid `runtime.json`: %s", binding.AgentID, insp.GetRuntimeJsonError()), nil)
			return nil, false
		}
	}
	return binding, true
}

// prepareUserText trims the message text and folds in any attachment-derived prompt text
// and notices, returning "" when there is nothing left to send to the agent.
func (b *Bot) prepareUserText(s *discordgo.Session, m *discordgo.MessageCreate, agentID string) string {
	userText := strings.TrimSpace(m.Content)
	if userText == "" && len(m.Attachments) == 0 {
		return ""
	}

	if len(m.Attachments) > 0 {
		attCtx, cancel := context.WithTimeout(context.Background(), TotalAttachmentBudget)
		defer cancel()

		attResult, _ := b.ProcessAttachments(attCtx, agentID, m.Attachments)
		if attResult != nil {
			for _, notice := range attResult.Notices {
				b.say(s, m.ChannelID, "System", notice, nil)
			}
			if attResult.PromptText != "" {
				if userText != "" {
					userText = userText + "\n\n" + attResult.PromptText
				} else {
					userText = attResult.PromptText
				}
			} else if userText == "" && attResult.ImagesDownloaded > 0 {
				userText = "[User attached image]"
			}
		}
	}

	return userText
}

// runTurn dispatches userText as a new agent turn, streams the response back to the
// channel (via withTyping to keep the typing indicator alive), and posts a stop/error
// notice when the turn didn't complete cleanly. It owns the IsGenerating bookkeeping
// across dispatch and streaming. It is invoked by the per-channel turn queue worker
// (turnqueue.go), which may hand it a userText coalesced from several queued messages.
func (b *Bot) runTurn(s *discordgo.Session, channelID string, binding *ChannelBinding, userText string) {
	if b.isBridged(binding.AgentID) {
		b.runBridgedTurn(s, channelID, binding, userText)
		return
	}

	// 3. Mark channel as actively generating under LockChannelSync
	expectedHash := ComputeTurnHash(genai.NewContentFromText(userText, "user"))
	var shouldProceed bool
	func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()

		bnd := b.State.GetBinding(channelID)
		if bnd == nil || bnd.AgentID != binding.AgentID {
			return
		}

		bnd.IsGenerating = true
		bnd.AddPendingUserHash(expectedHash)
		if err := b.State.SetBinding(bnd); err != nil {
			log.Printf("⚠️ failed to persist IsGenerating state in channel %s: %v", channelID, err)
		}
		shouldProceed = true
	}()

	if !shouldProceed {
		return
	}

	defer func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()

		bnd := b.State.GetBinding(channelID)
		if bnd != nil && bnd.IsGenerating {
			if bnd.AgentID != binding.AgentID {
				log.Printf("⚠️ channel %s was rebound to agent %q during generation for %q; skipping deferred IsGenerating reset", channelID, bnd.AgentID, binding.AgentID)
				return
			}
			bnd.IsGenerating = false
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to reset IsGenerating in channel %s: %v", channelID, err)
			}
		}
	}()

	// Perform AddUserTurn WITHOUT holding LockChannelSync. Holding LockChannelSync across
	// AddUserTurn deadlocks with callers that hold agent session locks and rebind channels.
	res, addErr := b.activeClient().AddUserTurn(context.Background(), &agentv1.AddUserTurnRequest{
		AgentId:      binding.AgentID,
		Message:      userText,
		WorkspaceDir: b.WsDir,
	})
	if addErr != nil {
		b.say(s, channelID, "System", fmt.Sprintf("❌ **Turn error:** %v", addErr), nil)
		return
	}

	if res == nil {
		return
	}

	func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()

		freshBnd := b.State.GetBinding(channelID)
		if freshBnd != nil && freshBnd.AgentID == binding.AgentID {
			actualHash := ComputeTurnHash(SessionTurnToContent(res.GetTurn()))
			if actualHash != expectedHash {
				freshBnd.AddPendingUserHash(actualHash)
			}
			freshBnd.IsGenerating = true
			if err := b.State.SetBinding(freshBnd); err != nil {
				log.Printf("⚠️ failed to persist IsGenerating state in channel %s: %v", channelID, err)
			}
		}
	}()

	for _, w := range res.GetWarnings() {
		log.Printf("⚠️ hook warning for agent %s: %s", binding.AgentID, w)
	}

	streamErr := b.withTyping(s, binding.AgentID, channelID, func() error {
		// 4. Ensure Webhook is available for persona delivery
		if binding.WebhookID == "" || binding.WebhookToken == "" {
			if newWH, err := EnsureWebhook(s, channelID); err == nil && newWH != nil {
				func() {
					syncUnlock := b.State.LockChannelSync(channelID)
					defer syncUnlock()
					if bnd := b.State.GetBinding(channelID); bnd != nil && bnd.AgentID == binding.AgentID {
						bnd.WebhookID = newWH.ID
						bnd.WebhookToken = newWH.Token
						// Best-effort cache of the resolved webhook: in-memory state is what
						// gates behavior, and NewState resets IsGenerating on load (state.go),
						// so losing only this persist just costs one extra EnsureWebhook call
						// next turn - unlike a SetBinding failure elsewhere, this one is tolerable.
						_ = b.State.SetBinding(bnd)
					}
				}()
			}
		}

		ctx := context.Background()

		turnStream, streamErr := b.activeClient().GenerateTurnStream(ctx, &agentv1.GenerateTurnStreamRequest{
			AgentId:      binding.AgentID,
			WorkspaceDir: b.WsDir,
		})
		if streamErr != nil {
			return streamErr
		}

		// D112 tool-call visibility: live tool activity is rendered straight off the
		// stream. Message text stays with the session feed and turn backfill, so the two renderers never
		// write the same content. Gated on /verbose like the backfilled tool detail.
		liveBnd := b.State.GetBinding(channelID)
		if liveBnd == nil {
			liveBnd = binding
		}
		var toolActivity *ToolActivity
		if liveBnd.Verbose {
			toolActivity = NewToolActivity(newChannelPoster(s, channelID, liveBnd))
			defer toolActivity.Finish()
		}
		for {
			resp, err := turnStream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			toolActivity.Observe(resp)
		}
	})

	func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()
		if bnd := b.State.GetBinding(channelID); bnd != nil && bnd.AgentID == binding.AgentID {
			bnd.IsGenerating = false
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to reset IsGenerating in channel %s: %v", channelID, err)
			}
		}
	}()

	// The turn grew the session, so nudge the feed rather than waiting for the next push:
	// the subscription may already have delivered its event before this turn finished writing.
	b.feed.flushNow(binding.AgentID)

	if streamErr != nil {
		if errors.Is(streamErr, context.Canceled) || strings.Contains(streamErr.Error(), "context canceled") {
			b.say(s, channelID, "System", "⏹️ Turn stopped.", nil)
			return
		}
		if text, ok := b.describeServiceError(streamErr); ok {
			log.Printf("⚠️ turn in channel %s lost the agent service mid-call: %v", channelID, streamErr)
			b.say(s, channelID, "System", text, nil)
			return
		}
		b.say(s, channelID, "System", fmt.Sprintf("❌ **Agent error:** %v", streamErr), nil)
		return
	}
}

// runBridgedTurn executes a turn for a remote bridged agent using AddAndGenerateTurnStream.
// It streams live tool activity, accumulates the final assistant text, and delivers it
// via persona webhook or bot message without relying on local session.jsonl.
func (b *Bot) runBridgedTurn(s *discordgo.Session, channelID string, binding *ChannelBinding, userText string) {
	var shouldProceed bool
	func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()

		bnd := b.State.GetBinding(channelID)
		if bnd == nil || bnd.AgentID != binding.AgentID {
			return
		}

		bnd.IsGenerating = true
		if err := b.State.SetBinding(bnd); err != nil {
			log.Printf("⚠️ failed to persist IsGenerating state in channel %s: %v", channelID, err)
		}
		shouldProceed = true
	}()

	if !shouldProceed {
		return
	}

	defer func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()

		bnd := b.State.GetBinding(channelID)
		if bnd != nil && bnd.IsGenerating {
			if bnd.AgentID != binding.AgentID {
				log.Printf("⚠️ channel %s was rebound to agent %q during generation for %q; skipping deferred IsGenerating reset", channelID, bnd.AgentID, binding.AgentID)
				return
			}
			bnd.IsGenerating = false
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to reset IsGenerating in channel %s: %v", channelID, err)
			}
		}
	}()

	var wh *discordgo.Webhook
	if binding.WebhookID != "" && binding.WebhookToken != "" {
		wh = &discordgo.Webhook{ID: binding.WebhookID, Token: binding.WebhookToken}
	} else if newWH, err := EnsureWebhook(s, channelID); err == nil && newWH != nil {
		wh = newWH
		func() {
			syncUnlock := b.State.LockChannelSync(channelID)
			defer syncUnlock()
			if bnd := b.State.GetBinding(channelID); bnd != nil && bnd.AgentID == binding.AgentID {
				bnd.WebhookID = newWH.ID
				bnd.WebhookToken = newWH.Token
				_ = b.State.SetBinding(bnd)
			}
		}()
	}

	var assistantText strings.Builder

	streamErr := b.withTyping(s, binding.AgentID, channelID, func() error {
		ctx := context.Background()

		turnStream, err := b.activeClient().AddAndGenerateTurnStream(ctx, &agentv1.AddAndGenerateTurnStreamRequest{
			AgentId:      binding.AgentID,
			UserMessage:  userText,
			WorkspaceDir: b.WsDir,
		})
		if err != nil {
			return err
		}

		liveBnd := b.State.GetBinding(channelID)
		if liveBnd == nil {
			liveBnd = binding
		}
		var toolActivity *ToolActivity
		if liveBnd.Verbose {
			toolActivity = NewToolActivity(newChannelPoster(s, channelID, liveBnd))
			defer toolActivity.Finish()
		}

		for {
			resp, err := turnStream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if text := resp.GetText(); text != "" {
				assistantText.WriteString(text)
			}
			if toolActivity != nil && (resp.GetToolCall() != nil || resp.GetToolCallUpdate() != nil) {
				genResp := &agentv1.GenerateTurnStreamResponse{
					ToolCall:       resp.GetToolCall(),
					ToolCallUpdate: resp.GetToolCallUpdate(),
				}
				toolActivity.Observe(genResp)
			}
		}
	})

	func() {
		syncUnlock := b.State.LockChannelSync(channelID)
		defer syncUnlock()
		if bnd := b.State.GetBinding(channelID); bnd != nil && bnd.AgentID == binding.AgentID {
			bnd.IsGenerating = false
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to reset IsGenerating in channel %s: %v", channelID, err)
			}
		}
	}()

	if streamErr != nil {
		if errors.Is(streamErr, context.Canceled) || strings.Contains(streamErr.Error(), "context canceled") {
			b.say(s, channelID, "System", "⏹️ Turn stopped.", nil)
			return
		}
		var statusErr interface {
			GRPCStatus() *status.Status
		}
		if errors.As(streamErr, &statusErr) {
			if st := statusErr.GRPCStatus(); st != nil && st.Code() == codes.ResourceExhausted {
				b.say(s, channelID, "System", fmt.Sprintf("⏳ **%s is busy:** Another turn is currently in flight. Please wait for it to complete.", binding.AgentID), nil)
				return
			}
		}
		b.say(s, channelID, "System", fmt.Sprintf("❌ **Bridge error (%s):** %v", binding.AgentID, streamErr), nil)
		return
	}

	reply := strings.TrimSpace(assistantText.String())
	if reply != "" {
		reply = ExpandScratchpadSentinels(b.activeClient(), binding.AgentID, b.WsDir, reply)
		b.say(s, channelID, binding.AgentID, reply, wh)
	}
}

// withTyping runs fn while a background goroutine keeps the Discord typing indicator
// alive on channelID, stopping the indicator once fn returns. Only routed
// (bridged/SDK-direct) agents use the wrapper: native agents hold session.lock for the
// whole turn, and the lock-typing watcher asserts the indicator for every turn origin,
// so running it here too would double-assert.
func (b *Bot) withTyping(s *discordgo.Session, agentID, channelID string, fn func() error) error {
	if !b.isBridged(agentID) {
		return fn()
	}
	stopTyping := make(chan struct{})
	if s != nil {
		go func() {
			// Send initial typing indicator
			_ = s.ChannelTyping(channelID)
			ticker := time.NewTicker(6 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					_ = s.ChannelTyping(channelID)
				case <-stopTyping:
					return
				}
			}
		}()
	}
	err := fn()
	close(stopTyping)
	return err
}

// autoFillUnsyncedTurns replays background session turns not yet seen in Discord.
// It acquires LockChannelSync(channelID) for atomic state reads and commits.
// If limit > 0, backfills at most limit turns (or the last limit turns if fully synced).
// Returns the number of turns backfilled and any persistence error.
// afterSeq is forwarded to ReadSession so only turns newer than the cursor cross
// the wire; pass 0 to fetch the whole session.
func (b *Bot) autoFillUnsyncedTurns(s *discordgo.Session, binding *ChannelBinding, channelID string, limit int, afterSeq int64) (int, error) {
	syncUnlock := b.State.LockChannelSync(channelID)
	bnd := b.State.GetBinding(channelID)
	if bnd == nil {
		syncUnlock()
		return 0, nil
	}
	if b.isBridged(bnd.AgentID) {
		syncUnlock()
		return 0, nil
	}

	resp, err := b.activeClient().ReadSession(context.Background(), &agentv1.ReadSessionRequest{
		AgentId:      bnd.AgentID,
		WorkspaceDir: b.WsDir,
		AfterSeq:     afterSeq,
	})
	if err != nil {
		syncUnlock()
		return 0, fmt.Errorf("failed to read session turns: %w", err)
	}
	turns := SessionTurnsWithSeq(resp.GetTurns())
	if len(turns) == 0 {
		syncUnlock()
		return 0, nil
	}

	unsynced, newSeq, gap := DiffUnsyncedTurns(turns, bnd.LastSeq)
	if gap > 0 {
		log.Printf("⚠️ channel %s could not verify %d turns older than cursor %d; they are outside the retained session", channelID, gap, bnd.LastSeq)
	}
	if limit > 0 && len(unsynced) == 0 && len(turns) > 0 {
		if limit > len(turns) {
			limit = len(turns)
		}
		unsynced = turns[len(turns)-limit:]
	} else if limit > 0 && len(unsynced) > limit {
		unsynced = unsynced[len(unsynced)-limit:]
	}

	if len(unsynced) == 0 {
		if bnd.LastSeq == 0 && newSeq > 0 {
			for _, t := range turns {
				if t.Content != nil {
					bnd.ConsumePendingUserHash(ComputeTurnHash(t.Content))
				}
			}
			bnd.LastSeq = newSeq
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to persist initial sync cursor: %v", err)
			}
		}
		syncUnlock()
		return 0, nil
	}

	// Echo-bug guard (claude diagnosis, 2026-09-17): a leading-edge sync can observe a
	// user-only tail before the assistant response is written - the fsnotify event for the
	// user turn fires while the handler is still generating. Rendering that tail as a
	// standalone [User Turn] backfill echoes the user's own message back into the channel
	// (the reported screenshot: the user text verbatim under a date-hook preamble). Defer
	// the tail while IsGenerating is set; once a paired assistant turn exists (or generation
	// clears), the next sync re-diffs it. When IsGenerating has cleared and no assistant
	// arrived, the tail is a genuine orphan and renders per existing backfill semantics.
	deferredTail := false
	if bnd.IsGenerating && len(unsynced) > 0 {
		if last := unsynced[len(unsynced)-1]; last.Content != nil && last.Content.Role == "user" && !IsSyntheticHarnessTurn(last.Content) && strings.TrimSpace(contentText(last.Content)) != "" {
			// Only a text-bearing user turn can echo back as a [User Turn] message. Tool-response
			// turns share the user role but carry FunctionResponse parts with empty contentText;
			// deferring those would stall the tool-cycle watermark mid-generation.
			deferredTail = true
			unsynced = unsynced[:len(unsynced)-1]
			// Hold the cursor at the newest turn actually rendered, so the next pass re-sees the
			// deferred tail whether it ends up paired with an assistant turn or orphaned.
			if len(unsynced) > 0 {
				newSeq = unsynced[len(unsynced)-1].Seq
			} else {
				newSeq = bnd.LastSeq
			}
		}
	}
	if deferredTail && len(unsynced) == 0 {
		// Only the deferred tail was unsynced; nothing to render this pass and the
		// watermark stays put so the next sync can pair or orphan it.
		syncUnlock()
		return 0, nil
	}

	type turnItem struct {
		turn   *genai.Content
		isEcho bool
	}
	var toProcess []turnItem

	for _, t := range unsynced {
		turn := t.Content
		if turn == nil {
			continue
		}
		if turn.Role == "user" {
			turnHash := ComputeTurnHash(turn)
			if bnd.ConsumePendingUserHash(turnHash) {
				toProcess = append(toProcess, turnItem{turn: turn, isEcho: true})
				continue
			}
		}
		toProcess = append(toProcess, turnItem{turn: turn, isEcho: false})
	}

	bnd.LastSeq = newSeq
	if err := b.State.SetBinding(bnd); err != nil {
		syncUnlock()
		return 0, fmt.Errorf("failed to update binding sync markers: %w", err)
	}

	agentID := bnd.AgentID
	verbose := bnd.Verbose
	whID := bnd.WebhookID
	whToken := bnd.WebhookToken

	syncUnlock()

	var wh *discordgo.Webhook
	if whID != "" && whToken != "" {
		wh = &discordgo.Webhook{ID: whID, Token: whToken}
	}

	for _, item := range toProcess {
		turn := item.turn
		if item.isEcho {
			continue
		}

		if IsSyntheticHarnessTurn(turn) {
			if verbose {
				badge := FormatSyntheticHarnessTurn(turn)
				if badge != "" {
					b.say(s, channelID, "System", badge, nil)
				}
			}
			continue
		}

		if turn.Role == "user" {
			text := FormatUserBackfillMessage(turn)
			if text != "" {
				b.say(s, channelID, "User", text, nil)
			}
		} else {
			text := FormatAssistantBackfillMessage(turn)
			if text != "" {
				text = ExpandScratchpadSentinels(b.activeClient(), agentID, b.WsDir, text)
				b.say(s, channelID, agentID, text, wh)
			}
		}
	}

	return len(unsynced), nil
}

// adoptSeqCursor re-points every channel bound to agentID at the newest turn in its session
// without posting anything. It is what a rewind or rollback needs: the old cursor refers to a
// history that no longer exists, and the turns now on disk were already rendered or predate
// the binding, so neither should be replayed into the channel.
func (b *Bot) adoptSeqCursor(agentID string) {
	for _, binding := range b.State.GetAllBindings() {
		if binding.AgentID != agentID {
			continue
		}
		unlock := b.State.LockChannelSync(binding.ChannelID)
		bnd := b.State.GetBinding(binding.ChannelID)
		if bnd == nil || bnd.AgentID != agentID {
			unlock()
			continue
		}
		resp, err := b.activeClient().ReadSession(context.Background(), &agentv1.ReadSessionRequest{
			AgentId:      agentID,
			WorkspaceDir: b.WsDir,
		})
		if err != nil {
			log.Printf("⚠️ could not adopt sync cursor for channel %s: %v", binding.ChannelID, err)
			unlock()
			continue
		}
		turns := SessionTurnsWithSeq(resp.GetTurns())
		if len(turns) > 0 {
			bnd.LastSeq = turns[len(turns)-1].Seq
			if err := b.State.SetBinding(bnd); err != nil {
				log.Printf("⚠️ failed to persist adopted sync cursor in channel %s: %v", binding.ChannelID, err)
			}
		}
		unlock()
	}
}
