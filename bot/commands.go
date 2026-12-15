package bot

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
	agentv1 "github.com/colinrgodsey/wackypub/pkg/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SlashCommands defines the Discord application commands registered by wackydiscord.
// errGeneratingBusy is the common rejection shown when a command that would race a
// live generation turn arrives while the agent is already generating.
const errGeneratingBusy = "⚠️ Agent is currently generating; please wait for generation to complete before running `%s`."

var SlashCommands = []*discordgo.ApplicationCommand{
	{
		Name:        "bind",
		Description: "Bind this Discord channel to a WackyPub agent in the workspace",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionString,
				Name:        "agent",
				Description: "The agent ID to bind to this channel",
				Required:    true,
			},
		},
	},
	{
		Name:        "unbind",
		Description: "Unbind this Discord channel from its current WackyPub agent",
	},
	{
		Name:        "status",
		Description: "Show the bound agent's status, turn count, and configuration",
	},
	{
		Name:        "fill",
		Description: "Backfill unposted background session turns for the bound agent",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionInteger,
				Name:        "limit",
				Description: "Maximum number of past turns to backfill (default: all unsynced)",
				Required:    false,
			},
		},
	},
	{
		Name:        "verbose",
		Description: "Toggle verbose tool execution output for this channel",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionBoolean,
				Name:        "enabled",
				Description: "Enable or disable verbose tool display",
				Required:    false,
			},
		},
	},
	{
		Name:        "agents",
		Description: "List all agents discovered in the WackyPub workspace",
	},
	{
		Name:        "stop",
		Description: "Cancel the in-flight turn of the bound agent",
	},
	{
		Name:        "compact",
		Description: "Archive the bound agent's oldest session turns into MEMORY.md",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionBoolean,
				Name:        "force",
				Description: "Archive turns even when the session is still under the compaction threshold",
				Required:    false,
			},
		},
	},
	{
		Name:        "aside",
		Description: "Ask the bound agent a one-shot question against its context, with no turn and nothing persisted",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionString,
				Name:        "question",
				Description: "What to ask the agent",
				Required:    true,
			},
		},
	},
	{
		Name:        "add",
		Description: "Queue a message into the bound agent's session without triggering a turn",
		Options: []*discordgo.ApplicationCommandOption{
			{
				Type:        discordgo.ApplicationCommandOptionString,
				Name:        "message",
				Description: "Text to append to the agent's session",
				Required:    true,
			},
		},
	},
	{
		Name:        "claim",
		Description: "Claim ownership of this bot instance",
	},
	{
		Name:        "unclaim",
		Description: "Release ownership of this bot instance",
	},
}

// interactionUserID extracts the caller's Discord user ID from an interaction, handling both guild Member and DM User.
func interactionUserID(i *discordgo.InteractionCreate) string {
	if i == nil {
		return ""
	}
	if i.Member != nil && i.Member.User != nil {
		return i.Member.User.ID
	}
	if i.User != nil {
		return i.User.ID
	}
	return ""
}

// RegisterSlashCommands registers all application commands globally or for a specific guild.
func (b *Bot) RegisterSlashCommands(guildID string) error {
	for _, cmd := range SlashCommands {
		_, err := b.Session.ApplicationCommandCreate(b.AppID, guildID, cmd)
		if err != nil {
			return fmt.Errorf("failed to register slash command %q: %w", cmd.Name, err)
		}
	}
	return nil
}

// HandleInteraction processes slash command interactions.
func (b *Bot) HandleInteraction(s *discordgo.Session, i *discordgo.InteractionCreate) {
	if i.Type != discordgo.InteractionApplicationCommand {
		return
	}

	data := i.ApplicationCommandData()
	uid := interactionUserID(i)
	if data.Name != "claim" && !b.State.IsAllowedUser(uid) {
		msg := "❌ This bot is claimed by another user."
		if b.State.ClaimedUser() == "" {
			msg = "❌ This bot is unclaimed — run `/claim` to take ownership."
		}
		b.respondInteraction(s, i, msg, true)
		return
	}

	switch data.Name {
	case "claim":
		b.handleClaimCommand(s, i)
	case "unclaim":
		b.handleUnclaimCommand(s, i)
	case "bind":
		b.handleBindCommand(s, i)
	case "unbind":
		b.handleUnbindCommand(s, i)
	case "status":
		b.handleStatusCommand(s, i)
	case "fill":
		b.handleFillCommand(s, i)
	case "verbose":
		b.handleVerboseCommand(s, i)
	case "agents":
		b.handleAgentsCommand(s, i)
	case "stop":
		b.handleStopCommand(s, i)
	case "compact":
		b.handleCompactCommand(s, i)
	case "aside":
		b.handleAsideCommand(s, i)
	case "add":
		b.handleAddCommand(s, i)
	}
}

func (b *Bot) handleClaimCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	uid := interactionUserID(i)
	if uid == "" {
		b.respondInteraction(s, i, "❌ Unable to identify Discord user.", true)
		return
	}

	ok, owner, err := b.State.TryClaim(uid)
	if err != nil {
		b.respondInteraction(s, i, "❌ Failed to persist state, try again.", true)
		return
	}
	if ok {
		b.respondInteraction(s, i, fmt.Sprintf("✅ Bot claimed successfully by <@%s>.", uid), true)
		return
	}

	b.respondInteraction(s, i, fmt.Sprintf("❌ This bot is already claimed by <@%s>.", owner), true)
}

func (b *Bot) handleUnclaimCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	uid := interactionUserID(i)
	if uid == "" {
		b.respondInteraction(s, i, "❌ Unable to identify Discord user.", true)
		return
	}

	ok, err := b.State.Unclaim(uid)
	if err != nil {
		b.respondInteraction(s, i, "❌ Failed to persist state, try again.", true)
		return
	}
	if !ok {
		b.respondInteraction(s, i, "❌ Failed to unclaim: you are not the current owner.", true)
		return
	}

	b.respondInteraction(s, i, "✅ Bot ownership released. Anyone can now claim the bot using `/claim`.", true)
}

func (b *Bot) handleBindCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	turnUnlock := b.State.LockChannelTurn(i.ChannelID)
	defer turnUnlock()

	agentID := ""
	for _, opt := range i.ApplicationCommandData().Options {
		if opt.Name == "agent" {
			agentID = strings.TrimSpace(opt.StringValue())
		}
	}

	if agentID == "" || strings.Contains(agentID, "/") || strings.Contains(agentID, "\\") || agentID == "." || agentID == ".." {
		b.respondInteraction(s, i, "❌ A valid agent ID (alphanumeric directory name) is required.", true)
		return
	}

	// Verify agent exists
	presence, insp, err := b.classifyAgentWithRetry(context.Background(), agentID)
	switch presence {
	case agentServiceUnreachable:
		if b.isBridged(agentID) {
			var execErr *exec.Error
			var exitErr *exec.ExitError
			var statusErr interface {
				GRPCStatus() *status.Status
			}
			if errors.Is(err, exec.ErrNotFound) || errors.As(err, &execErr) {
				b.respondInteraction(s, i, fmt.Sprintf("❌ Cannot bind to %s: bridge executable not found (%v)", agentID, err), true)
				return
			}
			if errors.As(err, &exitErr) {
				b.respondInteraction(s, i, fmt.Sprintf("⚠️ Cannot bind to %s: bridge process failed to start: %v", agentID, err), true)
				return
			}
			if errors.As(err, &statusErr) {
				if st := statusErr.GRPCStatus(); st != nil {
					switch st.Code() {
					case codes.NotFound:
						b.respondInteraction(s, i, fmt.Sprintf("❌ Cannot bind to %s: bridge executable not found (%v)", agentID, err), true)
						return
					case codes.Unavailable:
						b.respondInteraction(s, i, fmt.Sprintf("⚠️ Cannot bind to %s: bridge process failed to start: %v", agentID, err), true)
						return
					}
				}
			}
			if err == nil {
				b.respondInteraction(s, i, fmt.Sprintf("❌ Cannot bind to %s: bridge error: inspect returned empty response", agentID), true)
				return
			}
			b.respondInteraction(s, i, fmt.Sprintf("❌ Cannot bind to %s: bridge error: %v", agentID, err), true)
			return
		}
		b.respondInteraction(s, i, fmt.Sprintf("⏳ **Not ready:** the agent service is not answering yet, so agent **%s** could not be verified: %v. Try again in a moment.", agentID, err), true)
		return
	case agentAbsent:
		listResp, listErr := b.activeClient().ListAgents(context.Background(), &agentv1.ListAgentsRequest{WorkspaceDir: b.WsDir})
		availStr := "none"
		if listErr != nil {
			availStr = fmt.Sprintf("could not read the workspace, listing failed: %v", listErr)
		} else if listResp != nil && len(listResp.GetAgentIds()) > 0 {
			availStr = strings.Join(listResp.GetAgentIds(), ", ")
		}
		b.respondInteraction(s, i, fmt.Sprintf("❌ Agent %q was not found in workspace %s.\nAvailable agents: %s", agentID, b.WsDir, availStr), true)
		return
	}

	if !b.isBridged(agentID) && insp.GetRuntimeJsonExists() && !insp.GetRuntimeJsonValid() {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Agent %q has an invalid `runtime.json`: %s", agentID, insp.GetRuntimeJsonError()), true)
		return
	}

	modelName := "default"
	if b.isBridged(agentID) {
		// The bridged agent's model lives in the harness, not in runtime.json.
		// It is confirmed via the model CLI after the ack below (the CLI
		// cold-spawns the harness and must not sit in Discord's 3s interaction
		// window); the ack carries the placeholder and is edited in place.
		modelName = "bridged"
	} else if insp.GetRuntimeJsonValid() {
		if m, _ := runtimeSummary(insp.GetAgentDir()); m != "" {
			modelName = m
		}
	}

	// Look up or create channel webhook
	var whID, whToken string
	if wh, err := EnsureWebhook(s, i.ChannelID); err == nil && wh != nil {
		whID = wh.ID
		whToken = wh.Token
	}

	// Read existing turns to initialize sync state. A failed read must refuse the bind
	// rather than seed an empty baseline: lastIdx -1 looks identical to "nothing has been
	// synced yet", and the next sync pass would then replay the agent's entire history into
	// the channel as unsynced turns.
	var seedSeq int64
	if !b.isBridged(agentID) {
		readResp, err := b.activeClient().ReadSession(context.Background(), &agentv1.ReadSessionRequest{AgentId: agentID, WorkspaceDir: b.WsDir})
		if err != nil {
			b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to read session history for agent %q, refusing to bind with an unknown baseline: %v", agentID, err), true)
			return
		}
		// Seed the cursor at the newest turn. Without a baseline the channel reads as never
		// synced, and the first sync pass would replay the agent's whole history into Discord.
		if seeded := SessionTurnsWithSeq(readResp.GetTurns()); len(seeded) > 0 {
			seedSeq = seeded[len(seeded)-1].Seq
		}
	}

	binding := &ChannelBinding{
		ChannelID:    i.ChannelID,
		GuildID:      i.GuildID,
		AgentID:      agentID,
		WebhookID:    whID,
		WebhookToken: whToken,
		LastSeq:      seedSeq,
	}

	syncUnlock := b.State.LockChannelSync(i.ChannelID)
	err = b.State.SetBinding(binding)
	syncUnlock()
	if err != nil {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to save binding: %v", err), true)
		return
	}

	if !b.isBridged(agentID) {
		b.feed.watch(agentID)
		b.lockTyping.watch(agentID)
	}

	b.respondInteraction(s, i, bindAckMessage(agentID, modelName), false)

	if b.isBridged(agentID) {
		if m, err := b.bridgedModelGet(agentID); err == nil {
			b.confirmBridgedModel(s, i, agentID, m)
		}
	}
}

func bindAckMessage(agentID, modelName string) string {
	return fmt.Sprintf("✅ Channel bound to agent **%s** (model: `%s`)!\nMessages sent in this channel will drive this agent.", agentID, modelName)
}

func (b *Bot) handleUnbindCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	// Pre-lock existence check
	if b.State.GetBinding(i.ChannelID) == nil {
		b.respondInteraction(s, i, "ℹ️ This channel is not currently bound to any agent.", true)
		return
	}

	turnUnlock := b.State.LockChannelTurn(i.ChannelID)
	defer turnUnlock()

	syncUnlock := b.State.LockChannelSync(i.ChannelID)
	defer syncUnlock()

	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "ℹ️ This channel is not currently bound to any agent.", true)
		return
	}

	agentID := binding.AgentID
	if err := b.State.RemoveBinding(i.ChannelID); err != nil {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to unbind channel: %v", err), true)
		return
	}

	b.feed.unwatch(agentID)
	b.lockTyping.unwatch(agentID)

	b.respondInteraction(s, i, fmt.Sprintf("🔓 Channel unbound from agent **%s**.", agentID), false)
}

func (b *Bot) handleStatusCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "ℹ️ This channel is not currently bound to any agent. Use `/bind <agent_id>` to connect one.", true)
		return
	}

	presence, insp, err := b.classifyAgentWithRetry(context.Background(), binding.AgentID)
	switch presence {
	case agentAbsent:
		b.respondInteraction(s, i, fmt.Sprintf("❌ **Binding Error:** Bound agent %q does not exist in workspace `%s`.", binding.AgentID, b.WsDir), true)
		return
	case agentServiceUnreachable:
		if b.isBridged(binding.AgentID) {
			b.respondInteraction(s, i, fmt.Sprintf("❌ **Bridge Error:** Could not inspect bound agent %q: %v", binding.AgentID, err), true)
		} else {
			b.respondInteraction(s, i, fmt.Sprintf("⏳ **Not ready:** the agent service is not answering yet, so status for **%s** could not be verified. Try again in a moment.", binding.AgentID), true)
		}
		return
	}

	memResp, memErr := b.activeClient().ReadMemory(context.Background(), &agentv1.ReadMemoryRequest{AgentId: binding.AgentID, WorkspaceDir: b.WsDir})
	mem := ""
	if memErr != nil {
		mem = fmt.Sprintf("memory unavailable: %v", memErr)
	} else if memResp != nil {
		mem = memResp.GetMemoryMd()
	}
	memSnippet := strings.TrimSpace(mem)
	if len(memSnippet) > 300 {
		memSnippet = memSnippet[:300] + "..."
	}
	if memSnippet == "" {
		memSnippet = "*(empty)*"
	}

	modelName := "default"
	endpoint := "default"
	if b.isBridged(binding.AgentID) {
		// Model was confirmed at bind time and carried on the binding
		// (bridgedModelGet); keep the placeholder for bindings saved before
		// that or when the CLI could not answer.
		modelName = "bridged"
		if binding.Model != "" {
			modelName = binding.Model
		}
		bin := b.bridgeBinary(binding.AgentID)
		if bin != "" {
			endpoint = bin + " bridge"
		} else {
			endpoint = "remote bridge"
		}
	} else if insp.GetRuntimeJsonValid() {
		m, ep := runtimeSummary(insp.GetAgentDir())
		if m != "" {
			modelName = m
		}
		if ep != "" {
			endpoint = ep
		}
	} else if insp.GetRuntimeJsonExists() && !insp.GetRuntimeJsonValid() {
		modelName = fmt.Sprintf("error: %s", insp.GetRuntimeJsonError())
	}

	status := fmt.Sprintf(
		"🤖 **Agent:** `%s`\n"+
			"📡 **Model:** `%s` (%s)\n"+
			"💬 **Session Turns:** %d\n"+
			"🔧 **Tools Available:** %d (%s)\n"+
			"🔊 **Verbose Mode:** `%v`\n\n"+
			"🧠 **Memory Preview:**\n```markdown\n%s\n```",
		insp.GetAgentId(),
		modelName,
		endpoint,
		insp.GetSessionTurnCount(),
		len(insp.GetDiscoveredTools()),
		strings.Join(insp.GetDiscoveredTools(), ", "),
		binding.Verbose,
		memSnippet,
	)

	b.respondInteraction(s, i, status, false)
}

func (b *Bot) handleFillCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	// Pre-lock existence check
	if b.State.GetBinding(i.ChannelID) == nil {
		b.respondInteraction(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.", true)
		return
	}

	// Defer response to allow backfill processing. If the ack itself fails there is nothing
	// to edit later - Discord never learns we're working on it - so skip straight to
	// aborting instead of doing the backfill work and then also failing to report it.
	if s != nil && i != nil && i.Interaction != nil {
		if err := s.InteractionRespond(i.Interaction, &discordgo.InteractionResponse{
			Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		}); err != nil {
			log.Printf("⚠️ failed to defer interaction response in channel %s: %v", i.ChannelID, err)
			return
		}
	}

	syncUnlock := b.State.LockChannelSync(i.ChannelID)
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		syncUnlock()
		b.editInteractionResponse(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.")
		return
	}

	if binding.IsGenerating {
		syncUnlock()
		b.editInteractionResponse(s, i, fmt.Sprintf(errGeneratingBusy, "/fill"))
		return
	}
	if b.isBridged(binding.AgentID) {
		syncUnlock()
		b.editInteractionResponse(s, i, fmt.Sprintf("ℹ️ Backfill is not supported for bridged agent **%s** (session history is managed by external harness).", binding.AgentID))
		return
	}
	syncUnlock()

	presence, _, err := b.classifyAgentWithRetry(context.Background(), binding.AgentID)
	switch presence {
	case agentAbsent:
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ **Binding Error:** Bound agent %q does not exist in workspace `%s`.", binding.AgentID, b.WsDir))
		return
	case agentServiceUnreachable:
		b.editInteractionResponse(s, i, fmt.Sprintf("⏳ **Not ready:** the agent service is not answering yet, so backfill for **%s** could not be performed: %v. Try again in a moment.", binding.AgentID, err))
		return
	}

	limit := -1
	if i != nil && i.Data != nil {
		for _, opt := range i.ApplicationCommandData().Options {
			if opt.Name == "limit" {
				limit = int(opt.IntValue())
			}
		}
	}

	count, err := b.autoFillUnsyncedTurns(s, binding, i.ChannelID, limit, 0)
	if err != nil {
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Failed to backfill session turns: %v", err))
		return
	}

	if count == 0 {
		b.editInteractionResponse(s, i, "✅ Channel is already up to date with session history.")
		return
	}

	b.editInteractionResponse(s, i, fmt.Sprintf("✅ Backfilled %d session turns for **%s**.", count, binding.AgentID))
}

func (b *Bot) handleVerboseCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	syncUnlock := b.State.LockChannelSync(i.ChannelID)
	defer syncUnlock()

	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.", true)
		return
	}

	hasExplicit := false
	newVal := !binding.Verbose
	for _, opt := range i.ApplicationCommandData().Options {
		if opt.Name == "enabled" {
			newVal = opt.BoolValue()
			hasExplicit = true
		}
	}
	_ = hasExplicit

	binding.Verbose = newVal
	if err := b.State.SetBinding(binding); err != nil {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to update verbose setting: %v", err), true)
		return
	}

	b.respondInteraction(s, i, fmt.Sprintf("🔊 Verbose mode set to **`%v`** for agent **%s**.", newVal, binding.AgentID), false)
}

func (b *Bot) handleAgentsCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	resp, err := b.activeClient().ListAgents(context.Background(), &agentv1.ListAgentsRequest{WorkspaceDir: b.WsDir})
	if err != nil {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to list agents: %v", err), true)
		return
	}
	ids := resp.GetAgentIds()

	if len(ids) == 0 {
		b.respondInteraction(s, i, fmt.Sprintf("📂 No agents found in workspace `%s`.", b.WsDir), true)
		return
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("📂 **Workspace Agents (%d found):**\n\n", len(ids)))
	for _, id := range ids {
		insp, err := b.activeClient().InspectAgent(context.Background(), &agentv1.InspectAgentRequest{AgentId: id, WorkspaceDir: b.WsDir})
		if err != nil || insp == nil {
			sb.WriteString(fmt.Sprintf("• `%s` *(inspection error)*\n", id))
			continue
		}
		statusIcon := "⚪"
		modelName := "default"
		if b.isBridged(id) {
			statusIcon = "🟢"
			modelName = "bridged"
		} else if insp.GetRuntimeJsonValid() {
			statusIcon = "🟢"
			if m, _ := runtimeSummary(insp.GetAgentDir()); m != "" {
				modelName = m
			}
		} else if insp.GetRuntimeJsonExists() {
			statusIcon = "🟡"
		}
		sb.WriteString(fmt.Sprintf("%s **`%s`** — Model: `%s`, Turns: %d, Tools: %d\n", statusIcon, id, modelName, insp.GetSessionTurnCount(), len(insp.GetDiscoveredTools())))
	}

	b.respondInteraction(s, i, sb.String(), false)
}

// handleStopCommand cancels the in-flight generation for the agent bound to the
// channel where /stop was invoked. Authorization is enforced in HandleInteraction:
// /stop is not the /claim command, so the D102 allowlist gate (IsAllowedUser) runs
// first and only the claimed owner reaches this handler - nobody else can cancel
// a turn they did not start.
//
// Cancel semantics (chosen and documented): PARTIAL COMMIT. HandleMessageCreate
// persists the user's message to session.jsonl via AddUserTurn BEFORE generation
// starts, so a cancelled turn keeps the user turn and cleanly aborts the model
// turn - no torn/partial model output is ever written. The orphaned user turn is
// reconciled with the next user message by CleanSessionTurns. The SDK unregisters
// the in-flight turn when its stream unwinds, so a subsequent /stop reports
// 'no in-flight turn' instead of cancelling a stale registration.
func (b *Bot) handleStopCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "ℹ️ This channel is not currently bound to any agent. Use `/bind <agent_id>` to connect one.", true)
		return
	}

	client := b.activeClient()
	if client == nil {
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to cancel turn for agent **%s**: agent protocol client is not initialised", binding.AgentID), false)
		return
	}

	if _, err := client.CancelTurn(context.Background(), &agentv1.CancelTurnRequest{AgentId: binding.AgentID, WorkspaceDir: b.WsDir}); err != nil {
		if strings.Contains(err.Error(), "no in-flight turn") {
			b.respondInteraction(s, i, fmt.Sprintf("ℹ️ No in-flight turn for agent **%s**.", binding.AgentID), false)
			return
		}
		b.respondInteraction(s, i, fmt.Sprintf("❌ Failed to cancel turn for agent **%s**: %v", binding.AgentID, err), false)
		return
	}

	b.respondInteraction(s, i, fmt.Sprintf("⏹️ Turn cancelled for agent **%s**.", binding.AgentID), false)
}

func (b *Bot) respondInteraction(s *discordgo.Session, i *discordgo.InteractionCreate, message string, ephemeral bool) {
	if s == nil || i == nil || i.Interaction == nil {
		return
	}
	flags := discordgo.MessageFlags(0)
	if ephemeral {
		flags = discordgo.MessageFlagsEphemeral
	}

	if err := s.InteractionRespond(i.Interaction, &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Content: message,
			Flags:   flags,
		},
	}); err != nil {
		log.Printf("⚠️ failed to respond to interaction in channel %s: %v", i.ChannelID, err)
	}
}

func (b *Bot) editInteractionResponse(s *discordgo.Session, i *discordgo.InteractionCreate, message string) {
	if s == nil || i == nil || i.Interaction == nil {
		return
	}
	if _, err := s.InteractionResponseEdit(i.Interaction, &discordgo.WebhookEdit{
		Content: &message,
	}); err != nil {
		log.Printf("⚠️ failed to edit interaction response in channel %s: %v", i.ChannelID, err)
	}
}

// asideQuestionTimeout bounds one aside RPC. A full contextual turn on a slow runtime can
// legitimately take minutes, so this is a fuse against a wedged bridge rather than a normal
// operating limit; past it the caller is told the aside was abandoned.
const asideQuestionTimeout = 5 * time.Minute

// handleAsideCommand asks the bound agent a one-shot question against its accumulated session
// context. Unlike every other command here it deliberately does not reject a running
// generation and takes no session lock: the aside forks the context in memory, denies tool
// invocation, and persists nothing, so asking while the agent is mid-turn is the feature and
// not a race (D112 aside contract).
func (b *Bot) handleAsideCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.", true)
		return
	}

	question := ""
	for _, opt := range i.ApplicationCommandData().Options {
		// The payload is Discord-supplied, so only read the option as a string when it is one.
		if opt.Name == "question" && opt.Type == discordgo.ApplicationCommandOptionString {
			if v, ok := opt.Value.(string); ok {
				question = strings.TrimSpace(v)
			}
		}
	}
	if question == "" {
		b.respondInteraction(s, i, "❌ `/aside` needs a question, e.g. `/aside what are you blocked on?`", true)
		return
	}

	// The answer is a model turn, so it does not fit inside Discord's interaction window. If
	// the ack itself fails there is nothing to edit later, so abort instead of running an
	// aside whose answer has nowhere to go.
	if s != nil && i != nil && i.Interaction != nil {
		if err := s.InteractionRespond(i.Interaction, &discordgo.InteractionResponse{
			Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		}); err != nil {
			log.Printf("⚠️ failed to defer interaction response in channel %s: %v", i.ChannelID, err)
			return
		}
	}

	// Asides against one agent queue behind each other. The protocol does not serialize them -
	// every call forks its own in-memory session - so without this two people asking at once
	// both pay for a full context turn simultaneously. Nothing else takes this mutex, so a
	// generation is never blocked by a queued aside.
	unlock := b.State.LockAgentAside(binding.AgentID)
	defer unlock()

	// Resolved rather than called on the SDK directly, so a bridged agent gets the bridge's own
	// answer - including its refusal - instead of a local agent nobody is talking to.
	client := b.activeClient()
	if client == nil {
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Could not reach agent **%s**: agent protocol client is not initialised", binding.AgentID))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), asideQuestionTimeout)
	defer cancel()

	resp, err := client.AsideQuestion(ctx, &agentv1.AsideQuestionRequest{
		AgentId:      binding.AgentID,
		Question:     question,
		WorkspaceDir: b.WsDir,
	})
	if err != nil {
		if msg, ok := bridgeUnsupportedMessage(binding.AgentID, "Aside", err); ok {
			b.editInteractionResponse(s, i, msg)
			return
		}
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Aside failed for **%s**: %v", binding.AgentID, err))
		return
	}

	chunks := SplitDiscordMessage(asideReply(binding.AgentID, resp))
	if len(chunks) == 0 {
		b.editInteractionResponse(s, i, fmt.Sprintf("ℹ️ **%s** returned an empty aside answer.", binding.AgentID))
		return
	}
	b.editInteractionResponse(s, i, chunks[0])
	// An answer longer than one Discord message continues as ordinary channel messages: the
	// interaction channel is capped, the answer is not.
	for _, chunk := range chunks[1:] {
		// The answer already exists, so a failed continuation is reported rather than retried:
		// re-running the aside would cost a second full context turn for a Discord hiccup.
		if err := SendAgentMessage(s, i.ChannelID, binding.AgentID, chunk, nil); err != nil {
			log.Printf("⚠️ failed to deliver the rest of the aside in channel %s: %v", i.ChannelID, err)
		}
	}
}

// bridgeUnsupportedMessage recognises a bridge that refuses an RPC with codes.Unimplemented -
// a remote bridged harness session cannot fork the agent's accumulated context, and cannot take
// input without prompting it - and turns the refusal into the reply the caller should see,
// keeping the bridge's own explanation instead of flattening a designed answer into "the
// command failed". errors.As walks wrapped errors, so a dispatch layer that wrapped the status
// error is still recognised.
func bridgeUnsupportedMessage(agentID string, what string, err error) (string, bool) {
	var statusErr interface {
		GRPCStatus() *status.Status
	}
	if !errors.As(err, &statusErr) {
		return "", false
	}
	st := statusErr.GRPCStatus()
	if st == nil || st.Code() != codes.Unimplemented {
		return "", false
	}
	if msg := strings.TrimSpace(st.Message()); msg != "" {
		return fmt.Sprintf("ℹ️ %s is not supported for bridged agent **%s**: %s", what, agentID, msg), true
	}
	return fmt.Sprintf("ℹ️ %s is not supported for bridged agent **%s**.", what, agentID), true
}

// asideReply formats the answer so it reads as what it is: an answer forked from the agent's
// context that nothing afterwards remembers. The footer is where a denied tool attempt or a
// fallback warning surfaces, because without it "I ran the tests and they pass" from an agent
// that was never allowed to run anything is indistinguishable from the real thing.
func asideReply(agentID string, resp *agentv1.AsideQuestionResponse) string {
	text := strings.TrimSpace(resp.GetText())
	if text == "" {
		return fmt.Sprintf("ℹ️ **%s** returned an empty aside answer.", agentID)
	}

	var notes []string
	if denials := resp.GetToolDenials(); denials > 0 {
		notes = append(notes, fmt.Sprintf("%d tool attempt(s) denied", denials))
	}
	notes = append(notes, resp.GetWarnings()...)
	if usage := resp.GetUsage(); usage != nil && usage.GetTotalTokens() > 0 {
		notes = append(notes, fmt.Sprintf("%d tokens", usage.GetTotalTokens()))
	}

	if len(notes) == 0 {
		return fmt.Sprintf("💬 **Aside · %s**\n%s", agentID, text)
	}
	return fmt.Sprintf("💬 **Aside · %s**\n%s\n\n— _%s_", agentID, text, strings.Join(notes, " · "))
}

// handleAddCommand appends the caller's message to the bound agent's session via AddUserTurn
// and generates nothing - the Discord analog of `wackypub agent add`. The turn waits in
// session.jsonl for the agent's next natural turn, where CleanSessionTurns merges consecutive
// user turns, so repeated /add calls coalesce into one user turn instead of violating the
// alternating-role rule that model APIs enforce.
//
// Two differences from /compact and /aside are deliberate:
//
//   - It answers directly instead of deferring, because an append is a locked file write and
//     not a model call, so it lands well inside Discord's interaction window. The exception is
//     worth knowing: AcquireSessionLock takes a blocking flock that no context deadline can
//     interrupt, so if a foreign process (a CLI turn, another bot) holds the session lock, the
//     append waits for it and the ack can arrive after the window. The turn is still queued,
//     and the verbose backfill shows it, so the rare case does not get a second dialog.
//   - It rejects while the bot is generating, unlike /aside. AddUserTurn writes into the same
//     transcript the runner is appending to, so a mid-generation add is precisely the
//     interleaving the session lock exists to prevent.
func (b *Bot) handleAddCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.", true)
		return
	}

	if binding.IsGenerating {
		b.respondInteraction(s, i, fmt.Sprintf(errGeneratingBusy, "/add"), true)
		return
	}

	message := ""
	for _, opt := range i.ApplicationCommandData().Options {
		// StringValue panics on an option of another type, and the payload is Discord-supplied.
		if opt.Name == "message" && opt.Type == discordgo.ApplicationCommandOptionString {
			if v, ok := opt.Value.(string); ok {
				message = strings.TrimSpace(v)
			}
		}
	}
	if message == "" {
		b.respondInteraction(s, i, "❌ `/add` needs a message, e.g. `/add the staging key rotated this morning`", true)
		return
	}

	// Resolved rather than called on the SDK directly, so a channel bound to a routed agent sends
	// the append to the bridge that owns the session instead of writing into a local folder that
	// nothing will ever read.
	client := b.activeClient()
	if client == nil {
		b.respondInteraction(s, i, queueFailure(binding.AgentID, fmt.Errorf("agent protocol client is not initialised")), false)
		return
	}

	res, err := client.AddUserTurn(context.Background(), &agentv1.AddUserTurnRequest{
		AgentId:      binding.AgentID,
		Message:      message,
		WorkspaceDir: b.WsDir,
	})
	if err != nil {
		b.respondInteraction(s, i, queueFailure(binding.AgentID, err), false)
		return
	}

	b.respondInteraction(s, i, addAck(binding.AgentID, res), false)
}

// queueFailure words an append failure. A bridge that has not implemented the RPC is answering
// a question - can this harness take input without prompting - rather than failing, so its
// refusal and reason are what the operator needs.
func queueFailure(agentID string, err error) string {
	if msg, ok := bridgeUnsupportedMessage(agentID, "Queuing input", err); ok {
		return msg
	}
	return fmt.Sprintf("❌ Could not queue for **%s**: %v", agentID, err)
}

// addAck confirms storage in the bot's own voice and no one else's. Nothing answered the
// message, so the confirmation must not read like a reply; hook warnings are appended because
// RunUserMessageHooks may have rewritten the text on the way into the session.
func addAck(agentID string, res *agentv1.AddUserTurnResponse) string {
	ack := fmt.Sprintf("✅ Queued for **%s**. Nothing was generated - the agent picks it up on its next turn.", agentID)
	for _, warning := range res.GetWarnings() {
		ack += "\n\u26a0\ufe0f " + warning
	}
	return ack
}

// handleCompactCommand archives the bound agent's oldest turns into MEMORY.md. The D44
// gates stay in charge unless the caller passes force, and either way the reply states what
// happened: a skipped compaction is otherwise indistinguishable from a command that did
// nothing at all.
func (b *Bot) handleCompactCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	binding := b.State.GetBinding(i.ChannelID)
	if binding == nil {
		b.respondInteraction(s, i, "❌ This channel is not bound to any agent. Use `/bind <agent_id>` first.", true)
		return
	}

	// Compaction rewrites session.jsonl, which the runner is appending to. The session lock
	// would serialize it anyway, but a long generation would leave the caller staring at a
	// deferred Discord message, so this rejects cleanly instead of waiting.
	if binding.IsGenerating {
		b.respondInteraction(s, i, fmt.Sprintf(errGeneratingBusy, "/compact"), true)
		return
	}

	force := false
	for _, opt := range i.ApplicationCommandData().Options {
		// BoolValue panics on an option of another type, and the payload is Discord-supplied.
		if opt.Name == "force" && opt.Type == discordgo.ApplicationCommandOptionBoolean {
			force = opt.BoolValue()
		}
	}

	// Summarizing turns is a model call, so it does not fit inside Discord's interaction
	// window. If the ack itself fails there is nothing to edit later, so abort here instead
	// of running compaction and then also failing to report the result.
	if s != nil && i != nil && i.Interaction != nil {
		if err := s.InteractionRespond(i.Interaction, &discordgo.InteractionResponse{
			Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		}); err != nil {
			log.Printf("⚠️ failed to defer interaction response in channel %s: %v", i.ChannelID, err)
			return
		}
	}

	// Resolved rather than called on the SDK directly, so a channel bound to a routed agent
	// sends compaction to the bridge that owns the session instead of hunting for a local one.
	client := b.activeClient()
	if client == nil {
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Could not reach agent **%s**: agent protocol client is not initialised", binding.AgentID))
		return
	}

	before := b.sessionContextSnapshot(binding.AgentID)

	resp, err := client.CompactSession(context.Background(), &agentv1.CompactSessionRequest{
		AgentId:      binding.AgentID,
		Force:        force,
		WorkspaceDir: b.WsDir,
	})
	if err != nil {
		if msg, ok := bridgeUnsupportedMessage(binding.AgentID, "Compaction", err); ok {
			b.editInteractionResponse(s, i, msg)
			return
		}
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Compaction failed for **%s**: %v", binding.AgentID, err))
		return
	}
	if resp == nil {
		b.editInteractionResponse(s, i, fmt.Sprintf("❌ Compaction returned no result for **%s**.", binding.AgentID))
		return
	}

	if !resp.GetCompacted() {
		b.editInteractionResponse(s, i, compactSkippedMessage(binding.AgentID, before, force))
		return
	}
	b.editInteractionResponse(s, i, compactedMessage(binding.AgentID, before, b.sessionContextSnapshot(binding.AgentID)))
}

// sessionContextSnapshot decorates a compaction reply with turn and token counts. Errors
// become nil: the verdict comes from the RPC, these numbers only explain it.
func (b *Bot) sessionContextSnapshot(agentID string) *agentv1.InspectSessionContextResponse {
	resp, err := b.activeClient().InspectSessionContext(context.Background(), &agentv1.InspectSessionContextRequest{
		AgentId:      agentID,
		WorkspaceDir: b.WsDir,
	})
	if err != nil {
		return nil
	}
	return resp
}

func compactedMessage(agentID string, before, after *agentv1.InspectSessionContextResponse) string {
	archived := before.GetTurnCount() - after.GetTurnCount()
	if archived > 0 {
		unit := "turns"
		if archived == 1 {
			unit = "turn"
		}
		return fmt.Sprintf(
			"🗜️ **Compacted %s**: archived %d %s (%d to %d). The next turn starts with the compacted context.",
			agentID, archived, unit, before.GetTurnCount(), after.GetTurnCount(),
		)
	}
	// A routed agent keeps its session behind its bridge, so there are no local counts to quote.
	return fmt.Sprintf("🗜️ **Compacted %s**. The next turn starts with the compacted context.", agentID)
}

// compactSkippedMessage names the gate that refused, because a bare no is what sends an
// operator to the logs.
func compactSkippedMessage(agentID string, before *agentv1.InspectSessionContextResponse, force bool) string {
	if before == nil || before.GetTurnCount() == 0 {
		return fmt.Sprintf("ℹ️ Nothing to compact for **%s**: no session turns to archive.", agentID)
	}
	if force {
		return fmt.Sprintf("ℹ️ Compaction was forced for **%s** and archived nothing.", agentID)
	}
	return fmt.Sprintf(
		"ℹ️ Nothing to compact for **%s** yet: %d of %d tokens (%.0f%% of the compaction threshold) across %d turns. Use `/compact force:true` to archive anyway.",
		agentID,
		before.GetEstimatedTotalTokens(),
		before.GetCompactionThreshold(),
		before.GetPercentToThreshold(),
		before.GetTurnCount(),
	)
}
