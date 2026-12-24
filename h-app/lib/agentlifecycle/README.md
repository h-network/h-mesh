# agentlifecycle

A library, not a port. Start/stop/pause/resume logic for an agent/participant:
writes registry/policy/HMAC-key desired state, and delegates the actual
mechanism (a tmux window, for now) to callbacks the caller supplies. Supports
`tmux` and `api` port types today; openshell support was removed until that
module actually exists in h-mesh.

The first colleague hire (`tmux`, `headless` or `openshell`) when the lead key is absent or
empty becomes lead; later hires of any of those port types silently preserve the incumbent, and
`api` participants never claim it. Registry membership and lead selection
are published atomically (`_PUBLISH_LEAD_MEMBERSHIP_LUA` for tmux,
`_PUBLISH_HEADLESS_MEMBERSHIP_LUA` key 13 for headless and openshell, which claims nothing when it
rejects an unregistered `openshell` cluster) so a reconciler cannot create a new pane with a
non-lead guide. There is currently no direct leadership-transfer operation; a
retire followed by a later hire changes ownership: retiring the current lead
clears the key, and the next colleague hire claims it. `switch_port` leaves the key alone, so a
lead stays the lead across a tmux <-> headless swap.

## Switching port (`switch_port`)

`SwitchPort` (operator/host only, payload `{agent, port_type: "tmux"|"headless",
model?, effort?}`) moves an enrolled `tmux` or `headless` colleague to the other
port without retiring it, in this order:

1. Validate (pre-mutation; any refusal is `invalid_state`): a colleague of the
   other type, `model`/`effort` only for `headless` (omitted means cleared, not
   kept), a CLI that can run headless (to `headless`), no custom `cwd` (to `tmux`).
2. Publish the `<pod>:<tenant>:<agent>:switching` marker atomically (one swap at
   a time; TTL 300 s as a dead-host safety net) and announce it on the `events`
   stream. `pause_agent`, `resume_agent` and `stop_agent` refuse while it exists
   (`swap_in_progress`).
3. Pause the agent (its own pause, restored afterwards; an operator's pause is
   never lifted) and take the `delivery_lock`, waiting up to
   `SWITCH_PORT_DRAIN_TIMEOUT_S` (default 60 s). An active turn is **never**
   killed: on timeout the swap aborts, the agent is left exactly as found
   (`drain_timeout`).
4. Flush the hot tail (`modules/office/swap_hooks.py`): `tmux -> headless` indexes
   the pane transcript into private memory and seeds the newest exchanges into the
   `office` context; `headless -> tmux` indexes the hot turns of every context.
5. Flip, in one Lua script that also checks the marker is still ours and the row
   still names the old type: the registry row, plus the tmux-only keys (`context`,
   `tmux.fresh-session`, `tmux.rolled-session`) and the model/effort when going to
   headless, or the headless-only model/effort (and `resume=0`) when going to
   tmux. Incarnation, board, workspace, private memory and `lead` are not touched.
6. Close the tmux window (after the flip, so the reconciler cannot respawn it) or,
   going to tmux, wait for the reconciler's window and queue the handoff message.
7. Resume, kick the queued ingress, clear the marker, announce the end and record
   the outcome (`delivered`, or `failed` with `drain_timeout` / `invalid_state` /
   `host_error`) for `GET /deliveries/{stream_id}`.

A failure before the flip restores everything and dead-letters the envelope with
its reason. A failure after it is `host_error`, but the agent is already on the
new port type and is released.

## State ownership at stop/re-hire

A Redis key containing an agent name does not by itself say whether the state
belongs to one lifecycle instance, to the durable logical name, or to another
module's evidence. The stop boundary uses the following explicit ownership
map; an unlisted key is a defect, not implied permission to inherit it.

| state | classification and stop policy |
|---|---|
| registry field; owned tenant `lead` | Instance membership. Removed or compare-deleted in the stop script. |
| `ingress`, `processing` | Admitted custody whose effect is known not to have begun. The stop script moves each exact raw once into tenant `undeliverable`, then removes the per-name source keys so a successor cannot execute it. |
| `opening` | Outcome-unknown custody. The stop script moves each exact raw once into tenant `unresolved`, then removes the per-name source key. |
| `opened` | Bounded completion receipts. Preserved: they never replay an effect and remain acknowledgement evidence after retirement. |
| `paused`, `delivering` | Disposable instance coordination state. Deleted in the stop script. |
| `switching`, `switch-port.o<stream-id>` | A swap's in-flight marker (300 s TTL) and its outcome record (24 h TTL). Neither is deleted by stop; both expire on their own, and a stop is refused while the marker exists. |
| `launch`, `profile`, `provider`, `resume`, `skip-permissions`, `claude-tools`, `tags`, `hmac-keys`, `window.cause` | Instance-owned launch, permission, policy, credential, and creation state. Deleted in the same script. A successor must state its own optional configuration; omission means the default, never predecessor inheritance. |
| tenant `unresolved`, tenant `undeliverable` | Durable custody evidence that survives retirement and name reuse; each record carries the destination name, reason, and exact raw envelope. `unresolved` means an effect may have happened; `undeliverable` means it is known not to have begun because the destination retired. Both are read-only today, with no expiry. |
| `dead`, API `inbox`, `egress` | Durable message custody or outcome evidence, preserved to avoid silent deletion. Their current name-keying can expose predecessor inbox content or queued sends to a successor; core/API owns the identity-aware resolution and must not replace this with lifecycle `DEL`. |
| `activity`, `delivery.markers`, `pending.verify`, `usage.attributed`, `usage.requests`, `delivered.s<stream-id>` | Durable observation, verification, usage-dedup, or reply-provenance evidence. Preserved. Watchdog/tmux/reply-correlation own the remaining name-reuse attribution question: successor activity can currently confirm a predecessor `pending.verify`, and `delivered.*` can validate predecessor provenance until its owner-defined TTL expires. CLI request-id uniqueness across incarnations is not yet established for usage dedup. |
| `tasks.todo`, `tasks.doing`, `tasks.hold`, `tasks.done`, `tasks.invalid` | Intentionally inherited logical-name work. A re-hired agent resumes the board assigned to that name; lifecycle does not delete it. |
| `presence`, `blocked`, `unreplied`, `acks`, and per-agent `*.alerted` watchdog suppression keys | Instance-derived status that a successor should not inherit, but owned and interpreted by watchdog/core conversation tracking. Preserved activity can briefly make a successor appear `working`; `blocked` is false until successor activity self-heals it; client-keyed unreplied/ack suppression can hide a new warning. Those owners need a retirement/reset boundary; lifecycle does not silently delete their state in this branch. (`acks` has no writer today, but is still classified before one is added.) |
| `activity.offset` | Intentionally preserved observer cursor over the likewise-preserved activity stream. Resetting it would replay predecessor history as new activity. |

Tenant-wide keys such as `alerts`, `usage`, `credential.alerted`, and
`window.log.offset` are not per-name successor state. Actual window teardown
also remains an external callback after the Redis transition, not a Redis key
mutation.

| file | what it holds |
|---|---|
| `lifecycle.py` | `start_agent`/`stop_agent`/`pause_agent`/`resume_agent`, callback-driven, no port of its own |
