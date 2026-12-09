# Kettle sprig patches

This branch starts at upstream `cc528dbe0538cff0357b7644a9466ad689a1874f`.
It carries only the patches needed for customer-scoped managed agents and the Kettle creative workspace:

| Patch | Upstream | Drop condition |
| --- | --- | --- |
| Admit explicitly allowlisted authors in verified DMs (`7499688ee`) | [block/buzz#7642](https://github.com/block/buzz/pull/7642) | Rebase onto an upstream sprig image that includes #7642. |
| Opt-in strict author allowlist (`7ea58b403`, `737a8d411`) | [block/buzz#8278](https://github.com/block/buzz/pull/8278) | Rebase onto an upstream sprig image that includes the strict policy and its required gate construction. |
| Treat private channels as channels at the author gate (acceptance follow-up) | [block/buzz#8278](https://github.com/block/buzz/pull/8278) | Rebase onto the upstream gate once #8278 includes the private-channel fix. |
| Cap consecutive teammate triggers on admitted authors (top-level by channel, replies by thread), including edits; configure permission-mode setup timeout (`9f2c44e9b`, `56f160cc4`, `831114907`, `b6d804e46`, `0fff6f862`) | [block/buzz#8348](https://github.com/block/buzz/pull/8348) | Rebase onto upstream once #8348 ships; remove the Kettle fork patch and keep Kettle's opt-in env only. |
| `buzz artifact` get/query/put/publish: generic NIP-AR CLI, plus `buzz media get --max-bytes` (Kettle #519) | Not filed yet: upstreaming waits for the owner's OK ([delineatormedia/kettle#519](https://github.com/delineatormedia/kettle/issues/519)) | Rebase onto an upstream sprig image whose `buzz` CLI ships an equivalent `artifact` command. |
| Optional external admission controller: `BUZZ_ACP_ADMISSION_SOCKET` gates each turn on a lease from a unix-socket controller (hostd's slot broker), with waiting/expired/lost notices (Kettle #521) | Not filed yet: upstream PR pending owner OK ([delineatormedia/kettle#521](https://github.com/delineatormedia/kettle/issues/521)) | Rebase onto an upstream sprig image that ships an equivalent admission hook. |
| Turn stall rule under admission: stop a turn whose model is silent for `BUZZ_ACP_STALL_SILENCE_SECS` (300) with no tool open, or whose open tool shows no frame, tool change or process-tree CPU/I/O growth for `BUZZ_ACP_STALL_TOOL_SECS` (900); tree progress also renews the idle timeout; the cancel gets a 5 s grace, the batch is dropped with a stall notice, and the lease is released as `stalled` only once the turn's stop is confirmed (otherwise left for hostd to fence) (Kettle #521). The same confirmed-stop rule covers every worker replacement under admission (idle and hard timeouts, protocol EOF, a cancel that doesn't drain) | Not filed yet: upstream PR pending owner OK ([delineatormedia/kettle#521](https://github.com/delineatormedia/kettle/issues/521)) | Rebase onto an upstream sprig image that ships an equivalent stall rule. |
| `buzz upload file` accepts a `.svg` that passes an allowlist check (`crates/buzz-cli/src/svgsafe.rs`, a port of Kettle's `hostd/internal/svgsafe` pinned by the shared `tests/fixtures/svg` corpus); the bytes are sent unchanged and the relay stores them on its generic file path as a download. `buzz messages send --file` still refuses SVG. A file named `.svg` whose bytes sniff as JPEG/PNG/GIF/WebP is uploaded as that image (relay image checks apply, no SVG check): the promise is that SVG markup is validated, not that the extension picks the validator. Port matches Kettle main `3060327` (#569 merged) (Kettle #542) | Not filed yet: upstream PR pending owner OK ([delineatormedia/kettle#542](https://github.com/delineatormedia/kettle/issues/542)) | Rebase onto an upstream sprig image whose `buzz` CLI uploads validated SVGs. |
| Spent balances dead-letter at once, judged on buzz-agent's outer error only: an OpenRouter 403 whose `error.metadata.scope` is `key_limit` (on Kettle, the team's gateway key) posts "⚠️ I couldn't do this: the team's model allowance is used up. Top up in Credit, then re-send."; buzz-agent's OpenRouter 402 `credits exhausted` posts a notice naming the provider. Both go in the request's thread instead of 10 backoff retries (about an hour of silence); see #439 item 2 (Kettle #615) | Not filed yet: upstream PR pending owner OK ([delineatormedia/kettle#615](https://github.com/delineatormedia/kettle/issues/615)) | Rebase onto an upstream sprig image that stops retrying spent-quota errors. |

The default author policy remains unchanged. Kettle opts managed agents into strict mode through `BUZZ_ACP_STRICT_ALLOWLIST=true`; BYO agents do not set it.
For the loop cap, top-level teammate posts share a channel counter and replies
use their thread root. Only an admitted owner or allowlisted member without a
`bot` role or NIP-OA profile tag resets it. A Kettle agent that a customer
explicitly allowlists and that appears as a plain `member` therefore counts as
human for resets; customers should allowlist only agents they trust for that.

The admission hook does nothing unless `BUZZ_ACP_ADMISSION_SOCKET` is set.
When it is set and the controller is unreachable, no new turn starts (fail
closed); turns already running keep their leases for 30 s without
confirmation, then stop. Kettle sets it only when a host has turn slots on.
The stall rule is active only with `BUZZ_ACP_ADMISSION_SOCKET`. Without it
the plain idle timeout applies unchanged. Tree sampling reads `/proc`, so it
works only on Linux, where Kettle runs agents.
