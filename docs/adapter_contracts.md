# Linked-device adapter contracts

## Ownership and flows

### Outbound Markdown (work-3ov)

`Adapter.send_message/3`, `edit_message/4`, and `send_file/3` accept canonical
`format` options through `SendOptions`, using keyword lists, maps (atom or string
keys), or typed options. `:markdown` / `"markdown"` enables WhatsApp rendering.
Absent format, `:plain_text` / `"plain_text"`, `:html` / `"html"`, and unknown
values preserve the supplied text exactly. HTML rendering is unsupported; HTML
is never inferred as Markdown. Atom keys take precedence over string aliases.

The shared, pure `MessageFormatter` owns format normalization and text rendering;
the adapter prepares text before calling `Transport.send_text/4`, `send_edit/3`,
or `send_media/5`. Formatting is performed once and is not forwarded as a transport
option. No process, configuration, host logic, network call, or model is involved.
Routing, connection selection, quoted replies, mentions, receipts, and transport
errors retain their existing contracts. This follows Telegram's separation of
option policy, adapter payload preparation, and transport delivery without copying
its platform-specific rich-message or parse-mode API.

The renderer parses Markdown with EarmarkParser, now a direct runtime dependency
at the already locked version. The shared `Jido.Chat.Markdown` parser was assessed
but does not represent strikethrough. EarmarkParser handles emphasis, code, links,
and GFM tables without adding a native library or a second Markdown dependency.

| Markdown construct | WhatsApp output |
| --- | --- |
| Strong / emphasis / strike | `*bold*` / `_italic_` / `~strike~` |
| Heading | Bold line |
| Link / image | Label or alt text followed by `(URL)`; bare URLs are not repeated |
| Code span / block | Literal contents with code delimiters; block language hints omitted |
| Paragraphs, lists, quotes | Paragraph breaks, indented list markers, quoted lines |
| Table | One bullet per body row, with header-labeled cells |

Unknown parsed containers retain their children. Unmatched inline delimiters
remain literal. Parser errors (including unclosed fences), or raw HTML anywhere
in a Markdown document, preserve the entire original source. Code is never
recursively parsed or converted. Inline code containing backticks uses triple
backtick monospace delimiters. Unicode text and link destinations are retained.
WhatsApp rendering of ambiguous literal formatting delimiters remains client
controlled; this adapter does not introduce an escaping protocol.

Captions use the existing precedence: explicit `opts.caption`, then atom-keyed
upload metadata, then string-keyed upload metadata. The selected caption is
rendered once, including explicit empty captions; missing captions remain omitted.
The upload bytes, filename, and other media options are unaffected.

Renderer and real-adapter tests cover the work-3ov send/status-edit acceptance
example, all caption sources and precedence, formats and aliases, routing/options,
receipts/errors, code, links, tables, lists, and Unicode. Property tests check
pass-through text and literal fenced-code preservation. The two host regression
scenarios from ZAQ's `whatsapp_markdown_delivery_test.exs` are ported upstream;
updating ZAQ's dependency and running its integration suite is a separate step.
Long-message splitting is deferred: inspected Amarula text/edit entry points
accept prepared strings with no formatting-aware splitting. Splitting would need
an explicit receipt and edit-target contract.

Design references:

- [OpenClaw channel Markdown rendering and table policy](https://docs.openclaw.ai/concepts/markdown-formatting)
- [Hermes WhatsApp formatting and delivery](https://hermes-agent.nousresearch.com/docs/user-guide/messaging/whatsapp#message-formatting--delivery)
- [Twilio WhatsApp formatting reference](https://www.twilio.com/docs/whatsapp/message-features#formatting-in-whatsapp-messages)

### Media references

Linked-device media ingress emits a normalized `EventEnvelope` containing an
`Incoming` with public attachment metadata and an opaque
`whatsapp://media/v1/...` reference in `media.url` and `media.metadata.file_id`.
Private download descriptors are removed from media metadata. Both `Incoming.raw`
and `EventEnvelope.raw` contain exactly the allowlisted conversation facts
`%{channel_jid: external_room_id, from_jid: external_user_id, timestamp: timestamp}`,
projected from normalized attributes rather than copied from the provider payload.
This replaces the previous empty media `raw` maps. Room and sender use normalized
JIDs (including connection-scoped sender canonicalization on listener ingress).
Missing senders remain `nil`; timestamps are Unix seconds, with numeric strings
normalized to integers and missing or malformed raw timestamps represented as
`nil`. No unit conversion or receive-time substitution occurs. Hosts must still
verify that `channel_jid` matches the expected room and validate its conversation
type; these facts do not grant authorization. Non-media and legacy no-options
normalization retain their existing behavior. Hosts preserve the reference
unchanged and call
`Adapter.fetch_media(reference, profile: profile)` using the originating
configuration, just as they supply the originating Telegram bot token.
Hosts must still enforce authorization before fetching; reference possession
does not replace application access checks.

Audio attachments carry the shared Jido Chat `Media.audio_role` classification.
Amarula 0.6.4 exposes the normalized audio `ptt` flag. A value of `true` maps
to `:voice_note`. A value of `false` or a missing flag maps to `:audio_file`.
Both have `kind: :audio`, including when WhatsApp omits the MIME type. The
classification is independent of the filename, MIME type, and raw protobuf.
Images and documents have no audio role, including documents with an audio MIME
type. The public event carries the role alongside safe metadata and the opaque
reference. Outbound voice-note sends continue to use the explicit `:ptt` option.

The default transport seals the descriptor with AES-256-GCM, a random nonce and
a domain-separated key derived from the persisted signed identity private key
and profile. It resolves and validates the descriptor before downloading and
decrypting WhatsApp's CDN bytes. No extra host secret, attachment mapping store,
or per-attachment credential write is needed. Keys never enter public media
metadata. The reference is confidential but should still be treated as opaque,
not parsed or edited by consumers.

References survive runtime restarts when the same profile and credentials are
restored. Fetching requires that profile's connection to be loaded, though its
socket need not be connected. Another profile or replacement credentials cannot
resolve the reference. Logout/re-pairing, profile renaming, credential loss, or
WhatsApp CDN expiry can make old attachments unavailable. Version 1 references
are limited to 24,000 bytes, with a maximum 16,384-byte private descriptor.

Incoming push names are trimmed before they enter the canonical author and
display-name fields. Blank and `~` placeholders become `nil`; push names never
establish external user identity. Phone enrichment remains connection-scoped
through `Adapter.get_user/2`.

Before emitting messages or reactions, the linked-device listener calls optional
`Transport.canonical_user_id/2` for the sender. Amarula resolves a PN to its LID
using only the originating connection's stored mapping. An existing LID is kept;
missing mappings, unavailable lookups, or transports without this callback retain
the original sender ID. No profile-phone inference or network discovery occurs.
Room IDs and reaction target IDs are unchanged. Manual normalization without a
listener does not resolve mappings. This does not migrate previously stored host
identities or recover reactions that were already discarded.

For manual ingress, use `Adapter.transform_incoming(payload, opts)` or
`Adapter.parse_event(request, opts)` with `:profile`, `:conn`, or `:connection`
to obtain opaque references. The legacy no-options normalization and structured
descriptor fetch API remain available to trusted direct callers and contain
sensitive download information. Custom transports implement `media_reference/2`
and `resolve_media_reference/2` for opaque media support; missing support or
sealing failure never falls back to emitting private descriptors. Listener
normalization failures emit the sanitized lifecycle event
`:ingress_normalization_failed` and skip that message.

### Runtime boundaries

`Adapter.listener_child_specs/2` builds the existing `ConnectionWorker` child.
The host (`jido_messaging`) owns listener supervision and restart policy. The
package OTP application owns shared transport infrastructure, starting it without
opening profiles. The worker owns ingress translation and its connection
lease; Amarula owns sockets, protocol reconnects, decoding and protocol state.
`Transport` is the only boundary for protocol access. `Message` is a pure
normalizer; `Pairing` interprets pairing progress, and the host owns UI/policy.
No agent invocation decisions belong here.

The Amarula transport supervises its shared tree together with a generation
sentinel using `:one_for_all`. Losing a registry or the connections supervisor
invalidates the generation and rebuilds all shared infrastructure. The optional
`Transport.connection_processes/1` callback returns the generation and connection
owner PIDs monitored by the listener relay. Their loss terminates the listener;
its host restart policy determines recovery. Protocol children may still restart
transparently behind the same connection handle. Custom transports that omit the
callback retain their existing behavior.

Connections wait up to five seconds for a ready generation during startup or
recovery. `connect/2` does not restart a stopped application. The interactive
pairing entry point uses `ensure_started/1` to start the package application, never
a caller-owned shared supervisor. Storage and duplicate-profile contracts remain
unchanged. A listener stop affects only its own instance and preserves credentials.

Legacy hosts may set `config :jido_chat_whatsapp, start_runtime: false` before
boot and retain ownership of Amarula infrastructure and its recovery. In that mode
listeners monitor the host's shared root and their connection owner. Automatic
package ownership and host ownership must not be enabled together; there is no
adoption or linking of an existing host tree. Remove the legacy child and the
setting together when completing migration.

Flow: transport event → worker → message sink. Text uses plain payloads that
the host normalizes with `Adapter.transform_incoming/1`; media and reactions
use normalized event envelopes. Account aliases come from the
connection's transport, never an application-wide account lookup. A missing
recipient does not imply a mention. Phone and LID aliases identify the receiving
account; device suffixes do not change identity. Unsupported broadcast/newsletter
rooms return an error rather than masquerading as DMs.

Reactions follow transport event → worker → `Adapter.parse_event/2` →
`EventEnvelope` (`event_type: :reaction`) → message sink. Amarula's direct
`{chat, id, from_me}` and group `{chat, id, from_me, participant}` references
identify the target message; the reaction's own ID is never a target fallback.
Missing or unsupported target references are rejected before sink delivery.

## Public lifecycle contract (work-fqt)

One `sink_mfa: {module, function, args}` receives `args ++ [payload, opts]`.
Ordinary text payloads and normalized media/reaction envelopes retain their paths.
Lifecycle is exclusively an `EventEnvelope` with `event_type: :action`,
`adapter_name: :whatsapp`, empty `raw` and empty envelope `metadata`. Its payload is:

```elixir
%Jido.Chat.ActionEvent{
  adapter: Jido.Chat.WhatsApp.Adapter,
  adapter_name: :whatsapp,
  action_id: "connection_update",
  value: "qr_available", # Atom.to_string(metadata.event)
  raw: %{},
  metadata: %{
    category: :connection_lifecycle,
    source: worker_pid,
    profile: "setup-session",
    attempt_id: attempt_ref,
    event: :qr_available,
    status: :pairing,
    qr: qr_string,
    identity: nil,
    identity_status: :unavailable,
    identity_error: :not_connected
  }
}
```

Envelope IDs are generated by Jido; retries retain the same envelope ID.
Thread/channel/message/user context is absent. Metadata is an allowlist of
adapter-owned state, never provider records. QR occurs only in `metadata.qr`,
only while pairing; clearing/expiry transitions set it to nil. Pairing codes,
credentials, storage records and raw provider errors are never delivered.
QR and account identity remain confidential: hosts must restrict display/access,
redact logs/traces and avoid generic chat persistence or agent invocation.

Transitions (`metadata.event`) are `:qr_available`, `:qr_expired`,
`:connection_update`, `:pairing_success`, `:pairing_failure`, `:error`,
`:connecting`, `:logged_out`, `:identity_pending`, `:identity_updated`,
`:ingress_normalization_failed` and `:storage_or_connection_failed`. Failures have fixed categories, no provider error
payload. Pairing success means `:authenticating`; only socket open is `:connected`.
Ingress normalization failure retains the current lifecycle status.

`source` is the originating worker PID, never the dispatcher or host callback PID.
It lasts for that worker's lifetime; a replacement worker has a different source,
even for the same profile. `attempt_id` is an opaque BEAM reference rotated on
explicit worker reconnect. Protocol socket reconnects retain it.
This is an in-VM contract: generic wire/JSON serialization is not supported for
PID/reference correlation. Hosts must preserve and validate source/profile/attempt,
reject retired sources/attempts, and not relabel delayed events as a current source.
`ConnectionWorker.status/1` remains the existing plain map with `event: :status`;
it does not return an envelope or include category/source.

Lifecycle callbacks execute serially in a worker-owned linked dispatcher, outside
worker initialization and calls. Order is preserved within one worker, including
attempt transitions; no global ordering across workers or ordering relative to
chat ingress is promised. Chat callbacks still execute on their existing path.
A lifecycle callback may synchronously query worker status or request identity
refresh. Its snapshot may be older than current status, including an expired QR.
Hosts must reconcile current status before displaying delayed QR notifications.
Stopping the worker stops the dispatcher and drops queued notifications.

Return `{:error, :runtime_not_ready}` only before applying any host update to
retry the same envelope every 100 ms, holding subsequent lifecycle notifications.
This covers early notifications before host registration without blocking worker
startup/status queries. Register handlers and source ownership before accepting
notifications; readiness handling must not reenter listener startup. Other return
values (including errors), exceptions, throws and exits discard that notification
without raw logging or retry. There is no durable delivery, timeout or queue bound:
hosts must keep callbacks short and bound startup readiness. A blocked callback
blocks later lifecycle delivery, not worker status/expiry processing.

The existing `sink_mfa` receives lifecycle action envelopes alongside chat
payloads. Hosts must handle the lifecycle metadata described above before
switching dependencies.

QR expiry sets `status: :expired` and `qr: nil` in both the `:qr_expired`
notification and subsequent `ConnectionWorker.status/1` snapshots (`event:
:status`). Expiry describes the QR, not a transport disconnection; only a closed
connection update sets `:disconnected`. The expired status persists until another
lifecycle transition: a replacement QR sets `:pairing`, pairing success sets
`:authenticating`, socket open sets `:connected`, reconnect starts a new attempt
with `:connecting`, and successful logout sets `:logged_out`. Each transition
clears the old QR, except replacement, which supplies the new QR. Consumers must
handle the new `:expired` status without retaining earlier notifications.

Each listener uses an explicit profile, or the existing deterministic
`jido_chat_whatsapp_<bridge_id>` compatibility default. Outbound per-call profile
and conn options remain supported; application defaults are outbound-only.
A connection belongs to one listener. Duplicate ownership fails; arbitrary
live connections are never silently stolen. Reconnect preserves configuration
and storage and rotates attempt correlation. Stop preserves storage; logout is
an explicit separate operation and must surface failures.

Standalone custom storage uses `{module, opts}` and profile-scoped callbacks.
A guarded transport wrapper tracks callback failures and prevents a failed
credential read from becoming a new pairing. The backend distinguishes missing
state from unreadable or corrupt state. Custom storage takes precedence over
`storage_root`. Encryption, transactions and durability belong to the host.

For direct listener construction, both `sync_history` and `sync_full_history`
default to Amarula's true. Prepared connections use the explicit flags or fallback
described in the shared runtime contract below. The former
gates historical import delivery, the latter requests full versus recent history.
Neither gates ordinary `messages_upsert`, including queued messages. No timestamp
heuristics. Enabled history is delivered with explicit history metadata.

## Authenticated account identity (work-jut)

`Transport.account_identity(conn)` is an optional callback returning
`{:ok, %{phone_number: string_or_nil, display_name: string_or_nil,
account_jids: normalized_jids}}` or `{:error, :unavailable | :timeout}`.
`AccountIdentity.normalize/1` allowlists these three fields and shares alias
normalization with `Message`. The worker normalizes custom transport results too.
Only the supplied authenticated connection may provide these facts; inbound
pushnames, sender JIDs and global account defaults are never identity sources.
Raw credentials, keys, storage records and provider errors stay behind Transport.

A phone number is `+` followed by the digits of the authenticated PN JID with its
device suffix removed. This is a provider identifier, not independent validation
of an E.164 number. A LID is opaque and never supplies a phone number. Alias lists
are deduplicated and contain only normalized PN/LID JIDs. An identity with only a
LID is available with `phone_number: nil`; no valid aliases means unavailable.
Names are trimmed; missing, non-string, blank and `~` names become nil. A missing
name does not make an otherwise known identity unavailable.

Socket open publishes `status: :connected` independently of identity availability
and starts an asynchronous lookup. `ConnectionWorker.status/1` reads cached state
without querying the transport. Lifecycle action metadata (excluding category/source) and status snapshots have
the same fields (here `attempt` is the current opaque reference):

```elixir
%{profile: "setup-session", attempt_id: attempt,
  event: :connection_update, status: :connected, qr: nil,
  identity: nil, identity_status: :pending, identity_error: nil}

%{profile: "setup-session", attempt_id: attempt,
  event: :identity_updated, status: :connected, qr: nil,
  identity: %{phone_number: "+15551234567", display_name: nil,
              account_jids: ["15551234567@s.whatsapp.net", "987654@lid"]},
  identity_status: :available, identity_error: nil}

# A subsequent status/1 query returns the same identity, with event: :status.
```

`identity_status` is `:pending`, `:available` or `:unavailable`. Pending and
available have `identity_error: nil`; unavailable has `identity: nil` and a fixed
error: `:not_connected`, `:unsupported`, `:unavailable`, `:timeout` or `:failed`.
Transport errors/exceptions/exits never turn a healthy connection into a failed
connection or expose raw error terms. A missing callback reports `:unsupported`.

`ConnectionWorker.refresh_identity(worker)` returns `:ok` immediately while
connected, or `{:error, :not_connected}` otherwise. It clears the previous cached
identity, publishes `:identity_pending` when a new lookup starts, and eventually
publishes `:identity_updated`. Concurrent requests coalesce. Unsupported transports
remain unavailable without starting a lookup. Each socket-open event retries;
there is no automatic polling between opens. Hosts may explicitly refresh for a
late name or previously unavailable identity. Both history flags remain unchanged.
Amarula 0.5.10 may only learn the account name from history, so refresh cannot
guarantee a name when history is disabled. Hosts must support an absent name.

Each lookup has a worker deadline of 2,500 ms by default; pass
`identity_timeout_ms: milliseconds` at the top level of `listener_child_specs/2`
options to use 1..5,000 ms. Amarula's individual state/credential calls each have
a 1,000 ms timeout. Expired queries are terminated. Results are guarded by both
attempt and request tokens. Pairing, authentication progress, QR expiry,
disconnection, failure, explicit reconnect and logout invalidate cached and
pending identity. Even an unsuccessful logout clears the cached identity;
refresh or reconnect is required to recover it. Persisted authenticated sessions
recover identity on open without another scan. Another profile or an old query
cannot replace the current identity, including within a protocol reconnect that
retains the attempt ID.

Lifecycle callbacks now run asynchronously in order in a worker-owned linked
process, so callbacks may call `status/1` or `refresh_identity/1` without a
reentrant deadlock. A callback's snapshot can be older than a fresh status query.
Except for explicit `:runtime_not_ready`, callback errors are discarded without
raw logging or retries; hosts should keep
callbacks short and own durable delivery if needed. Shutdown stops this process
and any pending lookup. No runtime supervisor is introduced. The chat sink's
existing behavior is unchanged.

For managed QR-first setup, `PairingSession` owns the isolated profile, bounded
temporary storage, expiry, owner monitor and confirmation handoff. It requires a
fresh displayed identity/attempt before confirmation. The host authorizes each
command and owns UI, connector creation and encrypted persistence through trusted
callbacks. Low-level listeners remain available for hosts with their own pairing
orchestration. See [storage and pairing](#storage-and-pairing).

## Storage and pairing

Pass `storage_namespaces` as a trusted runtime keyword list in pairing, saved
connection preparation and offline cleanup. Keep one policy and one file root
for each connection across all three entry points. When passing prepared
connection options, omit the routes and root or repeat equivalent values.
Conflicting values return `{:error, :conflicting_storage_options}` before startup.
The prepared storage sink stays bound to the account even if the listener uses
a different event sink.

```elixir
storage_opts = [
  storage_root: "/var/lib/my_app/amarula",
  storage_namespaces: [creds: :host, tctoken: :host],
  sink_mfa: {MyHost.Ingress, :emit, []}
]
```

Supported keys are `:creds`, `:session`, `:sender_key`, `:lid_mapping`,
`:device_list`, `:app_state_sync_key`, `:app_state_version` and `:tctoken`. Each
target is `:file` or `:host`. Omitted keys use `:file`. An empty or omitted list
uses native Amarula files. Duplicate or unknown keys, malformed options and
host routes without a callable sink fail before a binding lookup or protocol
startup. `:volatile_namespaces` was removed and returns
`{:error, :obsolete_volatile_namespaces}`. Use standalone custom storage or
namespace routing as separate configurations.

Amarula writes under `<storage_root>/<profile>`. The root defaults to
`AMARULA_DATA_DIR` or `./amarula_data`. Put it on protected durable storage and
limit file access to the application. With an all-host policy, the adapter
creates no profile files. Each save, read, delete or enumeration uses its
configured destination. Reads distinguish a missing value from corrupt or
unavailable state. Reconnect retains the same policy. Changing a route leaves
existing records in place and subsequent operations use the new destination.

### Offline storage cleanup

`Adapter.cleanup_connection(binding, opts)` is a package-specific optional
extension for hosts whose saved account has no listener. With a non-nil binding,
it derives the profile and storage through `connection_options/2`. Host routes
require the trusted `sink_mfa` to authorize cleanup against that saved binding.
Cleanup never requests a binding or provisions a new account.
A standalone file or custom store uses a `nil` binding with its explicit trusted
`profile` and normal storage options.

The configured `:transport` defaults to `AmarulaClient`. Missing transport cleanup
returns `:unsupported`; invalid backend responses and exceptions are sanitized.
Execution defaults to 10,000 ms, bounded by `cleanup_timeout_ms` in 1..10,000.
A timeout returns `:cleanup_timeout` and means uncertain completion; callers must
not automatically retry or claim that already-written changes were rolled back.
Hosts can use `Adapter.cleanup_connection(listener_pid_or_nil, binding, opts)`
for both cases. The worker verifies its profile before logout. A mismatch returns
`{:error, :profile_mismatch}`. A running listener returns `{:ok, :logged_out}`
on success. Passing `nil` as the listener performs offline cleanup and returns
`{:ok, :offline_cleanup}`. A logout failure or exit never triggers offline cleanup.

`Transport.cleanup(config, opts)` resolves the same storage as startup. It uses
the backend's `clear` callback without a connection, credential read or cache
initialization. Mixed cleanup first sends the host `:clear` for the binding,
then removes the selected Amarula profile directory. An error from the host
leaves local files intact. Each backend must make repeated clearing idempotent.

The host must authorize the trusted configuration and exclude concurrent startup
and protocol writes until its disable/archive operation completes. The adapter
does not own the host's runtime supervisor or database transaction. Ordinary stop
preserves credentials; offline cleanup removes only the selected profile's local
records and cannot guarantee a server unlink acknowledgment. Repeated clearing is
safe. A later file error leaves the earlier host clear committed. After
reconciling any uncertain result, the host can retry the same cleanup.

### Package pairing API

For managed onboarding, call `PairingSession.execute(request, owner_id, opts)`
only after host authorization. Begin request is `%{op: :begin, owner: browser_pid}`;
later requests are `%{op: :status | :retry | :cancel | :confirm, session: pid}`.
Begin options require `:supervisor`, stable binary `:attempt_id`, `:context`, and
`:sink_mfa`. Pass `storage_root` and `storage_namespaces` with those trusted
options. Optional `:ttl_ms` defaults to 180,000 (maximum 600,000); `:adapter`,
`:transport` and `:connect_opts` support transport injection. Owner ID must be
non-nil and match on subsequent calls. Owner process loss or expiry discards
temporary state. The host must reauthorize every command.

The sink receives a redacted `Jido.Chat.Authentication.Request` struct containing the configured
`context` and a `request` map, followed by callback options. For `execute/3`,
persistence carries `%{op: :persist, attempt_id: id, identity: identity,
records: host_snapshot}`. The host-selected snapshot uses `{string_namespace, key}`
map keys and raw values. The host saves atomically and idempotently by attempt
ID, returning `{:ok, %{receipt: public_receipt, binding: opaque_binding,
runtime: opaque_runtime_context}}`, including when `records` is empty.
Activation receives `%{op: :start, runtime: %{binding: binding, runtime: opaque_runtime_context,
connection_options: options}}` after file persistence completes. The adapter
returns the saved receipt at each duplicate confirmation and sets
`runtime_pending: true` while file writes or activation remain pending.

Pairing requests run in bounded tasks (at most ten seconds and the remaining
session lifetime). A timeout may leave an uncertain durable commit: explicit
retries must reuse the attempt ID. Context, credentials and callback errors are
redacted. The package does not know the host's users, SQL schema or encryption.
QR/status is for trusted display only. Both authentication entry points use the
same sink; private requests never pass through public event routing or serialized
message State.

### Upgrading existing connections

1. Inventory which namespaces each account currently stores in host persistence,
   native files and the retired RAM store. Stop the affected listeners and
   provisional sessions before switching storage ownership.
2. Remove explicit `Storage.Runtime` or `Storage.Mnesia` children and calls to
   `storage_runtime_spec/1`. `provider_child_specs/1` now returns `{:ok, []}`.
   Keep the existing Amarula transport and host listener supervision.
3. Preserve the saved opaque binding and set routes for existing durable records.
   Keep `:creds` and every other required host namespace on `:host` if its only
   durable copy lives there. The usual old split configuration stored sessions
   and sender keys in RAM and the remaining namespaces at the host. Keep each
   durable host namespace routed there unless you deliberately migrate it.
4. Mount the same protected file root for each account after restart. Reconnect
   a sample of accounts and confirm their identity from the expected store.
   Former RAM-only sessions and sender keys may need to re-establish protocol
   state before all messages can be decrypted. Plan a controlled relink for an
   account whose required credentials cannot be recovered.
5. Migrate any required records explicitly while the account is stopped. A route
   change neither copies old host data to files nor deletes old records. Apply
   the same stopped-runtime rule for rollback. Update package pairing persist
   and start responses to use the binding and prepared options shown above.

## Failure matrix and validation map

| Condition | Contract | Regression evidence required |
| --- | --- | --- |
| Own/other mention, PN/LID/device suffix | canonical mentions and author.is_me | Message and listener tests |
| Missing recipient or unknown identity | no inferred self mention | pure normalization tests |
| Quoted message | shallow ReplyContext and reply ID | normalization tests |
| QR refresh/expiry, pairing then open | correlated lifecycle only | real worker + fake transport |
| Old attempt or QR timer | ignored | worker reconnect tests |
| Duplicate profile | reject without touching owner | transport tests |
| Partial startup | release only newly created resources | transport tests |
| Stop/restart | retain and restore profile-scoped state | isolated storage tests |
| Storage read/write/corruption | fail closed, sanitized error | guarded storage tests |
| Decoder/connection crash | protocol tree restores; host owns retry policy | offline protocol tests |
| History disabled | suppress imports, retain queued chat | worker + transport option tests |

## Dependency evidence and prerequisites

The lockfile resolves Jido.Chat 1.3.0 and Amarula 0.6.6. Amarula supplies profile
registries, per-instance supervision and both history flags. Its credential
read distinguishes an absent record from an unreadable one. The adapter guards
routed and custom storage during protocol operations to make callback failures
visible to the listener.

The optional Transport callback supplies authenticated self-account identity.
Availability of the account name depends on which identity fields Amarula has.

The host must route lifecycle actions through its existing sink and provide a bounded
restart policy. Generic dynamic profile supervision and host integration tests
remain a `jido_messaging` prerequisite, outside this package. No supervisor
hierarchy will be copied here. Live pairing/reconnect/delivery remain opt-in
release gates, not claims made by deterministic tests.

## Storage callback example

```elixir
{:ok, specs} = Jido.Chat.WhatsApp.Adapter.listener_child_specs("support",
  ingress: %{
    mode: :linked_device,
    profile: "support-account",
    storage: {MyApp.SessionStorage, tenant: "support-account"},
    sync_history: false,
    sync_full_history: false
  },
  sink_mfa: {MyApp.Ingress, :emit, []})
```

The custom storage module implements `new(opts) -> state`,
`get(state, profile, namespace, key) -> {:ok, term} | :error | {:error, reason}`,
`put(state, profile, namespace, key, value) -> :ok | {:error, reason}` and
`delete(state, profile, namespace, key) -> :ok | {:error, reason}`.
Use `:error` only for an absent entry. Return `{:error, reason}` for corrupt or
unreadable data (the adapter extends Amarula's read contract to fail closed).
Optional `clear(state, profile)` enables logout; `list_keys(state, profile,
namespace)` and `list_profiles(state)` support protocol enumeration. Callbacks
must be concurrency safe and isolate every profile; successful writes must be
durable before returning. Callback state must outlive an individual connection.
The adapter does not implement encryption or a persistence schema.

Failed guarded reads and writes latch the connection's health as failed. The
worker discards further events, stops the connection and emits a sanitized
failure. Unreadable credentials fail startup. A custom backend must validate
its serialized state before returning a successful read.

## Compatibility and remaining limitations

The supported dependency constraints are `amarula ~> 0.6.6` and
`jido_chat ~> 1.3` from Hex.

The `Transport` contract carries Amarula data shapes. Transports send
`%Amarula.Msg{}` lists in `:messages_upsert` and `:history_sync` events, and the
media callbacks take and return `%Amarula.Content.Media{}`, so a custom transport
must produce and accept those structs. The 0.x line keeps this shape stable for
existing transports and contributors; a transport-neutral contract belongs to the
Jido Chat V3 adapter.

Existing raw message normalization, outbound calls, bridge-derived profile names
and file storage roots remain available. Custom transports may omit the new
optional `account_identity/1`, `account_jids/1`, health and logout callbacks.
Without `account_identity/1`, authenticated identity is explicitly unavailable;
`account_jids/1` still independently supports self/mention detection. Without
`account_jids/1`, alias-based self mentions cannot be identified. Without health,
persistence guarantees belong to that transport. `account_jids/1` now normalizes
and deduplicates Amarula device aliases; its tuple/list contract is unchanged.
Custom transports must send `{:amarula, event, data}` to the supplied `:parent`,
not directly to the worker; each receiver belongs to one attempt. The receiver
monitors its worker for cleanup, and the worker monitors the receiver. The host
must bound worker restart attempts, especially after authentication failures.

The transport uses Amarula's `Connection.make_socket/2` and `Connection.connect/1`
separately to clean up a partially established connection, and `get_conn/1` to
inspect guarded storage health. These protocol internals are confined to the
transport and covered by offline tests; an upstream atomic connect/health API
would remove that coupling. Arbitrary running connections are not adopted;
protocol restarts of the owned connection resolve through the stable instance
handle. The transport's logout is a best-effort server unlink plus local clear;
server acknowledgement cannot be guaranteed during disconnection.

Attempt IDs identify explicit listener connection attempts. Amarula's in-process
socket reconnects retain that attempt ID and protocol configuration. QR expiry
uses Amarula's current first/refreshed timeout convention (60 seconds or configured
`qr_timeout`, then 20 seconds). Lifecycle status is local adapter knowledge, not
a remote delivery guarantee. Live release gates and host migration remain open
outside this epic.

Profile names must be nonempty and cannot be `.`/`..` or contain path separators
or NUL. This prevents file-store cleanup from escaping its profile scope. Custom
storage still owns tenant validation and access control. Owned transport handles
identify an Amarula instance, so delayed cleanup cannot stop a later instance
using the same profile, even during a protocol child restart.

## ZAQ migration handoff (work-fqt)

Register a handler before accepting listener notifications. Minimal standalone
routing example (the adapter registry supplies `action.adapter` during routing):

```elixir
alias Jido.Chat
alias Jido.Chat.{ActionEvent, EventEnvelope}
alias Jido.Chat.WhatsApp.Adapter

chat =
  Chat.new(adapters: %{whatsapp: Adapter})
  |> Chat.on_action("connection_update", fn
    chat, %ActionEvent{
      adapter: Adapter, adapter_name: :whatsapp,
      metadata: %{category: :connection_lifecycle} = lifecycle
    } ->
      # After host validation of current profile/source/attempt ownership:
      %{chat | metadata: Map.put(chat.metadata, :whatsapp_status, lifecycle)}

    chat, _unrelated_action -> chat
  end)

# In the existing sink's envelope branch (never transform_incoming/1):
%EventEnvelope{event_type: :action, adapter_name: :whatsapp} = envelope
{:ok, result} = Chat.route_event(chat, :whatsapp, envelope)
updated_chat = result.chat
```

The example's metadata is in-memory state, not permission to persist QR data.
Production consumers must validate the envelope's adapter name before selecting
the router adapter, and the action ID/category and registered adapter identity.
Jido enriches the action's adapter from its registry; it is not an authenticity
check on untrusted input. Listener callbacks are trusted internal boundaries.

ZAQ currently registers no lifecycle action handler and its synchronous envelope
`State.handle_call` discards the routed Chat state. It is **not compatible yet**.
Before switching the dependency, ZAQ must:

1. Route typed envelopes through the existing `sink_mfa`; leave plain chat
   normalization on its existing path.
2. Register `on_action("connection_update", ...)` with adapter/category guards.
   Preserve `result.chat` and apply status/QR/identity to the owning State before
   replying to `process_listener_payload`'s `GenServer.call`. Do not call that same
   State GenServer from inside its synchronous action handler.
3. Preserve originating `metadata.source`, `profile` and `attempt_id` through
   every hop. Compare them with current ownership, reject retired workers and
   attempts, and clear old QR/identity on every adapter clearing transition.
   Do not infer source from callback `self()` or replace it with the current worker.
4. Establish handler/source registration before accepting events. Return
   `{:error, :runtime_not_ready}` without side effects while registration is
   incomplete; complete registration outside the action handler, without
   reentering listener startup. Reconcile status for delayed QR display.
5. Keep QR confidential, keep Pairing orchestration/confirmation authorization,
   and preserve synchronous status visibility to callers. Add consumer tests for
   early delivery, retired sources/attempts, QR clearing, and saved runtime pending.

Keep this library change isolated until that consumer migration is ready. No ZAQ,
shared Jido core, dependency, storage policy, listener supervision or authentication
command changes are part of this epic. The previous upstream comparison and fork
extensions above remain applicable; this restores the shared action transport
while retaining the fork's sanitized lifecycle interpretation and isolation.

## Recovery during provisional pairing

The optional transport `recovery_status/1` returns only `:reconnecting` or
`:failed`. Amarula classifies its disconnected/connecting state as recovering
and its exhausted/closed or unavailable connection as failed. Worker errors and
disconnected updates use this evidence; custom transports without it retain
terminal error behavior. Raw error data never enters lifecycle metadata.

A recoverable error clears QR/identity and emits `status: :reconnecting` through
the same lifecycle action sink. `PairingSession` projects this as pending, so
hosts must keep polling within the existing session lifetime. Socket open still
controls connected status; device pairing success alone does not confirm login.

Provisional `:retry` preserves the session, profile, temporary credentials and
original expiry. It waits during authentication/recovery, returns confirmation
for an already connected account, refreshes missing identity without reconnecting,
and reconnects only a stopped/failed/expired connection. Hosts must not implement
Retry by cancelling and beginning a new session. Only an expired session or an
explicit start-over should create another pairing session.

## Shared connection presentation

`Pairing.presentation/1` owns the safe connection-state projection and human-readable
summary. `PairingSession` reuses it, adding only onboarding-specific confirmation
and identity states. Lifecycle ActionEvent metadata carries the same projection
in `:presentation`: phase, status, summary, mode, QR, attempt ID and expiry.
Raw lifecycle status/profile/source/attempt metadata is unchanged; worker `status/1`
remains a plain snapshot. Hosts consume the supplied presentation and retain
their own source fencing and runtime-loss handling rather than remapping provider
states or duplicating provider messages. QR appears only during pairing.

## Shared authentication capability (work-9ya)

The optional `:authenticate` capability uses `Jido.Chat.Adapter.authenticate/4`.
See the core `guides/authentication.md` for the provider-neutral schema. WhatsApp
implements it through the existing `PairingSession`; `execute/3` retains its
`identity/records` persist request, PID handles and status shapes.

Begin trusted options are `:supervisor`, `:owner` (monitored PID), `:attempt_id`,
`:context`, and `:sink_mfa`. Set `:storage_namespaces` and `:storage_root` here
and reuse the same options for saved startup. Set `:sync_history` and
`:sync_full_history` at `:begin` so Amarula receives them for the initial QR
connection. The session carries the resolved flags through retries and into
`connection_options` on activation. The provisional listener discards messages,
including history events. The adapter does not buffer them for replay.
The same sink receives private `Jido.Chat.Authentication.Request`
and `Jido.Chat.Storage.Request` structs with distinct operation contracts.

For shared authentication, the pairing persistence request contains
`%{op: :persist, attempt_id: id, account: normalized_account,
credentials: encoded_credentials}`. The private account includes `bot_user_id`,
the connected account's device-free phone-number JID. Quoted authors matching
either account alias use this same ID. Public sign-in status omits it.
The host returns
`{:ok, %{receipt: public_receipt, binding: opaque_binding, runtime: opaque_runtime}}`.
The binding must be stable and non-nil. The package derives the profile from the
binding and writes the frozen file records under it. The host persists the
encoded host records and provisions the binding even when `credentials` is empty.
The persist callback must leave activation to `:start` so the host cannot open
a listener while the adapter is still writing its files.

The activation request contains `%{op: :start, runtime: %{runtime: opaque_runtime,
binding: binding, connection_options: options}}`. A receipt is retained even if
binding validation, file writes or activation fail. Only allowlisted receipt fields
reach shared status. Explicit `:retry` resumes file writes with the same snapshot
or retries activation. The host handles repeated activation idempotently for the
same binding. A duplicate confirmation returns the saved receipt. Lifecycle delivery
continues through the configured sink using `connection_update` ActionEvents.

### Host activation example

```elixir
# In the trusted sink handling an Authentication.Request with op: :start:
# payload = %{binding: binding, runtime: saved_config, connection_options: options}
ingress = Map.merge(payload.connection_options, %{mode: :linked_device})
# Feed ingress into the host's existing saved-listener startup/sync operation.
# Adapter.listener_child_specs(saved_id, ingress: ingress, sink_mfa: existing_sink)
```

Use the supplied options as trusted runtime configuration. The opaque binding
must remain stable across host restarts (use
persistent tenant/configuration/credential IDs, not process IDs or transient
actor context). `connection_options/2` deterministically reconstructs the same
profile from the binding. The sink must reject revoked or mismatched
bindings; a non-nil binding alone is not authorization. Encoded credentials retain
the existing tuple-keyed map format for BEAM dispatch; they are not JSON records.

The host save, file writes and activation each have up to ten seconds, limited by
the remaining session lifetime. A failed or timed-out host persist can be retried
by confirming the same attempt, with the same frozen records and attempt ID. After
an acknowledged save, the host save is skipped during subsequent file or activation
retries. If the session expires or dies between commits, the adapter loses its
in-memory snapshot. The host must reconcile the original attempt ID and any
partially written files before allowing startup. Recovery may require a controlled
relink if the incomplete file state cannot be recovered.


## Private synchronous storage requests

`Adapter.prepare_connection/1` requests an opaque binding with `%{op: :bind}` and
derives its stable profile before listener registration. The same `sink_mfa`
receives a private `Jido.Chat.Storage.Request` struct with `binding` and `request`
fields. The initial bind expects `{:ok, binding}`. Runtime host operations use
`:get`, `:put`, `:delete`, `:list_keys` and `:clear`. Scoped record requests carry
string `namespace` and Base64-encoded uncompressed Erlang term `key` and `value`
fields as applicable. `:list_keys` returns `{:ok, [encoded_key]}`. `:get` returns
`{:ok, encoded_value}` or `:error` for absence. `:put`, `:delete` and `:clear`
return `:ok` after commit. Invalid or unauthorized requests return
`{:error, reason}` with an atom reason. Request inspection excludes bindings and
record data. Profile enumeration only reports the scoped profile when real
records are present.

Hosts must route these requests before their serialized message State and must
never accept them from public webhooks, chat action handlers, or lifecycle queues.
Only trusted host initialization configures this sink. A request/binding is not
itself authority to read a credential. The host revalidates the binding and
provider on each host operation and owns encryption and transactions for its
records. A file operation uses Amarula's profile scope.

Requests run in a bounded Task, with a seven-second deadline outside the host's
shorter persistence deadline. Exceptions and invalid callback responses become
`:storage_unavailable` without retaining sensitive details. A timeout returns
`:storage_timeout`. An ambiguous timeout
must not trigger an automatic retry or overwrite of state. Hosts should make
writes idempotent and acknowledge only after commit. Task termination does not
undo a transaction already committed remotely.

Pairing confirmation and saved runtime storage use the same configured sink.
Authentication requests use the separate ten-second session deadline.

## Explicit logout

`Jido.Chat.WhatsApp.Adapter.logout(listener)` delegates to
`ConnectionWorker.logout/1`. The host supplies the exact running
listener as a `GenServer.server()` reference after authorization and runtime
selection. No configured logout MFA is required. `sink_mfa` continues to carry
messages, lifecycle notifications and private storage requests.

Results are `:ok`, `{:error, :logout_failed}` for transport logout failure,
`{:error, :storage_timeout}` when the storage callback times out, and
`{:error, :unsupported}` if the transport has no logout callback. Standard
`GenServer.call/3` exits, including missing listeners and timeouts, propagate;
callers must treat an uncertain result as failure and reconcile before retrying.

Success retains the transport's existing best-effort provider unlink and local
credential/session clearing semantics for that profile, and emits `:logged_out`
through the existing lifecycle sink. A sibling profile is unaffected. The worker
remains alive with logged-out status and rejects reconnect. The host owns its
supervision and removal.
Ordinary listener stop/shutdown preserves saved credentials and is distinct from
explicit logout. Provider acknowledgement while disconnected is not guaranteed.

For the ZAQ follow-up, resolve the configured adapter and detect its optional
`logout/1` export. Preserve actor authorization, exact listener selection,
fail-closed explicit logout, Disable confirmation, disable-before-delete ordering
and retry handling. Delete preparation remains a no-op for adapters without this
extension. Remove the consumer's logout MFA configuration and fixtures when it
adopts the library revision exposing this API.

## Shared optional adapter runtime contracts

The optional Jido.Chat.Adapter connection/runtime contract is implemented by the
WhatsApp adapter. Hosts use core wrappers and the existing `listener_child_specs/2`.
`prepare_connection/1` returns a prepared ingress map; its core wrapper puts that
map into listener opts. `provider_child_specs/1` returns `{:ok, []}`. The
package application owns Amarula transport infrastructure and the host owns
listener supervision and restart policy.
Pairing, saved connections and direct listeners accept boolean `sync_history`
and `sync_full_history` flags. For each flag, `opts[:ingress]` (atom or string
keys) takes precedence over top-level runtime keywords, then the supplied
connection configuration. Pairing and prepared connections default both flags
to `false`. Direct listeners default both to `true`. Explicit null or nonboolean values return
`{:error, :invalid_history_options}`. Hosts can persist and pass their own initial
choices through the existing listener options; no provider registry options or
additional MFA are required. Persisted ingress cannot select profiles/storage
backends or inject arbitrary nested transport configuration.
Direct standalone listeners retain their explicit history options.
`connection_identity/1` returns a tagged opaque stable identity; existing
`connection_profile/1` is the package's profile derivation helper.
`connection_options/2` retains its map result. The core wrapper merges it with
host delivery opts, so every operation stays in the selected connector scope.
For delivery, a nil binding uses the explicit trusted profile when present.
Otherwise the adapter asks the trusted sink for the saved binding using the
same `:bind` request as startup. It never chooses a default profile.

A worker accepts `{:auth_status, caller_pid, ref}` and replies with `{ref, status}`.
Only an open connection returns `:ok`. Connecting, pairing, authenticating and
reconnecting return `:pending`. Other states return `:unknown`. Lifecycle events
continue to carry detailed failure information.
`logout/1` is an optional common adapter callback; ordinary shutdown preserves keys.

Authentication envelopes are defined in Jido.Chat.Authentication.Request; storage
envelopes are defined in Jido.Chat.Storage.Request. The package request modules
own bounded runtime execution/delegation. Storage retains its seven-second bound;
pairing retains its ten-second/remaining-session bound. Core request dispatch starts
no processes. All use the one sink_mfa and retain version/id/redaction/result rules.
