defmodule Jido.Chat.WhatsApp.StoragePolicyTest do
  use ExUnit.Case, async: false

  import Jido.Chat.WhatsApp.TestHelpers
  alias Jido.Chat.Storage.Request
  alias Jido.Chat.WhatsApp.{Adapter, ConnectionWorker}
  alias Jido.Chat.WhatsApp.Storage.{Manifest, Mnesia, Policy, Split}

  defmodule RetryingTransport do
    use Jido.Chat.WhatsApp.TransportStub

    def connect(%{profile: profile}, _), do: {:ok, profile}
    def resolve_conn(opts), do: {:ok, opts[:conn] || opts[:connection] || opts[:profile]}
    def send_text(_, _, _, _), do: {:ok, "outbound"}
    def recovery_status(_), do: :reconnecting
    def stop(_, _), do: :ok
    def logout(_, opts), do: Keyword.fetch!(opts, :logout).()
  end

  setup do
    start_supervised!(Mnesia)
    binding = make_ref()
    creds = pairing_creds("100:1@s.whatsapp.net", %{routing_info: <<0, 255>>, account_settings: %{mode: nil}})
    records = %{{"creds", :self} => creds}
    snapshot = Split.durable_records(records)

    host =
      start_supervised!({Agent, fn -> %{snapshot: Split.encode_records(snapshot), result: :ok, clear: :ok} end})

    sink = {__MODULE__, :request, [self(), binding, host]}
    config = Adapter.connection_options(binding, sink_mfa: sink)
    %{binding: binding, host: host, sink: sink, config: config, records: records, creds: creds, snapshot: snapshot}
  end

  test "an exhausted pool is recoverable, incomplete or inconsistent state is not" do
    state = %{pre_keys: %{}, next_pre_key_id: 2, first_unuploaded_pre_key_id: 2}
    assert Policy.valid_pre_key_state?(state)
    for field <- Map.keys(state), do: refute(Policy.valid_pre_key_state?(Map.delete(state, field)))
    refute Policy.valid_pre_key_state?(%{state | first_unuploaded_pre_key_id: 3})
    refute Policy.valid_pre_key_state?(%{state | pre_keys: %{1 => %{public: <<1>>}}})
  end

  test "startup distinguishes unauthorized, unavailable and missing snapshots", context do
    %{binding: binding, host: host, sink: sink} = context

    assert {:ok, _} = Adapter.prepare_connection(sink_mfa: sink)
    assert_receive {:request, nil, %{op: :bind}}
    assert_receive {:request, ^binding, %{op: :get, namespace: "creds"}}

    for {callback, reason} <- [
          {{:error, :denied}, :denied},
          {{:error, :storage_unavailable}, :storage_unavailable},
          {:error, :missing_credentials},
          {{:ok, Base.encode64(:erlang.term_to_binary(%{me: %{id: "100@s.whatsapp.net"}}))}, :invalid_snapshot}
        ] do
      Agent.update(host, &%{&1 | result: callback})
      assert {:error, ^reason} = Adapter.prepare_connection(sink_mfa: sink)
      assert_receive {:request, nil, %{op: :bind}}
      assert_receive {:request, ^binding, %{op: :get, namespace: "creds"}}
      refute_received {:request, _, _}
    end
  end

  test "a supervisor restarting a prepared worker must authorize again before connecting", context do
    %{binding: binding, host: host, config: config} = context

    assert {:ok, %{storage: {Split, opts}, profile: profile} = prepared} =
             Adapter.prepare_connection(connection_options: config)

    assert_receive {:request, ^binding, %{op: :get}}
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "retained")

    child =
      {ConnectionWorker,
       bridge_id: profile, config: prepared, transport: RetryingTransport, sink_mfa: lifecycle_sink(:lifecycle)}

    supervisor =
      start_supervised!(%{
        id: :listener_supervisor,
        start: {Supervisor, :start_link, [[child], [strategy: :one_for_one]]}
      })

    assert_receive {:request, ^binding, %{op: :get}}
    refute_received {:request, _, _}
    assert :ok = Supervisor.terminate_child(supervisor, ConnectionWorker)
    Agent.update(host, &%{&1 | result: {:error, :denied}})
    assert {:ok, denied} = Supervisor.restart_child(supervisor, ConnectionWorker)
    assert %{status: :failed, storage_error: :denied} = ConnectionWorker.status(denied)
    assert is_nil(:sys.get_state(denied).conn)

    assert_receive {:request, ^binding, %{op: :get}}
    refute_received {:request, _, _}
    assert :ok = Supervisor.terminate_child(supervisor, ConnectionWorker)
    Agent.update(host, &%{&1 | result: :ok})
    assert {:ok, restored} = Supervisor.restart_child(supervisor, ConnectionWorker)
    assert_receive {:request, ^binding, %{op: :get}}
    refute_received {:request, _, _}
    send(:sys.get_state(restored).relay, {:amarula, :connection_update, %{connection: :open}})
    assert_receive {:lifecycle, %{status: :connected, source: ^restored}}
    assert {:ok, "retained"} = Split.get(store, profile, :session, "peer")
  end

  test "automatic reconnect cannot resume after the host denies access without a revocation event", context do
    %{config: config, binding: binding, host: host} = context
    worker = start_worker(config, transport: RetryingTransport, sink_mfa: lifecycle_sink(:lifecycle))
    assert_receive {:request, ^binding, %{op: :get, namespace: "creds"}}
    attempt = ConnectionWorker.status(worker).attempt_id

    send(worker, {:transport_event, attempt, :connection_update, %{connection: :open}})
    assert ConnectionWorker.status(worker).status == :connected
    assert_receive {:lifecycle, %{status: :connected, event: :connection_update}}

    send(worker, {:transport_event, attempt, :connection_update, %{connection: :disconnected}})
    assert ConnectionWorker.status(worker).status == :reconnecting

    # The host revoked access while offline. The local Mnesia lease still looks valid.
    Agent.update(host, &%{&1 | result: {:error, :denied}})
    send(worker, {:transport_event, attempt, :connection_update, %{connection: :open}})

    assert_receive {:lifecycle, %{status: :failed, event: :binding_revoked}}
    assert ConnectionWorker.status(worker).status == :failed
    assert_receive {:request, ^binding, %{op: :get, namespace: "creds"}}
    refute_receive {:lifecycle, %{status: :connected}}
  end

  test "automatic reconnect holds traffic and reuses a matching snapshot after a temporary host failure", context do
    context = with_paused_reads(context)
    %{binding: binding, config: %{profile: profile}, host: host} = context
    {worker, relay} = open_worker(context, :traffic)
    %{config: %{storage: {Split, opts}}} = :sys.get_state(worker)
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "retained")

    assert {:ok, _} = Adapter.send_message("123", "before", transport: RetryingTransport, profile: profile)
    refute_received {:request, _, _}
    Agent.update(host, &Map.merge(&1, %{result: {:error, :runtime_not_ready}, pause_reads: true}))
    start_reconnect(relay)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("superseded")]}})
    start_reconnect(relay)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("early")]}})
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})

    assert_receive {:paused_snapshot, first}
    assert_receive {:request, ^binding, %{op: :get}}
    assert %{status: :reconnecting} = ConnectionWorker.status(worker)
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})

    assert {:error, :not_connected} =
             Adapter.send_message("123", "blocked", transport: RetryingTransport, conn: profile)

    assert {:error, :not_connected} =
             Adapter.send_message("123", "blocked", transport: RetryingTransport, profile: profile)

    assert {:error, :not_connected} =
             Adapter.send_message("123", "blocked", transport: RetryingTransport, connection: profile)

    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("held")]}})
    refute_receive {:traffic, %{status: :connected}}, 40
    refute_received {:traffic, %{id: _}}
    refute_received {:request, ^binding, %{op: :get}}

    Agent.update(host, &%{&1 | result: :ok})
    send(first, :return_snapshot)
    assert_receive {:paused_snapshot, retry}, 1_000
    refute_received {:traffic, %{id: _}}
    assert_receive {:request, ^binding, %{op: :get}}
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
    send(retry, :return_snapshot)
    assert_receive {:traffic, %{status: :connected}}
    assert_receive {:traffic, %{id: first_id}}
    assert first_id == "early"
    assert_receive {:traffic, %{id: second_id}}
    assert second_id == "held"
    refute_receive {:traffic, %{id: _}}
    assert {:ok, "retained"} = Split.get(store, profile, :session, "peer")
    assert {:ok, _} = Adapter.send_message("123", "resumed", transport: RetryingTransport, profile: profile)
    refute_receive {:request, ^binding, %{op: :get}}
  end

  test "opening the reconnecting socket does not reset its ingress overflow", context do
    context = with_paused_reads(context)
    {_worker, relay} = open_worker(context, :traffic)
    Agent.update(context.host, &Map.put(&1, :pause_reads, true))

    start_reconnect(relay)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("accepted")]}})
    oversized = %{messages: [inbound("oversized")], padding: String.duplicate("x", 1_048_576)}
    send(relay, {:amarula, :messages_upsert, oversized})
    assert_receive {:traffic, %{event: :ingress_buffer_overflow}}

    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
    assert_receive {:paused_snapshot, reader}
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("dropped")]}})
    refute_receive {:traffic, %{id: _}}
    send(reader, :return_snapshot)
    assert_receive {:traffic, %{status: :connected}}
    assert_receive {:traffic, %{id: "accepted"}}
    refute_receive {:traffic, %{id: _}}
    refute_received {:traffic, %{event: :ingress_buffer_overflow}}
  end

  test "an authorized changed snapshot revokes only RAM and discards paused traffic", context do
    context = with_paused_reads(context)
    %{binding: binding, config: %{profile: profile}, host: host} = context
    {worker, relay} = open_worker(context, :traffic)
    %{config: %{storage: {Split, opts}}} = :sys.get_state(worker)
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "active")
    replacement = put_in(context.creds, [:me, :id], "200:1@s.whatsapp.net")
    snapshot = Split.durable_records(%{{"creds", :self} => replacement})
    assert snapshot == put_in(context.snapshot, [{"creds", :self}, :me, :id], "200:1@s.whatsapp.net")
    encoded = Split.encode_records(snapshot)
    Agent.update(host, &Map.merge(&1, %{snapshot: encoded, pause_reads: true}))

    start_reconnect(relay)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("early")]}})
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
    assert_receive {:paused_snapshot, reader}
    assert_receive {:request, ^binding, %{op: :get}}
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("discarded")]}})
    send(reader, :return_snapshot)
    assert_receive {:traffic, %{status: :failed, event: :binding_revoked}}
    assert {:error, :binding_revoked} = Split.get(store, profile, :session, "peer")
    assert Agent.get(host, & &1.snapshot) == encoded
    refute_receive {:traffic, %{id: _}}
    refute_received {:traffic, %{status: :connected}}
  end

  test "an old socket's denial cannot affect a second automatic reconnect on the same attempt", context do
    context = with_paused_reads(context)
    %{binding: binding, config: %{profile: profile}, host: host} = context
    {worker, relay} = open_worker(context, :traffic)

    %{attempt_id: attempt, config: %{storage: {Split, opts}}} = :sys.get_state(worker)
    store = Split.new(opts)
    assert {:ok, revision} = Split.revalidation_revision(store)
    assert :ok = Split.put(store, profile, :session, "peer", "retained")

    Agent.update(host, &Map.merge(&1, %{result: {:error, :denied}, pause_reads: true}))
    reopen(relay)
    assert_receive {:paused_snapshot, first}
    assert_receive {:request, ^binding, %{op: :get}}
    %{storage_validation: %{token: old_token}} = :sys.get_state(worker)
    monitor = Process.monitor(first)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("old-socket")]}})

    Agent.update(host, &%{&1 | result: :ok})
    reopen(relay)
    assert_receive {:DOWN, ^monitor, :process, ^first, _}
    assert_receive {:paused_snapshot, second}
    assert_receive {:request, ^binding, %{op: :get}}
    send(worker, {:storage_validation, attempt, old_token, store, revision, {:error, :denied}})
    assert %{status: :reconnecting, attempt_id: ^attempt} = ConnectionWorker.status(worker)
    assert {:ok, "retained"} = Split.get(store, profile, :session, "peer")

    send(second, :return_snapshot)
    assert_receive {:traffic, %{status: :connected, attempt_id: ^attempt}}
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
    refute_receive {:request, ^binding, %{op: :get}}
    refute_received {:traffic, %{id: "old-socket"}}
    refute_received {:traffic, %{status: :failed}}
  end

  test "repeat logout cannot erase a new pairing under the same binding", context do
    %{binding: binding, config: %{profile: profile} = config, host: host} = context
    assert {:ok, %{storage: {Split, opts}} = prepared} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    logout = fn -> Split.clear(Split.new(opts), profile) end
    {retired, _} = open_worker(%{context | config: prepared}, :retired, logout: logout)
    assert :ok = Adapter.logout(retired)
    assert_receive {:request, ^binding, %{op: :clear}}
    assert_receive {:retired, %{status: :logged_out}}
    assert Agent.get(host, & &1.snapshot) == %{}

    creds = pairing_creds("200:1@s.whatsapp.net")
    replacement = Split.encode_records(Split.durable_records(%{{"creds", :self} => creds}))
    Agent.update(host, &%{&1 | snapshot: replacement})
    assert {:ok, %{storage: {Split, fresh}}} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    store = Split.new(fresh)
    assert :ok = Split.put(store, profile, :session, "peer", "new session")

    assert :ok = Adapter.logout(retired)
    refute_received {:request, _, _}
    assert Agent.get(host, & &1.snapshot) == replacement
    assert {:ok, "new session"} = Split.get(store, profile, :session, "peer")
    assert %{status: :logged_out} = ConnectionWorker.status(retired)
    refute_receive {:retired, %{status: :logged_out}}
  end

  test "a worker denied at startup cannot use prior authorization to clear storage", context do
    assert {:ok, prepared} = Adapter.prepare_connection(connection_options: context.config)
    assert_receive {:request, _, %{op: :get}}
    Agent.update(context.host, &%{&1 | result: {:error, :denied}})

    for config <- [context.config, prepared] do
      worker = start_worker(config, id: make_ref(), transport: RetryingTransport, sink_mfa: lifecycle_sink(:denied))
      assert %{status: :failed, storage_error: :denied} = ConnectionWorker.status(worker)
      assert_receive {:request, _, %{op: :get}}
      assert {:error, :binding_revoked} = Adapter.logout(worker)
      refute_received {:request, _, _}
    end
  end

  test "successful managed logout retires the lease and cancels reauthorization after a failed logout", context do
    context = with_paused_reads(context)
    %{binding: binding, config: %{profile: profile} = config, host: host} = context
    assert {:ok, %{storage: {Split, opts}} = prepared} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "active", "ratchet")
    logout = fn -> Split.clear(store, profile) end
    {worker, relay} = open_worker(%{context | config: prepared}, :traffic, logout: logout)
    lease = opts[:access].lease

    Agent.update(host, &%{&1 | clear: {:error, :denied}})
    assert {:error, :logout_failed} = ConnectionWorker.logout(worker)
    assert_receive {:request, ^binding, %{op: :clear}}
    assert %{status: :connected} = ConnectionWorker.status(worker)
    assert {:ok, "ratchet"} = Split.get(store, profile, :session, "active")
    Agent.update(host, &Map.merge(&1, %{clear: :ok, pause_reads: true}))
    reopen(relay)
    assert_receive {:paused_snapshot, reader}
    assert_receive {:request, ^binding, %{op: :get}}
    monitor = Process.monitor(reader)

    assert :ok = ConnectionWorker.logout(worker)
    assert_receive {:request, ^binding, %{op: :clear}}
    assert_receive {:DOWN, ^monitor, :process, ^reader, _}
    assert_receive {:traffic, %{status: :logged_out}}
    assert %{status: :logged_out} = ConnectionWorker.status(worker)
    assert {:error, :binding_revoked} = Split.get(store, profile, :session, "active")
    assert Agent.get(host, & &1.snapshot) == %{}
    refute_received {:traffic, %{status: :failed}}

    Agent.update(host, &Map.merge(&1, %{snapshot: Split.encode_records(context.snapshot), pause_reads: false}))
    assert :ok = ConnectionWorker.reconnect(worker)
    assert_receive {:request, ^binding, %{op: :get}}
    send(:sys.get_state(worker).relay, {:amarula, :connection_update, %{connection: :open}})
    assert_receive {:traffic, %{status: :connected}}
    send(worker, {:whatsapp_binding_revoked, lease})
    assert %{status: :connected} = ConnectionWorker.status(worker)
    refute_received {:traffic, %{status: :failed}}

    assert :ok = Adapter.revoke_connection(binding)
    assert_receive {:traffic, %{status: :failed, event: :binding_revoked}}
    assert %{status: :failed, storage_error: :binding_revoked} = ConnectionWorker.status(worker)
    assert {:error, :binding_revoked} = Adapter.logout(worker)
    refute_received {:request, _, %{op: :clear}}
  end

  test "only the pairing fields reach the host and all protocol activity uses RAM across sync settings", context do
    %{creds: creds, records: records, snapshot: snapshot, config: config} = context
    %{storage: {Split, storage_opts}, profile: profile} = config
    namespaces = Map.keys(Manifest.all()) -- ["creds"]
    records = Map.merge(records, Map.new(namespaces, &{{&1, "peer"}, &1}))
    assert Split.durable_records(records) === snapshot

    assert %{{"creds", :self} => saved} = snapshot
    assert Map.keys(snapshot) == [{"creds", :self}]

    assert MapSet.new(Map.keys(saved)) ==
             MapSet.new([
               :noise_key,
               :signed_identity_key,
               :signed_pre_key,
               :pre_keys,
               :next_pre_key_id,
               :first_unuploaded_pre_key_id,
               :registration_id,
               :adv_secret_key,
               :account,
               :signal_identities,
               :platform,
               :me
             ])

    assert saved.me === creds.me
    assert :ok = Split.seed(Split.new(storage_opts), records)
    assert_receive {:request, _, %{op: :get, namespace: "creds"}}

    for history <- [true, false], full <- [true, false], app_state <- [true, false] do
      sync = %{sync_history: history, sync_full_history: full, sync_app_state: app_state}

      assert {:ok, %{profile: ^profile, storage: {Split, loaded}} = prepared} =
               Adapter.prepare_connection(connection_options: config, ingress: sync)

      assert Map.take(prepared, Map.keys(sync)) == sync
      assert_receive {:request, _, %{op: :get, namespace: "creds"}}
      store = Split.new(loaded)
      assert {:ok, ^creds} = Split.get(store, profile, :creds, :self)

      for namespace <- namespaces do
        assert {:ok, ^namespace} = Split.get(store, profile, namespace, "peer")
        assert :ok = Split.put(store, profile, namespace, "updated", <<0, 255>>)
        assert {:ok, ["peer", "updated"]} = Split.list_keys(store, profile, namespace)
        assert :ok = Split.delete(store, profile, namespace, "updated")
        assert :error = Split.get(store, profile, namespace, "updated")
      end

      assert {:ok, [:self]} = Split.list_keys(store, profile, :creds)
      assert {:ok, [^profile]} = Split.list_profiles(store)
      refute_received {:request, _, _}
    end
  end

  test "runtime overlays retain the whole pairing identity, optional nils and absent fields", context do
    %{config: %{profile: profile, storage: {Split, opts}}, creds: creds, records: records} = context
    assert :ok = Split.seed(Split.new(opts), records)
    assert {:ok, access} = Split.prepare(Split.new(opts))
    store = Split.new(Keyword.put(opts, :access, access))
    assert_receive {:request, _, %{op: :get}}
    assert_receive {:request, _, %{op: :get}}

    next = %{creds | me: %{creds.me | name: nil}, routing_info: nil}
    next = next |> put_in([:me, :lid], nil) |> Map.delete(:account_settings)
    assert :ok = Split.put(store, profile, :creds, :self, next)
    expected = put_in(next, [:me, :name], "~")
    assert {:ok, ^expected} = Split.get(store, profile, :creds, :self)

    wrong = put_in(next, [:me, :id], "200@s.whatsapp.net")
    assert {:error, :credential_mismatch} = Split.put(store, profile, :creds, :self, wrong)
    assert {:error, :credential_mismatch} = Split.put(store, profile, :creds, :self, %{next | registration_id: 2})
    assert {:error, :invalid_profile} = Split.get(store, "other profile", :creds, :self)
    assert {:ok, ^expected} = Split.get(store, profile, :creds, :self)
    refute_received {:request, _, _}
  end

  test "a legacy snapshot without pre-keys still blocks unsafe counter reset", context do
    legacy = Map.drop(context.creds, [:pre_keys, :next_pre_key_id, :first_unuploaded_pre_key_id])
    encoded = Split.encode_records(Split.durable_records(%{{"creds", :self} => legacy}))
    Agent.update(context.host, &%{&1 | snapshot: encoded})
    %{config: %{profile: profile, storage: {Split, _}} = config, creds: creds} = context

    assert {:ok, %{storage: {Split, opts}} = loaded} =
             Adapter.prepare_connection(connection_options: config, ingress: %{sync_history: false})

    store = Split.new(opts)
    assert {:ok, restored} = Split.get(store, profile, :creds, :self)
    assert restored.me === creds.me

    assert Enum.all?(
             [
               :pre_keys,
               :next_pre_key_id,
               :first_unuploaded_pre_key_id,
               :account_settings,
               :routing_info,
               :pairing_ephemeral_key_pair,
               :pairing_code,
               :registered
             ],
             &(not Map.has_key?(restored, &1))
           )

    assert :error = Split.get(store, profile, :app_state_sync_key, "key")

    assert_receive {:request, _, %{op: :get}}
    worker = start_worker(loaded, sink_mfa: lifecycle_sink(:lifecycle))
    assert_receive {:lifecycle, %{status: :failed, event: :pre_key_recovery_required, qr: nil}}
    assert %{status: :failed, storage_error: :pre_key_recovery_required} = ConnectionWorker.status(worker)

    recovered_lid = put_in(restored, [:me, :lid], "200@lid")
    assert :ok = Split.put(store, profile, :creds, :self, recovered_lid)
    assert {:ok, ^recovered_lid} = Split.get(store, profile, :creds, :self)
    assert {:error, :pre_key_recovery_required} = ConnectionWorker.reconnect(worker)
    assert_receive {:request, _, %{op: :get}}
    assert_receive {:request, _, %{op: :get}}
    refute_received {:request, _, _}
  end

  test "pre-key changes persist once and cannot roll back counters or revive consumed keys", context do
    %{config: %{profile: profile} = config, creds: creds} = context
    assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
    state = Split.new(opts)
    {refilled, [{id, _}]} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(creds, 1)
    changed = put_in(refilled.me.name, "Transient")
    assert :ok = Split.put(state, profile, :creds, :self, changed)
    assert_receive {:request, _, %{op: :put, namespace: "creds"} = request}
    assert Adapter.valid_pre_key_update?(request)
    forged = put_in(refilled.me.id, "other")
    [value] = Split.encode_records(%{{"creds", :self} => forged}) |> Map.values()
    refute Adapter.valid_pre_key_update?(%{request | value: value})
    refute Adapter.valid_pre_key_update?(%{request | value: request.expected, expected: request.value})
    assert :ok = Split.put(state, profile, :creds, :self, changed)
    assert {:error, :invalid_pre_keys} = Split.put(state, profile, :creds, :self, creds)
    refute_received {:request, _, %{op: :put}}
    consumed = update_in(changed.pre_keys, &Map.delete(&1, id))
    assert :ok = Split.put(state, profile, :creds, :self, consumed)
    assert_receive {:request, _, %{op: :put}}
    assert {:error, :invalid_pre_keys} = Split.put(state, profile, :creds, :self, refilled)
    assert :ok = Split.revoke(context.binding)
    assert {:ok, %{storage: {Split, cold}}} = Adapter.prepare_connection(connection_options: config)
    assert {:ok, restored} = Split.get(Split.new(cold), profile, :creds, :self)
    assert restored.me == creds.me
    assert restored.pre_keys == %{}
    assert restored.next_pre_key_id == refilled.next_pre_key_id
    assert restored.first_unuploaded_pre_key_id == refilled.first_unuploaded_pre_key_id
    refute_received {:request, _, %{op: :put}}
  end

  test "an unacknowledged change fences the old RAM lease", context do
    %{config: %{profile: profile} = config} = context
    assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
    state = Split.new(opts)
    {refilled, _} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(context.creds, 1)
    Agent.update(context.host, &%{&1 | result: {:error, :storage_unavailable}})
    assert {:error, :storage_unavailable} = Split.put(state, profile, :creds, :self, refilled)
    assert {:error, :binding_revoked} = Split.get(state, profile, :creds, :self)
  end

  test "a stale revalidation cannot revoke a session after a successful pre-key update", context do
    %{config: %{profile: profile} = config, binding: binding, host: host} = context
    assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "active")
    [original] = Agent.get(host, &Map.values(&1.snapshot))

    sink = {__MODULE__, :pause_snapshot, [self(), binding, host, original]}
    validation = Task.async(fn -> Adapter.revalidate_connection(binding, sink_mfa: sink) end)
    assert_receive {:snapshot_read, reader}, 1_000

    {refilled, _} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(context.creds, 1)
    assert :ok = Split.put(store, profile, :creds, :self, refilled)
    assert_receive {:request, ^binding, %{op: :put, expected: ^original, value: updated}}
    assert [updated] == Agent.get(host, &Map.values(&1.snapshot))
    assert {:ok, ^refilled} = Split.get(store, profile, :creds, :self)

    send(reader, :return_snapshot)
    assert Task.await(validation) in [:ok, {:error, :binding_changed}]
    assert {:ok, "active"} = Split.get(store, profile, :session, "peer")
    assert {:ok, ^refilled} = Split.get(store, profile, :creds, :self)
  end

  test "revalidation keeps the session while a committed pre-key update awaits RAM publication", context do
    context = with_paused_reads(context)
    %{config: %{profile: profile} = config, binding: binding, host: host, sink: sink} = context
    assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "active")
    {refilled, _} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(context.creds, 1)
    Agent.update(host, &Map.put(&1, :pause_write, true))
    write = Task.async(fn -> Split.put(store, profile, :creds, :self, refilled) end)
    assert_receive {:paused_pre_key_write, publisher}
    assert_receive {:request, ^binding, %{op: :put, value: published}}
    assert Agent.get(host, &Map.values(&1.snapshot)) == [published]
    assert {:error, :binding_changed} = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert {:ok, "active"} = Split.get(store, profile, :session, "peer")

    send(publisher, :return_snapshot)
    assert :ok = Task.await(write)
    assert :ok = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert {:ok, ^refilled} = Split.get(store, profile, :creds, :self)
    assert {:ok, "active"} = Split.get(store, profile, :session, "peer")
  end

  test "revalidation of a superseded lease leaves its replacement untouched", context do
    context = with_paused_reads(context)
    %{config: %{profile: profile} = config, binding: binding, host: host, sink: sink} = context
    assert {:ok, %{storage: {Split, before}}} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    Agent.update(host, &Map.put(&1, :pause_reads, true))
    validation = Task.async(fn -> Adapter.revalidate_connection(binding, sink_mfa: sink) end)
    assert_receive {:paused_snapshot, reader}
    assert_receive {:request, ^binding, %{op: :get}}
    assert :ok = Adapter.revoke_connection(binding)

    replacement = %{context.creds | registration_id: 3}
    encoded = Split.encode_records(Split.durable_records(%{{"creds", :self} => replacement}))
    Agent.update(host, &Map.merge(&1, %{snapshot: encoded, pause_reads: false}))
    assert {:ok, %{storage: {Split, after_revoke}}} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    assert before[:access].lease != after_revoke[:access].lease
    store = Split.new(after_revoke)
    assert :ok = Split.put(store, profile, :session, "peer", "replacement")

    send(reader, :return_snapshot)
    assert {:error, :binding_revoked} = Task.await(validation)
    assert {:ok, "replacement"} = Split.get(store, profile, :session, "peer")
    assert {:ok, %{registration_id: 3}} = Split.get(store, profile, :creds, :self)
    refute_received {:request, ^binding, %{op: :get}}
  end

  test "sustained snapshot revisions produce a bounded retryable failure", context do
    context = with_paused_reads(context)
    %{config: %{profile: profile} = config, binding: binding, host: host, sink: sink, creds: creds} = context
    assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
    assert_receive {:request, ^binding, %{op: :get}}
    store = Split.new(opts)
    assert :ok = Split.put(store, profile, :session, "peer", "active")
    Agent.update(host, &Map.put(&1, :pause_reads, true))
    validation = Task.async(fn -> Adapter.revalidate_connection(binding, sink_mfa: sink) end)

    current =
      Enum.reduce(1..3, creds, fn count, previous ->
        assert_receive {:paused_snapshot, reader}
        assert_receive {:request, ^binding, %{op: :get}}
        {updated, _} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(previous, count)
        assert :ok = Split.put(store, profile, :creds, :self, updated)
        assert_receive {:request, ^binding, %{op: :put}}
        send(reader, :return_snapshot)
        updated
      end)

    assert {:error, :binding_changed} = Task.await(validation)
    assert {:ok, "active"} = Split.get(store, profile, :session, "peer")
    assert {:ok, ^current} = Split.get(store, profile, :creds, :self)
    refute_received {:request, ^binding, %{op: :get}}
  end

  for outcome <- [:ok, :credential_revoked] do
    test "credential mutation pauses traffic and retries a host outage until #{outcome}", context do
      context = with_paused_reads(context)
      %{binding: binding, host: host, config: %{profile: profile, storage: {Split, opts}}} = context
      {worker, relay} = open_worker(context, :traffic)
      store = Split.new(elem(:sys.get_state(worker).config.storage, 1))
      assert :ok = Split.put(store, profile, :session, "peer", "retained")
      send_message = fn -> Adapter.send_message("123", "outgoing", transport: RetryingTransport, profile: profile) end
      Agent.update(host, &Map.merge(&1, %{result: {:error, :storage_unavailable}, pause_reads: true}))

      assert :ok = Adapter.revalidate_connection(binding, sink_mfa: opts[:sink_mfa])
      assert {:error, :not_connected} = send_message.()
      assert_receive {:paused_snapshot, first}, 1_000
      assert_receive {:request, ^binding, %{op: :get}}
      assert {:error, :not_connected} = send_message.()
      send(relay, {:amarula, :messages_upsert, %{messages: [inbound("held")]}})
      result = if unquote(outcome) == :ok, do: :ok, else: {:error, :credential_revoked}
      Agent.update(host, &%{&1 | result: result})
      send(first, :return_snapshot)
      assert_receive {:paused_snapshot, retry}, 1_000
      assert_receive {:request, ^binding, %{op: :get}}
      assert {:error, :not_connected} = send_message.()
      refute_received {:traffic, %{id: "held"}}
      send(retry, :return_snapshot)

      if unquote(outcome) == :ok do
        assert_receive {:traffic, %{id: "held"}}, 1_000
        assert {:ok, _} = send_message.()
        assert {:ok, "retained"} = Split.get(store, profile, :session, "peer")
        assert %{status: :connected} = ConnectionWorker.status(worker)
      else
        assert_receive {:traffic, %{status: :failed, event: :binding_revoked}}, 1_000
        assert {:error, :binding_revoked} = Split.get(store, profile, :session, "peer")
        refute_received {:traffic, %{id: "held"}}
      end

      refute_received {:request, _, _}
    end
  end

  test "a later credential change cancels the pending read and keeps the gate closed", context do
    context = with_paused_reads(context)
    %{host: host, config: %{profile: profile}, binding: binding, sink: sink} = context
    {worker, relay} = open_worker(context, :traffic)
    Agent.update(host, &Map.put(&1, :pause_reads, true))
    assert :ok = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert_receive {:paused_snapshot, previous}, 1_000
    monitor = Process.monitor(previous)
    send(relay, {:amarula, :messages_upsert, %{messages: [inbound("held")]}})
    Agent.update(host, &%{&1 | result: {:error, :denied}})

    assert :ok = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert_receive {:DOWN, ^monitor, :process, ^previous, _}, 1_000
    assert_receive {:paused_snapshot, latest}, 1_000

    assert {:error, :not_connected} =
             Adapter.send_message("123", "blocked", transport: RetryingTransport, profile: profile)

    send(latest, :return_snapshot)
    assert_receive {:traffic, %{status: :failed, event: :binding_revoked}}, 1_000
    assert %{storage_error: :binding_revoked} = ConnectionWorker.status(worker)
    refute_received {:traffic, %{id: "held"}}
    refute_received {:traffic, %{status: :connected}}
  end

  test "a credential notification keeps current RAM intact and fences revoked access", context do
    %{config: %{profile: profile, storage: {Split, opts}}, records: records, host: host, binding: binding, sink: sink} =
      context

    assert :ok = Split.seed(Split.new(opts), records)
    assert {:ok, access} = Split.prepare(Split.new(opts))
    store = Split.new(Keyword.put(opts, :access, access))
    assert :ok = Split.put(store, profile, :session, "peer", "new")
    assert :ok = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert {:ok, "new"} = Split.get(store, profile, :session, "peer")

    Agent.update(host, &%{&1 | result: {:error, :denied}})
    assert :ok = Adapter.revalidate_connection(binding, sink_mfa: sink)
    assert {:error, :binding_revoked} = Split.get(store, profile, :session, "peer")
    assert {:error, :binding_revoked} = Split.put(store, profile, :sender_key, "group", "stale")
    assert {:error, :denied} = Split.prepare(Split.new(opts))
  end

  test "handoff rejects a profile or RAM scope from another binding before loading", context do
    %{config: %{storage: {Split, opts}} = config} = context
    other = make_ref()

    for invalid <- [
          %{config | profile: Split.profile(other)},
          %{config | storage: {Split, Keyword.put(opts, :context, other)}},
          %{config | storage: {Split, Keyword.put(opts, :scope, {:whatsapp, other})}},
          %{config | storage: {Split, Keyword.put(opts, :profile, Split.profile(other))}}
        ] do
      assert {:error, :invalid_binding} = Adapter.prepare_connection(connection_options: invalid)
    end

    refute_received {:request, _, _}
  end

  test "unsupported modes and namespace overrides fail before contacting the host", context do
    %{binding: binding, sink: sink, config: %{storage: {Split, opts}} = config} = context

    for invalid <- [[storage_mode: :database], [volatile_namespaces: ["tctoken"]], [volatile_namespaces: nil]] do
      assert {:error, :unsupported_storage_mode} = Adapter.connection_options(binding, [sink_mfa: sink] ++ invalid)
      assert {:error, :unsupported_storage_mode} = Adapter.prepare_connection([sink_mfa: sink] ++ invalid)
      assert {:error, :unsupported_storage_mode} = Adapter.cleanup_connection(binding, [sink_mfa: sink] ++ invalid)

      assert {:error, :unsupported_storage_mode} =
               Adapter.prepare_connection(connection_options: %{config | storage: {Split, opts ++ invalid}})
    end

    refute_received {:request, _, _}
  end

  describe "one-time pre-key lengths" do
    setup %{creds: creds, snapshot: snapshot} do
      {refilled, [{id, _}]} = Amarula.Protocol.Signal.PreKeys.get_next_pre_keys(creds, 1)
      [{{"creds", key}, expected}] = Map.to_list(Split.encode_records(snapshot))
      request = %{op: :put, namespace: "creds", key: key, expected: expected}
      %{refilled: Policy.snapshot(refilled), key_id: id, update_request: request}
    end

    test "a generated pair is accepted for update and recovery", context do
      encoded = Split.encode_records(%{{"creds", :self} => context.refilled})
      [value] = Map.values(encoded)
      assert Adapter.valid_pre_key_update?(Map.put(context.update_request, :value, value))
      Agent.update(context.host, &%{&1 | snapshot: encoded})
      assert {:ok, _} = Adapter.prepare_connection(connection_options: context.config)
    end

    for field <- [:public, :private], size <- [0, 31, 33] do
      @tag malformed_pre_key: {field, size}
      test "recovery rejects a #{size}-byte #{field} key", context do
        encoded = malformed_snapshot(context)
        Agent.update(context.host, &%{&1 | snapshot: encoded})
        assert {:error, :invalid_snapshot} = Adapter.prepare_connection(connection_options: context.config)
      end

      @tag malformed_pre_key: {field, size}
      test "conditional update rejects a #{size}-byte #{field} key", context do
        [value] = Map.values(malformed_snapshot(context))
        refute Adapter.valid_pre_key_update?(Map.put(context.update_request, :value, value))
      end
    end

    test "a malformed change is rejected before a host write", context do
      %{config: %{profile: profile} = config, binding: binding, host: host} = context
      assert {:ok, %{storage: {Split, opts}}} = Adapter.prepare_connection(connection_options: config)
      assert_receive {:request, ^binding, %{op: :get}}
      malformed = put_in(context.refilled, [:pre_keys, context.key_id, :private], <<1>>)
      store = Split.new(opts)
      assert {:error, :invalid_pre_keys} = Split.put(store, profile, :creds, :self, malformed)
      refute_received {:request, ^binding, %{op: :put}}
      assert Agent.get(host, & &1.snapshot) == Split.encode_records(context.snapshot)
    end
  end

  defp malformed_snapshot(%{malformed_pre_key: {field, size}, refilled: snapshot, key_id: id}) do
    changed = put_in(snapshot, [:pre_keys, id, field], :binary.copy(<<1>>, size))
    Split.encode_records(%{{"creds", :self} => changed})
  end

  defp with_paused_reads(%{binding: binding, host: host} = context) do
    sink = {__MODULE__, :pause_reads, [self(), binding, host]}
    %{context | config: Adapter.connection_options(binding, sink_mfa: sink), sink: sink}
  end

  defp open_worker(context, tag, connect_opts \\ []) do
    worker =
      start_worker(context.config,
        transport: RetryingTransport,
        sink_mfa: {__MODULE__, :traffic, [self(), tag]},
        connect_opts: connect_opts
      )

    relay = :sys.get_state(worker).relay

    assert_receive {:request, _, %{op: :get}}

    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
    assert_receive {^tag, %{status: :connected}}
    {worker, relay}
  end

  defp start_reconnect(relay) do
    send(relay, {:amarula, :connection_update, %{connection: :disconnected, qr: nil}})
    send(relay, {:amarula, :connection_update, %{connection: :connecting, qr: nil}})
  end

  defp reopen(relay) do
    start_reconnect(relay)
    send(relay, {:amarula, :connection_update, %{connection: :open, qr: nil}})
  end

  defp inbound(id), do: message(id: id, channel: Amarula.Address.pn("123"), from: Amarula.Address.pn("456"))

  def traffic(observer, tag, %Jido.Chat.EventEnvelope{payload: %{metadata: metadata}}, _),
    do: send(observer, {tag, metadata})

  def traffic(observer, tag, payload, _), do: send(observer, {tag, payload})

  def pause_reads(observer, binding, host, envelope, opts) do
    result = request(observer, binding, host, envelope, opts)

    case envelope.request.op do
      :get -> pause_response(observer, host, :pause_reads, :paused_snapshot)
      :put -> pause_response(observer, host, :pause_write, :paused_pre_key_write)
      _ -> :ok
    end

    result
  end

  defp pause_response(observer, host, option, signal) do
    if Agent.get(host, &Map.get(&1, option, false)) do
      send(observer, {signal, self()})
      assert_receive :return_snapshot, 2_000
    end
  end

  def pause_snapshot(observer, binding, host, original, envelope, opts) do
    result = request(observer, binding, host, envelope, opts)

    # Hold the old response outside the host process so the next write can commit.
    if result == {:ok, original} do
      send(observer, {:snapshot_read, self()})
      assert_receive :return_snapshot, 2_000
    end

    result
  end

  def request(observer, binding, host, %Request{binding: current, request: request}, _) do
    send(observer, {:request, current, request})

    case request do
      %{op: :bind} ->
        {:ok, binding}

      %{op: :put, namespace: "creds", key: key, expected: previous, value: updated} ->
        address = {"creds", key}

        Agent.get_and_update(host, fn
          %{result: :ok, snapshot: %{^address => ^previous}} = state ->
            {:ok, put_in(state, [:snapshot, address], updated)}

          %{result: :ok} = state ->
            {{:error, :stale_snapshot}, state}

          %{result: result} = state ->
            {result, state}
        end)

      %{op: :get, namespace: "creds", key: key} ->
        Agent.get(host, fn
          %{result: :ok, snapshot: snapshot} -> Map.fetch(snapshot, {"creds", key})
          %{result: result} -> result
        end)

      %{op: :clear} ->
        Agent.get_and_update(host, fn
          %{clear: :ok} = state -> {:ok, %{state | snapshot: %{}}}
          %{clear: result} = state -> {result, state}
        end)
    end
  end
end
