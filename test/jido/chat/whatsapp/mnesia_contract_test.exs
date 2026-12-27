defmodule Jido.Chat.WhatsApp.MnesiaContractTest do
  import Jido.Chat.WhatsApp.TestHelpers
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias Jido.Chat.WhatsApp.Storage.Manifest
  alias Jido.Chat.WhatsApp.Storage.Mnesia, as: SessionStorage

  setup do
    start_supervised!({SessionStorage, require_ram_schema: true})
    scope = {System.unique_integer([:positive]), 1, Base.encode16(:crypto.strong_rand_bytes(16))}
    on_exit(fn -> execute(scope, %{op: :clear}) end)
    %{scope: scope}
  end

  test "manifest tables and metadata use a RAM-only, node-local schema" do
    namespace_tables = Enum.map(Map.keys(Manifest.all()), &String.to_existing_atom("jido_chat_whatsapp_" <> &1))

    for table <- [:jido_chat_whatsapp_storage_metadata | namespace_tables] do
      assert :mnesia.table_info(table, :storage_type) == :ram_copies
      assert :mnesia.table_info(table, :local_content)
      assert :mnesia.table_info(table, :disc_copies) == []
      assert :mnesia.table_info(table, :disc_only_copies) == []
      assert [:key | _] = :mnesia.table_info(table, :attributes)
    end

    refute :mnesia.system_info(:use_dir)
  end

  test "physical columns preserve tuples, optional fields and unknown fields", %{scope: scope} do
    assert [:key, :layout, :stored_at_ms, :devices] =
             :mnesia.table_info(:jido_chat_whatsapp_device_list, :attributes)

    assert :ok = put(scope, "device_list", "peer", {53, []})
    {host, credential, profile} = scope
    address = {{host, credential}, profile, "peer"}

    assert [{:jido_chat_whatsapp_device_list, ^address, :tuple, 53, []}] =
             :mnesia.dirty_read(:jido_chat_whatsapp_device_list, address)

    assert :me in :mnesia.table_info(:jido_chat_whatsapp_creds, :attributes)

    for value <- [%{me: nil}, %{other: "extra"}, %{me: %{name: nil}, other: nil}] do
      assert :ok = put(scope, "creds", :self, value)
      assert {:ok, ^value} = get(scope, "creds", :self)
    end

    group = %Amarula.Protocol.Signal.Group.SenderKeyRecord{}
    assert :ok = put(scope, "sender_key", "group", group)
    assert {:ok, ^group} = get(scope, "sender_key", "group")
  end

  property "records round-trip independently by namespace and profile", %{scope: scope} do
    other = put_elem(scope, 2, Base.encode16(:crypto.strong_rand_bytes(16)))
    on_exit(fn -> execute(other, %{op: :clear}) end)

    check all(value <- binary(max_length: 4096), max_runs: 25) do
      assert :ok = put(scope, "session", "peer", value)
      assert :ok = put(scope, "sender_key", "peer", "group")
      assert :ok = put(other, "session", "peer", "other")
      assert {:ok, ^value} = get(scope, "session", "peer")
      assert {:ok, "group"} = get(scope, "sender_key", "peer")
      assert {:ok, "other"} = get(other, "session", "peer")
      assert :ok = execute(scope, %{op: :clear})
      assert :error = get(scope, "session", "peer")
      assert {:ok, "other"} = get(other, "session", "peer")
    end
  end

  test "manifest-defined tables preserve opaque terms and isolate colliding keys", %{scope: scope} do
    lookup = %{token: <<0, 255>>, optional: nil}
    value = {123, [%URI{path: "example", query: nil}, lookup]}

    for namespace <- Map.keys(Manifest.all()) do
      assert :ok = put(scope, namespace, "shared", value)
      assert {:ok, ^value} = get(scope, namespace, "shared")
    end

    assert {:error, :invalid_request} = put(scope, "unreviewed", "shared", value)
    assert :ok = execute(scope, %{op: :delete, namespace: "device_list", key: "shared"})
    assert :ok = execute(scope, %{op: :delete, namespace: "device_list", key: "shared"})
    assert :error = get(scope, "device_list", "shared")
    assert {:ok, ^value} = get(scope, "tctoken", "shared")
  end

  test "concurrent callbacks preserve records after the writer processes exit", %{scope: scope} do
    results =
      Task.async_stream(1..30, fn n -> put(scope, "session", to_string(n), "value") end)
      |> Enum.to_list()

    assert Enum.all?(results, &(&1 == {:ok, :ok}))
    assert {:ok, keys} = execute(scope, %{op: :list_keys, namespace: "session"})
    assert Enum.sort(keys) == Enum.sort(Enum.map(1..30, &to_string/1))
    assert :ok = execute(scope, %{op: :delete, namespace: "session", key: "1"})
    assert :error = get(scope, "session", "1")
    assert {:ok, "value"} = get(scope, "session", "2")
  end

  test "snapshot seeding is atomic and never overwrites advanced or deleted sessions", %{
    scope: scope
  } do
    records = %{{"session", "peer"} => "initial", {"sender_key", "group"} => "key"}
    assert :ok = seed(scope, records)
    assert :ok = put(scope, "session", "peer", "advanced")

    assert :ok =
             execute(scope, %{op: :delete, namespace: "sender_key", key: "group"})

    assert :ok = seed(scope, records)
    assert {:ok, "advanced"} = get(scope, "session", "peer")
    assert :error = get(scope, "sender_key", "group")
  end

  test "capacity failures preserve existing state and deletion releases capacity", %{scope: scope} do
    value = String.duplicate("v", 1024 * 1024)
    for n <- 1..15, do: assert(:ok = put(scope, "session", to_string(n), value))
    assert {:error, :storage_full} = put(scope, "sender_key", "overflow", value)
    assert :error = get(scope, "sender_key", "overflow")
    assert {:ok, ^value} = get(scope, "session", "1")
    assert :ok = execute(scope, %{op: :delete, namespace: "session", key: "1"})
    assert :ok = put(scope, "sender_key", "replacement", value)
    assert {:error, :invalid_request} = put(scope, "session", "large", value <> "v")
  end

  test "late snapshots cannot overwrite a running connection or restore cleared keys", %{
    scope: scope
  } do
    assert :ok = put(scope, "session", "peer", "running")
    snapshot = %{{"session", "peer"} => "old"}
    assert :ok = seed(scope, snapshot)
    assert {:ok, "running"} = get(scope, "session", "peer")
    assert :ok = execute(scope, %{op: :clear})
    assert :ok = seed(scope, snapshot)
    assert :error = get(scope, "session", "peer")
  end

  test "an oversized snapshot leaves no partial records or seed marker", %{scope: scope} do
    records =
      Map.new(1..16, fn index ->
        namespace = if rem(index, 2) == 0, do: "session", else: "sender_key"
        {{namespace, to_string(index)}, String.duplicate("s", 1024 * 1024)}
      end)

    assert {:error, :storage_full} = seed(scope, records)
    assert {:ok, []} = execute(scope, %{op: :list_keys, namespace: "session"})
    assert {:ok, []} = execute(scope, %{op: :list_keys, namespace: "sender_key"})
    assert :ok = seed(scope, %{{"session", "peer"} => "valid"})
    assert {:ok, "valid"} = get(scope, "session", "peer")
  end

  test "legacy data and incompatible tables are preserved without reporting readiness" do
    script = """
    Process.flag(:trap_exit, true)
    alias Jido.Chat.WhatsApp.Storage.Mnesia, as: Store
    {:ok, _} = Application.ensure_all_started(:mnesia)
    old = :jido_chat_whatsapp_sessions
    {:atomic, :ok} = :mnesia.create_table(old, attributes: [:key, :value], ram_copies: [node()])
    :ok = :mnesia.dirty_write({old, :legacy, "retained"})
    {:error, :legacy_storage_present} = Store.start_link([])
    [{^old, :legacy, "retained"}] = :mnesia.dirty_read(old, :legacy)
    :ok = :mnesia.dirty_delete(old, :legacy)

    session = :jido_chat_whatsapp_session
    {:atomic, :ok} = :mnesia.create_table(session, attributes: [:other_key, :value], ram_copies: [node()])
    :ok = :mnesia.dirty_write({session, :existing, "intact"})
    {:ok, _} = Store.start_link([])
    {:error, :storage_unavailable} = Store.ready()
    [{^session, :existing, "intact"}] = :mnesia.dirty_read(session, :existing)
    true = old in :mnesia.system_info(:tables)
    IO.puts("LAYOUT_PRESERVED")
    """

    {output, status} = fresh_vm(script, [], paths: [Application.app_dir(:jido_chat_whatsapp, "ebin")])
    assert status == 0, output
    assert output =~ "LAYOUT_PRESERVED"
  end

  test "binding revocation rejects stale handles and in-flight activation, without affecting other profiles", %{
    scope: {host, credential, profile}
  } do
    store = SessionStorage.new(scope: {host, credential})
    snapshot = %{me: %{id: "synthetic"}}
    records = %{{"session", "peer"} => "seeded"}
    assert {:ok, {nil, nil} = fresh} = SessionStorage.revision(store, profile)
    assert {:ok, access} = SessionStorage.activate(store, profile, fresh, snapshot, records)
    assert {:ok, neighbor} = SessionStorage.activate(store, "neighbor", fresh, snapshot, records)
    assert {:ok, "seeded"} = SessionStorage.get(access, profile, :session, "peer")
    assert {:ok, _} = SessionStorage.watch(access, profile)
    assert {:ok, {lease, snapshot_revision} = revision} = SessionStorage.revision(store, profile)
    assert lease == access.lease
    assert is_reference(snapshot_revision)

    assert :ok = SessionStorage.revoke(store, profile)
    assert_receive {:whatsapp_binding_revoked, ^lease}
    assert {:error, :binding_revoked} = SessionStorage.snapshot(access, profile)
    assert {:error, :binding_revoked} = SessionStorage.put(access, profile, :session, "peer", "stale")
    assert {:error, :binding_changed} = SessionStorage.activate(store, profile, revision, snapshot, records)
    assert :error = SessionStorage.get(store, profile, :session, "peer")
    assert {:ok, "seeded"} = SessionStorage.get(neighbor, "neighbor", :session, "peer")
    assert :ok = SessionStorage.revoke(store, "neighbor")
  end

  test "an unavailable store fails closed and Mnesia restart loses state without writing files" do
    directory = Path.join(System.tmp_dir!(), "zaq-mnesia-#{Base.encode16(:crypto.strong_rand_bytes(16))}")
    on_exit(fn -> File.rm_rf!(directory) end)

    script = """
    alias Jido.Chat.WhatsApp.Storage.Mnesia, as: Store
    Application.put_env(:mnesia, :schema_location, :ram)
    Application.put_env(:mnesia, :dir, String.to_charlist(#{inspect(directory)}))
    {:ok, _} = Application.ensure_all_started(:mnesia)
    {:ok, owner} = Store.start_link(require_ram_schema: true)
    state = Store.new(scope: {1, 2})
    :ok = Store.put(state, "account", "session", "peer", "state")
    {:ok, token} = Store.watch()
    GenServer.stop(owner)
    false = Store.current?(token)
    {:ok, _owner} = Store.start_link(require_ram_schema: true)
    fresh = Store.new(scope: {1, 2})
    {:ok, "state"} = Store.get(fresh, "account", "session", "peer")
    {:error, :storage_unavailable} = Store.get(state, "account", "session", "peer")
    :stopped = :mnesia.stop()
    {:error, :storage_unavailable} = Store.get(fresh, "account", "session", "peer")
    wait = fn recur, n ->
      case Store.ready() do
        {:ok, new_token} when new_token != fresh.generation -> :ok
        _ when n > 0 -> Process.sleep(10); recur.(recur, n - 1)
        _ -> raise "storage did not recover"
      end
    end
    wait.(wait, 200)
    recovered = Store.new(scope: {1, 2})
    :error = Store.get(recovered, "account", "session", "peer")
    {:error, :storage_unavailable} = Store.get(fresh, "account", "session", "peer")
    false = :mnesia.system_info(:use_dir)
    false = File.exists?(#{inspect(directory)})
    IO.puts("RAM_RESTART_OK")
    """

    {output, status} = fresh_vm(script, [], paths: [Application.app_dir(:jido_chat_whatsapp, "ebin")])

    assert status == 0, output
    assert output =~ "RAM_RESTART_OK"
  end

  defp put(scope, namespace, key, value),
    do: execute(scope, %{op: :put, namespace: namespace, key: key, value: value})

  defp get(scope, namespace, key),
    do: execute(scope, %{op: :get, namespace: namespace, key: key})

  defp seed({host, credential, profile}, records),
    do: SessionStorage.seed(SessionStorage.new(scope: {host, credential}), profile, records)

  defp execute({host, credential, profile}, request) do
    state = SessionStorage.new(scope: {host, credential})

    case request do
      %{op: :get, namespace: ns, key: key} -> SessionStorage.get(state, profile, ns, key)
      %{op: :put, namespace: ns, key: key, value: value} -> SessionStorage.put(state, profile, ns, key, value)
      %{op: :delete, namespace: ns, key: key} -> SessionStorage.delete(state, profile, ns, key)
      %{op: :list_keys, namespace: ns} -> SessionStorage.list_keys(state, profile, ns)
      %{op: :clear} -> SessionStorage.clear(state, profile)
    end
  end
end
