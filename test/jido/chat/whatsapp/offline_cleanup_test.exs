defmodule Jido.Chat.WhatsApp.OfflineCleanupTest do
  import Jido.Chat.WhatsApp.TestHelpers
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias Amarula.Storage
  alias Jido.Chat.WhatsApp.{Adapter, NamespaceHost}
  alias Jido.Chat.WhatsApp.Transport.AmarulaClient

  defmodule Store do
    def new(opts), do: Keyword.fetch!(opts, :table)
    def get(_, _, _, _), do: raise("cleanup must not read credentials")

    def clear(table, profile) do
      case :ets.lookup(table, :failure) do
        [{_, :throw}] -> throw("private storage details")
        [{_, :error}] -> {:error, "private storage details"}
        _ -> :ets.delete(table, profile) && :ok
      end
    end
  end

  defmodule UnusedCache do
    def new(_), do: raise("cleanup must not initialize unrelated connection caches")
  end

  defmodule NoClear do
    def new(_), do: nil
  end

  defmodule NoCleanup do
    def channel_type, do: :other
  end

  defmodule BlockingTransport do
    def cleanup(_, opts) do
      send(Keyword.fetch!(opts, :observer), {:cleanup_waiting, self()})

      receive do
        :release -> :ok
      end
    end
  end

  defmodule InvalidTransport do
    def cleanup(_, _), do: {:error, "private details"}
  end

  setup do
    table = :ets.new(:offline_cleanup, [:set, :public])
    root = Path.join(System.tmp_dir!(), "offline_cleanup_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf!(root) end)

    :ets.insert(table, [{{:authorized, :selected}, true}, {{:authorized, :other}, true}])
    opts = [storage_root: root, storage_namespaces: [creds: :host], sink_mfa: NamespaceHost.sink(table)]
    %{table: table, root: root, opts: opts}
  end

  test "file root cleanup is profile-scoped and repeatable without a listener", %{root: root} do
    storage = Storage.scope({Storage.File, root: root})
    assert :ok = Storage.put(storage, "selected", :creds, :self, "corrupt identity")
    assert :ok = Storage.put(storage, "other", :session, "peer", "retained")

    config = %{profile: "selected", storage_root: root}
    assert :ok = AmarulaClient.cleanup(config, [])
    assert :ok = AmarulaClient.cleanup(config, [])
    refute File.exists?(Path.join(root, "selected"))
    assert {:ok, "retained"} = Storage.get(storage, "other", :session, "peer")
  end

  test "adapter extension clears standalone file configuration without managed storage", %{root: root} do
    storage = Storage.scope({Storage.File, root: root})
    assert :ok = Storage.put(storage, "selected", :creds, :self, "credentials")
    assert :ok = Adapter.cleanup_connection(nil, profile: "selected", storage_root: root)
    assert :error = Storage.get(storage, "selected", :creds, :self)
  end

  test "offline cleanup requires an explicit target and never requests a binding", %{opts: opts} do
    assert {:error, :missing_linked_device_profile} = Adapter.cleanup_connection(nil, nil, opts)
    assert {:ok, :offline_cleanup} = Adapter.cleanup_connection(nil, :selected, opts)
    assert_receive {:storage_request, :selected, %{op: :clear}}
    refute_received {:storage_request, nil, %{op: :bind}}
  end

  test "adapter extension clears only its exact binding without provisioning or reading", %{opts: opts} do
    {selected, selected_scope} = seed(:selected, opts)
    {other, other_scope} = seed(:other, opts)

    config = Adapter.connection_options(:selected, opts)
    assert {:error, :invalid_profile} = AmarulaClient.cleanup(%{config | profile: other}, [])

    assert :ok = Adapter.cleanup_connection(:selected, Keyword.put(opts, :profile, "untrusted"))
    assert :ok = Adapter.cleanup_connection(:selected, opts)
    assert_receive {:storage_request, :selected, %{op: :clear}}
    assert_receive {:storage_request, :selected, %{op: :clear}}
    refute_received {:storage_request, nil, %{op: :bind}}
    refute_received {:storage_request, _, %{op: :get}}

    assert :error = Storage.read(selected_scope, selected, :creds, :self)
    assert :error = Storage.read(selected_scope, selected, :session, "peer")
    assert {:ok, %{paired: :other}} = Storage.read(other_scope, other, :creds, :self)
    assert {:ok, :other} = Storage.read(other_scope, other, :session, "peer")
  end

  test "adapter extension preserves custom and prebuilt standalone storage", %{table: table} do
    for storage <- [{Store, table: table}, %Storage.Scope{adapter: Store, state: table}] do
      :ets.insert(table, {"selected", "durable"})
      assert :ok = Adapter.cleanup_connection(nil, profile: "selected", storage: storage)
      assert :ets.lookup(table, "selected") == []
    end
  end

  test "a denied host callback preserves the binding's file records", %{table: table, opts: opts} do
    {profile, scope} = seed(:selected, opts)
    :ets.delete(table, {:authorized, :selected})
    assert {:error, :denied} = Adapter.cleanup_connection(:selected, opts)
    assert {:ok, :selected} = Storage.read(scope, profile, :session, "peer")
  end

  test "adapter extension rejects missing configuration and unsupported transports" do
    assert {:error, _} = Adapter.cleanup_connection(nil, [])
    assert {:error, :invalid_sink_mfa} = Adapter.cleanup_connection(:binding, storage_namespaces: [creds: :host])
    assert {:error, _} = Adapter.cleanup_connection(nil, [:invalid])
    assert {:error, :unsupported} = Adapter.cleanup_connection(nil, profile: "selected", transport: NoCleanup)
    assert {:error, :cleanup_failed} = Adapter.cleanup_connection(nil, profile: "selected", transport: InvalidTransport)
    assert {:error, :cleanup_failed} = AmarulaClient.cleanup(%{profile: "selected", storage_root: :invalid}, [])
  end

  test "adapter extension bounds offline cleanup and does not acknowledge an uncertain timeout" do
    observer = self()

    task =
      Task.async(fn ->
        Adapter.cleanup_connection(nil,
          profile: "selected",
          transport: BlockingTransport,
          observer: observer,
          cleanup_timeout_ms: 100
        )
      end)

    assert_receive {:cleanup_waiting, cleanup}
    monitor = Process.monitor(cleanup)
    assert {:error, :cleanup_timeout} = Task.await(task)
    assert_receive {:DOWN, ^monitor, :process, ^cleanup, :killed}
  end

  test "custom storage takes precedence over file root and never reads credentials", ctx do
    file = Storage.scope({Storage.File, root: ctx.root})
    assert :ok = Storage.put(file, "selected", :creds, :self, "preserved")
    :ets.insert(ctx.table, [{"selected", "clear"}, {"other", "retain"}])

    config = %{
      profile: "selected",
      storage_root: ctx.root,
      storage: {Store, table: ctx.table},
      retry_cache: {UnusedCache, []},
      message_secret_store: {UnusedCache, []}
    }

    assert :ok = AmarulaClient.cleanup(config, [])
    assert :ets.lookup(ctx.table, "selected") == []
    assert :ets.lookup(ctx.table, "other") == [{"other", "retain"}]
    assert {:ok, "preserved"} = Storage.get(file, "selected", :creds, :self)
  end

  test "prebuilt scopes keep their initialized backend state", %{table: table} do
    :ets.insert(table, {"selected", "clear"})
    scope = %Storage.Scope{adapter: Store, state: table}
    assert :ok = AmarulaClient.cleanup(%{profile: "selected", storage: scope}, [])
    assert :ets.lookup(table, "selected") == []
  end

  test "storage failures are reported without exposing backend details", %{table: table} do
    config = %{profile: "selected", storage: {Store, table: table}}

    for failure <- [:error, :throw] do
      :ets.insert(table, [{:failure, failure}, {"selected", "retained"}])
      assert {:error, reason} = AmarulaClient.cleanup(config, [])
      assert is_atom(reason)
      assert :ets.lookup(table, "selected") == [{"selected", "retained"}]
    end

    :ets.delete(table, :failure)
    assert :ok = AmarulaClient.cleanup(config, [])
  end

  test "a backend without clear cannot acknowledge cleanup" do
    assert {:error, _} = AmarulaClient.cleanup(%{profile: "selected", storage: {NoClear, []}}, [])
  end

  property "cleanup isolates arbitrary profiles and remains idempotent", %{table: table} do
    check all(
            profiles <- uniq_list_of(string(:alphanumeric, min_length: 1, max_length: 16), min_length: 2, max_length: 4),
            max_runs: 30
          ) do
      :ets.delete_all_objects(table)
      Enum.each(profiles, &:ets.insert(table, {&1, "saved"}))
      [selected | others] = profiles
      config = %{profile: selected, storage: {Store, table: table}}
      assert :ok = AmarulaClient.cleanup(config, [])
      assert :ok = AmarulaClient.cleanup(config, [])
      assert :ets.lookup(table, selected) == []
      for other <- others, do: assert(:ets.lookup(table, other) == [{other, "saved"}])
    end
  end

  test "invalid profiles cannot clear a directory or invoke a backend", %{table: table} do
    :ets.insert(table, {"selected", "retained"})

    for profile <- [nil, "", ".", "..", "../selected", "a/b", <<0>>] do
      assert {:error, _} = AmarulaClient.cleanup(%{profile: profile, storage: {Store, table: table}}, [])
    end

    assert :ets.lookup(table, "selected") == [{"selected", "retained"}]
  end

  test "partial cleanup reports file failure after host clear and can be retried", %{root: root, opts: opts} do
    {profile, scope} = seed(:selected, opts)
    moved_root = root <> "_moved"
    File.rename!(root, moved_root)
    File.ln_s!(root, root)

    try do
      assert {:error, :eloop} = Adapter.cleanup_connection(:selected, opts)
      assert :error = Storage.read(scope, profile, :creds, :self)
      assert File.dir?(Path.join(moved_root, profile))
    after
      File.rm!(root)
      File.rename!(moved_root, root)
    end

    assert :ok = Adapter.cleanup_connection(:selected, opts)
    refute File.exists?(Path.join(root, profile))
  end

  test "an uncertain host cleanup timeout preserves files and invokes the host once", %{table: table, opts: opts} do
    {profile, scope} = seed(:selected, opts)
    observer = self()

    :ets.insert(
      table,
      {{:result, :selected, :clear},
       fn ->
         send(observer, {:host_clear_waiting, self()})
         Process.sleep(:infinity)
       end}
    )

    task = Task.async(fn -> Adapter.cleanup_connection(:selected, Keyword.put(opts, :cleanup_timeout_ms, 100)) end)
    assert_receive {:host_clear_waiting, host}
    monitor = Process.monitor(host)
    assert {:error, :cleanup_timeout} = Task.await(task)
    assert_receive {:DOWN, ^monitor, :process, ^host, :killed}
    assert {:ok, :selected} = Storage.read(scope, profile, :session, "peer")
    assert_receive {:storage_request, :selected, %{op: :clear}}
    refute_received {:storage_request, :selected, %{op: :clear}}
  end

  test "direct transport keeps upstream storage defaults in a fresh VM", %{root: root} do
    script = ~S"""
    [root] = System.argv()
    System.put_env("AMARULA_DATA_DIR", root)
    Application.put_env(:amarula, :default_storage_adapter, Amarula.Storage.File)
    config = %{profile: "selected"}
    storage = Amarula.new(config).storage
    :ok = Amarula.Storage.put(storage, "selected", :creds, :self, "data")
    :ok = Jido.Chat.WhatsApp.Transport.AmarulaClient.cleanup(config, [])
    false = Enum.any?(Application.started_applications(), fn {app, _, _} -> app == :mnesia end)
    false = File.exists?(Path.join(root, "selected"))

    defmodule ConfiguredDefault do
      defdelegate new(opts), to: Amarula.Storage.File
      def clear(state, profile) do
        send(self(), :configured_default_clear)
        Amarula.Storage.File.clear(state, profile)
      end
    end

    Application.put_env(:amarula, :default_storage_adapter, ConfiguredDefault)
    :ok = Jido.Chat.WhatsApp.Transport.AmarulaClient.cleanup(%{profile: "absent"}, [])
    receive do
      :configured_default_clear -> :ok
    after
      0 -> raise "configured storage default ignored"
    end
    IO.puts("default_cleanup=ok")
    """

    assert {output, 0} = fresh_vm(script, [root])

    assert output =~ "default_cleanup=ok"
  end

  defp seed(binding, opts) do
    config = Adapter.connection_options(binding, opts)
    scope = AmarulaClient.storage_scope(config)
    assert :ok = Storage.put(scope, config.profile, :creds, :self, %{paired: binding})
    assert :ok = Storage.put(scope, config.profile, :session, "peer", binding)
    {config.profile, scope}
  end
end
