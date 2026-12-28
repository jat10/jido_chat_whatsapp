defmodule Jido.Chat.WhatsApp.ConnectionDefaultsTest do
  use ExUnit.Case, async: true

  alias Jido.Chat.WhatsApp.{Adapter, NamespaceHost}
  alias Jido.Chat.WhatsApp.Transport.{AmarulaClient, NamespaceStorage}

  setup do
    table = :ets.new(:routing, [:public, :set])
    :ets.insert(table, [{:binding, :saved}, {{:authorized, :saved}, true}])
    %{table: table, sink: NamespaceHost.sink(table)}
  end

  test "delivery resolves the same saved profile and route as startup", %{sink: sink} do
    opts = [sink_mfa: sink, storage_namespaces: [creds: :host]]
    assert {:ok, startup} = Adapter.prepare_connection(opts)
    assert_receive {:storage_request, nil, %{op: :bind}}
    assert {:ok, delivery} = Jido.Chat.Adapter.connection_options(Adapter, nil, opts)
    assert_receive {:storage_request, nil, %{op: :bind}}
    assert delivery[:profile] == startup.profile
    assert delivery[:storage_route] == startup.storage_route
    assert %{profile: "explicit"} = Adapter.connection_options(nil, profile: "explicit", sink_mfa: sink)
    assert {:error, :missing_linked_device_profile} = Adapter.connection_options(nil, [])
    assert {:error, :storage_unavailable} = Adapter.connection_options(nil, sink_mfa: {__MODULE__, :failed_request, []})
    refute_received {:storage_request, _, _}
  end

  test "provider preparation requires no storage supervisor" do
    assert {:ok, []} = Adapter.provider_child_specs([])
  end

  test "saved and authenticated connections keep trusted storage and honor ingress history", %{sink: sink} do
    opts = [sink_mfa: sink, storage_namespaces: [creds: :host]]
    expected = Adapter.connection_options(:saved, opts)

    for history <- [false, true], full <- [false, true], handoff <- [[], [connection_options: expected]] do
      ingress = %{
        "profile" => "untrusted",
        "storage_root" => "/untrusted",
        "storage_namespaces" => %{"session" => "host"},
        "storage" => "untrusted",
        "amarula" => %{"mark_online_on_connect" => true},
        "sync_history" => history,
        "sync_full_history" => full
      }

      assert {:ok, listener_opts} =
               Jido.Chat.Adapter.prepare_connection(Adapter, [ingress: ingress] ++ handoff ++ opts)

      prepared = listener_opts[:ingress]
      assert prepared.profile == expected.profile
      assert prepared.storage_route == expected.storage_route
      assert prepared.mode == :linked_device
      assert prepared.sync_history == history
      assert prepared.sync_full_history == full
      refute Map.has_key?(prepared, :storage_root)
      refute Map.has_key?(prepared, :storage)
      listener_opts = Keyword.put(listener_opts, :settings, %{amarula: %{mark_online_on_connect: false}})
      assert {:ok, [spec]} = Adapter.listener_child_specs("bridge", listener_opts)
      {_, _, [worker_opts]} = spec.start
      assert worker_opts[:config] == Map.put(prepared, :mark_online_on_connect, false)
      assert %{adapter: NamespaceStorage} = AmarulaClient.storage_scope(worker_opts[:config])
    end

    for _ <- 1..4, do: assert_receive({:storage_request, nil, %{op: :bind}})
    refute_received {:storage_request, _, _}
    assert {:error, :storage_unavailable} = Adapter.prepare_connection(sink_mfa: {__MODULE__, :failed_request, []})
  end

  @tag :tmp_dir
  test "omitted, empty and explicit file routes use Amarula's native files", %{tmp_dir: root, sink: sink} do
    for route <- [[], [storage_namespaces: []], [storage_namespaces: [creds: :file]]] do
      assert %{profile: profile} = config = Adapter.connection_options(:saved, route ++ [storage_root: root])
      assert %{adapter: Amarula.Storage.File, state: %{root: ^root}} = scope = AmarulaClient.storage_scope(config)
      assert :ok = Amarula.Storage.put(scope, profile, :creds, :self, %{paired: true})
      assert File.regular?(Path.join([root, profile, "creds.term"]))
    end

    refute_received {:storage_request, _, _}
    assert {:error, :invalid_sink_mfa} = Adapter.connection_options(:saved, storage_namespaces: [creds: :host])

    assert {:error, :missing_storage_binding} =
             Adapter.connection_options(nil, profile: "standalone", storage_namespaces: [creds: :host], sink_mfa: sink)
  end

  test "invalid storage policy fails before requesting a saved binding", %{sink: sink} do
    for value <- [nil, %{}, [:creds], [creds: :file, creds: :host], [other: :host], [creds: "host"]] do
      assert {:error, :invalid_storage_namespaces} =
               Adapter.prepare_connection(sink_mfa: sink, storage_namespaces: value)
    end

    assert {:error, :obsolete_volatile_namespaces} = Adapter.prepare_connection(sink_mfa: sink, volatile_namespaces: [])
    assert {:error, :invalid_sink_mfa} = Adapter.prepare_connection(storage_namespaces: [session: :host])

    assert {:error, :invalid_sink_mfa} =
             Adapter.prepare_connection(sink_mfa: {__MODULE__, :missing, []}, storage_namespaces: [session: :host])

    storage = {Amarula.Storage.File, root: "/trusted"}
    assert %{storage: ^storage} = Adapter.connection_options(nil, profile: "custom", storage: storage)

    assert {:error, :conflicting_storage_options} =
             Adapter.connection_options(nil, profile: "custom", storage: storage, storage_namespaces: [])

    assert {:error, :conflicting_storage_options} = Adapter.prepare_connection(sink_mfa: sink, storage: storage)

    prepared = Adapter.connection_options(:saved, sink_mfa: sink)

    assert {:error, :obsolete_volatile_namespaces} =
             Adapter.prepare_connection(connection_options: prepared, volatile_namespaces: [])

    assert {:error, :invalid_storage_namespaces} =
             Adapter.prepare_connection(connection_options: %{profile: "standalone", storage_namespaces: [nil]})

    refute_received {:storage_request, _, _}
  end

  test "prepared storage rejects conflicting runtime overrides before startup", %{sink: sink} do
    prepared = Adapter.connection_options(:saved, [])
    opts = [connection_options: prepared, sink_mfa: sink]
    hosted = [creds: :host, tctoken: :host]

    assert {:error, :conflicting_storage_options} =
             Adapter.prepare_connection([storage_namespaces: hosted] ++ opts)

    assert {:error, :invalid_storage_namespaces} =
             Adapter.prepare_connection([storage_namespaces: [creds: :invalid]] ++ opts)

    assert {:error, :conflicting_storage_options} =
             Adapter.prepare_connection([storage_root: "/different-root"] ++ opts)

    assert {:ok, ingress} = Adapter.prepare_connection([storage_namespaces: [creds: :file]] ++ opts)

    assert {:error, :conflicting_storage_options} =
             Adapter.listener_child_specs("bridge", ingress: ingress, sink_mfa: sink, storage_namespaces: hosted)

    refute_received {:storage_request, _, _}
  end

  test "saved startup and direct listeners honor runtime history options", %{sink: sink} do
    opts = [sink_mfa: sink, sync_history: false, sync_full_history: true]
    assert {:ok, %{sync_history: false, sync_full_history: true}} = Adapter.prepare_connection(opts)

    direct = Keyword.put(opts, :ingress, %{mode: :linked_device})
    assert {:ok, [spec]} = Adapter.listener_child_specs("bridge", direct)
    {_, _, [worker_opts]} = spec.start
    assert %{sync_history: false, sync_full_history: true} = worker_opts[:config]

    assert {:error, :invalid_history_options} =
             Adapter.listener_child_specs("bridge", Keyword.put(direct, :sync_history, "true"))
  end

  test "prepared history options use explicit booleans, trusted fallback and compatible defaults" do
    options = %{profile: "trusted", sync_history: true, sync_full_history: true}
    assert {:ok, inherited} = Adapter.prepare_connection(connection_options: options)
    assert inherited.sync_history
    assert inherited.sync_full_history

    assert {:ok, overridden} =
             Adapter.prepare_connection(
               connection_options: options,
               ingress: %{sync_history: false, sync_full_history: false}
             )

    refute overridden.sync_history
    refute overridden.sync_full_history

    assert {:ok, defaults} = Adapter.prepare_connection(connection_options: %{profile: "trusted"})
    refute defaults.sync_history
    refute defaults.sync_full_history

    for key <- [:sync_history, :sync_full_history], value <- [nil, "false", 0, [], %{}] do
      assert {:error, :invalid_history_options} =
               Adapter.prepare_connection(connection_options: options, ingress: %{key => value})
    end
  end

  def failed_request(_, _), do: {:error, :storage_unavailable}
end
