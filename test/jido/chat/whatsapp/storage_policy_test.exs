defmodule Jido.Chat.WhatsApp.StoragePolicyTest do
  use ExUnit.Case, async: false

  alias Jido.Chat.Storage.Request
  alias Jido.Chat.WhatsApp.Adapter
  alias Jido.Chat.WhatsApp.Storage.{Mnesia, Policy, Split}

  test "reviewed namespace allocation covers the pinned Amarula storage contract" do
    assert Policy.allocation() == %{
             ram: ["session", "sender_key", "device_list", "lid_mapping"],
             durable: ["creds", "tctoken", "app_state_sync_key", "app_state_version"]
           }

    {:ok, types} = Code.Typespec.fetch_types(Amarula.Storage)

    {:type, {:namespace, {:type, _, :union, namespaces}, []}} =
      Enum.find(types, fn {_, {name, _, _}} -> name == :namespace end)

    declared = Enum.map(namespaces, fn {:atom, _, name} -> to_string(name) end)
    allocation = Policy.allocation()
    assert Enum.sort(allocation.ram ++ allocation.durable) == Enum.sort(declared)
  end

  test "saved startup checks authorization without deleting durable records, even on failure" do
    start_supervised!(Mnesia)
    binding = :saved
    sink = {__MODULE__, :request, [self(), binding, {:ok, []}]}
    assert {:ok, _} = Adapter.prepare_connection(sink_mfa: sink)
    assert_receive {:request, nil, %{op: :bind}}
    assert_receive {:request, ^binding, %{op: :list_keys, namespace: "__binding_check__"}}
    refute_received {:request, _, _}

    denied = {__MODULE__, :request, [self(), binding, {:error, :denied}]}
    assert {:error, :denied} = Adapter.prepare_connection(sink_mfa: denied)
    assert_receive {:request, nil, %{op: :bind}}
    assert_receive {:request, ^binding, %{op: :list_keys, namespace: "__binding_check__"}}
    refute_received {:request, _, _}
  end

  test "snapshot, seed and restored connection share allocation; override stays isolated" do
    start_supervised!(Mnesia)
    allocation = Policy.allocation()
    namespaces = allocation.ram ++ allocation.durable ++ ["future_namespace"]
    snapshot = Map.new(namespaces, &{{&1, :key}, &1})

    assert Map.keys(Split.durable_records(snapshot)) |> Enum.sort() ==
             Enum.sort(Enum.map(allocation.durable ++ ["future_namespace"], &{&1, :key}))

    saved_opts = [sink_mfa: {__MODULE__, :request, [self(), :default, {:ok, []}]}]

    experimental_opts = [
      sink_mfa: {__MODULE__, :request, [self(), :experimental, {:ok, []}]},
      volatile_namespaces: allocation.ram ++ ["tctoken"]
    ]

    for {binding, opts, ram} <- [
          {:default, saved_opts, allocation.ram},
          {:experimental, experimental_opts, allocation.ram ++ ["tctoken"]}
        ] do
      assert {:ok, %{profile: profile, storage: {Split, storage_opts}}} =
               Adapter.prepare_connection(opts)

      state = Split.new(storage_opts)
      assert :ok = Split.seed(state, snapshot)
      restored = Split.new(storage_opts)

      for namespace <- ram do
        assert {:ok, ^namespace} = Split.get(restored, profile, namespace, :key)
      end

      for namespace <- namespaces -- ram do
        assert :error = Split.get(restored, profile, namespace, :key)
        assert_receive {:request, ^binding, %{op: :get, namespace: ^namespace}}
      end

      assert :ok = Split.clear(restored, profile)
      for namespace <- ram, do: assert(:error == Split.get(restored, profile, namespace, :key))
    end

    assert Policy.ram_namespaces() == allocation.ram
  end

  test "unsupported managed storage mode fails before provisioning or cleanup" do
    sink = {__MODULE__, :request, [self(), :default, {:ok, []}]}

    assert {:error, :unsupported_storage_mode} =
             Adapter.connection_options(:default, sink_mfa: sink, storage_mode: :database)

    assert {:error, :unsupported_storage_mode} =
             Adapter.prepare_connection(sink_mfa: sink, storage_mode: :database)

    assert {:error, :unsupported_storage_mode} =
             Adapter.cleanup_connection(:default, sink_mfa: sink, storage_mode: :database)

    refute_received {:request, _, _}
  end

  test "authenticated handoff rejects invalid effective storage policy before authorization" do
    start_supervised!(Mnesia)
    sink = {__MODULE__, :request, [self(), :saved, {:ok, []}]}
    %{storage: {Split, storage_opts}} = handoff = Adapter.connection_options(:saved, sink_mfa: sink)

    assert {:error, :unsupported_storage_mode} =
             Adapter.connection_options(:saved, sink_mfa: sink, volatile_namespaces: ["future_namespace"])

    for invalid <- [
          Keyword.put(storage_opts, :volatile_namespaces, ["future_namespace"]),
          Keyword.put(storage_opts, :volatile_namespaces, nil),
          Keyword.put(storage_opts, :storage_mode, :database),
          Map.new(storage_opts),
          [:invalid]
        ] do
      assert {:error, :unsupported_storage_mode} =
               Adapter.prepare_connection(connection_options: %{handoff | storage: {Split, invalid}})

      refute_received {:request, _, _}
    end
  end

  test "authenticated handoff preserves a valid trusted RAM override and rejects an unsupported outer mode" do
    start_supervised!(Mnesia)
    sink = {__MODULE__, :request, [self(), :saved, {:ok, []}]}
    namespaces = Policy.ram_namespaces() ++ ["tctoken"]

    %{profile: profile, storage: {Split, storage_opts}} =
      handoff = Adapter.connection_options(:saved, sink_mfa: sink, volatile_namespaces: namespaces)

    assert {:error, :unsupported_storage_mode} =
             Adapter.prepare_connection(connection_options: handoff, storage_mode: :database)

    refute_received {:request, _, _}

    assert {:ok, %{profile: ^profile, storage: {Split, ^storage_opts}}} =
             Adapter.prepare_connection(connection_options: handoff, storage_mode: :ram)

    assert_receive {:request, :saved, %{op: :list_keys, namespace: "__binding_check__"}}
    refute_received {:request, _, _}

    state = Split.new(storage_opts)
    assert :ok = Split.put(state, profile, :tctoken, "peer", "token")
    assert_receive {:request, :saved, %{op: :list_keys, namespace: "__binding_check__"}}
    refute_received {:request, _, _}
    assert {:ok, "token"} = Split.get(state, profile, :tctoken, "peer")
    assert_receive {:request, :saved, %{op: :list_keys, namespace: "__binding_check__"}}
    refute_received {:request, _, _}
    assert Policy.ram_namespaces() == Policy.allocation().ram
  end

  def request(observer, binding, result, %Request{binding: current, request: request}, _) do
    send(observer, {:request, current, request})

    case request do
      %{op: :bind} -> {:ok, binding}
      %{op: :list_keys, namespace: "__binding_check__"} -> result
      %{op: :get} -> :error
      %{op: :clear} -> :ok
      _ -> {:error, :unexpected_operation}
    end
  end
end
