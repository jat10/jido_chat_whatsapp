defmodule Jido.Chat.WhatsApp.NamespaceStorageTest do
  use Jido.Chat.WhatsApp.RuntimeCase, async: false

  alias Amarula.Storage
  alias Jido.Chat.WhatsApp.{Adapter, ConnectionWorker, NamespaceHost}
  alias Jido.Chat.WhatsApp.Storage.{Options, Request}
  alias Jido.Chat.WhatsApp.Transport.AmarulaClient

  @moduletag :tmp_dir

  setup %{tmp_dir: root} do
    table = :ets.new(:host_records, [:public, :set])

    :ets.insert(table, [
      {:binding, :selected},
      {{:authorized, :selected}, true},
      {{:authorized, :other}, true}
    ])

    opts = [storage_root: root, sink_mfa: NamespaceHost.sink(table), storage_namespaces: [creds: :host, tctoken: :host]]
    %{root: root, table: table, opts: opts}
  end

  test "mixed policy routes all storage operations and lists only its own profile", c do
    global_default = Storage.default_adapter()
    {profile, scope} = storage(:selected, c.opts)
    {other, files} = storage(:other, Keyword.put(c.opts, :storage_namespaces, creds: :file))
    key = <<0, 255, 11>>
    term = %{bytes: <<255, 0>>, nested: {[:existing], 42}}

    assert {:ok, []} = Storage.list_profiles(scope)
    assert :ok = Storage.put(scope, profile, :creds, :self, term)
    assert :ok = Storage.put(scope, profile, :tctoken, key, term)
    assert :ok = Storage.put(scope, profile, :session, key, term)
    assert :ok = Storage.put(files, other, :creds, :self, %{paired: :other})
    assert {:ok, [^profile]} = Storage.list_profiles(scope)
    assert {:ok, [^other]} = Storage.list_profiles(files)
    assert Storage.default_adapter() == global_default

    for namespace <- [:session, :tctoken] do
      assert {:ok, ^term} = Storage.read(scope, profile, namespace, key)
      assert {:ok, [^key]} = Storage.list_keys(scope, profile, namespace)
      assert :ok = Storage.delete(scope, profile, namespace, key)
      assert :ok = Storage.delete(scope, profile, namespace, key)
      assert :error = Storage.read(scope, profile, namespace, key)
      assert {:ok, []} = Storage.list_keys(scope, profile, namespace)
    end

    assert {:ok, [:self]} = Storage.list_keys(scope, profile, :creds)
    assert {:error, :invalid_profile} = Storage.put(scope, other, :creds, :self, term)
    assert {:error, :invalid_profile} = Storage.clear(scope, other)

    assert_receive {:storage_request, :selected, %{op: :put, namespace: "tctoken", key: encoded, value: value}}
    assert {:ok, ^key} = Request.decode(encoded)
    assert {:ok, ^term} = Request.decode(value)
    refute_received {:storage_request, _, %{namespace: "session"}}
    refute_received {:storage_request, _, %{namespace: "__binding_check__"}}
    refute File.exists?(Path.join([c.root, profile, "creds.term"]))
    assert Path.wildcard(Path.join([c.root, profile, "tctoken-*"])) == []

    assert :ok = Storage.clear(scope, profile)
    assert :ok = Storage.clear(scope, profile)
    assert {:ok, []} = Storage.list_profiles(scope)
    assert {:ok, %{paired: :other}} = Storage.read(files, other, :creds, :self)
    assert {:ok, [^other]} = Storage.list_profiles(files)
  end

  test "router distinguishes missing, corrupt and failed host reads", c do
    {profile, scope} = storage(:selected, c.opts)
    assert :error = Storage.read(scope, profile, :creds, :self)
    :ets.insert(c.table, {{:result, :selected, :get}, {:ok, "invalid encoded value"}})
    assert {:error, :invalid_state} = Storage.read(scope, profile, :creds, :self)
    :ets.insert(c.table, {{:result, :selected, :get}, :crash})
    assert {:error, :storage_unavailable} = Storage.read(scope, profile, :creds, :self)
    :ets.insert(c.table, {{:result, :selected, :put}, {:error, :denied}})
    assert {:error, :denied} = Storage.put(scope, profile, :creds, :self, %{})
    assert_receive {:storage_request, :selected, %{op: :put}}
    refute_received {:storage_request, :selected, %{op: :put}}
    refute File.exists?(Path.join(c.root, profile))
  end

  test "file, mixed and all-host routes survive worker restart and cleanup", c do
    all_host = Enum.map(Options.namespaces(), &{&1, :host})
    hosted = Keyword.put(c.opts, :storage_namespaces, all_host)

    configurations = [
      default: Keyword.delete(c.opts, :storage_namespaces),
      explicit: Keyword.put(c.opts, :storage_namespaces, creds: :file),
      selected: c.opts,
      other: hosted
    ]

    for {binding, opts} <- configurations do
      {profile, scope} = storage(binding, opts)
      creds = Amarula.Protocol.Auth.AuthUtils.init_auth_creds() |> Map.put(:me, %{id: "123@s.whatsapp.net"})
      assert :ok = Storage.put(scope, profile, :creds, :self, creds)
      assert :ok = Storage.put(scope, profile, :session, "peer", binding)
    end

    for {binding, opts} <- configurations do
      :ets.insert(c.table, {:binding, binding})
      assert {:ok, config} = Adapter.prepare_connection(opts)
      worker_opts = [bridge_id: Atom.to_string(binding), sink_mfa: opts[:sink_mfa], config: offline(config)]
      start_supervised!({ConnectionWorker, worker_opts})
      assert {:ok, ["123@s.whatsapp.net"]} = AmarulaClient.account_jids(Amarula.via(config.profile))
      stop_supervised!(ConnectionWorker)
      worker = start_supervised!({ConnectionWorker, worker_opts})
      scope = Amarula.Connection.get_conn(Amarula.via(config.profile)).storage
      if binding in [:default, :explicit], do: assert(scope.adapter == Amarula.Storage.File)
      assert {:ok, ^binding} = Storage.read(scope, config.profile, :session, "peer")
      assert {:ok, ["123@s.whatsapp.net"]} = AmarulaClient.account_jids(Amarula.via(config.profile))

      if binding == :selected do
        assert File.dir?(Path.join(c.root, config.profile))
        :ets.insert(c.table, {{:result, :selected, :clear}, {:error, :storage_timeout}})
        assert {:error, :storage_timeout} = Adapter.logout(worker)
        assert {:ok, :selected} = Storage.read(scope, config.profile, :session, "peer")
        :ets.delete(c.table, {:result, :selected, :clear})
        assert :ok = Adapter.logout(worker)
        assert :ok = Adapter.logout(worker)
        assert {:error, :logged_out} = ConnectionWorker.reconnect(worker)
        assert %{status: :logged_out} = ConnectionWorker.status(worker)
      end

      if binding == :other do
        refute File.exists?(Path.join(c.root, config.profile))
        assert {:ok, [profile]} = Storage.list_profiles(scope)
        assert profile == config.profile
      end

      stop_supervised!(ConnectionWorker)
    end

    for {binding, opts} <- configurations do
      assert :ok = Adapter.cleanup_connection(binding, opts)
      {profile, scope} = storage(binding, opts)
      assert :error = Storage.read(scope, profile, :session, "peer")
      refute File.exists?(Path.join(c.root, profile))
    end
  end

  test "changing a route neither migrates nor deletes the records left at either destination", c do
    {profile, mixed} = storage(:selected, c.opts)
    assert :ok = Storage.put(mixed, profile, :creds, :self, %{owner: :host})
    assert :ok = Storage.put(mixed, profile, :session, "peer", "file session")
    to_host = Keyword.put(c.opts, :storage_namespaces, session: :host)
    assert {:ok, changed} = Adapter.prepare_connection(to_host)
    scope = AmarulaClient.storage_scope(changed)

    assert :error = Storage.read(scope, profile, :creds, :self)
    assert :error = Storage.read(scope, profile, :session, "peer")
    assert {:ok, %{owner: :host}} = Storage.read(mixed, profile, :creds, :self)
    assert {:ok, "file session"} = Storage.read(mixed, profile, :session, "peer")
    refute_received {:storage_request, _, %{op: :delete_namespace}}
  end

  defp storage(binding, opts) do
    config = Adapter.connection_options(binding, opts)
    {config.profile, AmarulaClient.storage_scope(config)}
  end

  defp offline(config), do: Map.merge(config, %{offline: true, connection_state: :connected})
end
