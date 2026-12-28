defmodule Jido.Chat.WhatsApp.CredsOnlyRecoveryTest do
  use Jido.Chat.WhatsApp.RuntimeCase, async: false

  import Jido.Chat.WhatsApp.TestHelpers, only: [eventually: 1, fresh_vm: 2]

  alias Amarula.{Connection, Storage}
  alias Amarula.Protocol.Auth.AuthUtils
  alias Jido.Chat.WhatsApp.{Adapter, ConnectionWorker, CredentialHost}
  alias Jido.Chat.WhatsApp.Storage.Request
  alias Jido.Chat.WhatsApp.Transport.AmarulaClient

  @moduletag :tmp_dir
  @local_namespaces [
    :session,
    :sender_key,
    :lid_mapping,
    :device_list,
    :app_state_sync_key,
    :app_state_version,
    :tctoken
  ]
  @jid "15550001@s.whatsapp.net"
  @offline %{offline: true, connection_state: :connected}

  defmodule OfflinePairing do
    # Model a paired device with Amarula's credential update and storage callbacks.
    # The saved listener runs the real transport and reads those credentials from the host.
    def connect(config, opts) do
      {:ok, conn} = AmarulaClient.connect(Map.merge(config, %{offline: true, connection_state: :connected}), opts)
      send(opts[:observer], {:provisional_connection, conn})
      {:ok, conn}
    end

    defdelegate stop(conn, opts), to: AmarulaClient
    defdelegate logout(conn, opts), to: AmarulaClient
    defdelegate account_identity(conn), to: AmarulaClient
    defdelegate health(conn), to: AmarulaClient
  end

  setup %{tmp_dir: directory} do
    table = :ets.new(:credential_host, [:public, :set])
    :ets.insert(table, [{:binding, :selected}, {{:authorized, :selected}, true}, {{:authorized, :sibling}, true}])
    root = Path.join(directory, "local")
    File.mkdir!(root)
    %{table: table, root: root, opts: CredentialHost.options(table, root)}
  end

  test "credentials-only pairing stores seven local namespaces and reconnects with the intact root", c do
    config = pair(c)
    worker = start_listener("selected", config, c.opts)
    conn = Amarula.whereis(config.profile)
    files = Storage.File.new(root: c.root)

    for namespace <- @local_namespaces do
      original = {:paired, namespace}
      updated = {:updated, namespace}
      assert {:ok, ^original} = Storage.File.get(files, config.profile, namespace, "old-record")
      assert :ok = Storage.put(Connection.get_conn(conn).storage, config.profile, namespace, "old-record", updated)
      assert {:ok, ^updated} = Storage.File.get(files, config.profile, namespace, "old-record")
    end

    assert :ok = update_name(conn, "Updated on host")
    assert_receive {:host_request, :selected, %{op: :put, namespace: "creds"}}
    assert host_me(c.table, :selected) == %{id: @jid, name: "Updated on host"}
    assert host_namespaces(c.table, :selected) == ["creds"]
    refute File.exists?(Path.join([c.root, config.profile, "creds.term"]))

    assert :ok = Amarula.disconnect(conn)
    assert GenServer.call(conn, :get_connection_state) == :disconnected
    refute_received {:host_request, :selected, %{op: :clear}}
    assert :ok = ConnectionWorker.reconnect(worker)

    restarted = Amarula.whereis(config.profile)
    assert is_pid(restarted) and restarted != conn
    assert {:ok, %{account_jids: [@jid], display_name: "Updated on host"}} = AmarulaClient.account_identity(restarted)

    for namespace <- @local_namespaces do
      updated = {:updated, namespace}

      assert {:ok, ^updated} =
               Storage.read(Connection.get_conn(restarted).storage, config.profile, namespace, "old-record")
    end

    receive do
      {:host_request, _, %{namespace: namespace}} when namespace != "creds" ->
        flunk("routed local namespace #{namespace} to the host")
    after
      0 -> :ok
    end
  end

  test "a fresh BEAM restores the identity from the host and rebuilds local storage after container replacement", c do
    config = pair(c)
    sibling_config = Adapter.connection_options(:sibling, c.opts)
    sibling_jid = "15550002@s.whatsapp.net"
    sibling_creds = AuthUtils.init_auth_creds() |> Map.put(:me, %{id: sibling_jid, name: "Sibling"})
    sibling_store = AmarulaClient.storage_scope(sibling_config)
    assert :ok = Storage.put(sibling_store, sibling_config.profile, :creds, :self, sibling_creds)

    # Keep the simulated host store, then recreate the same local path empty as
    # it would be in a replacement container.
    checkpoint = Path.join(c.tmp_dir, "host-records.ets")
    assert :ok = :ets.tab2file(c.table, String.to_charlist(checkpoint))
    assert File.dir?(Path.join(c.root, config.profile))
    File.rm_rf!(c.root)
    File.mkdir!(c.root)
    assert File.ls!(c.root) == []

    script = ~S"""
    import ExUnit.Assertions
    alias Amarula.{Connection, Storage}
    alias Amarula.Protocol.Binary.Node
    alias Amarula.Protocol.Proto.Message
    alias Amarula.Protocol.Signal.TcTokenStore
    alias Jido.Chat.WhatsApp.{Adapter, ConnectionWorker, CredentialHost}
    alias Jido.Chat.WhatsApp.Transport.AmarulaClient

    [checkpoint, root, fixtures, expected_profile, selected_jid, sibling_jid] = System.argv()
    Code.require_file(Path.join(fixtures, "namespace_host.exs"))
    Code.require_file(Path.join(fixtures, "namespace_host_credentials.exs"))
    {:ok, _} = Application.ensure_all_started(:jido_chat_whatsapp)
    {:ok, table} = :ets.file2tab(String.to_charlist(checkpoint))
    opts = CredentialHost.options(table, root)
    {:ok, prepared} = Adapter.prepare_connection(opts)
    assert prepared.profile == expected_profile
    sibling = Adapter.connection_options(:sibling, opts)

    start_listener = fn name, config ->
      {:ok, [spec]} = Adapter.listener_child_specs(name,
        ingress: Map.put(config, :mode, :linked_device), sink_mfa: opts[:sink_mfa],
        settings: %{amarula: %{offline: true, connection_state: :connected}})
      {module, function, args} = spec.start
      {:ok, worker} = apply(module, function, args)
      worker
    end

    selected = start_listener.("selected", prepared)
    other = start_listener.("sibling", sibling)
    selected_conn = Amarula.whereis(prepared.profile)
    sibling_conn = Amarula.whereis(sibling.profile)
    assert {:ok, %{account_jids: [^selected_jid], display_name: "Paired offline"}} =
      AmarulaClient.account_identity(selected_conn)
    assert {:ok, %{account_jids: [^sibling_jid]}} = AmarulaClient.account_identity(sibling_conn)

    selected_store = Connection.get_conn(selected_conn)
    sibling_store = Connection.get_conn(sibling_conn)
    for store <- [selected_store, sibling_store] do
      refute Map.has_key?(store.config, :auth)
      for namespace <- [:session, :sender_key, :lid_mapping, :device_list, :app_state_sync_key, :app_state_version, :tctoken] do
        assert :error = Storage.read(store.storage, store.profile, namespace, "old-record")
        assert {:ok, []} = Storage.list_keys(store.storage, store.profile, namespace)
      end
    end
    assert File.ls!(root) == []

    creds = put_in(Connection.get_auth_creds(selected_conn), [:me, :name], "Updated after replacement")
    assert :ok = Connection.update_auth_creds(selected_conn, creds)
    assert_receive {:host_request, :selected, %{op: :put, namespace: "creds"}}, 2_000
    assert {:ok, %{me: %{id: ^selected_jid, name: "Updated after replacement"}}} =
      Storage.read(selected_store.storage, prepared.profile, :creds, :self)
    assert File.ls!(root) == []

    # Amarula's offline receive path accepts a synthetic plaintext stanza and
    # stores the attached token. The reply uses the sandbox send path.
    peer = "15550003@s.whatsapp.net"
    timestamp = System.os_time(:second)
    bytes = Message.encode(%Message{conversation: "after restart"})
    enc = Node.create("enc", %{"type" => "plaintext"}, bytes)
    token = Node.create("tctoken", %{"t" => Integer.to_string(timestamp)}, <<1, 2, 3>>)
    stanza = Node.create("message", %{"from" => peer, "id" => "after-restart", "type" => "text"}, [enc, token])
    send(selected_conn, {:inject_node, stanza})
    assert_receive {:chat, "selected", %{id: "after-restart", text: "after restart", channel_jid: ^peer}}, 2_000
    refute_received {:chat, "sibling", %{id: "after-restart"}}

    assert TcTokenStore.valid_entry(selected_store, peer) == {<<1, 2, 3>>, timestamp}
    assert TcTokenStore.valid_entry(sibling_store, peer) == nil
    files = Storage.File.new(root: root)
    assert {:ok, %{token: <<1, 2, 3>>, timestamp: ^timestamp}} =
      Storage.File.get(files, prepared.profile, :tctoken, peer)
    assert :ok = Storage.put(selected_store.storage, prepared.profile, :session, "new-record", :new)
    assert {:ok, :new} = Storage.File.get(files, prepared.profile, :session, "new-record")
    assert :ok = Storage.put(sibling_store.storage, sibling.profile, :session, "new-record", :sibling)
    assert {:ok, %{status: :sent, external_room_id: ^peer, external_message_id: id}} =
      Adapter.send_message(peer, "sandbox reply", profile: prepared.profile)
    assert is_binary(id) and id != ""
    receive do
      {:host_request, _, %{namespace: namespace}} when namespace != "creds" ->
        flunk("routed local namespace #{namespace} to the host")
    after
      0 -> :ok
    end
    refute File.exists?(Path.join([root, prepared.profile, "creds.term"]))
    assert :ets.match(table, {{:record, :selected, :"$1", :_}, :_}) == [["creds"]]

    assert :ok = Adapter.logout(selected)
    assert %{status: :logged_out} = ConnectionWorker.status(selected)
    assert {:error, :logged_out} = ConnectionWorker.reconnect(selected)
    assert_receive {:host_request, :selected, %{op: :clear}}, 2_000
    refute_received {:host_request, :sibling, %{op: :clear}}
    assert :ets.match(table, {{:record, :selected, :_, :_}, :_}) == []
    refute File.exists?(Path.join(root, prepared.profile))
    assert :ets.match(table, {{:record, :sibling, :"$1", :_}, :_}) == [["creds"]]
    assert {:ok, :sibling} = Storage.read(sibling_store.storage, sibling.profile, :session, "new-record")
    assert {:ok, [^sibling_jid]} = AmarulaClient.account_jids(sibling_conn)
    GenServer.stop(other)
    IO.puts("credential recovery, sandbox receive/send, and isolated logout verified")
    """

    fixtures = Path.expand("../../../support/fixtures", __DIR__)
    {output, status} = fresh_vm(script, [checkpoint, c.root, fixtures, config.profile, @jid, sibling_jid])
    assert status == 0, output
    assert output =~ "credential recovery, sandbox receive/send, and isolated logout verified"
  end

  @tag capture_log: true
  test "host failure and revocation prevent startup even when a local credential file exists", c do
    config = pair(c)
    files = Storage.File.new(root: c.root)
    decoy = AuthUtils.init_auth_creds() |> Map.put(:me, %{id: "15559999@s.whatsapp.net", name: "Wrong device"})
    assert :ok = Storage.File.put(files, config.profile, :creds, :self, decoy)
    live_config = Map.merge(config, @offline)

    :ets.insert(c.table, {{:result, :selected, :get}, :crash})
    assert {:error, :connection_failed} = AmarulaClient.connect(live_config, [])
    assert Amarula.whereis(config.profile) == nil

    :ets.delete(c.table, {:result, :selected, :get})
    :ets.delete(c.table, {:authorized, :selected})
    assert {:error, :connection_failed} = AmarulaClient.connect(live_config, [])
    assert Amarula.whereis(config.profile) == nil
    assert {:error, :denied} = Adapter.cleanup_connection(:selected, c.opts)
    assert {:ok, %{me: %{name: "Wrong device"}}} = Storage.File.get(files, config.profile, :creds, :self)
    assert {:ok, {:paired, :session}} = Storage.File.get(files, config.profile, :session, "old-record")
    assert host_me(c.table, :selected) == %{id: @jid, name: "Paired offline"}
    refute_received {:host_request, :selected, %{op: :put}}

    :ets.insert(c.table, {{:authorized, :selected}, true})
    worker = start_listener("selected", config, c.opts)
    conn = Amarula.whereis(config.profile)
    assert {:ok, [@jid]} = AmarulaClient.account_jids(conn)

    :ets.delete(c.table, {:authorized, :selected})
    assert :ok = update_name(conn, "Rejected update")
    assert_receive {:host_request, :selected, %{op: :put, namespace: "creds"}}

    eventually(fn ->
      ConnectionWorker.status(worker).status == :failed and Amarula.whereis(config.profile) == nil
    end)

    assert host_me(c.table, :selected) == %{id: @jid, name: "Paired offline"}
    assert {:ok, %{me: %{name: "Wrong device"}}} = Storage.File.get(files, config.profile, :creds, :self)
  end

  defp pair(c) do
    supervisor = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    attempt_id = "creds-only"

    opts =
      c.opts ++
        [
          supervisor: supervisor,
          owner: self(),
          attempt_id: attempt_id,
          context: :selected,
          transport: OfflinePairing,
          connect_opts: [observer: self()]
        ]

    assert {:ok, %{phase: :pending, session: session}} = Adapter.authenticate(%{op: :begin}, :owner, opts)
    assert_receive {:provisional_connection, conn}
    initial = Connection.get_auth_creds(conn) |> Map.put(:me, %{id: @jid, name: "Paired offline"})
    assert :ok = Connection.update_auth_creds(conn, initial)
    %{storage: scope, profile: temporary_profile} = Connection.get_conn(conn)

    for namespace <- @local_namespaces do
      assert :ok = Storage.put(scope, temporary_profile, namespace, "old-record", {:paired, namespace})
    end

    assert File.ls!(c.root) == []
    assert host_namespaces(c.table, :selected) == []
    worker = :sys.get_state(session).worker
    %{attempt_id: attempt} = ConnectionWorker.status(worker)
    send(worker, {:transport_event, attempt, :connection_update, %{connection: :open}})

    eventually(fn ->
      match?(
        {:ok, %{phase: :authenticated, account: %{external_id: "+15550001"}}},
        Adapter.authenticate(%{op: :status, session: session}, :owner, [])
      )
    end)

    assert {:ok, %{phase: :saved, runtime_pending: false}} =
             Adapter.authenticate(%{op: :confirm, session: session, account_id: "+15550001"}, :owner, [])

    assert_receive {:provisioned, ^attempt_id, [{"creds", _}]}
    assert_receive {:activate, config}
    assert config.profile == Adapter.connection_profile(:selected)
    assert host_namespaces(c.table, :selected) == ["creds"]
    assert {:ok, %{phase: :cancelled}} = Adapter.authenticate(%{op: :cancel, session: session}, :owner, [])
    config
  end

  defp start_listener(bridge, config, opts) do
    assert {:ok, [spec]} =
             Adapter.listener_child_specs(bridge,
               ingress: Map.put(config, :mode, :linked_device),
               sink_mfa: opts[:sink_mfa],
               settings: %{amarula: @offline}
             )

    start_supervised!(spec)
  end

  defp update_name(conn, name),
    do: Connection.update_auth_creds(conn, put_in(Connection.get_auth_creds(conn), [:me, :name], name))

  defp host_namespaces(table, binding) do
    table |> :ets.match({{:record, binding, :"$1", :_}, :_}) |> List.flatten()
  end

  defp host_me(table, binding) do
    [{_, value}] = :ets.lookup(table, {:record, binding, "creds", Request.encode(:self)})
    {:ok, %{me: me}} = Request.decode(value)
    me
  end
end
