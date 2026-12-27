defmodule Jido.Chat.WhatsApp.StorageManifestTest do
  use ExUnit.Case, async: true

  alias Amarula.Conn
  alias Amarula.Connection.{AppStateOps, Pairing}
  alias Amarula.Protocol.AppState.{Patch, Sync}
  alias Amarula.Protocol.Auth.AuthUtils
  alias Amarula.Protocol.Proto.ADVSignedDeviceIdentity
  alias Amarula.Protocol.Signal.{DeviceListCache, LidMappingFileStore, SessionRecord, SessionStore, TcTokenStore}

  alias Amarula.Protocol.Signal.Group.{
    SenderKeyName,
    SenderKeyRecord,
    SenderKeyState,
    SenderKeyStore,
    SenderMessageKey
  }

  alias Amarula.Storage
  alias Jido.Chat.WhatsApp.Storage.{Manifest, Temporary}

  @bytes <<0, 255, 1>>
  @key_pair %{public: @bytes, private: @bytes}

  test "publishes a versioned definition for every namespace in the resolved Amarula contract" do
    {:type, _, :union, namespace_types} = declared_type(Storage, :namespace)
    namespaces = MapSet.new(namespace_types, fn {:atom, _, namespace} -> Atom.to_string(namespace) end)

    assert Manifest.version() == 1

    assert MapSet.new(Map.keys(Manifest.all())) == namespaces,
           "Review added, changed, or removed Amarula namespaces before updating the dependency"

    for {:atom, _, atom} <- namespace_types do
      namespace = Atom.to_string(atom)

      assert %{namespace: ^namespace, profile: {:one_of, [:atom, :string]}, changes: [_ | _]} =
               Manifest.schema(atom)

      assert Manifest.schema(namespace) == Manifest.schema(atom)
      assert Manifest.all()[namespace] == Manifest.schema(atom)
    end

    refute Manifest.schema(:future_namespace)
    refute Manifest.schema("future_namespace")
  end

  test "describes current auth fields and distinguishes an absent optional field from nil" do
    {:type, _, :map, auth_fields} = declared_type(AuthUtils, :auth_creds)

    declared =
      MapSet.new(auth_fields, fn {:type, _, :map_field_exact, [{:atom, _, field}, _]} -> field end)

    assert %{key: {:literal, :self}, value: {:open_map, fields}} = Manifest.schema(:creds)
    assert declared |> MapSet.put(:routing_info) |> MapSet.put(:account_settings) == MapSet.new(Map.keys(fields))

    unpaired = %{
      noise_key: @key_pair,
      signed_identity_key: @key_pair,
      signed_pre_key: %{key_pair: @key_pair, key_id: 1, signature: @bytes},
      registration_id: 1,
      adv_secret_key: Base.encode64(@bytes),
      next_pre_key_id: 3,
      first_unuploaded_pre_key_id: 2,
      pre_keys: %{1 => @key_pair},
      me: nil,
      account: nil,
      signal_identities: [],
      platform: nil,
      pairing_ephemeral_key_pair: @key_pair,
      pairing_code: nil,
      registered: false
    }

    assert_record(:creds, :self, unpaired)
    refute Map.has_key?(unpaired, :routing_info)
    refute matches_shape?(Map.put(unpaired, :routing_info, nil), Manifest.schema(:creds).value)

    linked_by_code = %{unpaired | me: %{id: "100@s.whatsapp.net", name: "~"}, pairing_code: "synthetic"}
    assert_record(:creds, :self, linked_by_code)
    refute Map.has_key?(linked_by_code.me, :lid)

    account = %ADVSignedDeviceIdentity{
      details: @bytes,
      accountSignatureKey: @bytes,
      __unknown_fields__: [{42, 2, @bytes}, {43, 0, 1}]
    }

    identity = %{identifier: %{name: "200@lid", deviceId: 0}, identifierKey: @bytes}

    paired =
      unpaired
      |> Pairing.update_credentials_after_pairing(account, "100:1@s.whatsapp.net", "200@lid", nil, nil, identity)
      |> Map.merge(%{routing_info: @bytes, account_settings: %{default_disappearing_mode: "0"}})

    assert_record(:creds, :self, paired)
    assert_record(:creds, :self, %{paired | me: %{paired.me | lid: nil}})
    assert_record(:creds, :self, %{paired | account_settings: %{default_disappearing_mode: nil}})
  end

  test "describes written session and sender-key records with dynamic keys and nested structs" do
    conn = fixture_conn("signal")
    base_key = Base.encode64(@bytes)

    entry = %{
      registration_id: nil,
      current_ratchet: %{
        root_key: @bytes,
        ephemeral_key_pair: @key_pair,
        last_remote_ephemeral_key: @bytes,
        previous_counter: -1
      },
      index_info: %{created: 10, used: 11, remote_identity_key: @bytes, base_key: @bytes, base_key_type: 1, closed: -1},
      chains: %{base_key => %{chain_type: 2, chain_key: %{counter: 2, key: nil}, message_keys: %{1 => @bytes}}}
    }

    address = LidMappingFileStore.plain_signal_address("200:2@lid")
    assert address == "200_1.2"

    for session <- [entry, Map.put(entry, :pending_pre_key, %{signed_key_id: 1, base_key: @bytes})] do
      record = SessionRecord.set_session(SessionRecord.new(), session)
      assert :ok = SessionStore.store_session(conn, address, record)
      assert %{sessions: %{^base_key => ^session}} = SessionStore.load_session(conn, address)
      assert_record(:session, address, record)
    end

    name = SenderKeyName.from_jids("300@g.us", "200:2@lid")
    state = SenderKeyState.new(1, 2, @bytes, %{public: @bytes, private: nil})
    message_key = %SenderMessageKey{iteration: 1, seed: @bytes, iv: @bytes, cipher_key: @bytes}
    state = SenderKeyState.add_sender_message_key(state, message_key)
    record = SenderKeyRecord.add_sender_key_state(SenderKeyRecord.new(), state)
    assert :ok = SenderKeyStore.store_sender_key(conn, name, record)
    assert {:ok, ^record} = Storage.get(conn.storage, conn.profile, :sender_key, "300@g.us::200_1::2")
    assert_record(:sender_key, "300@g.us::200_1::2", record)
  end

  test "describes device-list tuples and both LID mapping directions within a profile" do
    first = fixture_conn("first")
    second = fixture_conn("second")
    pairs = [{"200@lid", "100@s.whatsapp.net"}]

    assert {1, ^pairs} = LidMappingFileStore.store_mappings(first, pairs)
    assert LidMappingFileStore.lid_for_pn(first, "100@s.whatsapp.net") == "200"
    assert LidMappingFileStore.pn_for_lid(first, "200@lid") == "100"
    assert LidMappingFileStore.lid_for_pn(second, "100@s.whatsapp.net") == nil
    assert LidMappingFileStore.pn_for_lid(second, "200@lid") == nil

    for {key, value} <- [{"100", "200"}, {"200_reverse", "100"}] do
      assert {:ok, ^value} = Storage.get(first.storage, first.profile, :lid_mapping, key)
      assert_record(:lid_mapping, key, value)
    end

    devices = [%{user: "100", device: 2, server: "s.whatsapp.net", jid: "100:2@s.whatsapp.net"}]
    assert :ok = DeviceListCache.put(first, "100@s.whatsapp.net", devices)
    assert {:ok, {_, ^devices} = record} = Storage.get(first.storage, first.profile, :device_list, "100")
    assert_record(:device_list, "100", record)
  end

  test "describes sender-only and received tokens and app-state bytes and collection state" do
    conn = fixture_conn("sync")
    jid = "200@lid"
    assert :ok = TcTokenStore.store_result(conn, nil, jid, 1)
    assert {:ok, %{sender_timestamp: 1} = issued} = Storage.get(conn.storage, conn.profile, :tctoken, jid)
    assert_record(:tctoken, jid, issued)

    assert :ok = TcTokenStore.store_history_sync(conn, [%{jid: jid, token: @bytes, timestamp: 2}])

    assert {:ok, %{token: @bytes, timestamp: 2, sender_timestamp: 1} = received} =
             Storage.get(conn.storage, conn.profile, :tctoken, jid)

    assert_record(:tctoken, jid, received)
    assert_record(:tctoken, jid, %{received | sender_timestamp: nil})

    message = %{
      protocolMessage: %{appStateSyncKeyShare: %{keys: [%{keyId: %{keyId: @bytes}, keyData: %{keyData: @bytes}}]}}
    }

    assert [{key, @bytes}] = AppStateOps.sync_keys(message)
    assert_record(:app_state_sync_key, key, @bytes)

    fresh = Patch.new_state()

    for collection <- Sync.collections() do
      assert_record(:app_state_version, collection, fresh)
      assert_record(:app_state_version, collection, %{fresh | version: 1, index_value_map: %{key => @bytes}})
    end
  end

  defp fixture_conn(profile) do
    pid = start_supervised!({Temporary, profile: profile}, id: profile)
    %Conn{profile: profile, config: %{}, storage: Storage.scope({Temporary, pid: pid})}
  end

  defp declared_type(module, name) do
    {:ok, types} = Code.Typespec.fetch_types(module)
    {:type, {^name, type, []}} = Enum.find(types, &match?({:type, {^name, _, []}}, &1))
    type
  end

  defp assert_record(namespace, key, value) do
    schema = Manifest.schema(namespace)
    assert matches_shape?(key, schema.key), "unexpected key shape for #{namespace}"
    assert matches_shape?(value, schema.value), "unexpected value shape for #{namespace}"
  end

  defp matches_shape?(value, :atom), do: is_atom(value)
  defp matches_shape?(value, :binary), do: is_binary(value)
  defp matches_shape?(value, :boolean), do: is_boolean(value)
  defp matches_shape?(value, :integer), do: is_integer(value)
  defp matches_shape?(value, :non_neg_integer), do: is_integer(value) and value >= 0
  defp matches_shape?(value, :string), do: is_binary(value) and String.valid?(value)
  defp matches_shape?(value, :base64), do: is_binary(value) and match?({:ok, _}, Base.decode64(value))
  defp matches_shape?(value, {:binary, size}), do: is_binary(value) and byte_size(value) == size
  defp matches_shape?(value, {:enum, choices}), do: value in choices
  defp matches_shape?(value, {:literal, literal}), do: value === literal
  defp matches_shape?(value, {:one_of, shapes}), do: Enum.any?(shapes, &matches_shape?(value, &1))
  defp matches_shape?(value, {:nullable, shape}), do: is_nil(value) or matches_shape?(value, shape)
  defp matches_shape?(value, {:list, shape}), do: is_list(value) and Enum.all?(value, &matches_shape?(&1, shape))

  defp matches_shape?(value, {:tuple, shapes}) do
    is_tuple(value) and tuple_size(value) == length(shapes) and
      Enum.zip(Tuple.to_list(value), shapes) |> Enum.all?(fn {item, shape} -> matches_shape?(item, shape) end)
  end

  defp matches_shape?(value, {:map, fields}) do
    matches_shape?(value, {:open_map, fields}) and Enum.all?(Map.keys(value), &Map.has_key?(fields, &1))
  end

  defp matches_shape?(value, {:open_map, fields}) do
    is_map(value) and not is_struct(value) and Enum.all?(fields, &matches_field?(value, &1))
  end

  defp matches_shape?(value, {:dynamic_map, key_shape, value_shape}) do
    is_map(value) and not is_struct(value) and
      Enum.all?(value, fn {key, item} -> matches_shape?(key, key_shape) and matches_shape?(item, value_shape) end)
  end

  defp matches_shape?(%module{} = value, {:struct, module_name, fields}) do
    inspect(module) == module_name and matches_shape?(Map.from_struct(value), {:map, fields})
  end

  defp matches_shape?(_value, {:struct, _, _}), do: false

  defp matches_field?(map, {key, {:optional, shape}}) do
    case Map.fetch(map, key) do
      :error -> true
      {:ok, value} -> matches_shape?(value, shape)
    end
  end

  defp matches_field?(map, {key, shape}) do
    case Map.fetch(map, key) do
      :error -> false
      {:ok, value} -> matches_shape?(value, shape)
    end
  end
end
