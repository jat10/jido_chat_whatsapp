defmodule Jido.Chat.WhatsApp.Storage.Policy do
  @moduledoc """
  Defines the pairing snapshot and RAM allocation for managed WhatsApp storage.

  The host stores the adapter-prepared snapshot at confirmation. Only changes to the
  one-time pre-key pool and its counters update that snapshot. Allocation applies independently of sync settings.
  """

  @pre_key_fields [:pre_keys, :next_pre_key_id, :first_unuploaded_pre_key_id]
  @identity_fields [
    :noise_key,
    :signed_identity_key,
    :signed_pre_key,
    :registration_id,
    :adv_secret_key,
    :account,
    :signal_identities,
    :platform,
    :me
  ]
  @durable_fields @identity_fields ++ @pre_key_fields
  @mutable_identity [:name, :lid]

  @doc "Selects the only durable fields from the confirmed credential record."
  @spec snapshot(map()) :: map()
  def snapshot(creds), do: Map.take(creds, @durable_fields)

  @doc "Copies only a valid forward change to the one-time pre-key pool into the saved identity."
  @spec advance(map(), map()) :: {:ok, map()} | {:error, :invalid_pre_keys}
  def advance(snapshot, creds) do
    updated = Map.take(creds, @pre_key_fields)
    current = Map.take(snapshot, @pre_key_fields)

    cond do
      current === updated ->
        {:ok, snapshot}

      valid_pre_key_state?(current) and valid_pre_key_state?(updated) and forward?(current, updated) ->
        {:ok, Map.merge(snapshot, updated)}

      true ->
        {:error, :invalid_pre_keys}
    end
  end

  @doc "Checks the one-time pre-key pool and both counters before recovery or replacement."
  @spec valid_pre_key_state?(term()) :: boolean()
  def valid_pre_key_state?(%{pre_keys: keys, next_pre_key_id: next, first_unuploaded_pre_key_id: first})
      when is_map(keys) and is_integer(next) and is_integer(first) and first > 0 and next >= first do
    Enum.all?(keys, fn
      {id, %{public: public, private: private}} ->
        is_integer(id) and id > 0 and id < next and
          is_binary(public) and byte_size(public) == 32 and is_binary(private) and byte_size(private) == 32

      _ ->
        false
    end)
  end

  def valid_pre_key_state?(_), do: false

  defp forward?(old, new) do
    new.next_pre_key_id >= old.next_pre_key_id and
      new.first_unuploaded_pre_key_id >= old.first_unuploaded_pre_key_id and
      Enum.all?(new.pre_keys, fn {id, pair} ->
        id >= old.next_pre_key_id or Map.fetch(old.pre_keys, id) === {:ok, pair}
      end)
  end

  @doc "Checks that a host value is a pairing snapshot with a bound account identity."
  @spec valid_snapshot?(term()) :: boolean()
  def valid_snapshot?(
        %{
          me: %{id: id},
          noise_key: %{public: noise_public, private: noise_private},
          signed_identity_key: %{public: identity_public, private: identity_private},
          signed_pre_key: %{key_pair: %{public: pre_public, private: pre_private}, key_id: key_id, signature: signature},
          registration_id: registration_id,
          adv_secret_key: secret,
          account: account,
          signal_identities: identities,
          platform: platform
        } = snapshot
      ) do
    Enum.all?(
      [id, noise_public, noise_private, identity_public, identity_private, pre_public, pre_private, signature, secret],
      &(is_binary(&1) and byte_size(&1) > 0)
    ) and
      is_integer(key_id) and key_id >= 0 and is_integer(registration_id) and registration_id >= 0 and
      is_map(account) and is_list(identities) and (is_binary(platform) or is_nil(platform)) and
      snapshot(snapshot) == snapshot and (Map.take(snapshot, @pre_key_fields) == %{} or valid_pre_key_state?(snapshot))
  end

  def valid_snapshot?(_), do: false

  @doc "Extracts the volatile part of a credential update and checks the paired identity and stable fields."
  @spec overlay(map(), term()) :: {:ok, map()} | {:error, :credential_mismatch}
  def overlay(%{me: paired} = snapshot, %{me: me} = creds) when is_map(me) do
    if Map.drop(paired, @mutable_identity) == Map.drop(me, @mutable_identity) and
         Map.drop(snapshot, [:me | @pre_key_fields]) == Map.take(creds, @identity_fields -- [:me]) do
      {:ok, creds |> Map.drop(@durable_fields) |> Map.put(:me, Map.take(me, @mutable_identity))}
    else
      {:error, :credential_mismatch}
    end
  end

  def overlay(_, _), do: {:error, :credential_mismatch}

  @doc "Rebuilds credentials from the exact pairing snapshot and the optional RAM overlay."
  @spec restore(map(), map() | nil) :: map()
  def restore(snapshot, nil), do: Map.update!(snapshot, :me, &display_name/1)

  def restore(%{me: paired} = snapshot, %{me: identity} = overlay) do
    me = paired |> Map.drop(@mutable_identity) |> Map.merge(identity) |> display_name()
    snapshot |> Map.merge(overlay) |> Map.put(:me, me)
  end

  defp display_name(%{name: name} = me) when is_binary(name) and name != "", do: me
  defp display_name(me), do: Map.put(me, :name, "~")

  @doc "Accepts the supported managed storage mode and rejects obsolete namespace overrides."
  @spec valid?(term()) :: boolean()
  def valid?(opts) do
    Keyword.keyword?(opts) and Keyword.get(opts, :storage_mode, :ram) in [:ram, "ram"] and
      not Keyword.has_key?(opts, :volatile_namespaces)
  end
end
