defmodule Jido.Chat.WhatsApp.Storage.Split do
  @moduledoc """
  Uses an authorized host pairing snapshot and node-local RAM for protocol storage.

  The host authorizes and loads the encrypted snapshot through a private request
  at connection startup and reconnect. Each active connection uses a scope-bound
  lease and accesses Mnesia for protocol reads and writes. One-time pre-key
  changes require a conditional host write before local publication. Cleanup uses
  the host callback to remove the snapshot.

  The host callback preserves Base64-encoded uncompressed Erlang terms. The
  adapter owns allocation and record reconstruction.
  """

  alias Jido.Chat.WhatsApp.Storage.{Mnesia, Policy, Request}
  alias Jido.Chat.WhatsApp.Transport.AmarulaClient

  @credentials {"creds", :self}
  @revalidation_attempts 3
  @rejected_snapshots [
    :denied,
    :unauthorized,
    :not_found,
    :missing_credentials,
    :invalid_snapshot,
    :invalid_binding,
    :invalid_provider,
    :connector_unavailable,
    :global_credential_missing,
    :credential_revoked,
    :credential_expired,
    :credential_unavailable,
    :corrupt_document,
    :unsupported_storage_mode
  ]

  @type state :: map()

  @doc "Builds storage options for an opaque host binding."
  @spec binding_options(term(), keyword()) :: keyword()
  def binding_options(binding, opts) when not is_nil(binding) do
    [
      profile: profile(binding),
      scope: {:whatsapp, binding},
      context: binding,
      sink_mfa: Keyword.fetch!(opts, :sink_mfa)
    ]
  end

  @doc "Derives a stable profile from an opaque durable binding without performing storage I/O."
  @spec profile(term()) :: String.t()
  def profile(binding) do
    digest = :crypto.hash(:sha256, :erlang.term_to_binary(binding, [:deterministic])) |> Base.encode16(case: :lower)
    "jido_chat_whatsapp_" <> digest
  end

  @doc "Creates the storage callback context for the given binding and optional active lease."
  @spec new(keyword()) :: state()
  def new(opts) do
    scope = Keyword.fetch!(opts, :scope)
    profile = Keyword.fetch!(opts, :profile)

    volatile =
      case Keyword.get(opts, :access) do
        %{scope: ^scope, lease: lease} = access when is_reference(lease) -> access
        _ -> Mnesia.new(scope: scope)
      end

    %{
      context: Keyword.fetch!(opts, :context),
      profile: profile,
      sink_mfa: Keyword.fetch!(opts, :sink_mfa),
      volatile: volatile
    }
  end

  @doc "Reads the reconstructed credentials or a volatile protocol record."
  @spec get(state(), String.t(), atom() | String.t(), term()) :: {:ok, term()} | :error | {:error, term()}
  def get(state, profile, namespace, key) do
    with {:ok, access} <- access(state, profile) do
      case {to_string(namespace), key} do
        @credentials -> credentials(access, profile)
        {ns, key} -> Mnesia.get(access, profile, ns, key)
      end
    end
  end

  @doc "Stores protocol updates in RAM and commits changed pre-keys before publishing them."
  @spec put(state(), String.t(), atom() | String.t(), term(), term()) :: :ok | {:error, term()}
  def put(state, profile, namespace, key, value) do
    with {:ok, access} <- access(state, profile) do
      case {to_string(namespace), key} do
        @credentials ->
          with {:ok, snapshot} <- Mnesia.snapshot(access, profile),
               {:ok, overlay} <- Policy.overlay(snapshot, value),
               {:ok, updated} <- Policy.advance(snapshot, value),
               do: store_credentials(state, access, profile, snapshot, updated, overlay)

        {ns, key} ->
          Mnesia.put(access, profile, ns, key, value)
      end
    end
  end

  defp store_credentials(_, access, profile, same, same, overlay),
    do: Mnesia.put(access, profile, :creds, :self, overlay)

  defp store_credentials(state, access, profile, previous, updated, overlay) do
    with :ok <- Mnesia.begin_publish(access, profile, previous),
         do: publish_credentials(state, access, profile, previous, updated, overlay)
  end

  defp publish_credentials(state, access, profile, previous, updated, overlay) do
    request = %{op: :put, namespace: "creds", key: encode(:self), expected: encode(previous), value: encode(updated)}

    with :ok <- document_call(state, request),
         :ok <- Mnesia.publish(access, profile, previous, updated, overlay) do
      :ok
    else
      failure ->
        # A timeout or a failed local publish can leave the host ahead of RAM.
        # Force a fresh authorized load instead of reusing a consumed key.
        Mnesia.revoke(access, profile)

        case failure do
          {:error, _} = error -> error
          _ -> {:error, :storage_unavailable}
        end
    end
  end

  @doc "Checks that a conditional host write changes only the pre-key pool and counters."
  @spec valid_pre_key_update?(map()) :: boolean()
  def valid_pre_key_update?(%{op: :put, namespace: "creds", key: key, expected: old, value: new})
      when is_binary(old) and is_binary(new) and old != new do
    with true <- key == encode(:self),
         {:ok, previous} <- AmarulaClient.decode_storage_value(old),
         true <- Policy.valid_snapshot?(previous),
         {:ok, %{} = updated} <- AmarulaClient.decode_storage_value(new),
         {:ok, ^updated} <- Policy.advance(previous, updated) do
      previous !== updated
    else
      _ -> false
    end
  end

  def valid_pre_key_update?(_), do: false

  @doc "Deletes a volatile record idempotently. Credential deletion shadows the host snapshot until cleanup."
  @spec delete(state(), String.t(), atom() | String.t(), term()) :: :ok | {:error, term()}
  def delete(state, profile, namespace, key) do
    with {:ok, access} <- access(state, profile) do
      case {to_string(namespace), key} do
        @credentials -> Mnesia.put(access, profile, :creds, :self, :deleted)
        {ns, key} -> Mnesia.delete(access, profile, ns, key)
      end
    end
  end

  @doc "Clears the host snapshot and invalidates the profile's local access."
  @spec clear(state(), String.t()) :: :ok | {:error, term()}
  def clear(%{profile: profile, volatile: store} = state, profile) do
    with :ok <- verify_binding(state),
         :ok <- verify_cleanup_access(store, profile),
         :ok <- document_call(state, %{op: :clear}),
         do: Mnesia.revoke(store, profile)
  end

  def clear(_, _), do: {:error, :invalid_profile}

  @doc "Revokes this binding's local access after a trusted host lifecycle change."
  @spec revoke(term()) :: :ok | {:error, atom()}
  def revoke(binding) do
    store = Mnesia.new(scope: {:whatsapp, binding})
    if is_nil(store.generation), do: {:error, :storage_unavailable}, else: Mnesia.revoke(store, profile(binding))
  end

  @doc "Checks the binding and requests current host authorization, including for reused child specs."
  @spec prepare_connection(map()) :: {:ok, map()} | {:error, atom()}
  def prepare_connection(%{storage: {__MODULE__, opts}} = config) do
    binding = opts[:context]
    profile = profile(binding)

    if not is_nil(binding) and opts[:scope] == {:whatsapp, binding} and
         opts[:profile] == profile and config[:profile] == profile do
      with {:ok, access} <- opts |> Keyword.delete(:access) |> new() |> prepare(),
           do: {:ok, %{config | storage: {__MODULE__, Keyword.put(opts, :access, access)}}}
    else
      {:error, :invalid_binding}
    end
  end

  @doc "Authorizes a saved binding, loads its snapshot and opens a RAM access lease."
  @spec prepare(state()) :: {:ok, Mnesia.handle()} | {:error, atom()}
  def prepare(state), do: activate(state, nil, nil)

  @doc "Revalidates the active snapshot after a host credential mutation."
  @spec revalidate(state()) :: :ok | {:error, atom()}
  def revalidate(state), do: revalidate(state, :any_lease, @revalidation_attempts)

  defp revalidate(state, lease, attempts) do
    with {:ok, {current, _} = revision} <- revalidation_revision(state),
         true <- lease == :any_lease or current == lease do
      case apply_revalidation(state, revision, read_revalidation(state)) do
        :revoked -> :ok
        {:error, :binding_changed} when attempts > 1 -> revalidate(state, current, attempts - 1)
        result -> result
      end
    else
      false -> {:error, :binding_revoked}
      error -> error
    end
  end

  @doc false
  @spec revalidation_revision(state()) :: {:ok, Mnesia.revision()} | {:error, atom()}
  def revalidation_revision(%{profile: profile, volatile: store} = state) do
    with :ok <- verify_binding(state),
         do: Mnesia.revision(store, profile)
  end

  @doc false
  @spec read_revalidation(state()) :: {:ok, map()} | {:error, atom()}
  def read_revalidation(state) do
    case load_snapshot(state) do
      {:ok, _} = result -> result
      {:error, reason} = result when reason in @rejected_snapshots -> result
      _ -> {:error, :storage_unavailable}
    end
  end

  @doc false
  @spec apply_revalidation(state(), Mnesia.revision(), {:ok, map()} | {:error, atom()}) ::
          :ok | :revoked | {:error, atom()}
  def apply_revalidation(%{profile: profile, volatile: store}, revision, result),
    do: Mnesia.revalidate(store, profile, revision, result)

  @doc "Selects the credential fields that are persisted at confirmation."
  @spec durable_records(map()) :: map()
  def durable_records(records) do
    case Map.fetch(records, @credentials) do
      {:ok, %{} = creds} -> %{@credentials => Policy.snapshot(creds)}
      _ -> %{}
    end
  end

  @doc "Transfers a confirmed pairing's RAM overlay after verifying the host snapshot."
  @spec seed(state(), map()) :: :ok | {:error, atom()}
  def seed(state, records) do
    with {:ok, %{} = creds} <- Map.fetch(records, @credentials),
         snapshot <- Policy.snapshot(creds),
         {:ok, overlay} <- Policy.overlay(snapshot, creds),
         {:ok, _access} <- activate(state, snapshot, Map.put(records, @credentials, overlay)) do
      :ok
    else
      :error -> {:error, :missing_credentials}
      {:error, _} = error -> error
      _ -> {:error, :invalid_snapshot}
    end
  end

  @doc "Encodes confirmed protocol records for the host pairing callback."
  @spec encode_records(map()) :: %{{String.t(), String.t()} => String.t()}
  def encode_records(records) when is_map(records) do
    Map.new(records, fn {{namespace, key}, value} ->
      {{to_string(namespace), encode(key)}, encode(value)}
    end)
  end

  @doc "Lists only the profile covered by the current local lease."
  @spec list_profiles(state()) :: {:ok, [String.t()]} | {:error, term()}
  def list_profiles(%{profile: profile, volatile: volatile} = state) do
    with {:ok, _} <- access(state, profile),
         :ok <- verify_cleanup_access(volatile, profile),
         do: {:ok, [profile]}
  end

  @doc "Lists the keys visible in the profile's active RAM storage."
  @spec list_keys(state(), String.t(), atom() | String.t()) :: {:ok, list()} | {:error, term()}
  def list_keys(state, profile, namespace) do
    with {:ok, access} <- access(state, profile) do
      case to_string(namespace) do
        "creds" ->
          case credentials(access, profile) do
            {:ok, _} -> {:ok, [:self]}
            :error -> {:ok, []}
            error -> error
          end

        ns ->
          Mnesia.list_keys(access, profile, ns)
      end
    end
  end

  defp activate(%{profile: profile, volatile: %{scope: scope}} = state, expected, records) do
    store = Mnesia.new(scope: scope)

    with :ok <- verify_binding(state),
         {:ok, revision} <- Mnesia.revision(store, profile),
         {:ok, snapshot} <- load_snapshot(state),
         true <- is_nil(expected) or snapshot == expected do
      Mnesia.activate(store, profile, revision, snapshot, records)
    else
      false -> {:error, :credential_mismatch}
      error -> error
    end
  end

  defp load_snapshot(state) do
    case document_call(state, %{op: :get, namespace: "creds", key: encode(:self)}) do
      {:ok, encoded} ->
        with {:ok, snapshot} <- AmarulaClient.decode_storage_value(encoded),
             true <- Policy.valid_snapshot?(snapshot) do
          {:ok, snapshot}
        else
          _ -> {:error, :invalid_snapshot}
        end

      :error ->
        {:error, :missing_credentials}

      {:error, _} = error ->
        error

      _ ->
        {:error, :storage_unavailable}
    end
  end

  defp credentials(access, profile) do
    with {:ok, snapshot} <- Mnesia.snapshot(access, profile) do
      case Mnesia.get(access, profile, :creds, :self) do
        {:ok, :deleted} -> :error
        {:ok, %{} = overlay} -> {:ok, Policy.restore(snapshot, overlay)}
        :error -> {:ok, Policy.restore(snapshot, nil)}
        error -> error
      end
    end
  end

  defp access(%{profile: profile, volatile: %{lease: _} = access} = state, profile) do
    with :ok <- verify_binding(state), do: {:ok, access}
  end

  defp access(%{profile: profile}, profile), do: {:error, :storage_unavailable}
  defp access(_, _), do: {:error, :invalid_profile}

  defp verify_binding(%{context: binding, volatile: %{scope: {:whatsapp, binding}}}), do: :ok
  defp verify_binding(%{volatile: %{scope: {:whatsapp, _}}}), do: {:error, :invalid_binding}
  defp verify_binding(_), do: :ok

  defp verify_cleanup_access(%{lease: _} = access, profile) do
    if Mnesia.active?(access, profile), do: :ok, else: {:error, :binding_revoked}
  end

  defp verify_cleanup_access(%{generation: generation}, _profile) do
    if Mnesia.current?(generation), do: :ok, else: {:error, :storage_unavailable}
  end

  defp document_call(%{context: context, sink_mfa: sink}, request), do: Request.call(sink, context, request)

  defp encode(value), do: value |> :erlang.term_to_binary([:deterministic]) |> Base.encode64()
end
