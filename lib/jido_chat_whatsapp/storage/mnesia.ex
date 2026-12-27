defmodule Jido.Chat.WhatsApp.Storage.Mnesia do
  @moduledoc """
  Explicitly supervised, node-local RAM protocol storage.

  Start `{Mnesia, require_ram_schema: true}` before storage consumers. Options
  are immutable for that process. This child owns its namespace and metadata
  tables. An existing disk schema is accepted unless
  `:require_ram_schema` is set. Records survive owner/listener replacement but
  not Mnesia/node restart. Handles belong to one infrastructure generation.

  `:scope` is an opaque host tenant/credential identifier; every callback also
  isolates the profile. Hosts must authorize access before invoking callbacks.
  Writes are transactional, bounded and immediately visible. Defaults are 1 MiB
  per value and 16 MiB per scope/profile. No disk fallback or replication occurs.
  """
  use GenServer

  alias Jido.Chat.WhatsApp.Storage.MnesiaRecord

  @legacy_table :jido_chat_whatsapp_sessions
  @metadata_table :jido_chat_whatsapp_storage_metadata
  @namespaces MnesiaRecord.tables()
  @namespace_tables Map.values(@namespaces)
  @tables [{@metadata_table, [:key, :value]} | @namespace_tables]
  @defaults [require_ram_schema: false, max_value_bytes: 1_048_576, max_scope_bytes: 16_777_216]
  @pre_key_write_deadline 15_000
  @type handle :: %{required(:scope) => term(), required(:generation) => term(), optional(:lease) => reference()}
  @type revision :: {reference() | nil, reference() | nil}

  @doc "Starts the single storage owner; invalid configuration creates no children or tables."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    if valid_options?(opts),
      do: GenServer.start_link(__MODULE__, Keyword.merge(@defaults, opts), name: __MODULE__),
      else: {:error, :invalid_storage_configuration}
  end

  @doc "Returns the ready generation without starting infrastructure implicitly."
  @spec ready() :: {:ok, term()} | {:error, :storage_unavailable}
  def ready, do: call(:ready)

  @doc "Subscribes the caller to generation loss and returns its owner/generation token."
  @spec watch() :: {:ok, {pid(), reference()}} | {:error, :storage_unavailable}
  def watch, do: call({:watch, nil})

  @doc "Subscribes the caller to infrastructure loss and revocation of an active binding."
  @spec watch(handle(), term()) :: {:ok, {pid(), reference()}} | {:error, atom()}
  def watch(%{lease: _} = handle, profile), do: call({:watch, {handle, profile, :observer}})

  @doc "Subscribes a managed listener to credential changes as well as revocation."
  @spec watch_listener(handle(), term()) :: {:ok, {pid(), reference()}} | {:error, atom()}
  def watch_listener(%{lease: _} = access, profile), do: call({:watch, {access, profile, :listener}})

  @doc "Lists local listeners and their leases for this managed profile."
  @spec listeners(handle(), term()) :: {:ok, [{pid(), reference()}]} | {:error, atom()}
  def listeners(%{scope: scope, generation: generation}, profile),
    do: call({:listeners, generation, scope, profile})

  @doc "Removes the caller's generation-loss subscription idempotently."
  @spec unwatch() :: :ok | {:error, :storage_unavailable}
  def unwatch, do: call(:unwatch)

  @doc "Checks readiness and the exact generation, including before monitor delivery."
  @spec current?(term()) :: boolean()
  def current?(token), do: ready() == {:ok, token}

  @doc "Creates a generation-bound backend context. Missing infrastructure fails closed."
  @spec new(keyword()) :: handle()
  def new(opts) do
    generation =
      case ready() do
        {:ok, token} -> token
        _ -> nil
      end

    %{scope: Keyword.fetch!(opts, :scope), generation: generation}
  end

  @doc "Reads a profile-scoped term."
  @spec get(handle(), term(), term(), term()) :: {:ok, term()} | :error | {:error, atom()}
  def get(state, profile, namespace, key), do: execute(state, profile, {:get, namespace, key})

  @doc "Stores one term within the configured capacity."
  @spec put(handle(), term(), term(), term(), term()) :: :ok | {:error, atom()}
  def put(state, profile, namespace, key, value), do: execute(state, profile, {:put, namespace, key, value})

  @doc "Deletes an entry and prevents a late snapshot from restoring it."
  @spec delete(handle(), term(), term(), term()) :: :ok | {:error, atom()}
  def delete(state, profile, namespace, key), do: execute(state, profile, {:delete, namespace, key})

  @doc "Clears only this scope/profile, retaining a seed tombstone."
  @spec clear(handle(), term()) :: :ok | {:error, atom()}
  def clear(state, profile), do: execute(state, profile, :clear)

  @doc "Lists keys in one namespace."
  @spec list_keys(handle(), term(), term()) :: {:ok, list()} | {:error, atom()}
  def list_keys(state, profile, namespace), do: execute(state, profile, {:keys, namespace})

  @doc "Lists profiles only within this host scope."
  @spec list_profiles(handle()) :: {:ok, list()} | {:error, atom()}
  def list_profiles(state), do: execute(state, nil, :profiles)

  @doc "Seeds an untouched scope atomically; late snapshots cannot roll state back."
  @spec seed(handle(), term(), map()) :: :ok | {:error, atom()}
  def seed(state, profile, records), do: execute(state, profile, {:seed, records})

  @doc "Returns the scope revision to capture before asking the host for its snapshot."
  @spec revision(handle(), term()) :: {:ok, revision()} | {:error, atom()}
  def revision(state, profile), do: execute(state, profile, :revision)

  @doc "Installs an authorized snapshot and optional pairing records within the expected scope revision."
  @spec activate(handle(), term(), revision(), map(), map() | nil) ::
          {:ok, handle()} | {:error, atom()}
  def activate(state, profile, revision, snapshot, records) do
    with {:ok, lease} <- execute(state, profile, {:activate, revision, snapshot, records}),
         do: {:ok, Map.put(state, :lease, lease)}
  end

  @doc "Reads the cached durable snapshot via its active lease."
  @spec snapshot(handle(), term()) :: {:ok, map()} | {:error, atom()}
  def snapshot(%{lease: _} = state, profile), do: execute(state, profile, :snapshot)

  @doc "Records a pre-key write in progress before its host round trip."
  @spec begin_publish(handle(), term(), map()) :: :ok | {:error, atom()}
  def begin_publish(%{lease: _} = state, profile, previous),
    do: execute(state, profile, {:begin_publish, previous, self()})

  @doc "Publishes a committed pre-key update and its volatile overlay in one transaction."
  @spec publish(handle(), term(), map(), map(), map()) :: :ok | {:error, atom()}
  def publish(%{lease: _} = handle, profile, previous, snapshot, overlay),
    do: execute(handle, profile, {:publish, previous, snapshot, overlay, self()})

  @doc "Checks a leased storage handle before an operation that does not read a record."
  @spec active?(handle(), term()) :: boolean()
  def active?(%{lease: _} = state, profile), do: execute(state, profile, :active) == :ok

  @doc "Invalidates this profile's active lease and clears its volatile records."
  @spec revoke(handle(), term()) :: :ok | {:error, atom()}
  def revoke(state, profile), do: execute(state, profile, :revoke)

  @doc "Applies a host read only if its captured lease and snapshot revision are current."
  @spec revalidate(handle(), term(), revision(), {:ok, map()} | {:error, atom()}) ::
          :ok | :revoked | {:error, atom()}
  def revalidate(state, profile, revision, result), do: execute(state, profile, {:revalidate, revision, result})

  @impl true
  def init(options) do
    case Application.ensure_all_started(:mnesia) do
      {:ok, _} ->
        cond do
          options[:require_ram_schema] and :mnesia.system_info(:use_dir) ->
            {:stop, :invalid_storage_configuration}

          not legacy_table_empty?() ->
            {:stop, :legacy_storage_present}

          true ->
            state = %{options: options, generation: make_ref(), identity: nil, watchers: %{}}
            send(self(), :reconcile)
            {:ok, reconcile(state)}
        end

      _ ->
        {:stop, :storage_unavailable}
    end
  end

  @impl true
  def handle_call(:ready, _, state), do: {:reply, readiness(state), state}

  def handle_call({:watch, binding}, {pid, _}, state) do
    with {:ok, _} = result <- readiness(state),
         :ok <- verify_watch(binding, state) do
      ref = Enum.find_value(state.watchers, fn {ref, {watcher, _}} -> if watcher == pid, do: ref end)
      ref = ref || Process.monitor(pid)
      {:reply, result, %{state | watchers: Map.put(state.watchers, ref, {pid, binding})}}
    else
      error -> {:reply, error, state}
    end
  end

  def handle_call({:listeners, generation, scope, profile}, _, state) do
    case readiness(state) do
      {:ok, ^generation} ->
        listeners =
          for {_, {pid, {%{scope: ^scope, lease: lease}, ^profile, :listener}}} <- state.watchers,
              Process.alive?(pid),
              do: {pid, lease}

        {:reply, {:ok, listeners}, state}

      _ ->
        {:reply, {:error, :storage_unavailable}, state}
    end
  end

  def handle_call(:unwatch, {pid, _}, state) do
    watchers =
      Map.reject(state.watchers, fn {ref, {watcher, _}} ->
        if watcher == pid do
          Process.demonitor(ref, [:flush])
          true
        else
          false
        end
      end)

    {:reply, :ok, %{state | watchers: watchers}}
  end

  def handle_call({:execute, generation, scope, profile, lease, operation}, _, state) do
    result =
      with {:ok, ^generation} <- readiness(state),
           true <- valid_operation?(operation, state.options) do
        transact(fn ->
          address = {scope, profile}

          with :ok <- verify_lease(address, lease),
               do: operate(address, operation, state.options)
        end)
      else
        false -> {:error, :invalid_request}
        _ -> {:error, :storage_unavailable}
      end

    state =
      if result == :revoked or (result == :ok and operation == :revoke),
        do: notify_revoked(state, scope, profile),
        else: state

    {:reply, result, state}
  end

  @impl true
  def handle_info(:reconcile, state) do
    state = reconcile(state)
    Process.send_after(self(), :reconcile, 100)
    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _, _}, state),
    do: {:noreply, %{state | watchers: Map.delete(state.watchers, ref)}}

  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted) |> Map.put(:reason, :redacted)

  defp execute(%{scope: scope, generation: generation} = handle, profile, op),
    do: call({:execute, generation, scope, profile, Map.get(handle, :lease), op})

  defp verify_watch(nil, _), do: :ok

  defp verify_watch({%{scope: scope, generation: {owner, generation}, lease: lease}, profile, _role}, %{
         generation: generation
       })
       when owner == self(),
       do: transact(fn -> verify_lease({scope, profile}, lease) end)

  defp verify_watch(_, _), do: {:error, :storage_unavailable}

  defp verify_lease(_, nil), do: :ok

  defp verify_lease(scope, lease) do
    case metadata(scope) do
      %{lease: ^lease, snapshot: snapshot} when is_map(snapshot) -> :ok
      _ -> {:error, :binding_revoked}
    end
  end

  defp notify_revoked(state, scope, profile) do
    watchers =
      Map.reject(state.watchers, fn
        {ref, {pid, {%{scope: ^scope, lease: lease}, ^profile, _role}}} ->
          send(pid, {:whatsapp_binding_revoked, lease})
          Process.demonitor(ref, [:flush])
          true

        _ ->
          false
      end)

    %{state | watchers: watchers}
  end

  defp call(request) do
    GenServer.call(__MODULE__, request, 5_000)
  catch
    :exit, _ -> {:error, :storage_unavailable}
  end

  defp valid_options?(opts) do
    Keyword.keyword?(opts) and length(opts) == length(Keyword.keys(opts) |> Enum.uniq()) and
      Enum.all?(opts, fn
        {:require_ram_schema, v} -> is_boolean(v)
        {key, v} when key in [:max_value_bytes, :max_scope_bytes] -> is_integer(v) and v > 0
        _ -> false
      end)
  end

  defp readiness(state) do
    if not is_nil(state.identity) and identity(state.options) == state.identity,
      do: {:ok, {self(), state.generation}},
      else: {:error, :storage_unavailable}
  end

  defp reconcile(state) do
    if readiness(state) == {:ok, {self(), state.generation}} do
      state
    else
      Enum.each(state.watchers, fn {ref, {pid, _}} ->
        send(pid, {:whatsapp_storage_down, {self(), state.generation}})
        Process.demonitor(ref, [:flush])
      end)

      create_tables(state.options)
      %{state | identity: identity(state.options), generation: make_ref(), watchers: %{}}
    end
  end

  defp create_tables(options) do
    with {:ok, _} <- Application.ensure_all_started(:mnesia),
         false <- options[:require_ram_schema] and :mnesia.system_info(:use_dir),
         true <- legacy_table_empty?() do
      Enum.each(@tables, fn {table, attributes} ->
        :mnesia.create_table(table, attributes: attributes, type: :set, ram_copies: [node()], local_content: true)
      end)
    end
  catch
    _, _ -> :unavailable
  end

  defp identity(options) do
    if (not options[:require_ram_schema] or not :mnesia.system_info(:use_dir)) and
         legacy_table_empty?() and
         :mnesia.wait_for_tables(Enum.map(@tables, &elem(&1, 0)), 0) == :ok and
         Enum.all?(@tables, &expected_table?/1) do
      {Process.whereis(:mnesia_sup), Enum.map(@tables, fn {table, _} -> :mnesia.table_info(table, :cookie) end)}
    else
      nil
    end
  catch
    _, _ -> nil
  end

  defp expected_table?({table, attributes}) do
    :mnesia.table_info(table, :attributes) == attributes and
      :mnesia.table_info(table, :record_name) == table and
      :mnesia.table_info(table, :type) == :set and
      :mnesia.table_info(table, :ram_copies) == [node()] and
      :mnesia.table_info(table, :storage_type) == :ram_copies and
      :mnesia.table_info(table, :local_content) and
      :mnesia.table_info(table, :disc_copies) == [] and
      :mnesia.table_info(table, :disc_only_copies) == []
  end

  defp legacy_table_empty? do
    @legacy_table not in :mnesia.system_info(:tables) or
      (:mnesia.wait_for_tables([@legacy_table], 0) == :ok and :mnesia.table_info(@legacy_table, :size) == 0)
  end

  defp valid_operation?({:put, ns, key, value}, opts),
    do: valid_address?(ns, key) and value_size(value) <= opts[:max_value_bytes]

  defp valid_operation?({op, ns, key}, _) when op in [:get, :delete], do: valid_address?(ns, key)
  defp valid_operation?({:keys, ns}, _), do: not is_nil(namespace_table(ns))

  defp valid_operation?({:seed, records}, opts) when is_map(records),
    do:
      Enum.all?(records, fn
        {{ns, key}, value} -> valid_operation?({:put, ns, key, value}, opts)
        _ -> false
      end)

  defp valid_operation?({:begin_publish, previous, publisher}, _), do: is_map(previous) and is_pid(publisher)

  defp valid_operation?({:publish, _, snapshot, overlay, _}, opts),
    do: value_size(snapshot) <= opts[:max_value_bytes] and value_size(overlay) <= opts[:max_value_bytes]

  defp valid_operation?({:activate, _, snapshot, records}, opts) when is_map(snapshot),
    do: value_size(snapshot) <= opts[:max_value_bytes] and (is_nil(records) or valid_operation?({:seed, records}, opts))

  defp valid_operation?({:revalidate, {_, _}, {:ok, snapshot}}, _), do: is_map(snapshot)
  defp valid_operation?({:revalidate, {_, _}, {:error, reason}}, _), do: is_atom(reason)

  defp valid_operation?(op, _) when op in [:clear, :profiles, :revision, :snapshot, :active, :revoke], do: true
  defp valid_operation?(_, _), do: false
  defp valid_address?(ns, key), do: not is_nil(namespace_table(ns)) and :erlang.external_size(key) <= 1_024

  defp namespace_table(namespace) when is_atom(namespace), do: namespace_table(Atom.to_string(namespace))

  defp namespace_table(namespace) do
    case Map.get(@namespaces, namespace) do
      {table, _} -> table
      nil -> nil
    end
  end

  defp value_size(v) when is_binary(v), do: byte_size(v)
  defp value_size(v), do: :erlang.external_size(v)

  defp transact(fun) do
    case :mnesia.transaction(fun, [], 10) do
      {:atomic, result} -> result
      {:aborted, :storage_full} -> {:error, :storage_full}
      _ -> {:error, :storage_unavailable}
    end
  end

  defp operate({host, profile}, {:get, ns, key}, _), do: read(namespace_table(ns), {host, profile, key})

  defp operate({host, profile}, {:keys, ns}, _) do
    table = namespace_table(ns)

    keys =
      for row <- :mnesia.match_object(table, MnesiaRecord.pattern(table, {host, profile, :_}), :read),
          {^host, ^profile, key} <- [elem(row, 1)],
          do: key

    {:ok, Enum.sort(keys)}
  end

  defp operate({host, _}, :profiles, _) do
    {:ok,
     for(
       {@metadata_table, {^host, profile}, _} <-
         :mnesia.match_object(@metadata_table, {@metadata_table, {host, :_}, :_}, :read),
       do: profile
     )
     |> Enum.uniq()
     |> Enum.sort()}
  end

  defp operate({host, profile} = scope, {:put, ns, key, value}, opts) do
    meta = metadata(scope)
    table = namespace_table(ns)
    address = {host, profile, key}
    bytes = meta.bytes - record_size(table, address) + record_size_for(table, key, value)
    if bytes > opts[:max_scope_bytes], do: :mnesia.abort(:storage_full)
    :mnesia.write(MnesiaRecord.pack(table, address, value))
    write_metadata(scope, %{meta | bytes: bytes, seeded: true})
  end

  defp operate({host, profile} = scope, {:delete, ns, key}, _) do
    meta = metadata(scope)
    table = namespace_table(ns)
    address = {host, profile, key}
    bytes = meta.bytes - record_size(table, address)
    :mnesia.delete({table, address})
    write_metadata(scope, %{meta | bytes: bytes, seeded: true})
  end

  defp operate({host, profile} = scope, :clear, _) do
    meta = metadata(scope)

    for {table, _} <- @namespace_tables,
        row <- :mnesia.match_object(table, MnesiaRecord.pattern(table, {host, profile, :_}), :write),
        {^host, ^profile, _} = key <- [elem(row, 1)],
        do: :mnesia.delete({table, key})

    write_metadata(scope, %{meta | bytes: if(meta.snapshot, do: value_size(meta.snapshot), else: 0), seeded: true})
  end

  defp operate(scope, {:seed, records}, opts) do
    unless metadata(scope).seeded do
      Enum.each(records, fn {{ns, key}, value} -> operate(scope, {:put, ns, key, value}, opts) end)
      write_metadata(scope, %{metadata(scope) | seeded: true})
    end

    :ok
  end

  defp operate(scope, :revision, _) do
    meta = metadata(scope)
    {:ok, {meta.lease, Map.get(meta, :snapshot_revision)}}
  end

  defp operate(scope, :snapshot, _), do: {:ok, metadata(scope).snapshot}
  defp operate(_, :active, _), do: :ok

  defp operate(scope, :revoke, opts) do
    :ok = operate(scope, :clear, opts)
    write_metadata(scope, %{bytes: 0, seeded: false, snapshot: nil, lease: make_ref(), snapshot_revision: nil})
  end

  defp operate(scope, {:revalidate, {lease, revision}, result}, opts) do
    meta = metadata(scope)

    cond do
      meta.lease != lease ->
        {:error, :binding_revoked}

      Map.get(meta, :snapshot_revision) != revision ->
        {:error, :binding_changed}

      map_size(Map.get(meta, :pending_publications, %{})) > 0 ->
        revalidate_pending_publications(scope, meta.pending_publications, opts)

      is_nil(meta.snapshot) or result === {:ok, meta.snapshot} ->
        :ok

      result == {:error, :storage_unavailable} ->
        result

      true ->
        :ok = operate(scope, :revoke, opts)
        :revoked
    end
  end

  defp operate(scope, {:begin_publish, previous, publisher}, _) do
    case metadata(scope) do
      %{snapshot: ^previous} = meta ->
        deadline = System.monotonic_time(:millisecond) + @pre_key_write_deadline
        pending = Map.put(Map.get(meta, :pending_publications, %{}), publisher, deadline)
        write_metadata(scope, Map.put(meta, :pending_publications, pending))

      _ ->
        {:error, :binding_changed}
    end
  end

  defp operate(scope, {:publish, previous, snapshot, overlay, publisher}, opts) do
    case metadata(scope) do
      %{snapshot: ^previous} = meta ->
        bytes = meta.bytes - value_size(previous) + value_size(snapshot)
        revision = if snapshot === previous, do: Map.get(meta, :snapshot_revision), else: make_ref()
        pending = Map.delete(Map.get(meta, :pending_publications, %{}), publisher)

        write_metadata(
          scope,
          Map.merge(meta, %{
            snapshot: snapshot,
            bytes: bytes,
            snapshot_revision: revision,
            pending_publications: pending
          })
        )

        operate(scope, {:put, "creds", :self, overlay}, opts)

      _ ->
        {:error, :binding_changed}
    end
  end

  defp operate(scope, {:activate, {lease, revision}, snapshot, records}, opts) do
    meta = metadata(scope)

    cond do
      meta.lease != lease or Map.get(meta, :snapshot_revision) != revision ->
        {:error, :binding_changed}

      meta.snapshot === snapshot ->
        activate_records(scope, lease, records, opts)

      is_nil(meta.snapshot) ->
        bytes = meta.bytes + value_size(snapshot)
        if bytes > opts[:max_scope_bytes], do: :mnesia.abort(:storage_full)
        lease = make_ref()
        write_metadata(scope, %{meta | bytes: bytes, snapshot: snapshot, lease: lease, snapshot_revision: make_ref()})
        activate_records(scope, lease, records, opts)

      true ->
        {:error, :binding_changed}
    end
  end

  # The host may return a newly committed pool before the writer publishes it
  # locally. Let the writer finish without holding a transaction open or
  # serializing host updates. Interrupted writes are ambiguous.
  defp revalidate_pending_publications(scope, pending, opts) do
    now = System.monotonic_time(:millisecond)

    if Enum.all?(pending, fn {publisher, deadline} -> Process.alive?(publisher) and now < deadline end) do
      {:error, :binding_changed}
    else
      :ok = operate(scope, :revoke, opts)
      :revoked
    end
  end

  defp activate_records(scope, lease, records, opts) do
    if is_map(records), do: operate(scope, {:seed, records}, opts)
    {:ok, lease}
  end

  defp read(table, key) do
    case :mnesia.read(table, key, :read) do
      [row] -> {:ok, MnesiaRecord.unpack(row)}
      [] -> :error
    end
  end

  defp metadata(scope) do
    case :mnesia.read(@metadata_table, scope, :write) do
      [{@metadata_table, ^scope, meta}] -> meta
      [] -> %{bytes: 0, seeded: false, snapshot: nil, lease: nil, snapshot_revision: nil}
    end
  end

  defp write_metadata(scope, meta), do: :mnesia.write({@metadata_table, scope, meta})

  defp record_size(table, {_, _, key} = address) do
    case read(table, address) do
      {:ok, value} -> record_size_for(table, key, value)
      :error -> 0
    end
  end

  defp record_size_for(table, key, value), do: :erlang.external_size({table, key, value})
end
