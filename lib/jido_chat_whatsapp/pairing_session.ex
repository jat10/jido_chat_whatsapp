defmodule Jido.Chat.WhatsApp.PairingSession do
  @moduledoc """
  Owns a temporary WhatsApp connection until operator confirmation.

  Messages are discarded. Protocol state stays in a separate volatile process so
  stopping the worker can finish its writes before confirmation partitions the
  frozen records between Amarula files and the host. A bounded lifetime and
  browser monitor clean up abandoned pairings.
  Confirmation retains a receipt for repeat clicks; only the normal bridge handles
  messages after persistence. Handles are owner-scoped, including across nodes.

  The host authorizes every API call and supplies an opaque non-nil owner ID.
  Begin options include a host DynamicSupervisor, stable attempt ID, context,
  and sink_mfa. The sink receives private Pairing.Request structs containing the
  context and an operation. Persistence receives %{op: :persist, attempt_id: id,
  identity: identity, records: host_records} and must be idempotent for the
  attempt ID. Success returns
  {:ok, %{receipt: public_map, binding: opaque, runtime: opaque}}.
  After file writes complete, the start request receives a runtime map with the
  binding, runtime and trusted connection options. Return :ok after activation.
  Receipt fields are public; snapshots and host context never enter status.
  Callbacks are bounded to ten seconds and the remaining pairing lifetime.
  A timed-out durable callback may have committed: retry the same attempt ID.

  `authenticate/3` adapts the shared contract to this same session machinery.
  Shared persistence receives normalized account/encoded credentials and returns
  an opaque binding. Both contracts provision the account even when the host
  record batch is empty. Explicit retry resumes file writes or activation after
  an acknowledged save. An activation retry must be idempotent for the binding.
  """
  use GenServer, restart: :temporary
  alias Jido.Chat.WhatsApp.{Adapter, ConnectionWorker, Message, Pairing}
  alias Jido.Chat.WhatsApp.Pairing.Request
  alias Jido.Chat.WhatsApp.Storage.{Options, Temporary}
  alias Jido.Chat.WhatsApp.Storage.Request, as: StorageRequest
  alias Jido.Chat.WhatsApp.Transport.AmarulaClient

  @configuration_errors [
    :invalid_history_options,
    :obsolete_volatile_namespaces,
    :conflicting_storage_options,
    :invalid_storage_namespaces,
    :invalid_storage_root,
    :invalid_sink_mfa
  ]

  @doc "Starts a provisional session with trusted host callbacks and explicit ownership."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    with true <- Keyword.keyword?(opts),
         {:ok, storage} <- Options.new(opts),
         :ok <- validate_pairing_storage(storage),
         {:ok, history} <- Adapter.history_options(opts, %{}),
         true <- valid_options?(opts) do
      GenServer.start_link(__MODULE__, {opts, storage, history})
    else
      {:error, _} = error -> error
      _ -> {:error, :invalid_pairing_configuration}
    end
  end

  @doc "Starts or commands an owner-scoped pairing using trusted host options."
  @spec execute(map(), term(), keyword()) :: term()
  def execute(request, owner_id, opts)

  def execute(%{op: :begin, owner: owner}, owner_id, opts) when is_pid(owner) and not is_nil(owner_id) do
    opts = opts |> Keyword.put(:owner, owner) |> Keyword.put(:owner_id, owner_id)

    case DynamicSupervisor.start_child(Keyword.fetch!(opts, :supervisor), {__MODULE__, opts}) do
      {:ok, pid} -> {:ok, %{session: pid, phase: :pending, summary: "Preparing QR code"}}
      {:error, reason} when reason in @configuration_errors -> {:error, reason}
      _ -> {:error, :pairing_unavailable}
    end
  end

  def execute(%{op: op, session: pid}, owner_id, _opts)
      when is_pid(pid) and not is_nil(owner_id) and op in [:status, :retry, :cancel, :confirm] do
    GenServer.call(pid, {owner_id, op}, 40_000)
  catch
    :exit, _ -> {:error, :pairing_expired}
  end

  def execute(_, _, _), do: {:error, :invalid_request}

  @doc "Translates the shared adapter contract without creating a separate pairing runtime."
  @spec authenticate(map(), term(), keyword()) :: Jido.Chat.Adapter.authentication_result()
  def authenticate(request, owner_id, opts)

  def authenticate(%{op: :begin}, owner_id, opts) when not is_nil(owner_id) do
    request = %{op: :begin, owner: opts[:owner]}

    case execute(request, owner_id, Keyword.put(opts, :contract, :shared)) do
      {:ok, %{session: session} = status} -> {:ok, Pairing.authentication_presentation(status, session)}
      {:error, reason} when reason in @configuration_errors -> {:error, reason}
      _ -> {:error, :pairing_unavailable}
    end
  rescue
    _ -> {:error, :pairing_unavailable}
  catch
    _, _ -> {:error, :pairing_unavailable}
  end

  def authenticate(%{op: op, session: session} = request, owner_id, _opts)
      when is_pid(session) and not is_nil(owner_id) and op in [:status, :retry, :confirm, :cancel] do
    operation = if op == :confirm, do: {:confirm, request[:account_id]}, else: op

    case GenServer.call(session, {owner_id, operation}, 40_000) do
      {:ok, status} ->
        {:ok, Pairing.authentication_presentation(status, session)}

      :ok when op == :cancel ->
        {:ok, %{phase: :cancelled, session: session}}

      {:error, reason} when reason in [:unauthorized, :identity_changed, :identity_not_ready, :save_failed] ->
        {:error, reason}

      _ ->
        {:error, :pairing_unavailable}
    end
  catch
    :exit, _ -> {:error, :pairing_expired}
  end

  def authenticate(_, _, _), do: {:error, :invalid_request}

  @doc "Provisional devices cannot enter the agent message path."
  @spec discard_message(term(), keyword()) :: :ok
  def discard_message(_payload, _opts), do: :ok

  @impl true
  def init({opts, routing, history}) do
    Process.flag(:trap_exit, true)
    id = Keyword.fetch!(opts, :attempt_id)
    profile = "pairing_#{id}"
    {:ok, storage} = Temporary.start_link(profile: profile)
    owner_ref = Process.monitor(Keyword.fetch!(opts, :owner))
    ttl = Keyword.get(opts, :ttl_ms, 180_000)
    Process.send_after(self(), :expire, ttl)

    state = %{
      id: id,
      profile: profile,
      storage: storage,
      user_id: Keyword.fetch!(opts, :owner_id),
      owner_ref: owner_ref,
      context: Keyword.fetch!(opts, :context),
      contract: Keyword.get(opts, :contract, :legacy),
      sink_mfa: Keyword.fetch!(opts, :sink_mfa),
      adapter: Keyword.get(opts, :adapter, Adapter),
      transport: Keyword.get(opts, :transport, AmarulaClient),
      connect_opts: Keyword.get(opts, :connect_opts, []),
      deadline: System.monotonic_time(:millisecond) + ttl,
      routing: routing,
      history: history,
      runtime: nil,
      worker: nil,
      snapshot: nil,
      identity: nil,
      saved: nil,
      pending: nil,
      presented: nil
    }

    case connect(state) do
      {:ok, state} ->
        {:ok, state}

      _ ->
        GenServer.stop(storage)
        {:stop, :pairing_unavailable}
    end
  end

  @impl true
  def handle_call({id, _}, _, %{user_id: owner} = state) when id != owner,
    do: {:reply, {:error, :unauthorized}, state}

  def handle_call({_, :status}, _, state) do
    status = presentation(state)
    presented = confirmation_key(status)
    {:reply, {:ok, status}, %{state | presented: presented}}
  end

  def handle_call({_, :cancel}, _, state), do: {:stop, :normal, :ok, state}

  def handle_call({_, {:confirm, account_id}}, _, %{contract: :shared} = state) do
    case presentation(state) do
      %{phase: :saved} -> confirm(state)
      %{phase: :confirm, identity: %{phone_number: ^account_id}} when is_binary(account_id) -> confirm(state)
      %{phase: :confirm} -> {:reply, {:error, :identity_changed}, state}
      _ -> {:reply, {:error, :identity_not_ready}, state}
    end
  end

  def handle_call({_, :confirm}, _, %{contract: :legacy} = state), do: confirm(state)

  def handle_call({_, :confirm}, _, state), do: {:reply, {:error, :invalid_request}, state}

  def handle_call({_, {:confirm, _}}, _, state), do: {:reply, {:error, :invalid_request}, state}

  def handle_call({_, :retry}, _, %{saved: saved} = state) when not is_nil(saved), do: finish_save(state)

  def handle_call({_, :retry}, _, %{snapshot: snapshot} = state) when not is_nil(snapshot),
    do: {:reply, {:ok, presentation(state)}, state}

  def handle_call({_, :retry}, _, state) do
    result = retry_connection(state.worker, ConnectionWorker.status(state.worker))

    if result == :ok do
      status = presentation(state)
      {:reply, {:ok, status}, %{state | presented: confirmation_key(status)}}
    else
      {:reply, result, state}
    end
  end

  @impl true
  def handle_info(:expire, state), do: {:stop, :normal, state}

  def handle_info({:DOWN, ref, :process, _, _}, %{owner_ref: ref} = state),
    do: {:stop, :normal, state}

  def handle_info({:EXIT, pid, _}, state) when pid == state.storage or pid == state.runtime,
    do: {:stop, :normal, state}

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def format_status(status),
    do:
      status
      |> Map.put(:state, :redacted)
      |> Map.put(:message, :redacted)
      |> Map.put(:reason, :redacted)

  @impl true
  def terminate(_, state) do
    if is_pid(state.worker) and Process.alive?(state.worker),
      do: safely(fn -> ConnectionWorker.logout(state.worker) end)

    if is_pid(state.runtime) and Process.alive?(state.runtime),
      do: safely(fn -> Supervisor.stop(state.runtime) end)

    if Process.alive?(state.storage), do: safely(fn -> GenServer.stop(state.storage) end)
    :ok
  end

  defp connect(state) do
    ingress = %{
      mode: :linked_device,
      transport: state.transport,
      connect_opts: state.connect_opts,
      profile: state.profile,
      config: %{
        profile: state.profile,
        storage: {Temporary, pid: state.storage},
        sync_history: state.history.sync_history,
        sync_full_history: state.history.sync_full_history
      }
    }

    with {:ok, [spec]} <-
           state.adapter.listener_child_specs(state.profile,
             ingress: ingress,
             sink_mfa: {__MODULE__, :discard_message, []}
           ),
         {:ok, runtime} <- Supervisor.start_link([spec], strategy: :one_for_one),
         [{_, worker, _, _}] <- Supervisor.which_children(runtime) do
      {:ok, %{state | runtime: runtime, worker: worker}}
    end
  end

  defp retry_connection(_worker, %{status: :connected, identity: %{phone_number: phone}})
       when is_binary(phone), do: :ok

  defp retry_connection(worker, %{status: :connected}), do: ConnectionWorker.refresh_identity(worker)

  defp retry_connection(_worker, %{status: status})
       when status in [:connecting, :reconnecting, :authenticating, :pairing], do: :ok

  defp retry_connection(worker, _status), do: ConnectionWorker.reconnect(worker)

  defp presentation(%{saved: saved}) when not is_nil(saved), do: %{phase: :saved, saved: saved}

  defp presentation(%{snapshot: snapshot, identity: identity}) when not is_nil(snapshot),
    do: %{phase: :confirm, identity: identity, summary: "Confirm this WhatsApp account"}

  defp presentation(state) do
    status = ConnectionWorker.status(state.worker)
    projected = Pairing.presentation(status)

    case status do
      %{status: :connected, identity: %{phone_number: phone} = identity} when is_binary(phone) ->
        Map.merge(projected, %{
          phase: :confirm,
          identity: identity,
          summary: "Confirm this WhatsApp account"
        })

      %{status: :connected, identity_status: :pending} ->
        Map.merge(projected, %{phase: :pending, summary: "Reading account details"})

      %{status: :connected} ->
        Map.merge(projected, %{
          phase: :failed,
          summary: "Account phone number unavailable; retry connection"
        })

      _ ->
        projected
    end
  end

  defp confirm(%{saved: saved} = state) when not is_nil(saved),
    do: {:reply, {:ok, %{saved: saved, phase: :saved}}, state}

  defp confirm(state) do
    case freeze(state) do
      {:ok, frozen} -> persist(frozen)
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  defp freeze(%{snapshot: snapshot} = state) when not is_nil(snapshot), do: {:ok, state}

  defp freeze(state) do
    case presentation(state) do
      %{phase: :confirm} = status ->
        if confirmation_key(status) == state.presented do
          freeze_confirmed(state, status.identity)
        else
          {:error, :identity_changed}
        end

      _ ->
        {:error, :identity_not_ready}
    end
  end

  defp confirmation_key(%{
         phase: :confirm,
         attempt_id: attempt,
         identity: %{phone_number: phone}
       }),
       do: {attempt, phone}

  defp confirmation_key(_), do: nil

  defp freeze_confirmed(state, identity) do
    Process.unlink(state.runtime)
    :ok = Supervisor.stop(state.runtime)

    snapshot = Temporary.freeze(state.storage)

    {host, files} =
      Map.split_with(snapshot, fn {{namespace, _}, _} -> Options.target(state.routing, namespace) == :host end)

    {:ok,
     %{
       state
       | runtime: nil,
         worker: nil,
         snapshot: %{host: host, files: files},
         identity: identity
     }}
  end

  defp persist(state) do
    request = persistence_request(state)

    case host_request(state, Map.put(request, :op, :persist)) do
      {:ok, %{receipt: receipt} = result} when is_map(receipt) ->
        receipt = if state.contract == :shared, do: Pairing.public_receipt(receipt), else: receipt
        pending = handoff(state, result)
        :ok = Temporary.discard(state.storage)
        finish_save(%{state | saved: Map.put(receipt, :runtime_pending, true), pending: pending, snapshot: nil})

      _ ->
        {:reply, {:error, :save_failed}, state}
    end
  end

  defp persistence_request(state) do
    records = state.snapshot.host

    if state.contract == :shared do
      account = Pairing.account(state.identity)
      bot_user_id = Message.bot_user_id(state.identity.account_jids)

      %{
        attempt_id: state.id,
        account: Map.put(account, :bot_user_id, bot_user_id),
        credentials: StorageRequest.encode_records(records)
      }
    else
      %{attempt_id: state.id, identity: state.identity, records: records}
    end
  end

  defp handoff(state, %{binding: binding, runtime: runtime}) when not is_nil(binding) do
    config =
      Options.attach(state.routing, Map.put(state.history, :profile, Adapter.connection_profile(binding)), binding)

    {:files, %{binding: binding, runtime: runtime, connection_options: config}, state.snapshot.files}
  end

  defp handoff(_, _), do: :invalid_binding

  defp finish_save(%{pending: {:files, runtime, files}} = state) do
    case bounded(fn -> AmarulaClient.persist_pairing_files(runtime.connection_options, files) end, state.deadline) do
      :ok -> finish_save(%{state | pending: {:activation, runtime}})
      _ -> {:reply, {:ok, presentation(state)}, state}
    end
  end

  defp finish_save(%{pending: {:activation, runtime}} = state) do
    case host_request(state, %{op: :start, runtime: runtime}) do
      :ok -> finish_save(%{state | pending: nil, saved: Map.put(state.saved, :runtime_pending, false)})
      _ -> {:reply, {:ok, presentation(state)}, state}
    end
  end

  defp finish_save(state), do: {:reply, {:ok, presentation(state)}, state}

  defp host_request(state, request) do
    bounded(fn -> Request.call(state.sink_mfa, state.context, request) end, state.deadline)
  end

  defp bounded(fun, deadline) do
    timeout = min(10_000, max(0, deadline - System.monotonic_time(:millisecond)))

    if timeout == 0, do: {:error, :callback_failed}, else: run_callback(fun, timeout)
  end

  defp run_callback(fun, timeout) do
    task =
      Task.async(fn ->
        try do
          fun.()
        rescue
          _ -> {:error, :callback_failed}
        catch
          _, _ -> {:error, :callback_failed}
        end
      end)

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, value} -> value
      _ -> {:error, :callback_failed}
    end
  end

  defp safely(fun) do
    fun.()
  catch
    _, _ -> :ok
  end

  defp valid_options?(opts) do
    Keyword.keyword?(opts) and is_pid(opts[:owner]) and not is_nil(opts[:owner_id]) and
      is_binary(opts[:attempt_id]) and byte_size(opts[:attempt_id]) in 1..128 and
      Keyword.has_key?(opts, :context) and valid_callback?(opts[:sink_mfa]) and
      is_integer(Keyword.get(opts, :ttl_ms, 180_000)) and
      Keyword.get(opts, :ttl_ms, 180_000) in 1..600_000
  end

  defp validate_pairing_storage(%Options{custom: nil}), do: :ok
  defp validate_pairing_storage(_), do: {:error, :conflicting_storage_options}

  defp valid_callback?({module, function, args}),
    do: is_atom(module) and not is_nil(module) and is_atom(function) and is_list(args)

  defp valid_callback?(_), do: false
end
