defmodule Jido.Chat.WhatsApp.ConnectionGate do
  @moduledoc """
  Tracks whether a managed transport connection may carry application traffic.

  The relay registers the gate for its connection and advances the socket epoch
  before forwarding a disconnect. A listener can reopen the gate only for the
  epoch whose saved snapshot it has authorized.
  """

  @type t :: :atomics.atomics_ref()
  @type epoch :: pos_integer()

  # A negative epoch blocks application traffic. The relay advances the epoch
  # before forwarding a disconnect, so a delayed open cannot authorize a
  # superseded socket. The second slot distinguishes startup from a reconnect.
  @doc "Creates an open gate for a connection whose initial snapshot was authorized."
  @spec new() :: t()
  def new do
    gate = :atomics.new(2, signed: true)
    :atomics.put(gate, 1, 1)
    gate
  end

  @doc "Registers the gate for this relay's lifetime and monitors the registry."
  @spec register(module(), term(), t()) :: reference()
  def register(transport, conn, gate) do
    {:ok, _} = Registry.register(__MODULE__, {transport, connection_id(conn)}, gate)
    Process.monitor(Process.whereis(__MODULE__))
  end

  @doc "Returns a connection error while application traffic is paused."
  @spec check(module(), term()) :: :ok | {:error, :not_connected}
  def check(transport, conn) do
    entries = Registry.lookup(__MODULE__, {transport, connection_id(conn)})

    if Enum.all?(entries, fn {_relay, gate} -> :atomics.get(gate, 1) > 0 end),
      do: :ok,
      else: {:error, :not_connected}
  rescue
    ArgumentError -> {:error, :not_connected}
  end

  @doc "Returns the current epoch, independently of whether traffic is paused."
  @spec epoch(t() | nil) :: epoch() | nil
  def epoch(nil), do: nil
  def epoch(gate), do: abs(:atomics.get(gate, 1))

  @doc "Records a socket open and returns its epoch without changing the authorization."
  @spec open_epoch(t() | nil) :: epoch() | nil
  def open_epoch(nil), do: nil

  def open_epoch(gate) do
    :atomics.put(gate, 2, 1)
    epoch(gate)
  end

  @doc "Checks if a socket has opened on this connection before."
  @spec opened?(t() | nil) :: boolean()
  def opened?(nil), do: false
  def opened?(gate), do: :atomics.get(gate, 2) == 1

  @doc "Blocks application traffic for a credential check without changing the current socket epoch."
  @spec hold(t(), epoch()) :: boolean()
  def hold(gate, epoch), do: :atomics.compare_exchange(gate, 1, epoch, -epoch) == :ok

  @doc "Pauses application traffic and advances the epoch."
  @spec pause(t() | nil) :: epoch() | nil
  def pause(nil), do: nil

  def pause(gate) do
    current = :atomics.get(gate, 1)
    epoch = abs(current) + 1

    case :atomics.compare_exchange(gate, 1, current, -epoch) do
      :ok -> epoch
      _ -> pause(gate)
    end
  end

  @doc "Authorizes traffic if the supplied epoch still belongs to the current socket."
  @spec allow(t() | nil, epoch() | nil) :: boolean()
  def allow(nil, nil), do: true
  def allow(gate, epoch), do: :atomics.compare_exchange(gate, 1, -epoch, epoch) in [:ok, epoch]

  @doc "Checks whether the supplied epoch may carry application traffic."
  @spec allowed?(t() | nil, epoch() | nil) :: boolean()
  def allowed?(nil, nil), do: true
  def allowed?(gate, epoch), do: :atomics.get(gate, 1) == epoch

  defp connection_id(conn) do
    GenServer.whereis(conn) || conn
  rescue
    FunctionClauseError -> conn
  end
end
