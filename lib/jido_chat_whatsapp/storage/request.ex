defmodule Jido.Chat.WhatsApp.Storage.Request do
  @moduledoc """
  Private synchronous storage requests to a trusted host's listener sink.

  These requests never enter chat event routing or the lifecycle dispatcher.
  Hosts must accept them only on their explicitly configured runtime sink,
  authorize each operation, and acknowledge writes after commit. Binding data
  is opaque to the package. Timeout is ambiguous; callers must not retry writes
  automatically.
  """

  @doc "Calls a runtime sink with a bounded request, preserving absence and sanitized failures."
  @spec call({module(), atom(), list()}, term(), map()) :: term()
  def call(sink, binding, request) do
    task = Task.async(fn -> Jido.Chat.Storage.Request.call(sink, binding, request) end)

    case Task.yield(task, 7_000) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      _ -> {:error, :storage_timeout}
    end
  end

  @doc "Encodes a frozen host record batch using the listener's key and value format."
  @spec encode_records(map()) :: map()
  def encode_records(records) do
    Map.new(records, fn {{namespace, key}, value} ->
      {{to_string(namespace), encode(key)}, encode(value)}
    end)
  end

  @doc false
  @spec encode(term()) :: String.t()
  def encode(term), do: term |> :erlang.term_to_binary() |> Base.encode64()

  @doc false
  @spec decode(term()) :: {:ok, term()} | {:error, :invalid_state}
  def decode(value) do
    with {:ok, <<131, tag, _::binary>> = bytes} when tag != 80 <- Base.decode64(value),
         {term, size} when size == byte_size(bytes) <- :erlang.binary_to_term(bytes, [:safe, :used]) do
      {:ok, term}
    else
      _ -> {:error, :invalid_state}
    end
  rescue
    ArgumentError -> {:error, :invalid_state}
    FunctionClauseError -> {:error, :invalid_state}
  end
end
