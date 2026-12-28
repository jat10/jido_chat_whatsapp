defmodule Jido.Chat.WhatsApp.NamespaceHost do
  alias Jido.Chat.Storage.Request

  def sink(table, observer \\ self()), do: {__MODULE__, :handle, [table, observer]}

  def handle(table, observer, %Request{binding: binding, request: %{op: op} = request}, []) do
    send(observer, {:storage_request, binding, request})

    case :ets.lookup(table, {:result, binding, op}) do
      [{_, :crash}] -> raise "private callback error"
      [{_, fun}] when is_function(fun, 0) -> fun.()
      [{_, result}] -> result
      [] -> dispatch(table, binding, request)
    end
  end

  def handle(_table, _observer, _event, _opts), do: :ok

  defp dispatch(table, nil, %{op: :bind}) do
    case :ets.lookup(table, :binding) do
      [{:binding, binding}] -> {:ok, binding}
      [] -> {:error, :binding_not_found}
    end
  end

  defp dispatch(table, binding, request) do
    if :ets.member(table, {:authorized, binding}),
      do: execute(table, binding, request),
      else: {:error, :denied}
  end

  defp execute(table, binding, %{op: :get, namespace: namespace, key: key}) do
    case :ets.lookup(table, {:record, binding, namespace, key}) do
      [{_, value}] -> {:ok, value}
      [] -> :error
    end
  end

  defp execute(table, binding, %{op: :put, namespace: namespace, key: key, value: value}) do
    :ets.insert(table, {{:record, binding, namespace, key}, value})
    :ok
  end

  defp execute(table, binding, %{op: :delete, namespace: namespace, key: key}) do
    :ets.delete(table, {:record, binding, namespace, key})
    :ok
  end

  defp execute(table, binding, %{op: :list_keys, namespace: namespace}) do
    {:ok, :ets.match(table, {{:record, binding, namespace, :"$1"}, :_}) |> List.flatten()}
  end

  defp execute(table, binding, %{op: :clear}) do
    :ets.match_delete(table, {{:record, binding, :_, :_}, :_})
    :ok
  end
end
