defmodule Jido.Chat.WhatsApp.Transport.NamespaceStorage do
  @moduledoc false
  @behaviour Amarula.Storage

  alias Amarula.Storage.File, as: FileStorage
  alias Jido.Chat.WhatsApp.Storage.{Options, Request}

  @impl true
  def new(opts) do
    options = Keyword.fetch!(opts, :options)
    file = if Options.file?(options), do: FileStorage.new(root: options.root)
    %{profile: Keyword.fetch!(opts, :profile), options: options, file: file}
  end

  @impl true
  def get(state, profile, namespace, key), do: route(state, profile, namespace, :get, [key])

  @impl true
  def put(state, profile, namespace, key, value), do: route(state, profile, namespace, :put, [key, value])

  @impl true
  def delete(state, profile, namespace, key), do: route(state, profile, namespace, :delete, [key])

  @impl true
  def list_keys(state, profile, namespace), do: route(state, profile, namespace, :list_keys, [])

  @impl true
  def list_profiles(state) do
    Enum.reduce_while(Options.namespaces(), {:ok, []}, fn namespace, empty ->
      case list_keys(state, state.profile, namespace) do
        {:ok, []} -> {:cont, empty}
        {:ok, [_ | _]} -> {:halt, {:ok, [state.profile]}}
        error -> {:halt, error}
      end
    end)
  end

  @impl true
  def clear(%{profile: profile} = state, profile) do
    with :ok <- host_write(state, %{op: :clear}) do
      if state.file, do: FileStorage.clear(state.file, profile), else: :ok
    end
  end

  def clear(_, _), do: {:error, :invalid_profile}

  defp route(%{profile: profile} = state, profile, namespace, op, args) do
    case Options.target(state.options, namespace) do
      :file -> file_call(state.file, profile, namespace, op, args)
      :host -> host_call(state, Atom.to_string(namespace), op, args)
    end
  end

  defp route(_, _, _, _, _), do: {:error, :invalid_profile}

  # Amarula's file listing omits the singleton creds key.
  defp file_call(file, profile, :creds, :list_keys, []) do
    case FileStorage.get(file, profile, :creds, :self) do
      {:ok, _} -> {:ok, [:self]}
      :error -> {:ok, []}
      error -> error
    end
  end

  defp file_call(file, profile, namespace, op, args),
    do: apply(FileStorage, op, [file, profile, namespace | args])

  defp host_call(state, namespace, :get, [key]) do
    case request(state, %{op: :get, namespace: namespace, key: Request.encode(key)}) do
      {:ok, value} -> Request.decode(value)
      :error -> :error
      {:error, _} = error -> error
      _ -> {:error, :storage_unavailable}
    end
  end

  defp host_call(state, namespace, :put, [key, value]),
    do: host_write(state, %{op: :put, namespace: namespace, key: Request.encode(key), value: Request.encode(value)})

  defp host_call(state, namespace, :delete, [key]),
    do: host_write(state, %{op: :delete, namespace: namespace, key: Request.encode(key)})

  defp host_call(state, namespace, :list_keys, []) do
    case request(state, %{op: :list_keys, namespace: namespace}) do
      {:ok, keys} when is_list(keys) -> decode_keys(keys)
      {:error, _} = error -> error
      _ -> {:error, :storage_unavailable}
    end
  end

  defp decode_keys(keys) do
    Enum.reduce_while(keys, {:ok, []}, fn key, {:ok, acc} ->
      case Request.decode(key) do
        {:ok, term} -> {:cont, {:ok, [term | acc]}}
        error -> {:halt, error}
      end
    end)
  end

  defp host_write(state, request) do
    case request(state, request) do
      :ok -> :ok
      {:error, _} = error -> error
      _ -> {:error, :storage_unavailable}
    end
  end

  defp request(%{options: options}, request), do: Request.call(options.sink, options.binding, request)
end
