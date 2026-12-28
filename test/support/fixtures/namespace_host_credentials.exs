defmodule Jido.Chat.WhatsApp.CredentialHost do
  alias Jido.Chat.Authentication.Request, as: Authentication
  alias Jido.Chat.Storage.Request, as: Storage
  alias Jido.Chat.WhatsApp.NamespaceHost

  def options(table, root) do
    [storage_root: root, storage_namespaces: [creds: :host], sink_mfa: {__MODULE__, :handle, [table, self()]}]
  end

  def handle(table, observer, %Authentication{context: binding, request: %{op: :persist} = request}, []) do
    records = for {{namespace, key}, value} <- request.credentials, do: {{:record, binding, namespace, key}, value}
    :ets.insert(table, records)
    send(observer, {:provisioned, request.attempt_id, Map.keys(request.credentials)})
    {:ok, %{receipt: %{id: Atom.to_string(binding)}, binding: binding, runtime: :saved}}
  end

  def handle(_, observer, %Authentication{request: %{op: :start, runtime: %{connection_options: config}}}, []) do
    send(observer, {:activate, config})
    :ok
  end

  def handle(table, observer, %Storage{binding: binding, request: request} = event, opts) do
    send(observer, {:host_request, binding, Map.take(request, [:op, :namespace])})
    NamespaceHost.handle(table, self(), event, opts)
  end

  def handle(_, _, %Jido.Chat.EventEnvelope{}, _), do: :ok

  def handle(_, observer, payload, opts) do
    send(observer, {:chat, opts[:bridge_id], payload})
    :ok
  end
end
