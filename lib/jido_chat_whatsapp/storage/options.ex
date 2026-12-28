defmodule Jido.Chat.WhatsApp.Storage.Options do
  @moduledoc false

  @namespaces [
    :creds,
    :session,
    :sender_key,
    :lid_mapping,
    :device_list,
    :app_state_sync_key,
    :app_state_version,
    :tctoken
  ]
  @namespace_names Map.new(@namespaces, &{Atom.to_string(&1), &1})

  @derive {Inspect, only: []}
  defstruct [:binding, :sink, :root, :custom, routes: %{}]

  @type t :: %__MODULE__{
          binding: term(),
          sink: term(),
          root: String.t(),
          custom: term(),
          routes: %{optional(atom()) => :file | :host}
        }

  @doc false
  @spec namespaces() :: [atom()]
  def namespaces, do: @namespaces

  @doc false
  @spec namespace(String.t()) :: atom()
  def namespace(name), do: Map.fetch!(@namespace_names, name)

  @doc false
  @spec new(keyword()) :: {:ok, t()} | {:error, atom()}
  def new(opts) do
    with :ok <- reject_obsolete(opts),
         :ok <- validate_combination(opts),
         {:ok, routes} <- routes(Keyword.get(opts, :storage_namespaces, [])),
         :ok <- validate_sink(routes, opts[:sink_mfa]),
         {:ok, root} <- root(opts[:storage_root]) do
      {:ok, %__MODULE__{routes: routes, root: root, sink: opts[:sink_mfa], custom: opts[:storage]}}
    end
  end

  @doc false
  @spec validate_prepared(t(), keyword()) :: :ok | {:error, atom()}
  def validate_prepared(prepared, opts) do
    # Activation may use a different event sink. Storage stays bound to the pairing sink.
    repeated =
      opts
      |> Keyword.put_new(:storage_root, prepared.root)
      |> Keyword.put_new(:storage_namespaces, Map.to_list(prepared.routes))
      |> Keyword.put(:sink_mfa, prepared.sink || opts[:sink_mfa])

    with {:ok, requested} <- new(repeated) do
      if requested.root == prepared.root and
           Enum.all?(@namespaces, &(target(requested, &1) == target(prepared, &1))),
         do: :ok,
         else: {:error, :conflicting_storage_options}
    end
  end

  defp reject_obsolete(opts) do
    if Keyword.has_key?(opts, :volatile_namespaces), do: {:error, :obsolete_volatile_namespaces}, else: :ok
  end

  @doc false
  @spec attach(t(), map(), term()) :: map() | {:error, atom()}
  def attach(%__MODULE__{} = options, config, binding) do
    cond do
      options.custom && binding != nil ->
        {:error, :conflicting_storage_options}

      options.custom ->
        Map.put(config, :storage, options.custom)

      host?(options) && is_nil(binding) ->
        {:error, :missing_storage_binding}

      true ->
        Map.put(config, :storage_route, %{options | binding: binding})
    end
  end

  @doc false
  @spec target(t(), atom() | String.t()) :: :file | :host
  def target(options, namespace) when is_binary(namespace), do: target(options, namespace(namespace))
  def target(%__MODULE__{routes: routes}, namespace), do: Map.get(routes, namespace, :file)

  @doc false
  @spec host?(t()) :: boolean()
  def host?(%__MODULE__{routes: routes}), do: :host in Map.values(routes)

  @doc false
  @spec file?(t()) :: boolean()
  def file?(options), do: Enum.any?(@namespaces, &(target(options, &1) == :file))

  @doc false
  @spec profile(term()) :: String.t()
  def profile(binding) do
    digest = :crypto.hash(:sha256, :erlang.term_to_binary(binding, [:deterministic])) |> Base.encode16(case: :lower)
    "jido_chat_whatsapp_" <> digest
  end

  defp validate_combination(opts) do
    if opts[:storage] && Keyword.has_key?(opts, :storage_namespaces),
      do: {:error, :conflicting_storage_options},
      else: :ok
  end

  defp routes(routes) do
    if Keyword.keyword?(routes) and length(Keyword.keys(routes) |> Enum.uniq()) == length(routes) and
         Enum.all?(routes, fn {namespace, target} -> namespace in @namespaces and target in [:file, :host] end),
       do: {:ok, Map.new(routes)},
       else: {:error, :invalid_storage_namespaces}
  end

  defp validate_sink(routes, sink) do
    if :host in Map.values(routes) and not callable_sink?(sink),
      do: {:error, :invalid_sink_mfa},
      else: :ok
  end

  defp callable_sink?({module, function, args})
       when is_atom(module) and not is_nil(module) and is_atom(function) and is_list(args),
       do: Code.ensure_loaded?(module) and function_exported?(module, function, length(args) + 2)

  defp callable_sink?(_), do: false

  defp root(nil), do: root(System.get_env("AMARULA_DATA_DIR") || "./amarula_data")
  defp root(root) when is_binary(root) and byte_size(root) > 0, do: {:ok, Path.expand(root)}
  defp root(_), do: {:error, :invalid_storage_root}
end
