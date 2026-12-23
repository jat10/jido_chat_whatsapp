defmodule Jido.Chat.WhatsApp.Storage.Policy do
  @moduledoc """
  Defines namespace allocation for managed WhatsApp storage.

  Review the Amarula namespace type on dependency upgrades. Unclassified
  namespaces use durable storage. Only trusted adapter options may override
  RAM allocation for isolated experiments.
  """

  @ram_namespaces ["session", "sender_key", "device_list", "lid_mapping"]
  @durable_namespaces ["creds", "tctoken", "app_state_sync_key", "app_state_version"]

  @doc "Returns the reviewed Amarula namespace allocation."
  @spec allocation() :: %{ram: [String.t()], durable: [String.t()]}
  def allocation, do: %{ram: @ram_namespaces, durable: @durable_namespaces}

  @doc "Returns the RAM namespaces for this trusted connection."
  @spec ram_namespaces(keyword()) :: [String.t()]
  def ram_namespaces(opts \\ []), do: Keyword.get(opts, :volatile_namespaces, @ram_namespaces)

  @doc "Accepts the supported managed storage mode and isolated namespace overrides."
  @spec valid?(term()) :: boolean()
  def valid?(opts) do
    if Keyword.keyword?(opts) do
      namespaces = ram_namespaces(opts)

      Keyword.get(opts, :storage_mode, :ram) in [:ram, "ram"] and
        is_list(namespaces) and
        Enum.all?(namespaces, &(&1 in (@ram_namespaces ++ @durable_namespaces)))
    else
      false
    end
  end
end
