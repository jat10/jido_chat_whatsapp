defmodule Jido.Chat.WhatsApp.Storage.MnesiaRecord do
  @moduledoc false

  alias Jido.Chat.WhatsApp.Storage.Manifest

  # Only the finite set of names in the compiled manifest can create table atoms.
  @layouts Map.new(Manifest.all(), fn {name, schema} ->
             table = String.to_atom("jido_chat_whatsapp_" <> name)

             layout =
               case schema.value do
                 {kind, fields} when kind in [:map, :open_map] -> {:map, Enum.sort(Map.keys(fields))}
                 {:struct, _, fields} -> {:map, Enum.sort(Map.keys(fields))}
                 {:tuple, types} when length(types) == length(schema.tuple_fields) -> {:tuple, schema.tuple_fields}
                 _ -> {:scalar, []}
               end

             {table, {name, layout}}
           end)

  @doc "Returns the physical table and its ordered attributes for each namespace."
  @spec tables() :: %{String.t() => {atom(), [atom()]}}
  def tables do
    Map.new(@layouts, fn {table, {name, layout}} ->
      fields =
        case layout do
          {:scalar, []} -> [:value]
          {_, columns} -> [:layout | columns]
        end

      {name, {table, [:key | fields]}}
    end)
  end

  @doc "Encodes a logical value as the row for a composite storage address."
  @spec pack(atom(), term(), term()) :: tuple()
  def pack(table, address, value) do
    case Map.fetch!(@layouts, table) do
      {_, {:scalar, []}} ->
        {table, address, value}

      {_, {:map, fields}} when is_map(value) ->
        # Preserve unknown fields, struct identity and the difference between nil and absent.
        present = Enum.filter(fields, &Map.has_key?(value, &1))
        layout = {:map, present, Map.drop(value, fields)}
        List.to_tuple([table, address, layout | Enum.map(fields, &Map.get(value, &1))])

      {_, {:tuple, fields}} when is_tuple(value) and tuple_size(value) == length(fields) ->
        List.to_tuple([table, address, :tuple | Tuple.to_list(value)])

      {_, {_, fields}} ->
        # The public storage callbacks also accept arbitrary opaque terms.
        List.to_tuple([table, address, {:opaque, value} | List.duplicate(nil, length(fields))])
    end
  end

  @doc "Restores the original term, preserving absent fields and explicit nil values."
  @spec unpack(tuple()) :: term()
  def unpack({_, _, value}), do: value

  def unpack(record) do
    case Tuple.to_list(record) do
      [table, _, {:map, present, extra} | values] ->
        {_, {:map, fields}} = Map.fetch!(@layouts, table)
        columns = fields |> Enum.zip(values) |> Map.new() |> Map.take(present)
        Map.merge(extra, columns)

      [_, _, :tuple | values] ->
        List.to_tuple(values)

      [_, _, {:opaque, value} | _] ->
        value
    end
  end

  @doc "Builds a match pattern for rows at the supplied address."
  @spec pattern(atom(), term()) :: tuple()
  def pattern(table, address) do
    {_, {_, fields}} = Map.fetch!(@layouts, table)
    List.to_tuple([table, address, :_ | List.duplicate(:_, length(fields))])
  end
end
