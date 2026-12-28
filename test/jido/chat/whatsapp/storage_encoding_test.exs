defmodule Jido.Chat.WhatsApp.StorageEncodingTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Jido.Chat.WhatsApp.Storage.Request

  property "batch encoding preserves protocol keys and values in the durable format" do
    check all(records <- map_of(binary(max_length: 32), term(), max_length: 12)) do
      snapshot = Map.new(records, fn {key, value} -> {{:creds, key}, value} end)
      encoded = Request.encode_records(snapshot)

      decoded =
        Map.new(encoded, fn {{"creds", key}, value} ->
          {key |> Base.decode64!() |> :erlang.binary_to_term([:safe]),
           value |> Base.decode64!() |> :erlang.binary_to_term([:safe])}
        end)

      assert decoded === records
    end
  end

  test "host records reject compressed terms, trailing bytes and unknown atoms" do
    name = "untrusted_routed_atom_#{System.unique_integer([:positive])}"
    unknown_atom = <<131, 119, byte_size(name), name::binary>>
    compressed = :erlang.term_to_binary(String.duplicate("x", 512), [:compressed])
    assert <<131, 80, _::binary>> = compressed
    trailing = :erlang.term_to_binary(:self) <> <<0>>

    for bytes <- [unknown_atom, compressed, trailing] do
      assert {:error, :invalid_state} = Request.decode(Base.encode64(bytes))
    end
  end
end
