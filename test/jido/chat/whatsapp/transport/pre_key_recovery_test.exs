defmodule Jido.Chat.WhatsApp.Transport.PreKeyRecoveryTest do
  use Jido.Chat.WhatsApp.RuntimeCase, async: false

  alias Amarula.Connection.PreKeyOps
  alias Amarula.Protocol.Signal.{DecryptError, PreKeys, SessionBuilder, SessionRecord}
  alias Amarula.Protocol.Socket.IQ
  alias Jido.Chat.WhatsApp.Storage.Temporary

  test "a full server pool and missing local counters do not trigger a refill" do
    count = PreKeys.initial_pre_key_count()
    target = PreKeyOps.upload_target(count)
    with_counter = %{next_pre_key_id: 8, first_unuploaded_pre_key_id: 8, pre_keys: %{}}

    assert PreKeyOps.upload_needed?(count, target, with_counter)
    refute PreKeyOps.upload_needed?(count, target, %{})
    assert PreKeyOps.upload_needed?(0, PreKeyOps.upload_target(0), %{})
  end

  test "a first message referencing a lost key follows the duplicate path" do
    incoming = %{base_key: <<1>>, pre_key_id: 7}
    store = %{load_pre_key: fn 7 -> nil end}

    error =
      assert_raise DecryptError, fn ->
        SessionBuilder.init_incoming(SessionRecord.new(), incoming, store)
      end

    assert error.reason == :key_unavailable
    assert Amarula.Connection.duplicate_decrypt_error?([error])
  end

  for kind <- [:prekey_count, :prekey_upload] do
    @tag capture_log: true
    test "a #{kind} timeout can still signal open" do
      profile = "offline-prekeys-#{System.unique_integer([:positive])}"
      temporary = start_supervised!({Temporary, profile: profile})
      {:ok, conn} = Amarula.Testing.start_offline(profile: profile, storage: {Temporary, pid: temporary})
      on_exit(fn -> Amarula.stop(conn) end)

      # Drive the login continuation directly because offline startup skips the handshake.
      :sys.replace_state(conn, fn state ->
        %{state | pending_iqs: IQ.track(state.pending_iqs, "probe", unquote(kind), make_ref())}
      end)

      refute_received {:amarula, :connection_update, %{connection: :open}}
      send(conn, {:iq_timeout, "probe"})
      assert_receive {:amarula, :connection_update, %{connection: :open}}, 1_000
    end
  end
end
