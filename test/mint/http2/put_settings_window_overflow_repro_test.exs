defmodule Mint.HTTP2.PutSettingsWindowOverflowReproTest do
  use ExUnit.Case, async: true

  import Mint.HTTP2.Frame, only: [settings: 1, window_update: 1]
  alias Mint.{HTTPError, HTTP2, HTTP2.Frame}

  @preface "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
  @max_window_size 2_147_483_647

  defp open_loopback_h2(opts \\ []) do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, packet: :raw])
    {:ok, port} = :inet.port(listen)

    parent = self()
    task =
      Task.async(fn ->
        {:ok, srv} = :gen_tcp.accept(listen, 2_000)
        :ok = :gen_tcp.controlling_process(srv, parent)
        :ok = :gen_tcp.close(listen)
        srv
      end)

    {:ok, client_sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false, packet: :raw])
    srv_sock = Task.await(task, 2_000)

    {:ok, conn} = HTTP2.initiate(:http, client_sock, "localhost", port, Keyword.merge([mode: :passive], opts))

    {:ok, preface} = :gen_tcp.recv(srv_sock, byte_size(@preface), 1_000)
    assert preface == @preface

    srv_settings = Frame.encode(settings(stream_id: 0, flags: 0, params: []))
    srv_ack = Frame.encode(settings(stream_id: 0, flags: 1, params: []))
    :ok = :gen_tcp.send(srv_sock, [srv_settings, srv_ack])

    {:ok, conn, []} = HTTP2.recv(conn, 0, 1_000)
    _initial_frames = drain_frames(srv_sock)

    {conn, srv_sock}
  end

  defp drain_frames(sock, acc \\ [], buf \\ <<>>) do
    case :gen_tcp.recv(sock, 0, 100) do
      {:ok, data} ->
        {frames, rem_buf} = decode_all(buf <> data, [])
        drain_frames(sock, acc ++ frames, rem_buf)

      {:error, :timeout} ->
        assert buf == <<>>
        acc
    end
  end

  defp decode_all(bin, acc) do
    case Frame.decode_next(bin) do
      {:ok, frame, rest} -> decode_all(rest, acc ++ [frame])
      :more -> {acc, bin}
    end
  end

  test "put_settings(:initial_window_size) must not overflow open stream receive window past 2^31-1 (RFC 9113 6.9.2)" do
    {conn, srv_sock} = open_loopback_h2(client_settings: [initial_window_size: 4_096])

    {:ok, conn, ref} = HTTP2.request(conn, "GET", "/", [], nil)
    {:ok, conn} = HTTP2.set_window_size(conn, {:request, ref}, @max_window_size)
    _ = drain_frames(srv_sock)

    case HTTP2.put_settings(conn, initial_window_size: 8_192) do
      {:error, _conn, %HTTPError{reason: {:flow_control_error, _}}} ->
        assert drain_frames(srv_sock) == []

      {:ok, conn} ->
        :ok = :gen_tcp.send(srv_sock, Frame.encode(settings(stream_id: 0, flags: 1, params: [])))
        {:ok, conn, []} = HTTP2.recv(conn, 0, 1_000)
        stream = conn.streams[3]

        assert stream.receive_window_size <= @max_window_size,
               "stream receive_window_size overflowed 2^31-1: #{stream.receive_window_size}"

        assert stream.receive_window_remaining <= @max_window_size,
               "stream receive_window_remaining overflowed 2^31-1: #{stream.receive_window_remaining}"
    end
  end
end
