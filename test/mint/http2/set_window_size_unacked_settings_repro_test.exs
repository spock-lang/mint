defmodule Mint.HTTP2.SetWindowSizeUnackedSettingsReproTest do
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

  test "set_window_size/3 while put_settings(:initial_window_size) is unacked must not double-count or overflow 2^31-1" do
    {conn, srv_sock} = open_loopback_h2(client_settings: [initial_window_size: 4_096])

    {:ok, conn, ref} = HTTP2.request(conn, "GET", "/", [], nil)
    _ = drain_frames(srv_sock)

    {:ok, conn} = HTTP2.put_settings(conn, initial_window_size: @max_window_size)
    result = HTTP2.set_window_size(conn, {:request, ref}, 1_048_576)

    frames = drain_frames(srv_sock)

    final_server_win =
      Enum.reduce(frames, {4_096, 4_096}, fn
        settings(params: params), {iws, swin} ->
          case Keyword.get(params, :initial_window_size) do
            nil -> {iws, swin}
            new_iws -> {new_iws, swin + (new_iws - iws)}
          end

        window_update(stream_id: 3, window_size_increment: inc), {iws, swin} ->
          {iws, swin + inc}

        _, acc ->
          acc
      end)
      |> elem(1)

    assert final_server_win <= @max_window_size,
           "server stream 3 send window overflowed 2^31-1 on wire: #{final_server_win} (frames: #{inspect(frames)})"

    assert {:error, _conn, %HTTPError{reason: {:window_size_too_small, @max_window_size, 1_048_576}}} = result
  end
end
