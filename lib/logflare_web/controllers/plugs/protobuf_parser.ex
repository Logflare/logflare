defmodule LogflareWeb.ProtobufParser do
  @moduledoc """
  Parses protobuf request body

  Requires the protobuf schema to be assigned to the connection.
  """

  @behaviour Plug.Parsers

  @id_keys ~w(traceId spanId parentSpanId trace_id span_id parent_span_id)

  def init(opts) do
    {body_reader, opts} = Keyword.pop(opts, :body_reader, {Plug.Conn, :read_body, []})
    {body_reader, opts}
  end

  def parse(conn, "application", "x-protobuf", _headers, {{mod, fun, args}, _opts}) do
    conn
    |> then(&apply(mod, fun, [&1 | args]))
    |> decode(:protobuf)
  end

  def parse(conn, "application", "json", _headers, {{mod, fun, args}, _opts}) do
    conn
    |> then(&apply(mod, fun, [&1 | args]))
    |> decode(:json)
  end

  @doc false
  def parse(conn, _type, _subtype, _headers, _opts) do
    {:next, conn}
  end

  def decode({:ok, <<>>, conn}, _type) do
    {:ok, %{}, conn}
  end

  def decode({:ok, body, conn}, :protobuf) do
    protobuf_schema = Map.fetch!(conn.assigns, :protobuf_schema)
    {:ok, protobuf_schema.decode(body), conn}
  rescue
    e ->
      reraise Plug.Parsers.ParseError, [exception: e], __STACKTRACE__
  end

  def decode({:ok, body, conn}, :json) do
    protobuf_schema = Map.fetch!(conn.assigns, :protobuf_schema)

    {:ok, data} =
      body
      |> Jason.decode!()
      |> hex_ids_to_base64()
      |> Protobuf.JSON.from_decoded(protobuf_schema)

    {:ok, data, conn}
  rescue
    e ->
      reraise Plug.Parsers.ParseError, [exception: e], __STACKTRACE__
  end

  def decode({:more, _, conn}, _type) do
    {:error, :too_large, conn}
  end

  def decode({:error, :timeout}, _type) do
    raise Plug.TimeoutError
  end

  def decode({:error, _}, _type) do
    raise Plug.BadRequestError
  end

  # OTLP/JSON sends trace and span ids as hex, where protobuf JSON expects base64.
  # Hex ids are 32 or 16 characters and base64 ones 24 or 12, so neither is mistaken
  # for the other and base64 senders keep working.
  defp hex_ids_to_base64(map) when is_map(map) do
    Map.new(map, fn
      {key, value} when key in @id_keys -> {key, hex_id_to_base64(value)}
      {key, value} -> {key, hex_ids_to_base64(value)}
    end)
  end

  defp hex_ids_to_base64(list) when is_list(list), do: Enum.map(list, &hex_ids_to_base64/1)
  defp hex_ids_to_base64(value), do: value

  defp hex_id_to_base64(value) when is_binary(value) and byte_size(value) in [16, 32] do
    case Base.decode16(value, case: :mixed) do
      {:ok, id} -> Base.encode64(id)
      :error -> value
    end
  end

  defp hex_id_to_base64(value), do: value
end
