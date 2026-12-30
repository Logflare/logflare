defmodule Logflare.Backends.Adaptor.HttpBased.Client do
  @moduledoc """
  A helper module for building HTTP Based Adaptors based on `Tesla`,
  designed for `Logflare.Backends.Adaptor.HttpBased.Pipeline`.

  A module-based formatter that sets request headers should export
  `reserved_headers/0` with the header names it owns. `new/1` removes
  user-supplied copies of those headers case-insensitively before building the
  client. Adaptors that forward user headers must use this contract or remove
  their transport-owned headers per request.
  """

  alias Logflare.LogEvent
  alias Logflare.Backends.Adaptor.HttpBased.EgressTracer
  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Adaptor.HttpBased.LogEventTransformer
  alias Logflare.Backends.Adaptor.HttpBased.SSRFProtection
  alias Logflare.Backends.Backend
  alias Logflare.Sources.Source
  alias Logflare.Utils.SSRF

  @type t() :: Tesla.Client.t()

  @type opts :: [option()]

  @type option ::
          {:url, binary()}
          | {:query, Tesla.Env.query()}
          | {:token, binary()}
          | {:gzip, boolean()}
          | {:json, boolean()}
          | {:headers, %{String.t() => String.t()} | Tesla.Env.headers()}
          | {:basic_auth, [username: binary(), password: binary()]}
          | {:formatter, Tesla.Client.middleware()}
          | {:formatter_opts, keyword()}
          | {:pool_name, atom()}
          | {:http2, boolean()}
          | {:ssrf, boolean()}

  defguardp is_possible_pool(value)
            when not is_nil(value) and not is_boolean(value) and is_atom(value)

  @doc """
  Helper for building a `Tesla.Client` with appropriate middlewares & adapter.

  Default formatter transforms LogEvents into their bodies when passed as request body,
  later handled by JSON encoder.

  ## Options

  * `:url` - Sets the base URL for all requests.
  * `:query` - Sets query parameters to be added to all requests.
  * `:token` - Sets a bearer token for authentication.
  * `:gzip` - Enables gzip compression for request bodies.
  * `:json` - Enables JSON encoding for request bodies and decoding for response bodies. Defaults to `true`.
  * `:headers` - Sets headers to be added to all requests.
  * `:basic_auth` - Sets basic authentication credentials.
  * `:formatter` - A custom formatter for the request body. Defaults to `#{inspect(LogEventTransformer)}`.
    Formatters that set request headers should export `reserved_headers/0` so
    user-supplied copies are removed. In particular, a formatter that owns
    `content-type` should return `["content-type"]`.
  * `:formatter_opts` - Options passed to the formatter middleware. Omitted when unset,
    so a formatter that takes no options stays a bare module.
  * `:pool_name` - An override for the name of the Finch pool to use for requests.
  * `:http2` - Whether to use HTTP/2. Defaults to `true`.
  * `:ssrf` - Whether to resolve the destination host through
    `#{inspect(SSRFProtection)}`, rejecting private or reserved addresses.
    Defaults to `#{inspect(SSRF)}.public_addresses_only?/0`.
  """
  @spec new(opts()) :: t()
  def new(opts \\ []) do
    headers = Headers.drop_reserved(opts[:headers] || %{}, reserved_header_names(opts))

    Tesla.client(
      [
        Tesla.Middleware.Telemetry,
        opts[:url] && {Tesla.Middleware.BaseUrl, opts[:url]},
        opts[:query] && {Tesla.Middleware.Query, opts[:query]},
        opts[:token] && {Tesla.Middleware.BearerAuth, token: opts[:token]},
        opts[:basic_auth] && {Tesla.Middleware.BasicAuth, opts[:basic_auth]},
        headers_middleware(headers),
        formatter_middleware(opts),
        Keyword.get(opts, :json, true) && Tesla.Middleware.JSON,
        opts[:gzip] && {Tesla.Middleware.CompressRequest, format: "gzip"},
        Keyword.get_lazy(opts, :ssrf, &SSRF.public_addresses_only?/0) &&
          {SSRFProtection, on_unresolved: :continue},
        EgressTracer
      ]
      |> Enum.filter(& &1),
      adapter_config(Keyword.get(opts, :http2, true), opts[:pool_name])
    )
  end

  @spec formatter_middleware(opts()) :: module() | {module(), keyword()}
  defp formatter_middleware(opts) do
    formatter = Keyword.get(opts, :formatter, LogEventTransformer)

    case Keyword.get(opts, :formatter_opts) do
      nil -> formatter
      formatter_opts -> {formatter, formatter_opts}
    end
  end

  # Header names the middleware will set, so they must be dropped from
  # user-supplied headers to avoid duplicates (see `Headers.drop_reserved/2`).
  #
  # `content-type` cannot be inferred from `Tesla.Middleware.JSON` here: the request
  # body is not available at client-build time, so we cannot tell whether the JSON
  # middleware will encode it and own the header. Instead, a formatter that sets
  # `content-type` itself (e.g. the protobuf/envelope formatters) declares ownership
  # via an optional `reserved_headers/0`, and we drop those names regardless of body.
  @spec reserved_header_names(opts()) :: [String.t()]
  defp reserved_header_names(opts) do
    encoding = if opts[:gzip], do: ["content-encoding"], else: []
    auth = if opts[:token] || opts[:basic_auth], do: ["authorization"], else: []
    formatter = formatter_reserved_headers(Keyword.get(opts, :formatter, LogEventTransformer))
    encoding ++ auth ++ formatter
  end

  @spec formatter_reserved_headers(Tesla.Client.middleware()) :: [String.t()]
  defp formatter_reserved_headers({module, _opts}), do: formatter_reserved_headers(module)

  defp formatter_reserved_headers(module) when is_atom(module) do
    if Code.ensure_loaded?(module) and function_exported?(module, :reserved_headers, 0) do
      module.reserved_headers()
    else
      []
    end
  end

  defp formatter_reserved_headers(_), do: []

  def headers_middleware(nil), do: nil
  def headers_middleware([]), do: nil

  def headers_middleware(headers) when is_map(headers),
    do: headers_middleware(Map.to_list(headers))

  def headers_middleware(headers), do: {Tesla.Middleware.Headers, headers}

  defp adapter_config(http2?, pool_name) do
    cond do
      is_possible_pool(pool_name) ->
        {Tesla.Adapter.Finch, name: pool_name, receive_timeout: 5_000, request_timeout: 5_000}

      http2? ->
        {Tesla.Adapter.Finch,
         name: Logflare.FinchDefault, receive_timeout: 5_000, request_timeout: 5_000}

      true ->
        {Tesla.Adapter.Finch,
         name: Logflare.FinchDefaultHttp1, receive_timeout: 5_000, request_timeout: 5_000}
    end
  end

  @spec send_events(module(), [LogEvent.t()], Backend.t(), Source.t() | nil, map()) ::
          Tesla.Env.result()
  def send_events(module, events, backend, source \\ nil, metadata \\ %{}) do
    metadata =
      (backend.metadata || %{})
      |> Map.new(fn {k, v} -> {"backend.#{k}", v} end)
      |> Map.merge(metadata)

    # Ensure remote call to new/0 to allow mocking
    backend
    |> module.client_opts()
    |> __MODULE__.new()
    |> Tesla.request(
      method: :post,
      url: "",
      body: events,
      opts: [metadata: metadata, source: source]
    )
  end

  @doc """
  Describes a request error for logs, traces and connection test results.

  Errors can carry request headers or the response, so only the error module and the atoms
  that name the reason are kept.
  """
  @spec describe_error(term()) :: String.t()
  def describe_error({middleware, operation, _reason})
      when is_atom(middleware) and is_atom(operation),
      do: "#{inspect(middleware)} #{operation} error"

  def describe_error(%module{reason: reason}),
    do: Enum.join([inspect(module) | reason_names(reason)], " ")

  def describe_error(reason) when is_binary(reason), do: reason

  def describe_error(reason) do
    case reason_names(reason) do
      [] -> "request error"
      names -> Enum.join(names, " ")
    end
  end

  @spec reason_names(term()) :: [String.t()]
  defp reason_names(reason) when is_atom(reason), do: [inspect(reason)]

  defp reason_names(reason) when is_tuple(reason) and tuple_size(reason) > 1,
    do: reason_names(elem(reason, 0)) ++ nested_reason_names(elem(reason, 1))

  defp reason_names(_reason), do: []

  defp nested_reason_names(reason) when is_atom(reason) or is_tuple(reason),
    do: reason_names(reason)

  defp nested_reason_names(_reason), do: []

  @doc """
  Callback providing options for `new/1`, allowing to create the client.
  """
  @callback client_opts(Backend.t()) :: opts()
end
