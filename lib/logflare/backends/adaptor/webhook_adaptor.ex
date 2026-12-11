defmodule Logflare.Backends.Adaptor.WebhookAdaptor do
  @moduledoc """
  Backend adaptor for webhooks / HTTP posts.

  A number of other adaptors (_DataDog, Elastic, Loki, etc_) leverage this to handle the final HTTP transaction.

  ### Finch Pool Selection

  By default the pool will be selected automatically based on the `:http` configuration option.

  If you want to manually select a specific Finch pool, you can use the `:pool_name` option and provide the module name.


  ### Payload format

  The `:format` option selects the batch payload encoding:

  - `"json"` (default) - the batch is sent as a JSON array of event bodies.
  - `"ndjson"` - the batch is sent as newline-delimited JSON, one event body per
    line, with the `application/x-ndjson` content type. A user-configured
    `content-type` header takes precedence.

  Adaptors that set `:format_batch` bypass this option.

  ### Dynamic URL handling with URL Override

  This adaptor performs a merge on config that will prevent you from leveraging a dynamically generated URL configuration at runtime.
  To bypass this behavior, you can use the optional `:url_override` attribute.
  """

  use GenServer

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Adaptor.HttpBased.NdjsonFormatter
  alias Logflare.Backends.Adaptor.IdlePipeline
  alias Logflare.Backends.Backend
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.LogEvent
  alias Logflare.Utils
  alias Logflare.Utils.SSRF

  require Logger

  @behaviour Logflare.Backends.Adaptor

  # Sentinel value substituted for credentials by redact_config/1.
  @redacted_value Headers.redacted_value()

  @formats ["json", "ndjson"]
  @header_name ~r/\A[A-Za-z0-9!#$%&'*+.^_`|~-]+\z/

  @impl Logflare.Backends.Adaptor
  def start_link({source, backend} = args) do
    GenServer.start_link(__MODULE__, args,
      name: Backends.via_source(source, __MODULE__, backend),
      hibernate_after: 5_000
    )
  end

  @impl GenServer
  def init({source, backend}) do
    {:ok, _pipeline_pid} =
      if IdlePipeline.enabled?(:webhook) do
        DynamicPipeline.start_link(
          IdlePipeline.dynamic_pipeline_opts(source, backend, __MODULE__.Pipeline,
            config: backend.config
          )
        )
      else
        __MODULE__.Pipeline.start_link(%{
          config: backend.config,
          source: source,
          backend: backend
        })
      end

    {:ok, %{}}
  end

  @impl Logflare.Backends.Adaptor
  def cast_config(params, existing_config \\ %{}) do
    {existing_config,
     %{url: :string, headers: :map, http: :string, gzip: :boolean, format: :string}}
    |> Ecto.Changeset.cast(params, [:url, :headers, :http, :gzip, :format])
    |> unredact_credentials(existing_config)
    |> Logflare.Utils.default_field_value(:http, "http2")
    |> Logflare.Utils.default_field_value(:gzip, true)
    |> Logflare.Utils.default_field_value(:format, "json")
  end

  @doc """
  Restores the `:url` and `:headers` credentials a client submitted back in their
  redacted form, then canonicalizes header names to lower case.

  Shared with adaptors that wrap this one and reuse its `:url` and `:headers` config
  keys together with `redact_config/1`.
  """
  @spec unredact_credentials(Ecto.Changeset.t(), map()) :: Ecto.Changeset.t()
  def unredact_credentials(changeset, existing_config) do
    changeset
    |> unredact_headers(existing_config)
    |> unredact_url(existing_config)
    |> normalize_header_keys()
  end

  # Canonicalizes submitted header names to lower case so the stored config cannot
  # hold case-variant duplicates of the same header (e.g. "Content-Type" and
  # "content-type"). Runs after unredact_headers/2 so the REDACTED-sentinel restore
  # still matches the keys the client echoed back.
  defp normalize_header_keys(changeset) do
    case Ecto.Changeset.get_change(changeset, :headers) do
      nil -> changeset
      headers -> Ecto.Changeset.put_change(changeset, :headers, Headers.normalize_keys(headers))
    end
  end

  # Restores secret header values submitted back as the "REDACTED" sentinel.
  #
  # redact_config/1 masks secret headers (e.g. Authorization) when serializing a
  # backend, so clients never receive the real value. On update the client echoes
  # the sentinel back for unchanged headers; without this, casting would overwrite
  # the stored secret with the literal string "REDACTED". For each submitted header
  # still set to the sentinel we swap in the existing stored value (dropping it if
  # there is nothing to restore). Headers the user actually changed pass through.
  defp unredact_headers(changeset, existing_config) do
    with headers when not is_nil(headers) <- Ecto.Changeset.get_change(changeset, :headers),
         existing_headers <-
           Map.get(existing_config, :headers) || Map.get(existing_config, "headers") || %{} do
      # Look up existing values by normalized key: header names are case-insensitive,
      # and stored config predating normalize_keys/1 may use casing that differs from
      # the (possibly already normalized) submitted key. An exact match would drop the
      # stored secret in that case.
      normalized_existing = Headers.normalize_keys(existing_headers)

      restored =
        headers
        |> Enum.reduce(%{}, fn
          {key, @redacted_value}, acc ->
            replace_header_with_existing(acc, normalized_existing, key)

          {key, value}, acc ->
            Map.put(acc, key, value)
        end)

      Ecto.Changeset.put_change(changeset, :headers, restored)
    else
      _ -> changeset
    end
  end

  defp replace_header_with_existing(headers, normalized_existing, key) do
    case Map.get(normalized_existing, String.downcase(to_string(key))) do
      nil -> headers
      value -> Map.put(headers, key, value)
    end
  end

  # Preserve URL credentials when a client submits the redacted URL unchanged.
  # Comparing against the redacted stored URL prevents credentials from being
  # copied to a different destination when the user intentionally changes it.
  defp unredact_url(changeset, existing_config) do
    submitted_url = Ecto.Changeset.get_change(changeset, :url)
    existing_url = Map.get(existing_config, :url) || Map.get(existing_config, "url")

    if is_binary(existing_url) and submitted_url == redact_url_userinfo(existing_url) do
      Ecto.Changeset.put_change(changeset, :url, existing_url)
    else
      changeset
    end
  end

  @impl Logflare.Backends.Adaptor
  def validate_config(changeset) do
    changeset
    |> Ecto.Changeset.validate_required([:url])
    |> Ecto.Changeset.validate_format(:url, ~r/https?\:\/\/.+/)
    |> Ecto.Changeset.validate_inclusion(:http, ["http1", "http2"])
    |> Ecto.Changeset.validate_inclusion(:format, @formats)
    |> validate_headers()
    |> validate_no_ssrf()
  end

  @doc "Validates HTTP field names and string values in the headers map."
  @spec validate_headers(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_headers(changeset) do
    headers = Ecto.Changeset.get_field(changeset, :headers) || %{}

    cond do
      not Enum.all?(Map.keys(headers), &(is_binary(&1) and Regex.match?(@header_name, &1))) ->
        Ecto.Changeset.add_error(changeset, :headers, "names must be valid HTTP field names")

      not Enum.all?(Map.values(headers), &is_binary/1) ->
        Ecto.Changeset.add_error(changeset, :headers, "values must be strings")

      true ->
        changeset
    end
  end

  @doc """
  Validates an HTTP or HTTPS endpoint URL and rejects embedded credentials (userinfo).
  """
  @spec validate_http_url(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_http_url(changeset) do
    changeset = Ecto.Changeset.validate_required(changeset, [:url])

    if Keyword.has_key?(changeset.errors, :url) do
      changeset
    else
      url = Ecto.Changeset.get_field(changeset, :url)
      validate_http_url(changeset, url)
    end
  end

  defp validate_http_url(changeset, url) do
    case parse_http_url(url) do
      {:ok, %URI{userinfo: nil}} ->
        validate_no_ssrf(changeset)

      {:ok, %URI{}} ->
        # Finch ignores URL userinfo when building the request.
        Ecto.Changeset.add_error(
          changeset,
          :url,
          "remove credentials from the URL and use the Authorization header"
        )

      :error ->
        Ecto.Changeset.add_error(changeset, :url, "must be a valid HTTP or HTTPS URL with a host")
    end
  end

  defp parse_http_url(url) when is_binary(url) do
    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host, port: port} = uri}
      when scheme in ["http", "https"] and is_binary(host) and host != "" and port in 1..65_535 ->
        {:ok, uri}

      _ ->
        :error
    end
  end

  defp parse_http_url(_), do: :error

  @doc """
  Adds a `:url` error when the configured host is private, reserved or unresolvable.
  """
  @spec validate_no_ssrf(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_no_ssrf(changeset) do
    case Ecto.Changeset.get_field(changeset, :url) do
      nil ->
        changeset

      url ->
        host = URI.parse(url).host

        case SSRF.safe_resolve(host) do
          {:ok, _} -> changeset
          {:error, reason} -> Ecto.Changeset.add_error(changeset, :url, reason, validation: :ssrf)
        end
    end
  end

  @doc """
  Payload formats this adaptor supports.
  """
  @spec formats() :: [String.t()]
  def formats, do: @formats

  @doc """
  Sentinel rendered in place of a stored header value, so a decrypted secret never
  reaches the browser. `unredact_headers/2` restores the stored value when the
  sentinel is submitted back under an unchanged key.
  """
  @spec redacted_value() :: String.t()
  def redacted_value, do: @redacted_value

  @impl Logflare.Backends.Adaptor
  @spec transform_config(Backend.t()) :: map()
  def transform_config(%Backend{config: %{format: "ndjson"} = config} = backend) do
    config
    |> Map.put(:format_batch, &encode_ndjson(&1, backend_id: backend.id))
    |> Map.put(:headers, ndjson_headers(config))
  end

  def transform_config(%Backend{config: config}), do: config

  # Normalizes the stored header names before adding the content type. Header names
  # are case-insensitive, and config written before Headers.normalize_keys/1 (or
  # through a partial update that never casts :headers) can still hold "Content-Type".
  # Without the normalization both keys ship as separate headers.
  @spec ndjson_headers(map()) :: map()
  defp ndjson_headers(config) do
    (Map.get(config, :headers) || %{})
    |> Headers.normalize_keys()
    |> Map.put_new("content-type", "application/x-ndjson")
  end

  @doc """
  Builds HTTP/1 configuration for a Webhook pipeline with a custom batch formatter.
  """
  def http1_batch_config(url, headers, format_batch, opts \\ []) do
    %{
      url: url,
      headers: headers,
      format_batch: format_batch,
      gzip: Keyword.get(opts, :gzip, false),
      http: "http1"
    }
  end

  @doc """
  Builds the request body for a batch of log events.

  Uses the config's `:format_batch` function when one is set, and otherwise falls
  back to the list of event bodies. A formatter can return `:skip` to discard a batch quietly.
  """
  @spec format_payload(map(), [LogEvent.t()]) :: term()
  def format_payload(config, events) do
    case Map.get(config, :format_batch) do
      nil -> Enum.map(events, & &1.body)
      format_batch -> format_batch.(events)
    end
  end

  @spec encode_ndjson([LogEvent.t()], keyword()) :: binary()
  defp encode_ndjson(events, metadata) do
    events
    |> NdjsonFormatter.encode(metadata)
    |> IO.iodata_to_binary()
  end

  @impl Logflare.Backends.Adaptor
  def redact_config(config) do
    config
    |> Map.update(:headers, %{}, &Headers.redact/1)
    |> Map.update(:url, nil, &redact_url_userinfo/1)
  end

  @impl Logflare.Backends.Adaptor
  def sanitize_config_for_display(config) do
    config
    |> Adaptor.mask_config_values(except: [:url, :http, :gzip, :format])
    |> Map.update(:url, nil, &redact_url_userinfo/1)
  end

  defp redact_url_userinfo(url) when is_binary(url) do
    case URI.parse(url) do
      %URI{userinfo: nil} -> url
      uri -> URI.to_string(%{uri | userinfo: @redacted_value})
    end
  end

  defp redact_url_userinfo(url), do: url

  @impl Logflare.Backends.Adaptor
  @spec test_connection(Backend.t()) :: :ok | {:error, term()}
  def test_connection(%Backend{} = backend) do
    config = transform_config(backend)

    test_connection(%{backend | config: config}, format_payload(config, []))
  end

  @doc """
  Tests connectivity by sending a custom probe `body` to the configured URL.

  Used by adaptors that wrap `WebhookAdaptor` (e.g. `LokiAdaptor`,
  `IncidentioAdaptor`) to share HTTP plumbing while choosing a payload shape
  the receiver will accept.
  """
  @spec test_connection(Backend.t(), term()) ::
          :ok
          | {:error,
             :http_client_error | :http_server_error | :http_unknown_error | :unknown_error}
  def test_connection(%Backend{config: config, id: backend_id, user_id: user_id}, body) do
    response =
      __MODULE__.Client.send(
        url: config.url,
        body: body,
        headers: Map.get(config, :headers, %{}),
        http: Map.get(config, :http),
        gzip: Map.get(config, :gzip, true)
      )

    case response do
      {:ok, %Tesla.Env{status: status}} when status in 200..299 ->
        :ok

      {:ok, %Tesla.Env{status: status, body: resp_body}} when status in 400..499 ->
        Logger.warning(
          "Client error when testing HTTP Webhook backend connection: #{status} #{inspect(resp_body)}",
          backend_id: backend_id,
          user_id: user_id
        )

        {:error, :http_client_error}

      {:ok, %Tesla.Env{status: status, body: resp_body}} when status in 500..599 ->
        Logger.warning(
          "Server error when testing HTTP Webhook backend connection: #{status} #{inspect(resp_body)}",
          backend_id: backend_id,
          user_id: user_id
        )

        {:error, :http_server_error}

      {:ok, %Tesla.Env{status: status, body: resp_body}} ->
        Logger.warning(
          "Unknown http error #{status} when testing HTTP Webhook backend connection: #{inspect(resp_body)}",
          backend_id: backend_id,
          user_id: user_id
        )

        {:error, :http_unknown_error}

      {:error, reason} ->
        Logger.warning(
          "Request error when testing HTTP Webhook backend connection: #{inspect(reason)}",
          backend_id: backend_id,
          user_id: user_id
        )

        {:error, :unknown_error}
    end
  end

  # HTTP Client
  defmodule Client do
    @moduledoc false
    alias Logflare.Backends.Adaptor.HttpBased.EgressTracer
    alias Logflare.Backends.Adaptor.HttpBased.Headers
    alias Logflare.Backends.Adaptor.HttpBased.SSRFProtection
    use Tesla, docs: false

    defguardp is_possible_pool(value)
              when not is_nil(value) and not is_boolean(value) and is_atom(value)

    def send(opts) do
      http_opt = Keyword.get(opts, :http)
      pool_name = Keyword.get(opts, :pool_name)

      adaptor =
        cond do
          is_possible_pool(pool_name) ->
            {Tesla.Adapter.Finch, name: pool_name, receive_timeout: 5_000, request_timeout: 5_000}

          http_opt == "http2" ->
            {Tesla.Adapter.Finch,
             name: Logflare.FinchDefault, receive_timeout: 5_000, request_timeout: 5_000}

          true ->
            {Tesla.Adapter.Finch,
             name: Logflare.FinchDefaultHttp1, receive_timeout: 5_000, request_timeout: 5_000}
        end

      reserved = reserved_header_names(opts)

      opts =
        opts
        |> Keyword.put_new(:method, :post)
        |> Keyword.update(:headers, [], &Headers.drop_reserved(&1, reserved))

      Tesla.client(
        [
          Tesla.Middleware.Telemetry,
          Tesla.Middleware.JSON,
          if(opts[:gzip], do: {Tesla.Middleware.CompressRequest, format: "gzip"}),
          SSRFProtection,
          EgressTracer
        ]
        |> Enum.filter(& &1),
        adaptor
      )
      |> request(opts)
    end

    # Header names the client's own middleware will set for this request, so they
    # must be dropped from user-supplied headers to avoid duplicates (see
    # `Headers.drop_reserved/2`). `content-type` is only owned when the JSON
    # middleware will actually encode the body — for binary payloads (e.g. NDJSON)
    # it is skipped, and a custom content-type must survive. `content-encoding` is
    # owned whenever gzip compression is enabled.
    @spec reserved_header_names(keyword()) :: [String.t()]
    defp reserved_header_names(opts) do
      content_type = if json_encodable?(opts[:body]), do: ["content-type"], else: []
      content_encoding = if opts[:gzip], do: ["content-encoding"], else: []
      content_type ++ content_encoding
    end

    # Mirrors Tesla.Middleware.JSON's encodability check: only non-binary,
    # non-multipart bodies get JSON-encoded (and thus a content-type header) set.
    @spec json_encodable?(term()) :: boolean()
    defp json_encodable?(nil), do: false
    defp json_encodable?(body) when is_binary(body), do: false
    defp json_encodable?(%Tesla.Multipart{}), do: false
    defp json_encodable?(_), do: true
  end

  # Broadway Pipeline
  defmodule Pipeline do
    @moduledoc false
    use Broadway

    import Logflare.Utils.Guards, only: [is_atom_value: 1]

    require Logger

    alias Broadway.Message
    alias Logflare.Backends.Adaptor.WebhookAdaptor
    alias Logflare.Backends.Adaptor.WebhookAdaptor.Client
    alias Logflare.Backends.Backend
    alias Logflare.Backends.BufferProducer

    @batch_timeout if Application.compile_env(:logflare, :env) == :test, do: 10, else: 1_000
    @producer_interval if Application.compile_env(:logflare, :env) == :test, do: 10, else: 1_000

    @spec start_link(map() | keyword()) :: Broadway.on_start()
    def start_link(%{} = args) do
      name = Backends.via_source(args.source, __MODULE__, args.backend)
      start_pipeline(args, name, false)
    end

    def start_link(opts) when is_list(opts) do
      start_pipeline(Map.new(opts), Keyword.fetch!(opts, :name), true)
    end

    @spec start_pipeline(map(), tuple(), boolean()) :: Broadway.on_start()
    defp start_pipeline(args, name, track_activity?) do
      Broadway.start_link(__MODULE__,
        name: name,
        hibernate_after: 5_000,
        spawn_opt: [
          fullsweep_after: 10
        ],
        producer: [
          module:
            {BufferProducer,
             [
               backend_id: Map.get(args.backend || %{}, :id),
               source_id: args.source.id,
               track_activity: track_activity?,
               interval: @producer_interval
             ]},
          transformer: {__MODULE__, :transform, []},
          concurrency: 1
        ],
        processors: [
          default: [concurrency: 3, min_demand: 1]
        ],
        batchers: [
          http: [concurrency: 6, batch_size: 250, batch_timeout: @batch_timeout]
        ],
        context: %{
          telemetry_tags: %{backend_type: backend_type(args.backend)},
          startup_config: args.config,
          source_id: args.source.id,
          backend_id: Map.get(args.backend || %{}, :id),
          source_token: args.source.token,
          backend_token: Map.get(args.backend || %{}, :token),
          user_id: args.source.user_id
        }
      )
    end

    @spec backend_type(Backend.t() | nil) :: atom()
    defp backend_type(%Backend{type: type}) when is_atom_value(type), do: type
    defp backend_type(_backend), do: :webhook

    # see the implementation for Backends.via_source/2 for how tuples are used to identify child processes
    def process_name({:via, module, {registry, identifier}}, base_name) do
      new_identifier = Utils.append_to_tuple(identifier, base_name)
      {:via, module, {registry, new_identifier}}
    end

    def handle_message(_processor_name, message, _context) do
      message
      |> Message.put_batcher(:http)
    end

    def handle_batch(:http, messages, batch_info, context) do
      :telemetry.execute(
        [:logflare, :backends, :pipeline, :handle_batch],
        %{batch_size: batch_info.size, batch_trigger: batch_info.trigger},
        context.telemetry_tags
      )

      %{metadata: backend_metadata} = backend = Backends.Cache.get_backend(context.backend_id)
      config = Backends.Adaptor.get_backend_config(backend)

      events = for %{data: le} <- messages, do: le
      payload = WebhookAdaptor.format_payload(config, events)

      case payload do
        :skip ->
          :ok

        empty when empty in ["", []] ->
          Logger.warning(
            "Skipped webhook batch: all #{length(messages)} log events were dropped",
            source_id: context.source_id,
            backend_id: context.backend_id
          )

        payload ->
          case process_data(payload, config, backend_metadata, context) do
            {:error, {Tesla.Middleware.JSON, :encode, _reason}} ->
              Logger.warning(
                "Dropped #{length(messages)} log events from webhook batch: JSON encoding failed",
                source_id: context.source_id,
                backend_id: context.backend_id
              )

            _ ->
              :ok
          end
      end

      messages
    end

    defp process_data(payload, config, backend_metadata, context) do
      backend_meta =
        for {k, v} <- backend_metadata || %{}, into: %{} do
          {"backend.#{k}", v}
        end

      Client.send(
        # if a `url_override` key is available in the merged config, use that before falling back to `url`
        url: Map.get(config, :url_override, config.url),
        pool_override: Map.get(config, :pool_override),
        body: payload,
        headers: config[:headers] || %{},
        gzip: Map.get(config, :gzip, true),
        opts: [
          # metadata map will get set as OTEL attributes in EgressTracer
          metadata:
            %{
              "source_id" => context[:source_id],
              "source_uuid" => context[:source_token],
              "backend_id" => context[:backend_id],
              "backend_uuid" => context[:backend_token],
              "user_id" => context[:user_id]
            }
            |> Map.merge(backend_meta)
        ],
        http: config[:http]
      )
    end

    # Broadway transformer for custom producer
    def transform(event, _opts) do
      %Message{
        data: event,
        acknowledger: {__MODULE__, :ack_id, :ack_data}
      }
    end

    @doc """
    Merges configs and handles headers.

    Keys in maps in the second argument always overwrite the
    keys in maps in the first argument, even when nested.

    ## Examples

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{}, %{})
      %{}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{headers: %{"one" => "one-value"}}, %{headers: %{"one" => "two-value"}})
      %{headers: %{"one" => "two-value"}}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{"username" => "me", "password" => "god"}, %{headers: %{"one" => "two-value"}})
      %{"username" => "me", "password" => "god", headers: %{"one" => "two-value"}}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{username: "me", password: "god"}, %{headers: %{"one" => "two-value"}})
      %{username: "me", password: "god", headers: %{"one" => "two-value"}}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{username: "me", password: "god", headers: %{"one" => "one-value"}}, %{headers: %{"one" => "two-value"}})
      %{username: "me", password: "god", headers: %{"one" => "two-value"}}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{username: "me", password: "god", headers: %{"one" => "one-value"}}, %{headers: %{}})
      %{username: "me", password: "god", headers: %{"one" => "one-value"}}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{"username" => "me", "password" => "god"}, %{"username" => "me", "password" => "another-god"})
      %{"username" => "me", "password" => "another-god"}

      iex> Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline.merge_configs(%{"username" => "me", "password" => "god"}, %{"username" => "me", "password" => "another-god"})
      %{"username" => "me", "password" => "another-god"}

    """
    def merge_configs(config_1, config_2) when is_map(config_1) and is_map(config_2) do
      Map.merge(config_1, config_2, fn
        :headers, v1, v2 ->
          Map.merge(v1, v2)

        _key, _v1, v2 ->
          v2
      end)
    end

    def ack(_ack_ref, _successful, _failed) do
      # TODO: re-queue failed
    end
  end
end
