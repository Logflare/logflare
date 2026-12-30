defmodule Logflare.Repo.ConnectionOptions do
  @moduledoc """
  Resolves connection options shared by the primary repository and read replicas.
  """

  require Logger

  alias Logflare.Repo.AwsIam
  alias Logflare.Repo.Replicas
  alias Logflare.Utils

  @epgsql_connection_keys [:hostname, :port, :username, :database, :socket_options, :ssl]
  @ecto_repo_only_options [
    :log,
    :migration_repo,
    :name,
    :otp_app,
    :pool,
    :pool_count,
    :pool_size,
    :queue_interval,
    :queue_target,
    :start_apps_before_migration,
    :telemetry_prefix
  ]
  @sensitive_url_query_params ~w(password url)
  @replication_url_auth_options [:password, :configure, :logflare_auth, :ssl]
  @unescaped_url_reason "reserved characters in the username, password or query values must be percent-encoded"

  @type role :: :primary | :replica

  @spec prepare(keyword(), role()) :: keyword()
  def prepare(config, role) when role in [:primary, :replica] do
    config = resolve_url!(config)
    {auth, config} = Keyword.pop(config, :logflare_auth)
    {aws_region, config} = Keyword.pop(config, :logflare_aws_region)

    config
    |> prepare_auth(auth, aws_region)
    |> prepare_role(role)
  end

  @doc false
  @spec normalize_url_options(keyword()) :: {:ok, keyword()} | {:error, String.t()}
  def normalize_url_options(config) do
    {auth, config} = Keyword.pop(config, :auth)
    {aws_region, config} = Keyword.pop(config, :aws_region)

    with {:ok, config} <- reject_nested_url(config),
         {:ok, config} <- put_auth(config, auth),
         {:ok, config} <- put_aws_region(config, aws_region) do
      {:ok, config}
    end
  end

  @doc """
  Prepares a single direct Postgrex connection from the primary repository config.

  Ecto repository and pool options are removed so clients such as the cluster
  strategy cannot inherit the primary repository's pool size or registration.
  """
  @spec prepare_postgrex(keyword()) :: keyword()
  def prepare_postgrex(config) do
    config
    |> prepare(:primary)
    |> Keyword.drop(@ecto_repo_only_options)
  end

  @doc """
  Prepares primary connection options for epgsql-based clients.

  Connection callbacks resolve epgsql's fixed connection options once, then run
  again during authentication to refresh the password. A callback cannot change
  those fixed options after initialization.
  """
  @spec prepare_epgsql(keyword()) :: map()
  def prepare_epgsql(config) do
    {config, password} = config |> prepare(:primary) |> prepare_epgsql_config()
    hostname = Keyword.fetch!(config, :hostname)

    %{}
    |> put_present(:host, String.to_charlist(hostname))
    |> put_present(:port, config[:port])
    |> put_present(:username, config[:username])
    |> put_present(:database, config[:database])
    |> put_present(:password, password)
    |> put_present(:tcp_opts, config[:socket_options])
    |> put_epgsql_ssl(config[:ssl], hostname)
  end

  @doc """
  Parses a `LOGFLARE_CACHE_BUSTER_DB_URL` value into connection options.

  The value uses the `LOGFLARE_READ_REPLICAS` entry format. Raises `ArgumentError` for an
  invalid value, and for an RDS Proxy host, because RDS Proxy does not support replication
  connections.
  """
  @spec parse_replication_url!(String.t()) :: keyword()
  def parse_replication_url!(url) do
    {_key, url_options} = Replicas.parse!(url, "LOGFLARE_CACHE_BUSTER_DB_URL")
    ensure_replication_host!(url_options)
  end

  @doc """
  Prepares epgsql connection options for a logical replication client.

  `config` is the unprepared primary repository config. Without replication URL options,
  this is `prepare_epgsql/1`. Replication URL options from `parse_replication_url!/1`
  replace the primary host and port. When they set `auth` or a password, the primary
  password, authentication and SSL options are dropped, so primary client certificates
  never reach the replication host. Otherwise the replication connection inherits them.
  `ssl=true` trusts the system CA certificates plus the AWS RDS CA bundle.
  """
  @spec prepare_replication_epgsql(keyword(), keyword() | nil) :: map()
  def prepare_replication_epgsql(config, nil), do: prepare_epgsql(config)

  def prepare_replication_epgsql(config, url_options) when is_list(url_options) do
    config
    |> resolve_url!()
    |> Keyword.drop([:hostname, :port])
    |> drop_replaced_auth(url_options)
    |> merge_replication_url_options(url_options)
    |> prepare_epgsql()
  end

  defp drop_replaced_auth(config, url_options) do
    if Keyword.has_key?(url_options, :logflare_auth),
      do: Keyword.drop(config, @replication_url_auth_options),
      else: config
  end

  defp merge_replication_url_options(config, url_options) do
    url_options = if is_list(config[:ssl]), do: url_options, else: trust_rds_ca(url_options)

    config
    |> trust_rds_ca()
    |> merge_url_options(url_options)
  end

  defp trust_rds_ca(options) do
    if options[:ssl] == true,
      do: Keyword.put(options, :ssl, verify: :verify_peer, cacerts: AwsIam.trusted_cacerts()),
      else: options
  end

  defp ensure_replication_host!(url_options) do
    hostname = url_options |> Keyword.fetch!(:hostname) |> String.downcase()

    if String.contains?(hostname, ".proxy-") do
      raise ArgumentError,
            "LOGFLARE_CACHE_BUSTER_DB_URL host #{inspect(hostname)} is an RDS Proxy endpoint; " <>
              "RDS Proxy does not support replication connections, use the cluster writer endpoint"
    else
      url_options
    end
  end

  defp prepare_epgsql_config(config) do
    case config[:configure] do
      nil ->
        {config, config[:password]}

      {AwsIam, :configure, [region, previous_configure]} ->
        prepared = AwsIam.configure_options(config, previous_configure)

        password = fn ->
          configured = AwsIam.configure(config, region, previous_configure)
          ensure_epgsql_connection_unchanged!(prepared, configured)
          Keyword.fetch!(configured, :password)
        end

        {prepared, password}

      configure ->
        prepared = run_configure(config, configure)

        password = fn ->
          configured = run_configure(config, configure)
          ensure_epgsql_connection_unchanged!(prepared, configured)
          Keyword.fetch!(configured, :password)
        end

        {prepared, password}
    end
  end

  defp ensure_epgsql_connection_unchanged!(prepared, configured) do
    case Enum.find(@epgsql_connection_keys, &(prepared[&1] != configured[&1])) do
      nil ->
        :ok

      key ->
        raise ArgumentError,
              "epgsql configure callback changed #{inspect(key)} after connection initialization"
    end
  end

  defp run_configure(opts, {module, function, args}),
    do: apply(module, function, [opts | args])

  defp run_configure(opts, configure) when is_function(configure, 1), do: configure.(opts)

  defp put_epgsql_ssl(options, ssl, _hostname) when ssl in [nil, false], do: options

  defp put_epgsql_ssl(options, ssl, hostname) when ssl == true or is_list(ssl) do
    ssl_options =
      if(is_list(ssl), do: ssl, else: [])
      |> Keyword.put_new(:verify, :verify_peer)
      |> maybe_put_system_cacerts()
      |> Keyword.put_new(
        :customize_hostname_check,
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      )
      |> Keyword.put_new(:server_name_indication, epgsql_sni(hostname))

    options
    |> Map.put(:ssl, :required)
    |> Map.put(:ssl_opts, ssl_options)
  end

  defp maybe_put_system_cacerts(options) do
    if options[:verify] == :verify_peer and
         not (Keyword.has_key?(options, :cacerts) or Keyword.has_key?(options, :cacertfile)) do
      Keyword.put(options, :cacerts, :public_key.cacerts_get())
    else
      options
    end
  end

  defp epgsql_sni(hostname) do
    case :inet.parse_address(String.to_charlist(hostname)) do
      {:ok, _address} -> :disable
      {:error, _reason} -> String.to_charlist(hostname)
    end
  end

  defp put_present(options, _key, nil), do: options
  defp put_present(options, key, value), do: Map.put(options, key, value)

  @doc false
  @spec resolve_url!(keyword()) :: keyword()
  def resolve_url!(config) do
    case Keyword.pop(config, :url) do
      {url, config} when url in [nil, ""] ->
        config

      {url, config} when is_binary(url) ->
        parse_and_merge_url!(url, config)

      {url, _config} ->
        raise ArgumentError, "database URL must be a string, got: #{inspect(url)}"
    end
  end

  defp parse_and_merge_url!(url, config) do
    url_options = Ecto.Repo.Supervisor.parse_url(url)

    case normalize_url_options(url_options) do
      {:ok, url_options} ->
        merge_url_options(config, url_options)

      {:error, reason} ->
        raise ArgumentError,
              "invalid DB_URL #{inspect(redact_url(url))}: #{redact_url_error(reason, url)}"
    end
  rescue
    error in Ecto.InvalidURLError ->
      redacted_url = redact_url(url)
      message = "invalid DB_URL: #{redact_url_error(error.message, url)}"

      reraise %{error | message: message, url: redacted_url}, __STACKTRACE__
  end

  defp merge_url_options(config, url_options) do
    socket_options =
      config
      |> Keyword.get(:socket_options)
      |> then(&(&1 || []))
      |> Enum.reject(&(&1 in [:inet, :inet6]))

    url_options =
      config
      |> preserve_configured_ssl(url_options)
      |> maybe_put_socket_options(socket_options)

    config
    |> Keyword.delete(:socket_options)
    |> Keyword.merge(url_options)
    |> maybe_rebind_sni(url_options[:hostname])
  end

  defp maybe_rebind_sni(config, hostname) when is_binary(hostname) do
    case {:inet.parse_address(String.to_charlist(hostname)), config[:ssl]} do
      {{:ok, _address}, true} ->
        Keyword.put(config, :ssl,
          cacerts: :public_key.cacerts_get(),
          server_name_indication: :disable
        )

      {{:ok, _address}, ssl} when is_list(ssl) ->
        Keyword.put(config, :ssl, Keyword.put_new(ssl, :server_name_indication, :disable))

      {{:error, _reason}, ssl} when is_list(ssl) ->
        ssl =
          if ssl[:server_name_indication] == :disable,
            do: Keyword.delete(ssl, :server_name_indication),
            else: ssl

        Keyword.put(config, :ssl, ssl)

      _other ->
        config
    end
  end

  defp maybe_rebind_sni(config, _hostname), do: config

  defp preserve_configured_ssl(config, url_options) do
    if is_list(config[:ssl]) and url_options[:ssl] == true do
      Logger.warning(
        "ignoring `ssl=true` parameter in URL because `ssl` is already set in the configuration: #{inspect(config[:ssl])}"
      )

      Keyword.delete(url_options, :ssl)
    else
      url_options
    end
  end

  defp maybe_put_socket_options(config, socket_options) do
    case Utils.ip_version(config[:hostname]) do
      version when version in [:inet, :inet6] ->
        Keyword.put(config, :socket_options, [version | socket_options])

      _other when socket_options == [] ->
        config

      _other ->
        Keyword.put(config, :socket_options, socket_options)
    end
  end

  @doc false
  @spec redact_url(String.t()) :: String.t()
  def redact_url(url) do
    uri = URI.parse(url)

    if identifiable_userinfo?(uri),
      do: uri |> redact_uri() |> URI.to_string(),
      else: "REDACTED"
  end

  @doc false
  @spec redact_url_error(String.t(), String.t()) :: String.t()
  def redact_url_error(message, url) do
    uri = URI.parse(url)

    if identifiable_userinfo?(uri) do
      redacted_url = redact_url(url)

      # Ecto can report the normalized URL, which differs from `url` for an uppercase scheme
      # or a zero-padded port.
      message
      |> String.replace([url, URI.to_string(uri)], redacted_url)
      |> String.replace(inspect(uri), inspect(URI.parse(redacted_url)))
    else
      @unescaped_url_reason
    end
  end

  @doc false
  @spec unescaped_url_reason() :: String.t()
  def unescaped_url_reason, do: @unescaped_url_reason

  @doc false
  @spec valid_authority?(URI.t()) :: boolean()
  def valid_authority?(%URI{authority: nil}), do: true

  # `URI.parse/1` drops a non-numeric port, so `u:pa/ss@host` would silently become host `u`.
  def valid_authority?(%URI{authority: authority}),
    do: authority =~ ~r/\A(?:.*@)?(?:\[[a-z0-9:.]*\]|[^:]*)(?::\d*)?\z/is

  # An `@` after the authority may be data or the end of a password containing an unescaped
  # `/`, `?` or `#`. Nothing in such a URL is safe to print.
  defp identifiable_userinfo?(uri) do
    valid_authority?(uri) and
      not Enum.any?([uri.path, uri.query, uri.fragment], &(&1 && String.contains?(&1, "@")))
  end

  defp redact_uri(%URI{userinfo: nil} = uri), do: %{uri | query: redact_query(uri.query)}

  # `URI.to_string/1` prints `authority` when the host is missing.
  defp redact_uri(uri),
    do: %{uri | userinfo: "REDACTED", authority: "REDACTED@", query: redact_query(uri.query)}

  defp redact_query(nil), do: nil

  defp redact_query(query) do
    query
    |> URI.query_decoder()
    |> Enum.map(fn
      {key, _value} when key in @sensitive_url_query_params -> {key, "REDACTED"}
      pair -> pair
    end)
    |> URI.encode_query()
  end

  defp reject_nested_url(config) do
    if Keyword.has_key?(config, :url),
      do: {:error, "`url` query parameter is not supported"},
      else: {:ok, config}
  end

  defp put_auth(config, nil) do
    if Keyword.has_key?(config, :password),
      do: {:ok, Keyword.put(config, :logflare_auth, :password)},
      else: {:ok, config}
  end

  defp put_auth(config, "password"),
    do: {:ok, Keyword.put(config, :logflare_auth, :password)}

  defp put_auth(config, "aws_iam") do
    if Keyword.has_key?(config, :password),
      do: {:error, "auth=aws_iam cannot be combined with a password"},
      else: {:ok, Keyword.put(config, :logflare_auth, :aws_iam)}
  end

  defp put_auth(_config, other),
    do: {:error, ~s(unsupported auth=#{other}, expected "password" or "aws_iam")}

  defp put_aws_region(config, nil), do: {:ok, config}

  defp put_aws_region(config, region) when is_binary(region) and region != "",
    do: {:ok, Keyword.put(config, :logflare_aws_region, region)}

  defp put_aws_region(_config, _region), do: {:error, "aws_region cannot be empty"}

  defp prepare_auth(config, :aws_iam, aws_region) do
    config
    |> Keyword.update(:start_apps_before_migration, [:ex_aws], fn apps ->
      Enum.uniq([:ex_aws | apps])
    end)
    |> AwsIam.put_connection_options(aws_region)
  end

  defp prepare_auth(config, auth, _aws_region) when auth in [nil, :password], do: config

  defp prepare_auth(_config, auth, _aws_region),
    do: raise(ArgumentError, "unsupported database authentication mode: #{inspect(auth)}")

  defp prepare_role(config, :primary), do: config

  defp prepare_role(config, :replica) do
    primary_after_connect = config[:after_connect]

    Keyword.put(
      config,
      :after_connect,
      {Replicas, :after_connect, [primary_after_connect]}
    )
  end
end
