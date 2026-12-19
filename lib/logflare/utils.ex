defmodule Logflare.Utils do
  @moduledoc """
  Context-only utilities. Should not be used outside of `lib/logflare/*`.
  """

  alias Logflare.User
  alias Logflare.ConfigCatCache
  alias Logflare.Backends.Backend
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.OauthAccessTokens.PartnerOauthAccessToken

  import Logflare.Utils.Guards,
    only: [is_atom_value: 1, is_non_empty_binary: 1, is_non_negative_integer: 1]

  @sensitive_header_names ["authorization", "x-api-key", "Authorization", "X-API-Key"]
  @max_jitter_ratio 0.5

  @doc """
  Checks if a feature flag is enabled.

  Resolution order: ConfigCat when an SDK key is set, otherwise the
  `:feature_flag_override` map. Flags absent from both default to disabled.

  ### Example
    iex> flag("my-feature")
    false
  """
  @spec flag(String.t(), nil | String.t() | User.t()) :: boolean()
  def flag(feature, identifier \\ nil) when is_non_empty_binary(feature) do
    config_cat_key = Application.get_env(:logflare, :config_cat_sdk_key)
    overrides = Application.get_env(:logflare, :feature_flag_override) || %{}

    if config_cat_key != nil do
      case identifier do
        nil ->
          ConfigCat.get_value(feature, false)

        identifier when is_binary(identifier) ->
          cached_flag_value_pct_of_identifiers(feature, identifier)

        %User{} = user ->
          user_obj = ConfigCat.User.new(user.email)
          ConfigCat.get_value(feature, false, user_obj)
      end
    else
      Map.get(overrides, feature, "false") in ["true", true]
    end
  end

  # uses a 100 discrete identifiers for % based flagging, to minimize cardinality in keys stored.
  defp cached_flag_value_pct_of_identifiers(feature, identifier) do
    hash = :erlang.phash2(identifier, 100)
    cache_key = "#{feature}:#{hash}"
    user = ConfigCat.User.new(cache_key)

    case ConfigCatCache.fetch(cache_key, fn ->
           {:commit, ConfigCat.get_value(feature, false, user)}
         end) do
      {:ok, value} -> value
      {:commit, value} -> value
      {:error, _} -> false
    end
  end

  @original_to_string String.Chars.impl_for(%Tesla.Env{})
  def tesla_env_to_string, do: @original_to_string

  @doc """
  Stringifies an atom map to a string map.

  ## Examples

    iex> stringify_keys(%{test: "data"})
    %{"test" => "data"}
  """
  @spec stringify_keys(map()) :: map()
  def stringify_keys(%{} = map) do
    for {k, v} <- map, into: %{} do
      {to_string_key(k), deep_stringify(v)}
    end
  end

  defp deep_stringify(%{} = map), do: stringify_keys(map)
  defp deep_stringify([_ | _] = list), do: Enum.map(list, &deep_stringify/1)
  defp deep_stringify(v), do: v

  defp to_string_key(k) when is_atom(k), do: Atom.to_string(k)
  defp to_string_key(k) when is_binary(k), do: k

  @doc """
  Stringifies a term.

  ### Example
    iex> stringify(:my_atom)
    "my_atom"
    iex> stringify(1.1)
    "1.1"
    iex> stringify(122)
    "122"
    iex> stringify("something")
    "something"
    iex> stringify(%{})
    "%{}"
    iex> stringify([])
    "[]"
  """
  def stringify(v) when is_atom_value(v), do: Atom.to_string(v)
  def stringify(v) when is_binary(v), do: v
  def stringify(v) when is_float(v), do: Float.to_string(v)
  def stringify(v) when is_integer(v), do: Integer.to_string(v)
  def stringify(v), do: inspect(v)

  @doc """
  Parses a value into a float.

  Accepts binaries, integers, and floats. Raises on unsupported types or
  unparseable binaries.

  ## Examples

    iex> Logflare.Utils.parse_float!("1.5")
    1.5
    iex> Logflare.Utils.parse_float!("1")
    1.0
    iex> Logflare.Utils.parse_float!("1e-4")
    1.0e-4
    iex> Logflare.Utils.parse_float!(" 0.95\\n")
    0.95
    iex> Logflare.Utils.parse_float!(".95")
    0.95
    iex> Logflare.Utils.parse_float!(2)
    2.0
    iex> Logflare.Utils.parse_float!(3.14)
    3.14
  """
  @spec parse_float!(binary() | integer() | float()) :: float()
  def parse_float!(v) when is_binary(v) do
    v
    |> String.trim()
    |> pad_leading_dot()
    |> Float.parse()
    |> case do
      {float, ""} -> float
      _ -> raise ArgumentError, "Could not parse to float: #{inspect(v)}"
    end
  end

  def parse_float!(v) when is_integer(v), do: v / 1
  def parse_float!(v) when is_float(v), do: v
  def parse_float!(v), do: raise("Could not parse to float: #{inspect(v)}")

  @doc """
  Parses a binary into a non-negative integer. Raises on anything else.

  ## Examples

    iex> Logflare.Utils.parse_non_neg_integer!("30000")
    30000
    iex> Logflare.Utils.parse_non_neg_integer!(" 0 ")
    0
  """
  @spec parse_non_neg_integer!(binary()) :: non_neg_integer()
  def parse_non_neg_integer!(v) when is_binary(v) do
    case v |> String.trim() |> Integer.parse() do
      {int, ""} when int >= 0 -> int
      _ -> raise ArgumentError, "Could not parse to non-negative integer: #{inspect(v)}"
    end
  end

  defp pad_leading_dot("." <> _rest = v), do: "0" <> v
  defp pad_leading_dot("-." <> rest), do: "-0." <> rest
  defp pad_leading_dot(v), do: v

  @doc """
  Parses a value into a float bounded to the `0.0..1.0` range, raising if it
  falls outside that range. Intended for ratio/ratio-like configuration values
  (e.g. sampling ratios) where an out-of-range value would otherwise crash
  later at the point of use instead of at boot.

  ## Examples

    iex> Logflare.Utils.parse_ratio!("0.5")
    0.5
    iex> Logflare.Utils.parse_ratio!(1)
    1.0
    iex> Logflare.Utils.parse_ratio!("2")
    ** (ArgumentError) Ratio must be between 0.0 and 1.0, got: "2"
  """
  @spec parse_ratio!(binary() | integer() | float()) :: float()
  def parse_ratio!(v) do
    case parse_float!(v) do
      float when float >= 0.0 and float <= 1.0 ->
        float

      _float ->
        raise ArgumentError, "Ratio must be between 0.0 and 1.0, got: #{inspect(v)}"
    end
  end

  @doc """
  Shifts `value` randomly by up to `ratio` of itself in either direction, e.g. a ratio of `0.1`
  turns `1_000` into a value between `900` and `1_100`. Use it to spread out periodic work, so
  that processes started together don't run it at the same time.

  The ratio is capped at `0.5`, so the jittered windows of consecutive runs of a periodic job
  (`n * value ± ratio * value`) don't overlap.

  ## Examples

    iex> Logflare.Utils.jitter(1_000, 0.0)
    1000
    iex> Logflare.Utils.jitter(1_000, 0.6)
    ** (ArgumentError) Jitter ratio must be between 0.0 and 0.5, got: 0.6
  """
  @spec jitter(non_neg_integer(), number()) :: non_neg_integer()
  def jitter(value, ratio)
      when is_non_negative_integer(value) and is_number(ratio) and ratio >= 0 and
             ratio <= @max_jitter_ratio do
    max_shift = round(value * ratio)
    value + Enum.random(-max_shift..max_shift)
  end

  def jitter(_value, ratio) when is_number(ratio) and (ratio < 0 or ratio > @max_jitter_ratio) do
    raise ArgumentError,
          "Jitter ratio must be between 0.0 and #{@max_jitter_ratio}, got: #{inspect(ratio)}"
  end

  @doc """
  Appends a value to the end of a tuple.

  ## Examples

    iex> Logflare.Utils.append_to_tuple({:a, :b}, :c)
    {:a, :b, :c}

    iex> Logflare.Utils.append_to_tuple({}, :a)
    {:a}
  """
  def append_to_tuple(tuple, value) do
    Tuple.insert_at(tuple, tuple_size(tuple), value)
  end

  @doc """
  Sets the default ecto changeset field value if not set

  ## Examples

    iex> data = %{title: "hello"}
    iex> types = %{title: :string}
    iex> changeset = Ecto.Changeset.cast({data, types}, %{title: nil}, [:title])
    iex> %Ecto.Changeset{changes: %{title: "123"}} =  default_field_value(changeset, :title, "123")
  """
  def default_field_value(%Ecto.Changeset{} = changeset, field, value) do
    if Ecto.Changeset.get_field(changeset, field) !== nil do
      changeset
    else
      Ecto.Changeset.put_change(changeset, field, value)
    end
  end

  @doc """
  Performs chunked round robin of a batch of items to a group of targets.
  Repeats the group of targets until the batch is completely empty.

  ## Examples

    iex> batch = [1, 2, 4]
    iex> targets = [:x, :y]
    iex> chunk_size = 2
    iex> chunked_round_robin(batch, targets, chunk_size, fn chunk, target -> {target, Enum.sum(chunk)} end )
    [x: 3, y: 4]


    iex> batch = [1, 1, 2, 2, 3, 3, 4, 4]
    iex> targets = [:x]
    iex> chunk_size = 2
    iex> chunked_round_robin(batch, targets, chunk_size, fn chunk, target -> {target, Enum.sum(chunk)} end )
    [x: 20]
  """
  def chunked_round_robin(batch, [target], chunk_size, func) do
    result = func.(batch, target)

    next_chunk_rr(
      [],
      chunk_size,
      [],
      [target],
      func,
      [result]
    )
  end

  def chunked_round_robin(batch, targets, chunk_size, func) do
    next_chunk_rr(batch, chunk_size, targets, targets, func, [])
  end

  @doc """
  Takes an adapter config and encodes basic auth.
  """
  def encode_basic_auth(%{username: username, password: password})
      when is_binary(username) and is_binary(password) do
    Base.encode64(username <> ":" <> password)
  end

  def encode_basic_auth(_adapter_config), do: nil

  defp next_chunk_rr([], _chunk_size, _remaining, _initial_targets, _func, results) do
    Enum.reverse(results)
  end

  defp next_chunk_rr(batch, chunk_size, [], initial_targets, func, results) do
    next_chunk_rr(batch, chunk_size, initial_targets, initial_targets, func, results)
  end

  defp next_chunk_rr(
         batch,
         chunk_size,
         [target | remaining_targets],
         initial_targets,
         func,
         results
       ) do
    {chunk, remainder} = Enum.split(batch, chunk_size)
    result = func.(chunk, target)

    next_chunk_rr(
      remainder,
      chunk_size,
      remaining_targets,
      initial_targets,
      func,
      [result | results]
    )
  end

  @doc """
  Converts a Unix timestamp in microseconds to an ISO8601 string.

  ## Examples

    iex> iso_timestamp(1609459200000000)
    "2021-01-01T00:00:00Z"

    iex> iso_timestamp(:not_a_timestamp)
    nil
  """
  def iso_timestamp(timestamp) when is_integer(timestamp) do
    timestamp
    |> DateTime.from_unix!(:microsecond)
    |> DateTime.truncate(:second)
    |> DateTime.to_iso8601()
  end

  def iso_timestamp(_timestamp), do: nil

  @doc """
  Converts an input into a Unix timestamp in microseconds.

  ## Examples
    iex> to_microseconds(1609459200000000)
    1609459200000000
    iex> to_microseconds(1609459200000)
    1609459200000000
    iex> to_microseconds(1609459200)
    1609459200000000
    iex> to_microseconds(1609459200000000000)
    1609459200000000
  """
  def to_microseconds(raw) when is_integer(raw) do
    case Integer.digits(raw) |> Enum.count() do
      19 -> div(raw, 1_000)
      16 -> raw
      13 -> raw * 1_000
      10 -> raw * 1_000_000
      7 -> raw * 1_000_000_000
      _ -> raw
    end
  end

  @doc """
  Determines the IP version of a host or IP address.

  iex> ip_version("127.0.0.1")
  :inet

  iex> ip_version("127.0.0.1:8222")
  :nxdomain

  iex> ip_version("localhost")
  :inet

  iex> ip_version("::1")
  :inet6

  iex> ip_version("1467:f4e1:7a77:756a:896c:dff5:ca48:cf3c")
  :inet6

  iex> ip_version("not_an_address")
  :nxdomain

  iex> ip_version("")
  nil

  iex> ip_version(nil)
  nil
  """
  @spec ip_version(String.t() | nil) :: :inet | :inet6 | :nxdomain | nil
  def ip_version(address) when is_binary(address) do
    address = String.to_charlist(address)

    cond do
      match?([], address) -> nil
      match?({:ok, _}, :inet.gethostbyname(address)) -> :inet
      match?({:ok, _}, :inet6_tcp.getaddr(address)) -> :inet6
      true -> :nxdomain
    end
  end

  def ip_version(_address), do: nil

  @doc """
  Redacts sensitive headers from a list of Tesla.Env headers. Used for automatic redaction.
  """
  @spec redact_sensitive_headers(map()) :: map()
  def redact_sensitive_headers(%{} = value) do
    # iteraptor does not handle structs as the main Enum, we need to wrap it
    List.wrap(value)
    |> Iteraptor.map(
      fn
        {[key | _], value}
        when is_binary(value) and
               key in @sensitive_header_names ->
          "REDACTED"

        self ->
          self
      end,
      keys: :reverse,
      structs: :keep
    )
    |> List.first()
  end

  @doc """
  Receives the previous inspect function and redacts sensitive fields
  before inspect output for the following structs:

    - `Tesla.Env` or `Tesla.Client` - HTTP request/response data
    - `Backend` - strips `:config` and `:config_encrypted`
    - `User` - strips `:api_key` and `:old_api_key`
    - `OauthAccessToken` or `PartnerOauthAccessToken` - strips OAuth tokens

  Redaction is skipped in `:test` and `:dev` environments.
  """
  def inspect_fun(prev_fun, value, opts)
      when is_struct(value, Tesla.Env) or is_struct(value, Tesla.Client) or
             is_struct(value, Backend) or is_struct(value, User) or
             is_struct(value, OauthAccessToken) or is_struct(value, PartnerOauthAccessToken) do
    if Application.get_env(:logflare, :env) in [:test, :dev] do
      prev_fun.(value, opts)
    else
      value = redact_struct_for_inspect(value)
      prev_fun.(value, opts)
    end
  end

  def inspect_fun(prev_fun, value, opts) do
    prev_fun.(value, opts)
  end

  defp redact_struct_for_inspect(%Backend{} = backend) do
    backend
    |> Map.put(:config, nil)
    |> Map.put(:config_encrypted, nil)
  end

  defp redact_struct_for_inspect(%User{} = user) do
    user
    |> Map.put(:api_key, nil)
    |> Map.put(:old_api_key, nil)
  end

  defp redact_struct_for_inspect(%OauthAccessToken{} = oauth_access_token) do
    Map.put(oauth_access_token, :token, nil)
  end

  defp redact_struct_for_inspect(%PartnerOauthAccessToken{} = oauth_access_token) do
    Map.put(oauth_access_token, :token, nil)
  end

  defp redact_struct_for_inspect(%Tesla.Client{pre: pre} = client) do
    redacted_pre =
      Enum.map(pre, fn
        {Tesla.Middleware.Headers, :call, [headers]} ->
          {Tesla.Middleware.Headers, :call, [redact_header_list(headers)]}

        other ->
          other
      end)

    client
    |> Map.put(:pre, redacted_pre)
    |> redact_sensitive_headers()
  end

  defp redact_struct_for_inspect(%Tesla.Env{__client__: %Tesla.Client{} = client} = env) do
    env
    |> Map.put(:__client__, redact_struct_for_inspect(client))
    |> redact_sensitive_headers()
  end

  defp redact_struct_for_inspect(value) do
    redact_sensitive_headers(value)
  end

  defp redact_header_list(headers) do
    Enum.map(headers, fn
      {name, _value} when name in @sensitive_header_names -> {name, "REDACTED"}
      other -> other
    end)
  end

  # helper function for custom String.Chars defimpl
  @doc false
  def stringify_tesla_struct(struct) do
    if Application.get_env(:logflare, :env) in [:test, :dev] do
      apply(Logflare.Utils.tesla_env_to_string(), :to_string, [struct])
    else
      value = Logflare.Utils.redact_sensitive_headers(struct)

      apply(Logflare.Utils.tesla_env_to_string(), :to_string, [value])
    end
  end

  defimpl String.Chars, for: Tesla.Client do
    def to_string(%{} = env) do
      Logflare.Utils.stringify_tesla_struct(env)
    end
  end

  defimpl String.Chars, for: Tesla.Env do
    def to_string(%{} = env) do
      Logflare.Utils.stringify_tesla_struct(env)
    end
  end

  @doc """
  Returns information about the ets table as a list of tuples.
  This is just a wrapper of :ets.info/1 to enable mocking without having issues
  from mocking the :ets module
  """
  def ets_info(table), do: :ets.info(table)

  @doc """
  Tries to stop a process gracefully. If it fails, it sends a signal to the process.
  """
  @spec try_to_stop_process(pid(), term(), term()) :: :ok | :noop
  def try_to_stop_process(pid, signal \\ :shutdown, force_signal \\ :kill) do
    GenServer.stop(pid, signal, 5_000)
    :ok
  rescue
    _ ->
      Process.exit(pid, force_signal)
      :ok
  catch
    :exit, _ ->
      :noop
  end
end
