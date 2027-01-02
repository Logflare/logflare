defmodule Logflare.Utils.SSRF do
  @moduledoc """
  Helpers for detecting private/reserved IP addresses to prevent SSRF.
  """

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Logflare.SingleTenant

  @private_ranges Enum.map(
                    [
                      # IPv4
                      # all-zeros
                      "0.0.0.0/8",
                      # RFC 1918 private
                      "10.0.0.0/8",
                      # CGNAT
                      "100.64.0.0/10",
                      # loopback
                      "127.0.0.0/8",
                      # link-local / AWS IMDS
                      "169.254.0.0/16",
                      # RFC 1918 private
                      "172.16.0.0/12",
                      # IETF protocol assignments
                      "192.0.0.0/24",
                      # RFC 1918 private
                      "192.168.0.0/16",
                      # benchmarking
                      "198.18.0.0/15",
                      # multicast
                      "224.0.0.0/4",
                      # reserved, including broadcast
                      "240.0.0.0/4",
                      # IPv6
                      # all-zeros, loopback and IPv4-compatible
                      "::/96",
                      # IPv4-mapped IPv6
                      "::ffff:0:0/96",
                      # IPv4-translated IPv6
                      "::ffff:0:0:0/96",
                      # local-use NAT64
                      "64:ff9b:1::/48",
                      # Teredo
                      "2001::/32",
                      # unique-local (covers fd00::/8 = AWS IMDS fd00:ec2::254)
                      "fc00::/7",
                      # link-local
                      "fe80::/10",
                      # site-local
                      "fec0::/10",
                      # multicast
                      "ff00::/8"
                    ],
                    &InetCidr.parse_cidr!/1
                  )

  @private_ip_error "URL must not target private or reserved IP addresses"

  @doc """
  Returns true if the address is loopback, link-local, RFC1918, CGNAT, multicast, or reserved.

  NAT64 and 6to4 addresses are checked by the IPv4 address they carry.
  """
  @spec private_ip?(:inet.ip_address()) :: boolean()
  def private_ip?({0x64, 0xFF9B, 0, 0, 0, 0, high, low}), do: private_ip?(ipv4(high, low))
  def private_ip?({0x2002, high, low, _, _, _, _, _}), do: private_ip?(ipv4(high, low))

  def private_ip?(addr) when is_tuple(addr) do
    Enum.any?(@private_ranges, &InetCidr.contains?(&1, addr))
  end

  @doc """
  Resolves `host` and returns the first safe IP address, or an error if the
  host resolves to any private/reserved address or cannot be resolved at all.

  Used to obtain an IP to connect to directly, eliminating DNS re-resolution.
  """
  @spec safe_resolve(String.t() | nil) :: {:ok, :inet.ip_address()} | {:error, String.t()}
  def safe_resolve(host) when is_non_empty_binary(host) do
    charlist = String.to_charlist(host)

    with {:ok, addr} <- :inet.parse_address(charlist),
         {:private, false} <- {:private, private_ip?(addr)} do
      {:ok, addr}
    else
      {:error, _} -> resolve_hostname(charlist)
      {:private, true} -> {:error, @private_ip_error}
    end
  end

  def safe_resolve(_), do: {:error, "invalid host"}

  @doc """
  Returns true when backends may only connect to public addresses.

  Self-hosted installs commonly run their log destinations on the same network, so single-tenant
  mode is exempt.
  """
  @spec public_addresses_only?() :: boolean()
  def public_addresses_only? do
    not SingleTenant.single_tenant?() and
      not Application.get_env(:logflare, :allow_private_backend_addresses, false)
  end

  @doc "Returns true if `reason` is the `safe_resolve/1` error for a private or reserved address."
  @spec private_address_error?(term()) :: boolean()
  def private_address_error?(reason), do: reason == @private_ip_error

  @doc """
  Resolves `host` like `safe_resolve/1`, and counts refused private or reserved addresses.
  """
  @spec resolve_destination(String.t() | nil) ::
          {:ok, :inet.ip_address()} | {:error, String.t()}
  def resolve_destination(host) do
    with {:error, reason} = error <- safe_resolve(host) do
      if private_address_error?(reason),
        do: :telemetry.execute([:logflare, :backends, :address, :refused], %{count: 1}, %{})

      error
    end
  end

  @doc """
  Returns the `DBConnection` options that check a database host before every connection attempt.

  `tls_option` is the option that turns on TLS in the database driver. Empty when private
  addresses are allowed.
  """
  @spec db_connection_opts({atom(), term()}) :: keyword()
  def db_connection_opts(tls_option) do
    if public_addresses_only?(),
      do: [configure: {__MODULE__, :configure_db_connection, [tls_option]}],
      else: []
  end

  @doc """
  `DBConnection` `:configure` callback that replaces the host with its resolved address.

  TLS connections keep the host name, because the server's certificate is checked against it.
  """
  @spec configure_db_connection(keyword(), {atom(), term()}) ::
          keyword() | {:error, DBConnection.ConnectionError.t()}
  def configure_db_connection(opts, {tls_key, tls_value}) do
    case resolve_destination(opts[:hostname]) do
      {:ok, address} ->
        # The host is the only destination.
        opts = Keyword.drop(opts, [:socket, :socket_dir, :endpoints])

        if opts[tls_key] == tls_value,
          do: opts,
          else: Keyword.put(opts, :hostname, address |> :inet.ntoa() |> List.to_string())

      {:error, reason} ->
        {:error, DBConnection.ConnectionError.exception(reason)}
    end
  end

  @doc "Formats an IP address tuple as a URL host component (IPv6 wrapped in brackets)."
  @spec url_host(:inet.ip_address()) :: String.t()
  def url_host(addr) when tuple_size(addr) == 8,
    do: "[#{addr |> :inet.ntoa() |> List.to_string()}]"

  def url_host(addr), do: addr |> :inet.ntoa() |> List.to_string()

  @spec ipv4(0..0xFFFF, 0..0xFFFF) :: :inet.ip4_address()
  defp ipv4(high, low),
    do: {div(high, 256), rem(high, 256), div(low, 256), rem(low, 256)}

  defp resolve_hostname(charlist) do
    with :unresolved <- resolve_hostname(charlist, :inet),
         :unresolved <- resolve_hostname(charlist, :inet6) do
      {:error, "could not resolve the destination host"}
    else
      other -> other
    end
  end

  defp resolve_hostname(charlist, family) do
    with {:ok, [addr | _] = addrs} <- :inet.getaddrs(charlist, family),
         {:private, false} <- {:private, Enum.any?(addrs, &private_ip?/1)} do
      {:ok, addr}
    else
      {:private, true} -> {:error, @private_ip_error}
      {:ok, []} -> :unresolved
      {:error, _} -> :unresolved
    end
  end
end
