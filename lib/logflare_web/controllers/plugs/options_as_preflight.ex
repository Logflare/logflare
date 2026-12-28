defmodule LogflareWeb.Plugs.OptionsAsPreflight do
  @moduledoc """
  Marks every `OPTIONS` request as a CORS preflight by adding a missing
  `access-control-request-method` header.

  `CORSPlug` 3 only answers an `OPTIONS` request itself when it carries that header and lets any
  other `OPTIONS` request through to the controller action. The ingest routes answer every
  `OPTIONS` request with the CORS headers and a 204, as `CORSPlug` 2 did, so this plug must run
  before `CORSPlug`.
  """

  @behaviour Plug

  import Plug.Conn, only: [get_req_header: 2, put_req_header: 3]

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(%Plug.Conn{method: "OPTIONS"} = conn, _opts) do
    case get_req_header(conn, "access-control-request-method") do
      [] -> put_req_header(conn, "access-control-request-method", "POST")
      _present -> conn
    end
  end

  def call(conn, _opts), do: conn
end
