defmodule Logflare.Backends.Adaptor.PageToken do
  @moduledoc """
  Signed query page tokens, bound to the scope they were issued for (a user or a resource).
  """

  alias Logflare.Backends.QueryError
  alias Phoenix.Token

  @salt "logflare query page token"
  @max_age 86_400

  @spec encode(term(), map()) :: String.t()
  def encode(scope, payload) when is_map(payload) do
    Token.sign(LogflareWeb.Endpoint, @salt, {scope, payload})
  end

  @spec decode(term(), String.t()) :: {:ok, map()} | {:error, :invalid_page_token}
  def decode(scope, token) when is_binary(token) do
    case Token.verify(LogflareWeb.Endpoint, @salt, token, max_age: @max_age) do
      {:ok, {^scope, payload}} when is_map(payload) -> {:ok, payload}
      _error -> {:error, :invalid_page_token}
    end
  end

  @spec invalid_token_error(module()) :: QueryError.t()
  def invalid_token_error(backend) do
    %QueryError{
      kind: :invalid_query,
      raw_error: :invalid_page_token,
      backend: backend,
      description: "Invalid or expired page token"
    }
  end
end
