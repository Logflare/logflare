defmodule Logflare.ClickHouseRequests do
  @spec stub_closed_queries(String.t(), String.t()) :: Mint.HTTP1
  def stub_closed_queries(host, sql_fragment) do
    test_pid = self()

    Mimic.stub(Mint.HTTP1, :request, fn
      %Mint.HTTP1{host: ^host} = conn, "POST" = method, path, headers, body
      when is_binary(body) or is_list(body) ->
        if body |> IO.iodata_to_binary() |> String.contains?(sql_fragment) do
          send(test_pid, {:closed_before_query, host})
          {:error, conn, %Mint.HTTPError{module: Mint.HTTP1, reason: :closed}}
        else
          Mimic.call_original(Mint.HTTP1, :request, [conn, method, path, headers, body])
        end

      conn, method, path, headers, body ->
        Mimic.call_original(Mint.HTTP1, :request, [conn, method, path, headers, body])
    end)
  end
end
