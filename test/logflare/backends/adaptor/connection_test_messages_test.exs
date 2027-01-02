defmodule Logflare.Backends.Adaptor.ConnectionTestMessagesTest do
  use Logflare.DataCase, async: false

  import ExUnit.CaptureLog

  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.HttpBased
  alias Logflare.Backends.Adaptor.WebhookAdaptor
  alias Logflare.Tesla.MockAdapter

  @body_text "text-from-the-response"
  @json [{"content-type", "application/json"}]

  @http_backends [
    {Adaptor.AxiomAdaptor, :axiom,
     %{api_token: "a-token", dataset_name: "dataset", domain: "api.axiom.co"}},
    {Adaptor.OtlpAdaptor, :otlp,
     %{endpoint: "https://1.1.1.1/v1/logs", headers: %{}, protocol: "http/protobuf"}},
    {Adaptor.SentryAdaptor, :sentry, %{dsn: "https://abc@o1.ingest.sentry.io/1"}},
    {Adaptor.SplunkAdaptor, :splunk, %{url: "https://1.1.1.1", token: "a-token"}}
  ]

  for {adaptor, type, config} <- @http_backends do
    test "#{type} connection tests report the status without the response body" do
      backend =
        insert(:backend,
          user: insert(:user),
          type: unquote(type),
          config: unquote(Macro.escape(config))
        )

      for status <- [302, 403, 503] do
        response = %Tesla.Env{
          status: status,
          body: ~s({"message": "#{@body_text}", "text": "#{@body_text}"}),
          headers: @json
        }

        message = test_connection_message(unquote(adaptor), backend, response)
        assert message =~ "#{status}"
        refute message =~ @body_text
      end

      response = %Tesla.Env{status: 200, body: "{ #{@body_text}", headers: @json}
      message = test_connection_message(unquote(adaptor), backend, response)
      # The OTLP client doesn't decode JSON, so it reports the status.
      assert message =~ ~r/Tesla.Middleware.JSON decode error|http error 200/
      refute message =~ @body_text
    end
  end

  test "webhook connection tests report the status without the response body" do
    backend =
      insert(:backend, user: insert(:user), type: :webhook, config: %{url: "https://1.1.1.1"})

    for status <- [302, 403, 503] do
      expect(WebhookAdaptor.Client, :send, fn _opts ->
        {:ok, %Tesla.Env{status: status, body: @body_text}}
      end)

      message = message(fn -> WebhookAdaptor.test_connection(backend) end)
      assert message =~ "#{status}"
      refute message =~ @body_text
    end

    expect(WebhookAdaptor.Client, :send, fn _opts ->
      {:error, {Tesla.Middleware.JSON, :decode, %Jason.DecodeError{data: @body_text}}}
    end)

    message = message(fn -> WebhookAdaptor.test_connection(backend) end)
    assert message =~ "Tesla.Middleware.JSON decode error"
    refute message =~ @body_text
  end

  test "connection tests keep the reason of a request error without its values" do
    for {reason, expected} <- [
          {:nxdomain, ":nxdomain"},
          {"invalid host", "invalid host"},
          {%Mint.TransportError{reason: :econnrefused}, "Mint.TransportError :econnrefused"},
          {%Mint.TransportError{reason: {:tls_alert, {:handshake_failure, ~c"details"}}},
           "Mint.TransportError :tls_alert :handshake_failure"},
          {%Mint.HTTPError{reason: {:invalid_header_value, "authorization", @body_text}},
           "Mint.HTTPError :invalid_header_value"},
          {%Mint.HTTPError{reason: {:invalid_request_target, @body_text}},
           "Mint.HTTPError :invalid_request_target"},
          {%Mint.HTTPError{reason: @body_text}, "Mint.HTTPError"},
          {{:other, @body_text}, ":other"},
          {%{body: @body_text}, "request error"},
          {[@body_text], "request error"}
        ] do
      assert HttpBased.Client.describe_error(reason) == expected
    end
  end

  test "connection tests leave header values out of a request error" do
    backend =
      insert(:backend,
        user: insert(:user),
        type: :splunk,
        config: %{url: "https://1.1.1.1", token: "a-token"}
      )

    error = %Mint.HTTPError{reason: {:invalid_header_value, "authorization", @body_text}}
    message = test_connection_message(Adaptor.SplunkAdaptor, backend, {:error, error})
    assert message =~ ":invalid_header_value"
    refute message =~ @body_text
  end

  defp test_connection_message(adaptor, backend, response) do
    expect(HttpBased.Client, :new, fn opts ->
      HttpBased.Client
      |> Mimic.call_original(:new, [opts])
      |> MockAdapter.replace(fn _env -> result(response) end)
    end)

    message(fn -> adaptor.test_connection(backend) end)
  end

  defp result(%Tesla.Env{} = response), do: {:ok, response}
  defp result({:error, _reason} = error), do: error

  # The log and the returned error together.
  defp message(fun) do
    {result, log} = with_log(fun)
    assert {:error, _reason} = result
    inspect(result) <> log
  end
end
