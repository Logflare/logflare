defmodule Logflare.Logs.Vercel do
  @moduledoc """
  See https://elixirforum.com/t/parse-this-string/29252 for a NimbleParsec example.
  """
  require Logger

  @behaviour Logflare.Logs.Processor

  alias Logflare.Logs.Vercel.NimbleLambdaMessageParser

  def handle_batch(batch, source) when is_list(batch) do
    Enum.map(batch, fn x ->
      if x["source"] == "lambda" and x["message"] do
        {_status, lambda_message} = try_lambda_parse(x["message"], source)

        Map.put(x, "parsedLambdaMessage", lambda_message)
        |> handle_event()
      else
        handle_event(x)
      end
    end)
  end

  defp try_lambda_parse(message, source) do
    NimbleLambdaMessageParser.parse(message)
  rescue
    _e ->
      Logger.error("Lambda parse error!",
        source_id: source.token,
        vercel_app: %{lambda_message: message, parse_status: "error"}
      )

      {:error, %{"parse_status" => "error"}}
  end

  defp handle_event(event) when is_map(event) do
    source = event["source"]

    case source do
      "build" ->
        message = event["message"]

        %{
          "message" => if(message, do: "#{source} | #{message}", else: source),
          "metadata" => user_agent_to_string(event),
          "timestamp" => event["timestamp"]
        }

      _else ->
        message = custom_message(event)

        %{
          "message" => "#{source} | " <> message,
          "metadata" => user_agent_to_string(event),
          "timestamp" => event["timestamp"]
        }
    end
  end

  defp user_agent_to_string(event) when is_map(event) do
    if event["proxy"]["userAgent"] do
      put_in(event["proxy"]["userAgent"], field_to_string(event["proxy"]["userAgent"]))
    else
      event
    end
  end

  defp custom_message(event) do
    proxy = event["proxy"] || %{}

    [proxy["statusCode"], proxy["host"], proxy["path"], proxy["clientIp"], proxy["userAgent"]]
    |> Enum.map_join(" | ", &field_to_string/1)
  end

  # Vercel sends some proxy fields, such as `userAgent`, as lists that can hold `nil` (`[null]` in
  # the JSON). Interpolating such a list raises in `List.to_string/1` and fails the whole request.
  defp field_to_string(value) when is_list(value) do
    value
    |> Enum.reject(&is_nil/1)
    |> Enum.map_join(",", &to_string/1)
  end

  defp field_to_string(value), do: to_string(value)
end
