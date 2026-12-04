defmodule Logflare.Google.BigQuery.Debug do
  @moduledoc false

  alias Logflare.Google.BigQuery.GCPConfig

  def gen_bq_ui_url(user, source_token) when is_binary(source_token) do
    token = String.replace(source_token, "-", "_")

    project =
      user.bigquery_project_id || GCPConfig.default_project_id()

    dataset = user.bigquery_dataset_id || "#{user.id}_prod"

    table_url(project, dataset, token) <> "&authuser=#{URI.encode_www_form(user.email || "")}"
  end

  @spec table_url(String.t(), String.t(), String.t()) :: String.t()
  def table_url(project_id, dataset_id, table_id) do
    query =
      URI.encode_query(
        project: project_id,
        p: project_id,
        d: dataset_id,
        t: table_id,
        page: "table"
      )

    "https://console.cloud.google.com/bigquery?#{query}"
  end
end
