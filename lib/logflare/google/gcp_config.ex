defmodule Logflare.Google.BigQuery.GCPConfig do
  @moduledoc """
  Utility functions for Google Cloud configuration
  """
  @default_dataset_location "US"

  def default_project_id do
    Application.get_env(:logflare, Logflare.Google)[:project_id]
  end

  @doc """
  Returns true when `project_id` names Logflare's own project, either by project ID or by
  project number. Case and surrounding whitespace are ignored. `nil` returns false.
  """
  @spec default_project?(String.t() | nil) :: boolean()
  def default_project?(project_id) when is_binary(project_id) do
    config = Application.get_env(:logflare, Logflare.Google)
    candidate = normalize_project(project_id)

    [config[:project_id], config[:project_number]]
    |> Enum.reject(&is_nil/1)
    |> Enum.any?(&(normalize_project(&1) == candidate))
  end

  def default_project?(_project_id), do: false

  defp normalize_project(project),
    do: project |> to_string() |> String.trim() |> String.downcase()

  def dataset_id_append do
    Application.get_env(:logflare, Logflare.Google)[:dataset_id_append]
  end

  def default_dataset_location do
    Application.get_env(:logflare, Logflare.Google)
    |> Access.get(:default_dataset_location, @default_dataset_location)
  end

  def service_account do
    Application.get_env(:logflare, Logflare.Google)[:service_account]
  end
end
