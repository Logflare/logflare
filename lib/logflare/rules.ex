defmodule Logflare.Rules do
  @moduledoc false
  import Ecto.Query

  alias Logflare.Lql
  alias Logflare.Repo
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source
  alias Logflare.Sources.SourceRouter.RulesTree
  alias Logflare.SourceSchemas
  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceSup
  alias Logflare.Cluster
  alias Logflare.ContextCache

  @doc """
  Lists rules for a given Source or Backend
  """
  @spec list_rules(Source.t() | Backend.t()) :: [Rule.t()]
  def list_rules(%Source{id: source_id}), do: list_by_source_id(source_id)
  def list_rules(%Backend{id: backend_id}), do: list_by_backend_id(backend_id)

  # Cache friendly getters
  def list_by_source_id(source_id) do
    from(r in Rule, where: r.source_id == ^source_id)
    |> Repo.all()
  end

  def list_by_backend_id(backend_id) do
    from(r in Rule, where: r.backend_id == ^backend_id)
    |> Repo.all()
  end

  @doc "Lists rules owned by a user through their source."
  @spec list_rules_by_user_id(pos_integer(), non_neg_integer() | nil) :: [Rule.t()]
  def list_rules_by_user_id(user_id, backend_id \\ nil) do
    from(r in Rule,
      join: s in Source,
      on: r.source_id == s.id,
      where: s.user_id == ^user_id
    )
    |> maybe_filter_by_backend_id(backend_id)
    |> Repo.all()
  end

  defp maybe_filter_by_backend_id(query, nil), do: query

  defp maybe_filter_by_backend_id(query, backend_id) do
    where(query, [r], r.backend_id == ^backend_id)
  end

  @spec rules_tree_by_source_id(pos_integer) :: RulesTree.t()
  def rules_tree_by_source_id(id) do
    rules =
      Repo.all(
        from r in Rule,
          left_join: b in Backend,
          on: r.backend_id == b.id,
          where: r.source_id == ^id,
          where: is_nil(r.backend_id) or b.enabled
      )

    RulesTree.build(rules)
  end

  @doc """
  Lists rules that are related to some backend.
  """
  def list_rules_with_backend(%Source{id: source_id}) do
    from(r in Rule, where: r.source_id == ^source_id, where: not is_nil(r.backend_id))
    |> Repo.all()
  end

  @doc """
  Creates a rule based on a given attr map.
  If it is a drain rule with an associated backend, it will attempt to start the backend child on SourceSup if it is running.
  """
  @spec create_rule(map()) :: {:ok, Rule.t()} | {:error, Ecto.Changeset.t()}
  def create_rule(attrs \\ %{}) do
    %Rule{}
    |> Rule.changeset(attrs)
    |> validate_sink()
    |> Repo.insert()
    |> case do
      {:ok, %Rule{backend_id: backend_id} = rule} = result when backend_id != nil ->
        # expected to fail on nodes where SourceSup is not started
        Cluster.Utils.rpc_multicall(SourceSup, :start_rule_child, [rule])

        result

      other ->
        other
    end
  end

  @doc """
  Updates a given rule.
  """
  @spec update_rule(Rule.t(), map()) :: {:ok, Rule.t()} | {:error, Ecto.Changeset.t()}
  def update_rule(%Rule{} = rule, attrs) do
    rule
    |> Rule.changeset(attrs)
    |> validate_sink()
    |> Repo.update()
  end

  # The error matches the one from the foreign key on `sink`.
  defp validate_sink(%Ecto.Changeset{valid?: true, changes: changes} = changeset)
       when is_map_key(changes, :sink) or is_map_key(changes, :source_id) do
    sink = Ecto.Changeset.get_field(changeset, :sink)
    source_id = Ecto.Changeset.get_field(changeset, :source_id)

    if sink == nil or sink_for_source?(sink, source_id) do
      changeset
    else
      Ecto.Changeset.add_error(changeset, :sink, "does not exist",
        constraint: :foreign,
        constraint_name: "rules_sink_fkey"
      )
    end
  end

  defp validate_sink(changeset), do: changeset

  defp sink_for_source?(_sink, nil), do: false

  defp sink_for_source?(sink, source_id) do
    from(s in Source,
      join: target in Source,
      on: target.user_id == s.user_id,
      where: s.id == ^source_id and target.token == ^sink,
      where: is_nil(target.system_source) or not target.system_source
    )
    |> Repo.exists?()
  end

  @doc "Retrieves a given Rule by id. Returns nil if not present."
  @spec get_rule(non_neg_integer()) :: Rule.t() | nil
  def get_rule(id), do: Repo.get(Rule, id)

  @doc "Fetches a rule on one of the user's sources. Requires `:user_id`."
  @spec fetch_rule_by(keyword()) :: {:ok, Rule.t()} | {:error, :not_found}
  def fetch_rule_by(kw) do
    {user_id, kw} = Keyword.pop!(kw, :user_id)

    from(r in Rule, join: s in Source, on: r.source_id == s.id and s.user_id == ^user_id)
    |> where([r], ^kw)
    |> Repo.one()
    |> case do
      nil -> {:error, :not_found}
      rule -> {:ok, rule}
    end
  end

  @doc """
  Creates a routing rule on the given source. Ignores any `source_id` in the params, so the
  rule always belongs to the source that the caller checked.
  """
  @spec create_rule(map(), Source.t()) :: {:ok, Rule.t()} | {:error, Ecto.Changeset.t() | binary}
  def create_rule(params, %Source{} = source) when is_map(params) do
    bq_schema =
      SourceSchemas.get_source_schema_by(source_id: source.id) |> Map.get(:bigquery_schema)

    lql_string = params["lql_string"]

    with {:ok, lql_filters} <- Lql.Parser.parse(lql_string, bq_schema),
         params =
           params
           |> Map.drop(["source_id", :source_id])
           |> Map.put("lql_filters", lql_filters),
         {:ok, rule} <-
           %Rule{source_id: source.id}
           |> Rule.changeset(params)
           |> validate_sink()
           |> Repo.insert() do
      {:ok, rule}
    else
      {:error, %Ecto.Changeset{} = changeset} -> {:error, changeset}
      errtup -> errtup
    end
  end

  @doc """
  Deletes a given rule.
  Atempts to stop the rules associated backend child if SourceSup is started.
  """
  @spec delete_rule(Rule.t()) :: {:ok, Rule.t()}
  def delete_rule(rule) do
    res = Repo.delete(rule)
    Cluster.Utils.rpc_multicall(SourceSup, :stop_rule_child, [rule])

    res
  end

  @doc """
  Ensures that the rule's backend is started.
  If the rule does not exist, it is a noop.
  """
  @spec sync_rule(integer()) :: :ok
  def sync_rule(rule_id) do
    if rule = get_rule(rule_id) do
      # ensure that rules backends are started

      if SourceSup.rule_child_started?(rule) == false do
        SourceSup.start_rule_child(rule)
      end
    end

    :ok
  end

  @spec bust_trees_for_backend(pos_integer) :: :ok
  def bust_trees_for_backend(backend_id) do
    source_ids =
      Repo.all(
        from r in Rule, where: r.backend_id == ^backend_id, select: r.source_id, distinct: true
      )

    source_ids
    |> Enum.map(&{__MODULE__, tree_source_id: &1})
    |> ContextCache.bust_keys()

    :ok
  end
end
