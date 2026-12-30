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
    |> validate_sink_owner()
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
    |> validate_sink_owner()
    |> Repo.update()
  end

  # A sink receives the events of the rule's source, so both need the same owner. Changing
  # either side is checked, which also covers a sink saved before its source. An unknown sink
  # is left to the foreign key, and both cases report the same error.
  @spec validate_sink_owner(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  defp validate_sink_owner(changeset) do
    sink = Ecto.Changeset.get_field(changeset, :sink)
    changed? = Enum.any?([:sink, :source_id], &Map.has_key?(changeset.changes, &1))

    if changed? and not is_nil(sink) and
         foreign_sink?(sink, Ecto.Changeset.get_field(changeset, :source_id)) do
      Ecto.Changeset.add_error(changeset, :sink, "does not exist")
    else
      changeset
    end
  end

  @spec foreign_sink?(sink :: atom(), source_id :: pos_integer() | nil) :: boolean()
  defp foreign_sink?(sink, source_id) do
    case Repo.one(from(s in Source, where: s.token == ^sink, select: s.user_id)) do
      nil -> false
      sink_owner_id -> sink_owner_id != source_owner_id(source_id)
    end
  end

  @spec source_owner_id(source_id :: pos_integer() | nil) :: pos_integer() | nil
  defp source_owner_id(nil), do: nil

  defp source_owner_id(source_id),
    do: Repo.one(from(s in Source, where: s.id == ^source_id, select: s.user_id))

  @doc "Retrieves a given Rule by id. Returns nil if not present."
  @spec get_rule(non_neg_integer()) :: Rule.t() | nil
  def get_rule(id), do: Repo.get(Rule, id)

  def fetch_rule_by(kw) do
    {user_id, kw} = Keyword.pop(kw, :user_id)

    from(r in Rule, join: s in Source, on: s.user_id == ^user_id)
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
           |> validate_targets_owned_by(source.user_id)
           |> Repo.insert() do
      {:ok, rule}
    else
      {:error, %Ecto.Changeset{} = changeset} -> {:error, changeset}
      errtup -> errtup
    end
  end

  @spec validate_targets_owned_by(Ecto.Changeset.t(), pos_integer()) :: Ecto.Changeset.t()
  defp validate_targets_owned_by(changeset, user_id) do
    changeset
    |> Ecto.Changeset.validate_change(:backend_id, fn :backend_id, backend_id ->
      from(b in Backend, where: b.id == ^backend_id and b.user_id == ^user_id)
      |> ownership_errors(:backend_id)
    end)
    |> Ecto.Changeset.validate_change(:sink, fn :sink, sink ->
      from(s in Source, where: s.token == ^sink and s.user_id == ^user_id)
      |> ownership_errors(:sink)
    end)
  end

  @spec ownership_errors(Ecto.Query.t(), atom()) :: [{atom(), String.t()}]
  defp ownership_errors(query, field) do
    if Repo.exists?(query), do: [], else: [{field, "does not exist"}]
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
