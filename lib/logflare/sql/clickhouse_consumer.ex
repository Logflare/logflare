defmodule Logflare.Sql.ClickHouseConsumer do
  @moduledoc """
  Authorizes relations, IN operands, and function calls in ClickHouse endpoint consumer SQL.
  """

  alias Logflare.Sql.AstUtils
  alias Logflare.Sql.ClickHouseJsonType

  @unsupported_clauses %{
    "into" => "INTO",
    "lateral_views" => "LATERAL VIEW",
    "pipe_operators" => "pipe operator",
    "locks" => "locking",
    "for_clause" => "FOR",
    "format_clause" => "FORMAT"
  }

  @functions MapSet.new(~w(
    abs accuratecastornull addminutes any argmax argmaxif argmin arrayconcat arraycount
    arraydistinct arrayelement arrayexists arrayfilter arrayjoin arraymap arrayslice
    arraystringconcat arrayzip avg avgif ceil coalesce concat count countdistinct countif
    date_diff datediff datetrunc domain empty endswith extract extractall floor formatdatetime
    fromunixtimestamp64micro greatest groupuniqarray has hasall hasany if ifnull indexof
    isnotnull isnull isvalidjson jsonextract jsonextractarrayraw jsonextractbool jsonextractfloat
    jsonextractint jsonextractkeys jsonextractkeysandvaluesraw jsonextractraw jsonextractstring
    jsonextractuint jsonhas jsonlength jsontype least left length lengthutf8 lower lowerutf8
    map mapcontains mapkeys mapvalues match max maxif min minif multiif
    multisearchanycaseinsensitive notempty now now64 nullif parsedatetime64besteffort
    parsedatetime64besteffortornull parsedatetimebesteffort parsedatetimebesteffortornull
    position positioncaseinsensitive positioncaseinsensitiveutf8 quantile quantileif
    quantiletdigest quantiletdigestif regexp_extract regexpextract replaceall replaceone
    replaceregexpall replaceregexpone round simplejsonextractstring simplejsonhas splitbychar
    splitbyregexp splitbystring startswith substr substring substringutf8 subtractdays
    subtracthours subtractmicroseconds subtractmilliseconds subtractminutes subtractseconds
    sum sumif todate todatetime todatetime64 todatetime64ornull todatetimeornull today
    tofloat32ornull tofloat32orzero tofloat64 tofloat64ornull tofloat64orzero toint16orzero
    toint32 toint32ornull toint32orzero toint64 toint64ornull toint64orzero tointerval
    tointervalday tointervalhour tointervalmicrosecond tointervalmillisecond tointervalminute
    tointervalmonth tointervalnanosecond tointervalquarter tointervalsecond tointervalweek
    tointervalyear tojsonstring tostartofday tostartoffifteenminutes tostartoffiveminutes
    tostartofhour tostartofinterval tostartofminute tostartofmonth tostartofquarter
    tostartoftenminutes tostartofweek tostartofyear tostring touint16 touint16ornull
    touint16orzero touint32 touint32ornull touint32orzero touint64 touint64ornull touint64orzero
    touint8orzero tounixtimestamp tounixtimestamp64micro tounixtimestamp64milli toyyyymm
    toyyyymmdd trim tuple uniq uniqexact uniqexactif upper upperutf8 yesterday

    addhours addmilliseconds addseconds anyif anylast anylastif argminif arrayall arraycompact
    arraycumsum arraydifference arrayelementornull arrayenumerate arrayflatten arrayintersect
    arraymax arraymin arraypopback arraypopfront arraypushback arraypushfront arrayreverse
    arraysum arrayuniq ascii assumenotnull base64decode base64encode base64urldecode bitand
    bitcount bitnot bitor bitshiftright bitxor cityhash64 corr countsubstrings
    countsubstringscaseinsensitive covarpop crc32 cutfragment cutquerystring
    cutquerystringandfragment cuturlparameter decodeurlcomponent decodeurlformcomponent
    dense_rank divide domainwithoutwww equals exp extracturlparameter extracturlparameternames
    extracturlparameters first_value formatreadabledecimalsize formatreadablesize fragment
    fromunixtimestamp fromunixtimestamp64milli fromunixtimestamp64nano greater grouparray
    grouparrayif groupuniqarrayif hex intdiv intdivorzero isfinite isnan isvalidutf8 lag
    laginframe last_value lead leadinframe leftpad leftutf8 less log log10 log2
    mapcontainsvalue mapfilter mapfromarrays mapupdate md5 median medianif minus modulo
    notequals nth_value parsedatetime64besteffortorzero parsedatetimebesteffortorzero path
    pathfull plus port positionutf8 positivemodulo pow protocol quantileexact quantileexactif
    quantiles quantilesif querystring rank repeat reverse right rightpad rightutf8 rounddown
    row_number sha1 sha256 sha512 sign siphash128 siphash64 sqrt startswithcaseinsensitive
    stddevpop sumdistinct sumwithoverflow tobool todateornull todatetimeorzero todayofmonth
    todayofweek todayofyear todecimal64ornull tofixedstring tofloat64ordefault tohour
    toint16ornull toint256 toint32ordefault toint64ordefault toint8 toint8ornull tomillisecond
    tominute tomonday tomonth tonullable toquarter torelativeminutenum tosecond
    tostartofmillisecond tostartofsecond totimezone touint128 touint16ordefault touint8
    touint8ornull tounixtimestamp64nano touuid touuidornull tovalidutf8 toyear translate
    trimboth trimleft trimright trybase64decode trybase64urldecode unhex uniqcombined
    uniqcombined64 uniqcombined64if uniqcombinedif uniqif varpop varsamp xxhash64

    anymapif arraysort char current_timestamp date_trunc grouparraysortedif grouping
    groupuniqarrayarray maxornull medianexact minmapif multisearchany regexp_replace replace
    summap summapif topk topkif tostartoffiveminute totypename

    anyheavy arrayfirst arrayreversesort avgornull cutipv6 grouparraysorted
    groupuniqarrayarrayif ipv6stringtonum isipaddressinrange timestamp toipv6 transform

    concatwithseparator countdistinctif emptyarraystring extractgroups ipv6numtostring
    ipv6stringtonumordefault isipv4string isipv6string lpad mod quantileexactornull
    quantileornull topkweightedif uniqexactarrayif

    any_value anyheavyif anyornull anyornullif anyrespectnulls argmaxornull array_agg
    array_aggdistinct arrayavg arrayfill arrayfirstindex arrayfirstornull arrayfold arraylast
    arraylastindex arrayresize arraysplit arraywithconstant avgornullif basename bytesize
    char_length concat_ws corrif corrstable countequal countifdistinct countmatches
    cuttofirstsignificantsubdomain cuttofirstsignificantsubdomainwithwww date editdistance
    emptyarraytosingle extractallgroups extractallgroupshorizontal extractallgroupsvertical
    farmfingerprint64 firstline flatten grouparrayarray grouparrayarraydistinct
    grouparraydistinct grouparraydistinctarray grouparraydistinctif grouparrayifdistinct
    grouparrayinsertat grouparraysample groupbitxor groupbitxorif groupconcat hassubstr hastoken
    hastokencaseinsensitive hour ifnotfinite instr intervallengthsumif ipv4numtostring
    ipv4numtostringclassc ipv4stringtonum ipv4stringtonumordefault ipv4stringtonumornull
    ipv6cidrtorange ipv6stringtonumornull json_value jsonextractkeysandvalues locate mapapply
    mapexists mapextractkeylike materialize maxifornull maxintersections maxornullif
    medianexactif medianornull mid minifornull minornull minornullif minute multimatchallindices
    multimatchany multimatchanyindex multisearchallpositions
    multisearchallpositionscaseinsensitive multisearchallpositionscaseinsensitiveutf8
    multisearchanycaseinsensitiveutf8 multisearchfirstindex multisearchfirstindexcaseinsensitive
    multisearchfirstposition multisearchfirstpositioncaseinsensitive normalizedqueryhash
    normalizequery notilike octet_length quantilearray quantileexactarray quantileexactexclusive
    quantileexacthigh quantileexacthighif quantileexactinclusive quantileexactinclusiveif
    quantileexactinclusiveornullif quantileexactlow quantileexactlowif quantileexactornullif
    quantileexactweighted quantileordefaultif quantileornullif quantilesexact
    quantilesexactarray quantilesexactif quantilesexactinclusive quantilesexactinclusiveif
    quantilestdigest quantilestdigestif quantiletdigestornull quantiletiming rand range rankcorr
    regexp_matches regexp_substr reinterpretasint64 reinterpretasstring reinterpretasuint128
    reinterpretasuint32 reinterpretasuint64 reinterpretasuint8 rownumberinallblocks rpad second
    simplejsonextractint simplelinearregression splitbynonalpha splitbywhitespace string_agg
    substringindex sumforeach sumornull time_bucket timeslot toipv4 toipv4ordefault
    toipv4orzero toipv6ordefault toipv6ornull tokens topkarray topkweighted totime tuplenames
    uniqarrayif uniqexactarray unnest untuple visitparamextractfloat visitparamextractint
    visitparamextractraw visitparamextractstring visitparamextractuint windowfunnel
  ))

  @array_reduce_aggregates ~w(
    any anyIf anyLast argMax argMin avg avgIf count countIf groupArray groupArrayIf groupUniqArray
    groupUniqArrayIf max maxIf median medianExact min minIf sum sumDistinct sumIf sumMap uniq
    uniqExact uniqExactIf
  )
  @array_reduce_quantile ~r/\A(?:quantile|quantileExact)\([ \t]*(?:0(?:\.[0-9]{1,18})?|\.[0-9]{1,18}|1(?:\.0{1,18})?)[ \t]*\)\z/
  @in_functions ~w(in notin globalin globalnotin nullin notnullin globalnullin globalnotnullin)
  @array_joins ~w(ArrayJoin InnerArrayJoin LeftArrayJoin)
  @invalid_array_reduce {:error,
                         "arrayReduce requires a literal approved aggregate name and array arguments"}
  @invalid_in_operand {:error, "Unsupported right operand for sandboxed ClickHouse IN"}
  @invalid_json_extract {:error, "JSONExtract requires a literal supported return type"}

  @typep scope :: %{tables: MapSet.t(String.t()), params: MapSet.t(String.t())}
  @typep result :: :ok | {:error, String.t()}

  @spec validate(list(), list()) :: result()
  def validate(endpoint_ast, [%{"Query" => query}]) do
    tables =
      for %{"Query" => %{"with" => %{"cte_tables" => ctes}}} <- endpoint_ast,
          %{"alias" => %{"name" => %{"value" => name}}} <- ctes,
          into: MapSet.new(),
          do: name

    validate_node(query, %{
      tables: tables,
      params: MapSet.new(AstUtils.extract_parameters(endpoint_ast))
    })
  end

  def validate(_endpoint_ast, _consumer_ast),
    do: {:error, "Only SELECT queries allowed in sandboxed queries"}

  @doc false
  @spec parenthesize_current_timestamp(list() | nil, String.t() | nil) :: list() | nil
  def parenthesize_current_timestamp(ast, sql) when is_list(ast) and is_binary(sql) do
    if Regex.match?(~r/current_timestamp/i, sql),
      do: AstUtils.transform_recursive(ast, nil, &do_parenthesize_current_timestamp/2),
      else: ast
  end

  def parenthesize_current_timestamp(ast, _sql), do: ast

  @spec do_parenthesize_current_timestamp(term(), nil) :: {:recurse, term()}
  defp do_parenthesize_current_timestamp(
         {"Function",
          %{
            "name" => [%{"Identifier" => %{"value" => name, "quote_style" => nil}}],
            "args" => "None",
            "parameters" => "None"
          } = call} = node,
         nil
       ) do
    if String.downcase(name) == "current_timestamp" do
      args = %{"List" => %{"args" => [], "clauses" => [], "duplicate_treatment" => nil}}
      {:recurse, {"Function", %{call | "args" => args}}}
    else
      {:recurse, node}
    end
  end

  defp do_parenthesize_current_timestamp(node, nil), do: {:recurse, node}

  @spec validate_node(term(), scope()) :: result()
  defp validate_node(%{"body" => body, "with" => with_clause} = query, scope) do
    with {:ok, query_scope} <- validate_with(with_clause, scope),
         :ok <- validate_body(body, query_scope) do
      validate_node(Map.drop(query, ["body", "with"]), query_scope)
    end
  end

  defp validate_node(
         %{"join_operator" => operator, "relation" => relation, "global" => false} = join,
         scope
       )
       when operator in @array_joins do
    with :ok <- validate_array_join(relation, scope),
         do: validate_node(Map.drop(join, ~w(relation join_operator global)), scope)
  end

  defp validate_node(%{"join_operator" => operator}, _scope) when operator in @array_joins,
    do: {:error, "Unsupported ARRAY JOIN clause in sandboxed ClickHouse SQL"}

  defp validate_node({"relation", relation}, scope), do: validate_relation(relation, scope)

  defp validate_node({"In", %{"target" => %{"List" => [only]}, "expr" => expr}}, scope) do
    with :ok <- validate_in_target(only, scope), do: validate_node(expr, scope)
  end

  defp validate_node({"In", %{"target" => %{"List" => operands}, "expr" => expr}}, scope) do
    if Enum.all?(operands, &literal_operand?(&1, scope.params)),
      do: validate_node(expr, scope),
      else: @invalid_in_operand
  end

  defp validate_node({"In", %{"target" => %{"Subquery" => _} = target, "expr" => expr}}, scope) do
    with :ok <- validate_in_target(target, scope), do: validate_node(expr, scope)
  end

  defp validate_node({"In", _node}, _scope),
    do: {:error, "Unsupported IN expression in sandboxed ClickHouse SQL"}

  defp validate_node({"Function", %{"name" => name} = call}, scope),
    do: validate_function(name, call, scope)

  defp validate_node({"Function", _call}, _scope),
    do: {:error, "Only allowlisted functions are supported in sandboxed ClickHouse SQL"}

  defp validate_node({key, value}, _scope)
       when is_map_key(@unsupported_clauses, key) and value not in [nil, []],
       do: {:error, "Unsupported #{@unsupported_clauses[key]} clause in sandboxed ClickHouse SQL"}

  defp validate_node({_key, child}, scope), do: validate_node(child, scope)

  defp validate_node(children, scope) when is_list(children) or is_map(children) do
    Enum.reduce_while(children, :ok, fn child, :ok ->
      case validate_node(child, scope) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp validate_node(_value, _scope), do: :ok

  @spec validate_with(nil | map(), scope()) :: {:ok, scope()} | {:error, String.t()}
  defp validate_with(nil, scope), do: {:ok, scope}

  defp validate_with(%{"recursive" => false, "cte_tables" => ctes}, scope) do
    Enum.reduce_while(ctes, {:ok, scope}, fn cte, {:ok, cte_scope} ->
      case validate_cte(cte, cte_scope) do
        {:ok, _scope} = result -> {:cont, result}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp validate_with(_with, _scope),
    do: {:error, "Recursive CTEs are not allowed in sandboxed ClickHouse SQL"}

  @spec validate_cte(map(), scope()) :: {:ok, scope()} | {:error, String.t()}
  defp validate_cte(
         %{
           "alias" => %{"name" => %{"value" => name}},
           "query" => query,
           "from" => nil,
           "materialized" => nil
         },
         scope
       ) do
    if MapSet.member?(scope.tables, name) do
      {:error, "CTE #{name} shadows an existing CTE in sandboxed ClickHouse SQL"}
    else
      with :ok <- validate_node(query, scope),
           do: {:ok, %{scope | tables: MapSet.put(scope.tables, name)}}
    end
  end

  defp validate_cte(_cte, _scope), do: {:error, "Unsupported CTE in sandboxed ClickHouse SQL"}

  @spec validate_body(map(), scope()) :: result()
  defp validate_body(%{"Select" => select}, scope), do: validate_node(select, scope)
  defp validate_body(%{"Query" => query}, scope), do: validate_node(query, scope)

  defp validate_body(%{"SetOperation" => %{"left" => left, "right" => right}}, scope) do
    with :ok <- validate_body(left, scope), do: validate_body(right, scope)
  end

  defp validate_body(_body, _scope),
    do: {:error, "Only SELECT queries allowed in sandboxed ClickHouse SQL"}

  @spec validate_function(list(), map(), scope()) :: result()
  defp validate_function([%{"Identifier" => %{"value" => name}}], call, scope) do
    normalized_name = String.downcase(name)

    cond do
      normalized_name == "arrayreduce" ->
        validate_array_reduce(call, scope)

      normalized_name in @in_functions ->
        validate_membership_function(call, scope)

      MapSet.member?(@functions, normalized_name) ->
        validate_allowed_function(normalized_name, call, scope)

      true ->
        {:error, "Restricted function #{name} in sandboxed ClickHouse SQL"}
    end
  end

  defp validate_function(_name, _call, _scope),
    do: {:error, "Only allowlisted functions are supported in sandboxed ClickHouse SQL"}

  @spec validate_allowed_function(String.t(), map(), scope()) :: result()
  defp validate_allowed_function(name, call, scope)
       when name in ["jsonextract", "jsonextractkeysandvalues"],
       do: validate_json_extract(call, scope)

  defp validate_allowed_function(_name, call, scope), do: validate_node(call, scope)

  @spec validate_json_extract(map(), scope()) :: result()
  defp validate_json_extract(
         %{
           "args" => %{"List" => %{"args" => args, "clauses" => [], "duplicate_treatment" => nil}},
           "parameters" => "None"
         } = call,
         scope
       ),
       do: validate_json_extract(%{call | "args" => args}, scope)

  defp validate_json_extract(%{"args" => [_, _ | _] = args} = call, scope) do
    with %{"Unnamed" => %{"Expr" => %{"Value" => %{"value" => %{"SingleQuotedString" => type}}}}} <-
           List.last(args),
         true <- ClickHouseJsonType.supported?(type),
         true <- Enum.all?(args, &match?(%{"Unnamed" => %{"Expr" => _}}, &1)) do
      validate_node(call, scope)
    else
      _other -> @invalid_json_extract
    end
  end

  defp validate_json_extract(_call, _scope), do: @invalid_json_extract

  @spec validate_array_reduce(map(), scope()) :: result()
  defp validate_array_reduce(
         %{
           "args" => %{"List" => %{"args" => args, "clauses" => [], "duplicate_treatment" => nil}},
           "parameters" => "None"
         } = call,
         scope
       ),
       do: validate_array_reduce(%{call | "args" => args}, scope)

  defp validate_array_reduce(
         %{
           "args" => [
             %{
               "Unnamed" => %{
                 "Expr" => %{"Value" => %{"value" => %{"SingleQuotedString" => aggregate}}}
               }
             }
             | arrays
           ]
         } = call,
         scope
       )
       when is_binary(aggregate) and arrays != [] do
    if (aggregate in @array_reduce_aggregates or Regex.match?(@array_reduce_quantile, aggregate)) and
         Enum.all?(arrays, &match?(%{"Unnamed" => %{"Expr" => _}}, &1)),
       do: validate_node(call, scope),
       else: @invalid_array_reduce
  end

  defp validate_array_reduce(_call, _scope), do: @invalid_array_reduce

  @spec validate_membership_function(map(), scope()) :: result()
  defp validate_membership_function(
         %{
           "args" => %{
             "List" => %{
               "args" => [%{"Unnamed" => %{"Expr" => expr}}, %{"Unnamed" => %{"Expr" => target}}],
               "clauses" => [],
               "duplicate_treatment" => nil
             }
           },
           "parameters" => "None",
           "filter" => nil,
           "over" => nil,
           "null_treatment" => nil,
           "within_group" => [],
           "uses_odbc_syntax" => false
         },
         scope
       ) do
    with :ok <- validate_in_target(target, scope), do: validate_node(expr, scope)
  end

  defp validate_membership_function(_call, _scope), do: @invalid_in_operand

  @spec validate_in_target(map(), scope()) :: result()
  defp validate_in_target(%{"Identifier" => _} = identifier, scope),
    do: validate_table_name([identifier], scope)

  defp validate_in_target(%{"Subquery" => query}, scope), do: validate_node(query, scope)

  defp validate_in_target(target, scope) do
    if literal_operand?(target, scope.params), do: :ok, else: @invalid_in_operand
  end

  @spec validate_array_join(map(), scope()) :: result()
  defp validate_array_join(%{"Table" => %{"name" => name, "args" => args} = operand}, scope) do
    with :ok <- validate_table_modifiers(operand),
         do: validate_array_operand(name, args, scope)
  end

  defp validate_array_join(_relation, _scope),
    do: {:error, "Unsupported ARRAY JOIN operand in sandboxed ClickHouse SQL"}

  @spec validate_array_operand(list(), map() | nil, scope()) :: result()
  defp validate_array_operand([_ | _] = name, nil, _scope) do
    if Enum.all?(name, &match?(%{"Identifier" => _}, &1)),
      do: :ok,
      else: {:error, "Unsupported ARRAY JOIN operand in sandboxed ClickHouse SQL"}
  end

  defp validate_array_operand(name, %{"args" => args, "settings" => nil}, scope)
       when is_list(args) do
    if Enum.all?(args, &match?(%{"Unnamed" => %{"Expr" => _}}, &1)) do
      validate_function(name, %{"args" => args}, scope)
    else
      {:error, "Unsupported ARRAY JOIN operand in sandboxed ClickHouse SQL"}
    end
  end

  defp validate_array_operand(_name, _args, _scope),
    do: {:error, "Unsupported ARRAY JOIN operand in sandboxed ClickHouse SQL"}

  @spec validate_table_modifiers(map()) :: result()
  defp validate_table_modifiers(table) do
    if Enum.all?(Map.drop(table, ~w(name alias args)), fn {_key, value} ->
         value in [nil, [], false]
       end),
       do: :ok,
       else: {:error, "Unsupported table modifier in sandboxed ClickHouse SQL"}
  end

  @spec validate_relation(map(), scope()) :: result()
  defp validate_relation(%{"Table" => %{"name" => name, "args" => nil} = table}, scope) do
    with :ok <- validate_table_name(name, scope), do: validate_table_modifiers(table)
  end

  defp validate_relation(%{"Derived" => %{"subquery" => query, "sample" => nil}}, scope),
    do: validate_node(query, scope)

  defp validate_relation(%{"NestedJoin" => %{"table_with_joins" => join}}, scope),
    do: validate_node(join, scope)

  defp validate_relation(_relation, _scope),
    do:
      {:error,
       "Table functions and other non-CTE relations are not allowed in sandboxed ClickHouse SQL"}

  @spec validate_table_name(list(), scope()) :: result()
  defp validate_table_name([%{"Identifier" => %{"value" => name}}], scope) do
    if MapSet.member?(scope.tables, name),
      do: :ok,
      else: {:error, "Table not found in CTE: (#{name})"}
  end

  defp validate_table_name(_name, _scope),
    do: {:error, "Table not found in CTE: only unqualified CTE references are allowed"}

  @spec literal_operand?(map(), MapSet.t(String.t())) :: boolean()
  defp literal_operand?(%{"Value" => %{"value" => %{"Placeholder" => "@" <> name}}}, params),
    do: MapSet.member?(params, name)

  defp literal_operand?(%{"Value" => %{"value" => value}}, _params)
       when is_map_key(value, "Number") or is_map_key(value, "SingleQuotedString") or
              is_map_key(value, "Boolean"),
       do: true

  defp literal_operand?(%{"Value" => %{"value" => "Null"}}, _params), do: true

  defp literal_operand?(
         %{"UnaryOp" => %{"op" => op, "expr" => %{"Value" => %{"value" => %{"Number" => _}}}}},
         _params
       )
       when op in ~w(Plus Minus),
       do: true

  defp literal_operand?(%{"Tuple" => entries}, params),
    do: Enum.all?(entries, &literal_operand?(&1, params))

  defp literal_operand?(_expr, _params), do: false
end
