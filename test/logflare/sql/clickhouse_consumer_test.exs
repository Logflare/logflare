defmodule Logflare.Sql.ClickHouseConsumerTest do
  use ExUnit.Case, async: true

  alias Logflare.Sql.ClickHouseConsumer
  alias Logflare.Sql.Parser

  @endpoint """
  WITH data AS (SELECT 1 AS a WHERE @filter = 'ok'),
       extra AS (SELECT 2 AS a),
       logs AS (SELECT 1)
  SELECT a FROM data
  """

  @standard_function_queries [
    {"numeric conversions",
     """
     SELECT toInt32('5'), toInt32OrNull('5'), toInt32OrZero('bad'), toInt64OrNull('5'),
       toInt64OrZero('bad'), toUInt16OrZero('bad'), toUInt32('5'), toUInt32OrNull('5'),
       toUInt32OrZero('bad'), toUInt64OrNull('5'), toUInt64OrZero('bad'),
       toFloat32OrNull('5'), toFloat32OrZero('bad'), toFloat64OrZero('bad'),
       toUInt16('5'), toUInt16OrNull('5'), toUInt8OrZero('bad'), toInt16OrZero('bad'),
       greatest(1, 2), least(1, 2)
     FROM data
     """},
    {"string operations",
     """
     SELECT startsWith('hello', 'he'), endsWith('hello', 'lo'),
       splitByChar(',', 'a,b'), splitByString('::', 'a::b'),
       substring('hello', 2, 2), substr('hello', 2, 2), substringUTF8('hello', 2, 2),
       lengthUTF8('hello'), replaceOne('hello', 'l', 'x'), replaceRegexpAll('a1b2', '[0-9]+', '')
     FROM data
     """},
    {"URL and pattern operations",
     """
     SELECT domain('https://example.invalid/a'), left('abc', 2),
       replaceRegexpOne('a1b2', '[0-9]', 'x'), extract('v12', '([0-9]+)'), extractAll('a1b2', '[0-9]'),
       regexp_extract('v12', '([0-9]+)', 1), regexpExtract('v12', '([0-9]+)', 1),
       multiSearchAnyCaseInsensitive('abc', ['A']), positionCaseInsensitiveUTF8('abc', 'B'),
       splitByRegexp('[0-9]+', 'a12b')
     FROM data
     """},
    {"JSON operations",
     """
     SELECT JSONExtractRaw('{"a":1}', 'a'), JSONExtractArrayRaw('[1,2]'),
       JSONExtractKeys('{"a":1}'), JSONLength('[1,2]'), isValidJSON('{"a":1}'),
       JSONType('{"a":1}', 'a'), JSONExtractKeysAndValuesRaw('{"a":1}'), toJSONString([1, 2]),
       simpleJSONExtractString('{"level":"info"}', 'level'), simpleJSONHas('{"level":"info"}', 'level')
     FROM data
     """},
    {"date and time operations",
     """
     SELECT toDateTime64('2026-01-01 00:00:00', 6, 'UTC'), parseDateTimeBestEffortOrNull('2026-01-01'),
       parseDateTime64BestEffortOrNull('2026-01-01'), now('UTC'), now64(6, 'UTC'), today(), yesterday(),
       toUnixTimestamp(toDateTime('2026-01-01 00:00:00', 'UTC')),
       toUnixTimestamp64Micro(toDateTime64('2026-01-01 00:00:00', 6, 'UTC')),
       toUnixTimestamp64Milli(toDateTime64('2026-01-01 00:00:00', 3, 'UTC')),
       fromUnixTimestamp64Micro(0, 'UTC'), toStartOfWeek(toDate('2026-01-01')),
       toStartOfMonth(toDate('2026-01-01')),
       formatDateTime(toDateTime('2026-01-01 00:00:00', 'UTC'), '%F'),
       parseDateTimeBestEffort('2026-01-01', 'UTC'), parseDateTime64BestEffort('2026-01-01', 6, 'UTC'),
       toStartOfFiveMinutes(toDateTime('2026-01-01 00:02:00', 'UTC')),
       toStartOfFifteenMinutes(toDateTime('2026-01-01 00:02:00', 'UTC')),
       toStartOfTenMinutes(toDateTime('2026-01-01 00:02:00', 'UTC')),
       toStartOfQuarter(toDate('2026-01-01')), toStartOfYear(toDate('2026-01-01')),
       toDateTimeOrNull('2026-01-01 00:00:00', 'UTC'),
       toDateTime64OrNull('2026-01-01 00:00:00', 6, 'UTC'),
       dateTrunc('hour', toDateTime('2026-01-01 00:02:00', 'UTC')),
       addMinutes(toDateTime('2026-01-01 00:00:00', 'UTC'), 2),
       toYYYYMM(toDate('2026-01-01')), toYYYYMMDD(toDate('2026-01-01'))
     FROM data
     """},
    {"interval constructors",
     """
     SELECT INTERVAL 1 DAY, toInterval(a, 'hour'), toIntervalNanosecond(a),
       toIntervalMicrosecond(a), toIntervalMillisecond(a), toIntervalSecond(a), toIntervalMinute(a),
       toIntervalHour(a), toIntervalDay(a), toIntervalWeek(a), toIntervalMonth(a),
       toIntervalQuarter(a), toIntervalYear(a)
     FROM data
     """},
    {"array and map operations",
     """
     SELECT arraySlice([1, 2, 3], 2), mapValues(attrs), mapContains(attrs, 'a'),
       arrayElement([1, 2], 1), arrayDistinct([1, 1, 2]), hasAll([1, 2], [2]), hasAny([1, 2], [2]),
       empty([1]), indexOf([1, 2], 2), arrayConcat([1], [2]), arrayZip([1], ['a']),
       arrayStringConcat(['a', 'b'], ','), arrayMap(x -> x + 1, [1, 2]),
       arrayFilter(x -> x > 1, [1, 2]), arrayCount(x -> x > 1, [1, 2])
     FROM (SELECT map('a', 1) AS attrs FROM data)
     """},
    {"aggregate operations",
     """
     SELECT any(a), argMin(a, a), argMax(a, a), quantileIf(0.9)(a, a > 0), groupUniqArray(a),
       uniqExactIf(a, a > 0), maxIf(a, a > 0), avgIf(a, a > 0), minIf(a, a > 0),
       argMaxIf(a, a, a > 0), quantileTDigest(0.9)(a), quantileTDigestIf(0.9)(a, a > 0)
     FROM data
     """},
    {"scalar arithmetic and bit operations",
     """
     SELECT bitAnd(a, 3), bitCount(a), bitNot(a), bitOr(a, 2), bitShiftRight(a, 1), bitXor(a, 3),
       divide(a, 2), equals(a, 1), exp(a), greater(a, 0), less(a, 2), notEquals(a, 0),
       intDiv(a, 2), intDivOrZero(a, 2), isFinite(a), isNaN(a), log(a), log10(a), log2(a),
       minus(a, 1), modulo(a, 2), plus(a, 2), positiveModulo(a, 2), pow(a, 2),
       roundDown(a, [0, 1, 2]), sign(a), sqrt(a)
     FROM data
     """},
    {"date parts and timestamp arithmetic",
     """
     SELECT addHours(ts, 1), addMilliseconds(ts64, 3), addSeconds(ts, 2), fromUnixTimestamp(0),
       fromUnixTimestamp64Milli(0, 'UTC'), fromUnixTimestamp64Nano(0, 'UTC'),
       parseDateTime64BestEffortOrZero('bad'), parseDateTimeBestEffortOrZero('bad'),
       toDayOfMonth(ts), toDayOfWeek(ts), toDayOfYear(ts), toHour(ts), toMillisecond(ts64),
       toMinute(ts), toMonday(ts), toMonth(ts), toQuarter(ts), toRelativeMinuteNum(ts),
       toSecond(ts), toStartOfMillisecond(ts64), toStartOfSecond(ts64), toTimeZone(ts, 'UTC'),
       toUnixTimestamp64Nano(ts64), toYear(ts)
     FROM (
       SELECT toDateTime('2026-01-01 00:00:00', 'UTC') AS ts,
         toDateTime64('2026-01-01 00:00:00', 6, 'UTC') AS ts64
       FROM data
     )
     """},
    {"additional type conversions",
     """
     SELECT assumeNotNull(toNullable(a)), toBool(a), toDateOrNull('2026-01-01'),
       toDateTimeOrZero('bad', 'UTC'), toDecimal64OrNull('3.2', 2), toFixedString('a', 1),
       toFloat64OrDefault('bad'), toInt8('5'), toInt8OrNull('5'), toInt16OrNull('5'),
       toInt32OrDefault('bad'), toInt64OrDefault('bad'), toInt256(a), toUInt8('5'),
       toUInt8OrNull('5'), toUInt16OrDefault('bad'), toUInt128(a),
       toUUID('00000000-0000-0000-0000-000000000001'), toUUIDOrNull('bad'), toValidUTF8('abc')
     FROM data
     """},
    {"string utilities",
     """
     SELECT ascii('a'), countSubstrings('abba', 'b'), countSubstringsCaseInsensitive('aBba', 'b'),
       formatReadableSize(1000), formatReadableDecimalSize(1000), isValidUTF8('abc'),
       leftUTF8('abc', 2), right('abc', 2), rightUTF8('abc', 2), leftPad('a', 2, 'b'),
       rightPad('a', 2, 'b'), positionUTF8('abc', 'b'), repeat('a', 2), reverse('abc'),
       startsWithCaseInsensitive('abc', 'A'), translate('abc', 'a', 'b'), trimBoth(' a '),
       trimLeft(' a '), trimRight(' a ')
     FROM data
     """},
    {"encodings and hashes",
     """
     SELECT base64Decode('YQ=='), base64Encode('a'), base64URLDecode('YQ'),
       tryBase64Decode('YQ=='), tryBase64URLDecode('YQ'), cityHash64('abc'), CRC32('abc'),
       hex('abc'), unhex('61'), hex(MD5('abc')), hex(SHA1('abc')), hex(SHA256('abc')),
       hex(SHA512('abc')), sipHash64('abc'), hex(sipHash128('abc')), xxHash64('abc')
     FROM data
     """},
    {"URL string parsing",
     """
     SELECT cutFragment(url), cutQueryString(url), cutQueryStringAndFragment(url),
       cutURLParameter(url, 'x'), decodeURLComponent('a%20b'), decodeURLFormComponent('a+b'),
       domainWithoutWWW(url), extractURLParameter(url, 'x'), extractURLParameterNames(url),
       extractURLParameters(url), fragment(url), path(url), pathFull(url), port(url),
       protocol(url), queryString(url)
     FROM (SELECT 'https://www.example.invalid:8080/a?x=1#section' AS url FROM data)
     """},
    {"additional array and map operations",
     """
     SELECT arrayAll(x -> x > 0, arr), arrayCompact(arr), arrayCumSum(arr), arrayDifference(arr),
       arrayElementOrNull(arr, 1), arrayEnumerate(arr), arrayFlatten([arr]),
       arrayIntersect(arr, [1]), arrayMax(arr), arrayMin(arr), arrayPopBack(arr),
       arrayPopFront(arr), arrayPushBack(arr, 3), arrayPushFront(arr, 3), arrayReverse(arr),
       arraySum(arr), arrayUniq(arr), mapContainsValue(attrs, 1),
       mapFilter((k, v) -> v > 1, attrs), mapFromArrays(['a'], [1]), mapUpdate(attrs, map('c', 3))
     FROM (SELECT [1, 2, 2] AS arr, map('a', 1, 'b', 2) AS attrs FROM data)
     """},
    {"conditional and distribution aggregates",
     """
     SELECT anyIf(a, a > 0), anyLast(a), anyLastIf(a, a > 0), argMinIf(a, a, a > 0), corr(a, a),
       covarPop(a, a), stddevPop(a), varPop(a), varSamp(a), groupArray(a), groupArrayIf(a, a > 0),
       groupUniqArrayIf(a, a > 0), median(a), medianIf(a, a > 0), quantileExact(0.9)(a),
       quantileExactIf(0.9)(a, a > 0), quantiles(0.5, 0.9)(a), quantilesIf(0.5, 0.9)(a, a > 0),
       sumDistinct(a), sumWithOverflow(a), uniqIf(a, a > 0), uniqCombined(a), uniqCombined64(a),
       uniqCombinedIf(a, a > 0), uniqCombined64If(a, a > 0)
     FROM data
     """},
    {"window operations",
     """
     SELECT row_number() OVER (ORDER BY a), rank() OVER (ORDER BY a),
       dense_rank() OVER (ORDER BY a), lag(a, 1) OVER (ORDER BY a), lead(a, 1) OVER (ORDER BY a),
       lagInFrame(a, 1) OVER (ORDER BY a), leadInFrame(a, 1) OVER (ORDER BY a),
       first_value(a) OVER (ORDER BY a), last_value(a) OVER (ORDER BY a),
       nth_value(a, 1) OVER (ORDER BY a)
     FROM data
     """},
    {"array reductions",
     """
     SELECT arrayReduce('any', [a]), arrayReduce('anyIf', [a], [1]), arrayReduce('anyLast', [a]),
       arrayReduce('argMax', [a], [1]), arrayReduce('argMin', [a], [1]),
       arrayReduce('avg', [a]), arrayReduce('avgIf', [a], [1]),
       arrayReduce('count', [a]), arrayReduce('countIf', [1]),
       arrayReduce('groupArray', [a]), arrayReduce('groupArrayIf', [a], [1]),
       arrayReduce('groupUniqArray', [a]), arrayReduce('groupUniqArrayIf', [a], [1]),
       arrayReduce('max', [a]), arrayReduce('maxIf', [a], [1]),
       arrayReduce('min', [a]), arrayReduce('minIf', [a], [1]), arrayReduce('sum', [a]),
       arrayReduce('sumDistinct', [a]), arrayReduce('sumIf', [a], [1]),
       arrayReduce('uniq', [a]), arrayReduce('uniqExact', [a]), arrayReduce('uniqExactIf', [a], [1]),
       arrayReduce('median', [a, 2, 3]), arrayReduce('medianExact', [a, 2, 3]),
       arrayReduce('sumMap', [[a, 2], [a, 3]], [[10, 20], [30, 40]]),
       arrayReduce('quantile(0)', [a, 2, 3]), arrayReduce('quantile(0.95)', [a, 2, 3]),
       arrayReduce('quantileExact( 1.0 )', [a, 2, 3]), arrayReduce('quantileExact(.5)', [a, 2, 3])
     FROM data
     """},
    {"array reduction inside ARRAY JOIN",
     "SELECT n FROM data ARRAY JOIN arrayReduce('groupArray', [a]) AS n"},
    {"timestamp aliases",
     """
     SELECT current_timestamp AS bare_lower, CURRENT_TIMESTAMP AS bare_upper,
       current_timestamp() AS called, date_trunc('hour', now()), toStartOfFiveMinute(now())
     FROM data
     """},
    {"sorting and scalar aliases",
     """
     SELECT arraySort(x -> -x, [a, 2]), regexp_replace('a1b2', '[0-9]+', ''),
       replace('aba', 'a', 'x'), multiSearchAny('hello', ['el']), toTypeName(a), char(65, 66)
     FROM data
     """},
    {"grouping sets",
     "SELECT a, grouping(a), count() FROM data GROUP BY GROUPING SETS ((a), ())"},
    {"map and ranking aggregates",
     """
     SELECT sumMapIf(map('key', a), a > 0), anyMapIf(map('key', a), a > 0),
       minMapIf(map('key', a), a > 0), groupArraySortedIf(2)(a, a > 0),
       topK(2)(a), topKIf(2)(a, a > 0), groupUniqArrayArray([a]), maxOrNull(a),
       medianExact(a), sumMap([a], [1])
     FROM data
     """},
    {"remaining aggregate variants",
     """
     SELECT groupUniqArrayArrayIf([a], a > 0), avgOrNull(a), anyHeavy(a), groupArraySorted(2)(a)
     FROM data
     """},
    {"IP and timestamp conversions",
     """
     SELECT isIPAddressInRange('192.0.2.1', '192.0.2.0/24'), cutIPv6(CAST('2001:db8::1' AS IPv6), 2, 0),
       cutIPv6(toIPv6('2001:db8::1'), 2, 0), cutIPv6(IPv6StringToNum('2001:db8::1'), 2, 0),
       timestamp('2026-01-01 00:00:00'), timestamp('2026-01-01', '12:30:00')
     FROM data
     """},
    {"remaining array operations",
     """
     SELECT transform(a, [1], [2], 0), arrayReverseSort([a, 3, 2]),
       arrayReverseSort(x -> -x, [a, 3, 2]), arrayFirst(x -> x > 1, [a, 2, 3])
     FROM data
     """},
    {"paid-read IPv6 dashboard shape",
     """
     SELECT arrayMap(ip -> IPv6NumToString(ip),
         topKWeightedIf(2)(IPv6StringToNumOrDefault(address), toUInt64(a), a > 0)),
       IPv6NumToString(IPv6StringToNumOrDefault('invalid')) AS fallback_address
     FROM (SELECT '2001:db8::1' AS address, a FROM data)
     """},
    {"remaining scalar aliases and helpers",
     """
     SELECT extractGroups('n12', '([0-9]+)'), isIPv4String('192.0.2.1'), isIPv6String('2001:db8::1'),
       lpad('a', 3, '0'), concatWithSeparator('-', 'a', 'b'), emptyArrayString(), mod(a, 2)
     FROM data
     """},
    {"remaining conditional aggregates",
     """
     SELECT countDistinctIf(a, a > 0), quantileOrNull(0.5)(a), uniqExactArrayIf([a], a > 0),
       quantileExactOrNull(0.5)(a)
     FROM data
     """},
    {"login duration report with a nullable JSON value",
     """
     SELECT toUnixTimestamp(toStartOfMinute(logs.timestamp)) * 1000000 AS timestamp, count() AS count,
       round(avg(JSONExtract(event_message, 'duration', 'Nullable(Int64)')) / 1000000, 2) AS avg_ms,
       round(min(JSONExtract(event_message, 'duration', 'Nullable(Int64)')) / 1000000, 2) AS min_ms,
       round(max(JSONExtract(event_message, 'duration', 'Nullable(Int64)')) / 1000000, 2) AS max_ms
     FROM logs
     WHERE source = 'auth_logs' AND JSONExtractString(event_message, 'auth_event', 'action') = 'login'
     GROUP BY toUnixTimestamp(toStartOfMinute(logs.timestamp)) * 1000000 ORDER BY timestamp DESC
     """},
    {"JSONExtract scalar and composite types",
     """
     SELECT JSONExtract('true', 'Bool'), JSONExtract('"a"', 'String'),
       JSONExtract('42', 'Int8'), JSONExtract('42', 'Int16'), JSONExtract('42', 'Int32'),
       JSONExtract('42', 'Int64'), JSONExtract('42', 'Int128'), JSONExtract('42', 'Int256'),
       JSONExtract('42', 'UInt8'), JSONExtract('42', 'UInt16'), JSONExtract('42', 'UInt32'),
       JSONExtract('{"x":42}', 'x', 'UInt64'),
       JSONExtract('42', 'UInt128'), JSONExtract('42', 'UInt256'),
       JSONExtract('1.5', 'Float32'), JSONExtract('1.5', 'Float64'),
       JSONExtract('"2026-01-01"', 'Date'), JSONExtract('"2026-01-01"', 'Date32'),
       JSONExtract('"2026-01-01 12:00:00"', 'DateTime'), JSONExtract('"2026-01-01 12:00:00.123"', 'DateTime64'),
       JSONExtract('"00000000-0000-0000-0000-000000000001"', 'UUID'),
       JSONExtract('"192.0.2.1"', 'IPv4'), JSONExtract('"2001:db8::1"', 'IPv6'),
       JSONExtract('{"tags":["a",null]}', 'tags', 'Array(Nullable(String))'),
       JSONExtract('[42,"a"]', 'Tuple(UInt64, String)'),
       JSONExtract('{"a":[1,2]}', 'Map( String , Array(UInt64) )')
     FROM data
     """},
    {"JSONExtract in ARRAY JOIN",
     ~S|SELECT id FROM data ARRAY JOIN JSONExtract('{"ids":[1,2]}', 'ids', 'Array(UInt64)') AS id|},
    {"nullable and conditional aggregate variants",
     """
     SELECT minOrNull(a), minOrNullIf(a, a > 0), maxOrNullIf(a, a > 0), minIfOrNull(a, a > 0),
       maxIfOrNull(a, a > 0), sumOrNull(a), avgOrNullIf(a, a > 0), anyOrNull(a), anyOrNullIf(a, a > 0),
       anyHeavyIf(a, a > 0), anyRespectNulls(a), any_value(a), argMaxOrNull(a, a), medianOrNull(a),
       medianExactIf(a, a > 0), countIfDistinct(a, a > 0), corrIf(a, a, a > 0), groupBitXor(a),
       groupBitXorIf(a, a > 0), sumForEach([a]), uniqArrayIf([a], a > 0), uniqExactArray([a])
     FROM data
     """},
    {"array aggregates",
     """
     SELECT groupArrayDistinct(a), groupArrayDistinctIf(a, a > 0), groupArrayIfDistinct(a, a > 0),
       groupArrayArray([a]), groupArrayArrayDistinct([a]), groupArrayDistinctArray([a]),
       groupArrayInsertAt(a, 1), groupArraySample(3)(a), groupConcat(toString(a)),
       array_agg(a), array_aggDistinct(a), string_agg(toString(a), ','), topKArray(3)([a]),
       topKWeighted(3)(a, 1)
     FROM data
     """},
    {"quantile variants",
     """
     SELECT quantilesExact(0.5, 0.9)(a), quantilesExactIf(0.5, 0.9)(a, a > 0),
       quantilesExactInclusive(0.5)(a), quantilesExactInclusiveIf(0.5)(a, a > 0),
       quantilesExactArray(0.5)([a]), quantilesTDigest(0.5)(a), quantilesTDigestIf(0.5)(a, a > 0),
       quantileArray(0.5)([a]), quantileExactArray(0.5)([a]), quantileExactExclusive(0.5)(a),
       quantileExactHigh(0.5)(a), quantileExactHighIf(0.5)(a, a > 0), quantileExactInclusive(0.5)(a),
       quantileExactInclusiveIf(0.5)(a, a > 0), quantileExactInclusiveOrNullIf(0.5)(a, a > 0),
       quantileExactLow(0.5)(a), quantileExactLowIf(0.5)(a, a > 0), quantileExactOrNullIf(0.5)(a, a > 0),
       quantileExactWeighted(0.5)(a, 1), quantileOrDefaultIf(0.5)(a, a > 0),
       quantileOrNullIf(0.5)(a, a > 0), quantileTDigestOrNull(0.5)(a), quantileTiming(0.5)(a)
     FROM data
     """},
    {"statistical and row helpers",
     """
     SELECT rankCorr(a, a), corrStable(a, a), simpleLinearRegression(a, a), maxIntersections(a, a),
       intervalLengthSumIf(a, a, a > 0), windowFunnel(3600)(toDateTime(a), a = 1, a = 2),
       rowNumberInAllBlocks(), rand(), any(materialize(a))
     FROM data
     """},
    {"array, map and tuple helpers",
     """
     SELECT arrayAvg([a]), arrayFill(x -> x > 0, [a]), arrayFirstIndex(x -> x > 0, [a]),
       arrayFirstOrNull(x -> x > 0, [a]), arrayFold((acc, x) -> acc + x, [a], toUInt64(0)),
       arrayLast(x -> x > 0, [a]), arrayLastIndex(x -> x > 0, [a]), arrayResize([a], 3),
       arraySplit(x -> x > 0, [a]), arrayWithConstant(3, a), flatten([[a]]), range(3),
       emptyArrayToSingle([a]), countEqual([a], 1), hasSubstr([a], [a]), untuple(tuple(a, 1)),
       tupleNames(tuple(a)), mapApply((k, v) -> (k, v), map('a', a)),
       mapExists((k, v) -> v > 0, map('a', a)), mapExtractKeyLike(map('a', a), 'a%')
     FROM data
     """},
    {"unnest in the select list", "SELECT unnest([a]) AS n FROM data"},
    {"string and token helpers",
     """
     SELECT byteSize(a), char_length('abc'), octet_length('abc'), concat_ws('-', 'a', 'b'),
       rpad('a', 3, '0'), mid('abc', 1, 2), instr('abc', 'b'), locate('abc', 'b'),
       substringIndex('a.b.c', '.', 2), firstLine('a'), basename('/a/b'), editDistance('a', 'b'),
       tokens('a b'), splitByNonAlpha('a1b'), splitByWhitespace('a b'), notILike('abc', 'A%'),
       hasToken('a b', 'a'), hasTokenCaseInsensitive('a b', 'A'), countMatches('aaa', 'a'),
       normalizeQuery('SELECT 1'), normalizedQueryHash('SELECT 1'), farmFingerprint64('a'),
       reinterpretAsInt64('a'), reinterpretAsString(a), reinterpretAsUInt128('a'),
       reinterpretAsUInt32('a'), reinterpretAsUInt64('a'), reinterpretAsUInt8('a')
     FROM data
     """},
    {"regex and multi-pattern search",
     """
     SELECT extractAllGroups('a1', '([a-z])([0-9])'), extractAllGroupsHorizontal('a1', '([a-z])([0-9])'),
       extractAllGroupsVertical('a1', '([a-z])([0-9])'), regexp_matches('abc', 'b'),
       regexp_substr('abc', 'b'), multiMatchAny('abc', ['b']), multiMatchAnyIndex('abc', ['b']),
       multiMatchAllIndices('abc', ['b']), multiSearchAllPositions('abc', ['b']),
       multiSearchAllPositionsCaseInsensitive('abc', ['B']),
       multiSearchAllPositionsCaseInsensitiveUTF8('abc', ['B']),
       multiSearchAnyCaseInsensitiveUTF8('abc', ['B']), multiSearchFirstIndex('abc', ['b']),
       multiSearchFirstIndexCaseInsensitive('abc', ['B']), multiSearchFirstPosition('abc', ['b']),
       multiSearchFirstPositionCaseInsensitive('abc', ['B'])
     FROM data
     """},
    {"URL, IP, JSON and time helpers",
     """
     SELECT cutToFirstSignificantSubdomain('https://a.example.invalid/'),
       cutToFirstSignificantSubdomainWithWWW('https://www.example.invalid/'),
       IPv4NumToString(toUInt32(a)), IPv4NumToStringClassC(toUInt32(a)), IPv4StringToNum('192.0.2.1'),
       IPv4StringToNumOrDefault('bad'), IPv4StringToNumOrNull('bad'),
       IPv6CIDRToRange(toIPv6('2001:db8::1'), 32), IPv6StringToNumOrNull('bad'), toIPv4('192.0.2.1'),
       toIPv4OrDefault('bad'), toIPv4OrZero('bad'), toIPv6OrDefault('bad'), toIPv6OrNull('bad'),
       JSON_VALUE('{"a":1}', '$.a'), JSONExtractKeysAndValues('{"a":1}', 'Int64'),
       simpleJSONExtractInt('{"a":1}', 'a'), visitParamExtractFloat('{"a":1}', 'a'),
       visitParamExtractInt('{"a":1}', 'a'), visitParamExtractRaw('{"a":1}', 'a'),
       visitParamExtractString('{"a":"b"}', 'a'), visitParamExtractUInt('{"a":1}', 'a'),
       ifNotFinite(a / 0, 0), date('2026-01-01'), hour(now()), minute(now()), second(now()),
       timeSlot(now()), time_bucket(now(), INTERVAL 5 MINUTE), toTime(now())
     FROM data
     """}
  ]

  for {family, query} <- @standard_function_queries do
    test "allows reviewed ClickHouse #{family}" do
      assert :ok = validate(unquote(query))
    end
  end

  test "allows joins, IN subqueries and scoped consumer CTEs over exposed CTEs" do
    for sql <- [
          "SELECT data.a FROM data CROSS JOIN extra",
          "SELECT data.a FROM data JOIN extra ON data.a = extra.a",
          "SELECT l.a FROM data AS l JOIN data AS r ON l.a = r.a",
          "SELECT data.a FROM (data JOIN extra ON data.a = extra.a)",
          "SELECT data.a FROM data, extra",
          "SELECT a FROM data, (SELECT count() AS total FROM extra) AS t",
          "SELECT l.a FROM data AS l LEFT JOIN (SELECT a FROM extra) AS r ON l.a = r.a",
          "SELECT a FROM data WHERE a IN (SELECT a FROM extra)",
          "WITH local_data AS (SELECT a FROM data) SELECT a FROM local_data",
          "SELECT a FROM data UNION ALL SELECT a FROM extra"
        ] do
      assert :ok = validate(sql), sql
    end
  end

  test "rejects relations not exposed to the consumer, at any depth" do
    for sql <- [
          "SELECT a FROM unpublished",
          "SELECT data.a FROM data CROSS JOIN unpublished",
          "SELECT data.a FROM data, unpublished",
          "SELECT data.a FROM (data JOIN unpublished ON data.a = unpublished.a)",
          "SELECT a FROM data WHERE a IN (SELECT a FROM unpublished)",
          "SELECT a FROM workspace.data"
        ] do
      assert {:error, "Table not found in CTE:" <> _} = validate(sql), sql
    end
  end

  test "consumer CTEs are only visible in their scope and after their definition" do
    for sql <- [
          "WITH local_data AS (SELECT a FROM local_data) SELECT a FROM local_data",
          "WITH first_cte AS (SELECT a FROM later_cte), later_cte AS (SELECT a FROM data) SELECT a FROM first_cte",
          "SELECT a FROM local_data WHERE a IN (WITH local_data AS (SELECT a FROM data) SELECT a FROM local_data)"
        ] do
      assert {:error, "Table not found in CTE:" <> _} = validate(sql), sql
    end
  end

  test "IN lists accept literals, signed numbers and declared value parameters" do
    for sql <- [
          "SELECT a FROM data WHERE a IN (1, -2, NULL)",
          "SELECT a FROM data WHERE 'ok' NOT IN ('no', @filter)",
          "SELECT a FROM data WHERE (a, 'ok') IN ((1, 'ok'), (2, 'no'))"
        ] do
      assert :ok = validate(sql), sql
    end

    for sql <- [
          "SELECT a FROM data WHERE a IN (workspace.data)",
          "SELECT a FROM data WHERE a IN (1, extra)",
          "SELECT a FROM data WHERE a IN (@not_declared)"
        ] do
      assert {:error, "Unsupported right operand for sandboxed ClickHouse IN"} = validate(sql),
             sql
    end
  end

  test "IN accepts a single CTE in scope and validates function-style operands" do
    for sql <- [
          "SELECT a FROM data WHERE a IN extra",
          "SELECT a FROM data WHERE a IN (extra)",
          "SELECT a FROM data WHERE a NOT IN (SELECT a FROM extra)",
          "SELECT a FROM data WHERE in(a, (1, 2))",
          "SELECT a FROM data WHERE in('ok', ('no', @filter))",
          "SELECT a FROM data WHERE notIn(a, (SELECT a FROM extra))",
          "SELECT a FROM data WHERE in(a, extra)",
          "WITH local_data AS (SELECT a FROM data) SELECT a FROM data WHERE globalIn(a, local_data)"
        ] do
      assert :ok = validate(sql), sql
    end

    for sql <- [
          "SELECT a FROM data WHERE a IN unpublished",
          "SELECT a FROM data WHERE a GLOBAL IN (SELECT a FROM unpublished)",
          "SELECT a FROM data WHERE in(a, unpublished)",
          "SELECT a FROM data WHERE notIn(a, (SELECT a FROM unpublished))",
          "SELECT a FROM data WHERE a IN (WITH inner_data AS (SELECT a FROM extra) SELECT a FROM inner_data) AND in(a, inner_data)"
        ] do
      assert {:error, "Table not found in CTE:" <> _} = validate(sql), sql
    end

    for sql <- [
          "SELECT a FROM data WHERE in(a, workspace.extra)",
          "SELECT a FROM data WHERE in(a, (1, extra))",
          "SELECT a FROM data WHERE in(a, custom_transform(extra))",
          "SELECT a FROM data WHERE in(a, @not_declared)"
        ] do
      assert {:error, "Unsupported right operand for sandboxed ClickHouse IN"} = validate(sql),
             sql
    end

    assert {:error, "Unsupported IN expression in sandboxed ClickHouse SQL"} =
             validate("SELECT a FROM data WHERE a IN UNNEST(arr)")
  end

  test "ARRAY JOIN validates column and function operands without treating them as tables" do
    for sql <- [
          "SELECT a FROM data ARRAY JOIN arr AS x",
          "SELECT a FROM data INNER ARRAY JOIN arr AS x",
          "SELECT a FROM data LEFT ARRAY JOIN arr AS x",
          "SELECT k, count() AS n FROM data ARRAY JOIN mapKeys(log_attributes) AS k GROUP BY k",
          "SELECT arrayJoin([1, 2]) AS n FROM data"
        ] do
      assert :ok = validate(sql), sql
    end

    assert {:error, "Restricted function custom_transform" <> _} =
             validate("SELECT item FROM data ARRAY JOIN custom_transform(arr) AS item")

    assert {:error, "Restricted function custom_transform" <> _} =
             validate("SELECT item FROM data ARRAY JOIN mapKeys(custom_transform(arr)) AS item")

    assert {:error, "Table functions" <> _} =
             validate("SELECT k FROM data JOIN mapKeys(log_attributes) AS k ON data.a = k.a")
  end

  test "arrayReduce requires a literal approved aggregate name and array arguments" do
    for sql <- [
          "SELECT arrayReduce('custom_aggregate', [a]) FROM data",
          "SELECT arrayReduce('groupArray(1)', [a]) FROM data",
          "SELECT arrayReduce('quantile(1 / 2)', [a]) FROM data",
          "SELECT arrayReduce('quantile(0.1, 0.9)', [a]) FROM data",
          "SELECT arrayReduce('quantile(-0.1)', [a]) FROM data",
          "SELECT arrayReduce('quantileExact(1.01)', [a]) FROM data",
          "SELECT arrayReduce(concat('s', 'um'), [a]) FROM data",
          "SELECT arrayReduce(@filter, [a]) FROM data",
          "SELECT arrayReduce('sum') FROM data",
          "SELECT n FROM data ARRAY JOIN arrayReduce(concat('group', 'Array'), [a]) AS n"
        ] do
      assert {:error,
              "arrayReduce requires a literal approved aggregate name and array arguments"} =
               validate(sql),
             sql
    end
  end

  test "JSONExtract accepts only a literal supported return type" do
    for sql <- [
          "SELECT JSONExtract('{}') FROM data",
          "SELECT JSONExtract('{}', concat('UInt', '64')) FROM data",
          "SELECT JSONExtract('{}', @filter) FROM data",
          "SELECT n FROM data ARRAY JOIN JSONExtract('[]', concat('Array(', 'UInt64)')) AS n",
          "SELECT JSONExtractKeysAndValues('{}') FROM data",
          "SELECT JSONExtractKeysAndValues('{}', concat('UInt', '64')) FROM data",
          "SELECT JSONExtractKeysAndValues('{}', 'AggregateFunction(sum, UInt64)') FROM data"
        ] do
      assert {:error, "JSONExtract requires a literal supported return type"} = validate(sql), sql
    end

    for type <- [
          "AggregateFunction(sum, UInt64)",
          "Array(UInt64) String",
          "Map(UInt64, String)",
          "Nullable(Array(UInt64))",
          "Tuple(field UInt64)",
          "Tuple(UInt64,)",
          "Tuple(" <> Enum.map_join(1..17, ",", fn _ -> "Bool" end) <> ")",
          String.duplicate("Array(", 7) <> "Bool" <> String.duplicate(")", 7),
          String.duplicate(" ", 256) <> "UInt64"
        ] do
      assert {:error, "JSONExtract requires a literal supported return type"} =
               validate("SELECT JSONExtract('{}', '#{type}') FROM data"),
             type
    end
  end

  test "allows reviewed expression functions but not unknown or table functions" do
    assert :ok = validate("SELECT quantile(0.9)(a), count(), max(abs(a)) FROM data")

    for sql <- [
          "SELECT max(custom_transform(a)) FROM data",
          "SELECT quantileIf(0.9)(a, custom_transform(a)) FROM data",
          "SELECT arrayMap(x -> custom_transform(x), [a]) FROM data",
          "SELECT arrayFilter(x -> custom_transform(x), [a]) FROM data",
          "SELECT arrayCount(x -> custom_transform(x), [a]) FROM data",
          "SELECT arraySort(x -> custom_transform(x), [a]) FROM data",
          "SELECT arrayReverseSort(x -> custom_transform(x), [a]) FROM data",
          "SELECT arrayFirst(x -> custom_transform(x), [a]) FROM data",
          "SELECT mapFilter((k, v) -> custom_transform(v), map('a', a)) FROM data",
          "SELECT JSONExtract(custom_transform(a), 'String') FROM data",
          "SELECT JSONExtract('{}', custom_transform(a), 'String') FROM data",
          "SELECT n FROM data ARRAY JOIN JSONExtract(custom_transform(a), 'Array(UInt64)') AS n",
          "SELECT arrayReduce('sum', [custom_transform(a)]) FROM data",
          "SELECT n FROM data ARRAY JOIN arrayReduce('groupArray', [custom_transform(a)]) AS n"
        ] do
      assert {:error, "Restricted function custom_transform" <> _} = validate(sql)
    end

    assert {:error, "Table functions and other non-CTE relations" <> _} =
             validate("SELECT number FROM numbers(2)")
  end

  test "rejects output-format, aggregate-state and server-context functions" do
    for sql <- [
          "SELECT formatRow('CSV', a) FROM data",
          "SELECT formatRowNoNewline('CSV', a) FROM data",
          "SELECT uniqExactState(a) FROM data",
          "SELECT uniqExactMerge(s) FROM (SELECT uniqExactState(a) AS s FROM data)",
          "SELECT uniqExactIfState(a, a > 0) FROM data",
          "SELECT quantileState(0.5)(a) FROM data",
          "SELECT topKStateIf(3)(a, a > 0) FROM data",
          "SELECT initialQueryID() FROM data",
          "SELECT timezone() FROM data",
          "SELECT timeZoneOf(now()) FROM data",
          "SELECT currentDatabase() FROM data",
          "SELECT randomString(16) FROM data"
        ] do
      assert {:error, "Restricted function " <> _} = validate(sql), sql
    end
  end

  defp validate(sql) do
    assert {:ok, endpoint_ast} = Parser.parse("clickhouse", @endpoint)
    assert {:ok, consumer_ast} = Parser.parse("clickhouse", sql)
    ClickHouseConsumer.validate(endpoint_ast, consumer_ast)
  end
end
