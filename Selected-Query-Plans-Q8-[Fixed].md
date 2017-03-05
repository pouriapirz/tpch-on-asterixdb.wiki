## Q8
It hits out of temp space issue at scale.

### AQL
The query (Q8) is:

```
for $t in (
  for $slnrcop in (
    for $s in dataset("Supplier")
    for $lnrcop in (
      for $lnrco in (
        for $l in dataset('LineItem')
        for $nrco in (
          for $o in dataset('Orders')
          for $nrc in (
            for $c in dataset('Customer')
            for $nr in (
              for $n1 in dataset('Nation')
              for $r1 in dataset('Region')
              where $n1.n_regionkey = $r1.r_regionkey and $r1.r_name = 'AMERICA'
              return { "n_nationkey": $n1.n_nationkey }
            )
            where $c.c_nationkey = $nr.n_nationkey
            return { "c_custkey": $c.c_custkey }
          )
          where $nrc.c_custkey = $o.o_custkey
          return {
            "o_orderdate" : $o.o_orderdate, 
            "o_orderkey": $o.o_orderkey 
          }
        )
        where $l.l_orderkey = $nrco.o_orderkey
          and $nrco.o_orderdate >= '1995-01-01' 
          and $nrco.o_orderdate <= '1996-12-31'
        return {
          "o_orderdate": $nrco.o_orderdate, 
          "l_partkey": $l.l_partkey, 
          "l_discount": $l.l_discount, 
          "l_extendedprice": $l.l_extendedprice, 
          "l_suppkey": $l.l_suppkey
        }
      )
      for $p in dataset("Part")
      where $p.p_partkey = $lnrco.l_partkey and $p.p_type = 'ECONOMY ANODIZED STEEL'
      return {
        "o_orderdate": $lnrco.o_orderdate, 
        "l_discount": $lnrco.l_discount, 
        "l_extendedprice": $lnrco.l_extendedprice, 
        "l_suppkey": $lnrco.l_suppkey 
      }
    )
    where $s.s_suppkey = $lnrcop.l_suppkey
    return {
      "o_orderdate": $lnrcop.o_orderdate, 
      "l_discount": $lnrcop.l_discount, 
      "l_extendedprice": $lnrcop.l_extendedprice, 
      "l_suppkey": $lnrcop.l_suppkey, 
      "s_nationkey": $s.s_nationkey
    }
  )
  for $n2 in dataset('Nation')
  where $slnrcop.s_nationkey = $n2.n_nationkey
  let $o_year := get-year($slnrcop.o_orderdate)
  return {
    "year": $o_year,
    "revenue": $slnrcop.l_extendedprice *(1-$slnrcop.l_discount),
    "s_name": $n2.n_name
  }
)
group by $year := $t.year with $t
order by $year
return {
  "year": $year,
  "mkt_share": sum(for $i in $t return switch-case($i.s_name='BRAZIL', true, $i.revenue, false, 0.0))/ 
        sum(for $i in $t return $i.revenue)
}
```

Optimized plan for AQL (Q8) is:

```
distribute result [%0->$$101]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$101])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$101] <- [function-call: asterix:closed-object-constructor, Args:[AString: {year}, %0->$$16, AString: {mkt_share}, function-call: asterix:numeric-divide, Args:[%0->$$128, %0->$$129]]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$16(ASC) ]  |PARTITIONED|
          group by ([$$16 := %0->$$165]) decor ([]) {
                    aggregate [$$128, $$129] <- [function-call: asterix:agg-sum, Args:[%0->$$163], function-call: asterix:agg-sum, Args:[%0->$$164]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$165]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$165]  |PARTITIONED|
              group by ([$$165 := %0->$$112]) decor ([]) {
                        aggregate [$$163, $$164] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:switch-case, Args:[function-call: algebricks:eq, Args:[%0->$$160, AString: {BRAZIL}], ABoolean: {true}, function-call: asterix:numeric-multiply, Args:[%0->$$146, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$145]], ABoolean: {false}, ADouble: {0.0}]], function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$146, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$145]]]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$112]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$160, $$112, $$145, $$146])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$112] <- [function-call: asterix:get-year, Args:[%0->$$142]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$160, $$145, $$146, $$142])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:eq, Args:[%0->$$156, %0->$$122])
                          -- HYBRID_HASH_JOIN [$$156][$$122]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$156]  |PARTITIONED|
                              project ([$$145, $$146, $$156, $$142])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$114, %0->$$147])
                                  -- HYBRID_HASH_JOIN [$$114][$$147]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$114, $$156])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$156] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$114, $$0] <- tpch_450:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$147]  |PARTITIONED|
                                      project ([$$145, $$146, $$147, $$142])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$121, %0->$$144])
                                          -- HYBRID_HASH_JOIN [$$144][$$121]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$144]  |PARTITIONED|
                                              project ([$$144, $$145, $$146, $$147, $$142])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$115, %0->$$117])
                                                  -- HYBRID_HASH_JOIN [$$115][$$117]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$115]  |PARTITIONED|
                                                      project ([$$144, $$145, $$146, $$147, $$115])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$147, $$146, $$145, $$144] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          project ([$$1, $$115])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$115, $$116, $$1] <- tpch_450:LineItem
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$117]  |PARTITIONED|
                                                      project ([$$117, $$142])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          join (function-call: algebricks:eq, Args:[%0->$$118, %0->$$135])
                                                          -- HYBRID_HASH_JOIN [$$135][$$118]  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$135]  |PARTITIONED|
                                                              select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$142, AString: {1995-01-01}], function-call: algebricks:le, Args:[%0->$$142, AString: {1996-12-31}]])
                                                              -- STREAM_SELECT  |PARTITIONED|
                                                                project ([$$117, $$135, $$142])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$142, $$135] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {1}]]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      unnest-map [$$117, $$2] <- function-call: asterix:index-search, Args:[AString: {Orders}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$169, AInt32: {1}, %0->$$169, TRUE, TRUE, TRUE]
                                                                      -- BTREE_SEARCH  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          order (ASC, %0->$$169) 
                                                                          -- STABLE_SORT [$$169(ASC)]  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              project ([$$169])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  unnest-map [$$168, $$169] <- function-call: asterix:index-search, Args:[AString: {orders_orderdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$166, AInt32: {1}, %0->$$167, TRUE, TRUE, FALSE]
                                                                                  -- BTREE_SEARCH  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      assign [$$166, $$167] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                      -- ASSIGN  |PARTITIONED|
                                                                                        empty-tuple-source
                                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$118]  |PARTITIONED|
                                                              project ([$$118])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  join (function-call: algebricks:eq, Args:[%0->$$132, %0->$$119])
                                                                  -- HYBRID_HASH_JOIN [$$132][$$119]  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$132]  |PARTITIONED|
                                                                      project ([$$132, $$118])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$132] <- [function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {3}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$118, $$3] <- tpch_450:Customer
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$119]  |PARTITIONED|
                                                                      project ([$$119])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          join (function-call: algebricks:eq, Args:[%0->$$130, %0->$$120])
                                                                          -- HYBRID_HASH_JOIN [$$130][$$120]  |PARTITIONED|
                                                                            exchange
                                                                            -- HASH_PARTITION_EXCHANGE [$$130]  |PARTITIONED|
                                                                              project ([$$130, $$119])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                assign [$$130] <- [function-call: asterix:field-access-by-index, Args:[%0->$$4, AInt32: {2}]]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    replicate
                                                                                    -- REPLICATE  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        data-scan []<-[$$119, $$4] <- tpch_450:Nation
                                                                                        -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                          exchange
                                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                            empty-tuple-source
                                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              project ([$$120])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$5, AInt32: {1}], AString: {AMERICA}])
                                                                                -- STREAM_SELECT  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    data-scan []<-[$$120, $$5] <- tpch_450:Region
                                                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        empty-tuple-source
                                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$121])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {4}], AString: {ECONOMY ANODIZED STEEL}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$121, $$10] <- tpch_450:Part
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$160, $$122])
                              -- STREAM_PROJECT  |PARTITIONED|
                                assign [$$160] <- [function-call: asterix:field-access-by-index, Args:[%0->$$13, AInt32: {1}]]
                                -- ASSIGN  |PARTITIONED|
                                  project ([$$122, $$13])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$122, $$13] <- [%0->$$119, %0->$$4]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$119, $$4] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|

```

### Nested AQL
The query (Q8) is:
 
```
for $t in (
  for $slnrcop in (
    for $s in dataset Supplier
    for $lnrcop in (
       for $lnrco in (
          for $o in dataset NestedOrders
          for $l in $o.o_lineitems
          for $nrc in (
            for $c in dataset Customer
            for $nr in (
              for $n1 in dataset Nation
              for $r1 in dataset Region
              where $n1.n_regionkey = $r1.r_regionkey and $r1.r_name = 'AMERICA'
              return { "n_nationkey": $n1.n_nationkey }
            ) //nr
            where $c.c_nationkey = $nr.n_nationkey
            return { "c_custkey": $c.c_custkey }
          ) //ncr
          where $nrc.c_custkey = $o.o_custkey
          and $o.o_orderdate >= '1995-01-01' 
          and $o.o_orderdate <= '1996-12-31'
          return {
            "o_orderdate" : $o.o_orderdate, 
            "o_orderkey": $o.o_orderkey, 
	    "l_partkey": $l.l_partkey, 
            "l_discount": $l.l_discount, 
            "l_extendedprice": $l.l_extendedprice, 
            "l_suppkey": $l.l_suppkey          
         }
      ) //lnrco
    for $p in dataset Part
      where $p.p_partkey = $lnrco.l_partkey and $p.p_type = 'ECONOMY ANODIZED STEEL'
      return {
        "o_orderdate": $lnrco.o_orderdate, 
        "l_discount": $lnrco.l_discount, 
        "l_extendedprice": $lnrco.l_extendedprice, 
        "l_suppkey": $lnrco.l_suppkey 
      }
    ) //lnrcop
    where $s.s_suppkey = $lnrcop.l_suppkey
    return {
      "o_orderdate": $lnrcop.o_orderdate, 
      "l_discount": $lnrcop.l_discount, 
      "l_extendedprice": $lnrcop.l_extendedprice, 
      "l_suppkey": $lnrcop.l_suppkey, 
      "s_nationkey": $s.s_nationkey
    }
  ) //slnrcop
  for $n2 in dataset Nation
  where $slnrcop.s_nationkey = $n2.n_nationkey
  let $o_year := get-year($slnrcop.o_orderdate)
  return {
    "year": $o_year,
    "revenue": $slnrcop.l_extendedprice *(1-$slnrcop.l_discount),
    "s_name": $n2.n_name
  }
) // t
group by $year := $t.year with $t
order by $year
return {
  "year": $year,
  "mkt_share": sum(for $i in $t return switch-case($i.s_name='BRAZIL', true, $i.revenue, false, 0.0))/ 
        sum(for $i in $t return $i.revenue)
}
```
Optimized query plan for nested AQL (Q8) is:

```
distribute result [%0->$$94]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$94])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$94] <- [function-call: asterix:closed-object-constructor, Args:[AString: {year}, %0->$$15, AString: {mkt_share}, function-call: asterix:numeric-divide, Args:[%0->$$119, %0->$$120]]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$15(ASC) ]  |PARTITIONED|
          group by ([$$15 := %0->$$154]) decor ([]) {
                    aggregate [$$119, $$120] <- [function-call: asterix:agg-sum, Args:[%0->$$152], function-call: asterix:agg-sum, Args:[%0->$$153]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$154]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$154]  |PARTITIONED|
              group by ([$$154 := %0->$$105]) decor ([]) {
                        aggregate [$$152, $$153] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:switch-case, Args:[function-call: algebricks:eq, Args:[%0->$$149, AString: {BRAZIL}], ABoolean: {true}, function-call: asterix:numeric-multiply, Args:[%0->$$135, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$134]], ABoolean: {false}, ADouble: {0.0}]], function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$135, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$134]]]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$105]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$149, $$134, $$135, $$105])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$105] <- [function-call: asterix:get-year, Args:[%0->$$114]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$114, $$149, $$134, $$135])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:eq, Args:[%0->$$145, %0->$$113])
                          -- HYBRID_HASH_JOIN [$$145][$$113]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$145]  |PARTITIONED|
                              project ([$$145, $$114, $$134, $$135])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$107, %0->$$136])
                                  -- HYBRID_HASH_JOIN [$$107][$$136]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$145, $$107])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$145] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$107, $$0] <- tpch_450:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$136]  |PARTITIONED|
                                      project ([$$114, $$134, $$135, $$136])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$112, %0->$$133])
                                          -- HYBRID_HASH_JOIN [$$133][$$112]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$133]  |PARTITIONED|
                                              project ([$$114, $$133, $$134, $$135, $$136])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$109, %0->$$126])
                                                  -- HYBRID_HASH_JOIN [$$126][$$109]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$126]  |PARTITIONED|
                                                      project ([$$114, $$133, $$134, $$135, $$136, $$126])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$136, $$135, $$134, $$133] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {0}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          project ([$$114, $$2, $$126])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            unnest $$2 <- function-call: asterix:scan-collection, Args:[%0->$$128]
                                                            -- UNNEST  |PARTITIONED|
                                                              select (function-call: algebricks:and, Args:[function-call: algebricks:le, Args:[%0->$$114, AString: {1996-12-31}], function-call: algebricks:ge, Args:[%0->$$114, AString: {1995-01-01}]])
                                                              -- STREAM_SELECT  |PARTITIONED|
                                                                project ([$$128, $$114, $$126])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$126, $$114, $$128] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {9}]]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    project ([$$1])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        unnest-map [$$108, $$1] <- function-call: asterix:index-search, Args:[AString: {NestedOrders}, AInt32: {0}, AString: {tpch_450}, AString: {NestedOrders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$158, AInt32: {1}, %0->$$158, TRUE, TRUE, TRUE]
                                                                        -- BTREE_SEARCH  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            order (ASC, %0->$$158) 
                                                                            -- STABLE_SORT [$$158(ASC)]  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                project ([$$158])
                                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    unnest-map [$$157, $$158] <- function-call: asterix:index-search, Args:[AString: {nestedorders_orderdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {NestedOrders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$155, AInt32: {1}, %0->$$156, TRUE, TRUE, FALSE]
                                                                                    -- BTREE_SEARCH  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        assign [$$155, $$156] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                        -- ASSIGN  |PARTITIONED|
                                                                                          empty-tuple-source
                                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$109]  |PARTITIONED|
                                                      project ([$$109])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          join (function-call: algebricks:eq, Args:[%0->$$123, %0->$$110])
                                                          -- HYBRID_HASH_JOIN [$$123][$$110]  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$123]  |PARTITIONED|
                                                              project ([$$123, $$109])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                assign [$$123] <- [function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {3}]]
                                                                -- ASSIGN  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    data-scan []<-[$$109, $$3] <- tpch_450:Customer
                                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        empty-tuple-source
                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$110]  |PARTITIONED|
                                                              project ([$$110])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  join (function-call: algebricks:eq, Args:[%0->$$121, %0->$$111])
                                                                  -- HYBRID_HASH_JOIN [$$121][$$111]  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$121]  |PARTITIONED|
                                                                      project ([$$121, $$110])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$121] <- [function-call: asterix:field-access-by-index, Args:[%0->$$4, AInt32: {2}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            replicate
                                                                            -- REPLICATE  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                data-scan []<-[$$110, $$4] <- tpch_450:Nation
                                                                                -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    empty-tuple-source
                                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      project ([$$111])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$5, AInt32: {1}], AString: {AMERICA}])
                                                                        -- STREAM_SELECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$111, $$5] <- tpch_450:Region
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$112])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$9, AInt32: {4}], AString: {ECONOMY ANODIZED STEEL}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$112, $$9] <- tpch_450:Part
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$113, $$149])
                              -- STREAM_PROJECT  |PARTITIONED|
                                assign [$$149] <- [function-call: asterix:field-access-by-index, Args:[%0->$$12, AInt32: {1}]]
                                -- ASSIGN  |PARTITIONED|
                                  project ([$$113, $$12])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$113, $$12] <- [%0->$$110, %0->$$4]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$110, $$4] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

### Sqlpp
The query (Q8) is:

```
use tpch_450;
 

SELECT  year,
        SUM( CASE t.s_name = 'BRAZIL' WHEN true THEN t.revenue ELSE 0.0 END ) / SUM(t.revenue) AS mkt_share
FROM  (
        SELECT o_year AS year,
               slnrcop.l_extendedprice * (1 - slnrcop.l_discount) AS revenue,
               n2.n_name AS s_name
        FROM  (
                SELECT lnrcop.o_orderdate, lnrcop.l_discount, lnrcop.l_extendedprice, lnrcop.l_suppkey, s.s_nationkey
                FROM  Supplier s,
                (
                  SELECT lnrco.o_orderdate, lnrco.l_discount, lnrco.l_extendedprice, lnrco.l_suppkey
                  FROM  (
                         SELECT nrco.o_orderdate, l.l_partkey, l.l_discount, l.l_extendedprice, l.l_suppkey
                         FROM  LineItem l,
                               (
                                SELECT o.o_orderdate, o.o_orderkey
                                FROM  Orders o,
                                      (
                                        SELECT c.c_custkey
                                        FROM  Customer c,
                                              (
                                                SELECT n.n_nationkey
                                                FROM  Nation n,
                                                      Region r
                                                WHERE n.n_regionkey = r.r_regionkey AND r.r_name = 'AMERICA'
                                                ) AS nr
                                         WHERE c.c_nationkey = nr.n_nationkey
                                       ) AS nrc
                                WHERE nrc.c_custkey = o.o_custkey
                                ) AS nrco
                        WHERE l.l_orderkey = nrco.o_orderkey and nrco.o_orderdate >= '1995-01-01' and nrco.o_orderdate < '1996-12-31'
                        ) AS lnrco,
                        Part p
                        WHERE p.p_partkey = lnrco.l_partkey and p.p_type = 'ECONOMY ANODIZED STEEL'
                    ) AS lnrcop
                WHERE s.s_suppkey = lnrcop.l_suppkey
                ) AS slnrcop,
                Nation n2
                LET o_year = `get-year`(slnrcop.o_orderdate)
                WHERE slnrcop.s_nationkey = n2.n_nationkey
             ) as t
GROUP BY year
ORDER BY year
;
```

Optimized query plan for Sqlpp (Q8) is:

```
distribute result [%0->$$151]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$151])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$151] <- [function-call: asterix:closed-object-constructor, Args:[AString: {year}, %0->$$39, AString: {mkt_share}, function-call: asterix:numeric-divide, Args:[%0->$$169, %0->$$170]]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$39(ASC) ]  |PARTITIONED|
          group by ([$$39 := %0->$$208]) decor ([]) {
                    aggregate [$$169, $$170] <- [function-call: asterix:agg-sql-sum, Args:[%0->$$206], function-call: asterix:agg-sql-sum, Args:[%0->$$207]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$208]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$208]  |PARTITIONED|
              group by ([$$208 := %0->$$205]) decor ([]) {
                        aggregate [$$206, $$207] <- [function-call: asterix:agg-local-sql-sum, Args:[function-call: asterix:switch-case, Args:[ABoolean: {true}, function-call: algebricks:eq, Args:[ABoolean: {true}, function-call: algebricks:eq, Args:[%0->$$201, AString: {BRAZIL}]], function-call: asterix:numeric-multiply, Args:[%0->$$187, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$186]], ADouble: {0.0}]], function-call: asterix:agg-local-sql-sum, Args:[%0->$$148]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$205]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$148, $$201, $$186, $$187, $$205])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$148, $$205] <- [function-call: asterix:numeric-multiply, Args:[%0->$$187, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$186]], function-call: asterix:get-year, Args:[%0->$$183]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$183, $$201, $$186, $$187])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:eq, Args:[%0->$$197, %0->$$163])
                          -- HYBRID_HASH_JOIN [$$197][$$163]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$197]  |PARTITIONED|
                              project ([$$197, $$183, $$186, $$187])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$155, %0->$$188])
                                  -- HYBRID_HASH_JOIN [$$155][$$188]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$197, $$155])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$197] <- [function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$155, $$23] <- tpch_450:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$188]  |PARTITIONED|
                                      project ([$$183, $$186, $$187, $$188])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$162, %0->$$185])
                                          -- HYBRID_HASH_JOIN [$$185][$$162]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$185]  |PARTITIONED|
                                              project ([$$183, $$185, $$186, $$187, $$188])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$156, %0->$$158])
                                                  -- HYBRID_HASH_JOIN [$$156][$$158]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$156]  |PARTITIONED|
                                                      project ([$$185, $$186, $$187, $$188, $$156])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$188, $$187, $$186, $$185] <- [function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          project ([$$24, $$156])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$156, $$157, $$24] <- tpch_450:LineItem
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$158]  |PARTITIONED|
                                                      project ([$$183, $$158])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          join (function-call: algebricks:eq, Args:[%0->$$159, %0->$$176])
                                                          -- HYBRID_HASH_JOIN [$$176][$$159]  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$176]  |PARTITIONED|
                                                              select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$183, AString: {1995-01-01}], function-call: algebricks:lt, Args:[%0->$$183, AString: {1996-12-31}]])
                                                              -- STREAM_SELECT  |PARTITIONED|
                                                                project ([$$176, $$183, $$158])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$183, $$176] <- [function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {1}]]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      unnest-map [$$158, $$25] <- function-call: asterix:index-search, Args:[AString: {Orders}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$212, AInt32: {1}, %0->$$212, TRUE, TRUE, TRUE]
                                                                      -- BTREE_SEARCH  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          order (ASC, %0->$$212) 
                                                                          -- STABLE_SORT [$$212(ASC)]  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              project ([$$212])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  unnest-map [$$211, $$212] <- function-call: asterix:index-search, Args:[AString: {orders_orderdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$209, AInt32: {1}, %0->$$210, TRUE, FALSE, FALSE]
                                                                                  -- BTREE_SEARCH  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      assign [$$209, $$210] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                      -- ASSIGN  |PARTITIONED|
                                                                                        empty-tuple-source
                                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                            exchange
                                                            -- HASH_PARTITION_EXCHANGE [$$159]  |PARTITIONED|
                                                              project ([$$159])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  join (function-call: algebricks:eq, Args:[%0->$$173, %0->$$160])
                                                                  -- HYBRID_HASH_JOIN [$$173][$$160]  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$173]  |PARTITIONED|
                                                                      project ([$$173, $$159])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$173] <- [function-call: asterix:field-access-by-index, Args:[%0->$$26, AInt32: {3}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$159, $$26] <- tpch_450:Customer
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$160]  |PARTITIONED|
                                                                      project ([$$160])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          join (function-call: algebricks:eq, Args:[%0->$$171, %0->$$161])
                                                                          -- HYBRID_HASH_JOIN [$$171][$$161]  |PARTITIONED|
                                                                            exchange
                                                                            -- HASH_PARTITION_EXCHANGE [$$171]  |PARTITIONED|
                                                                              project ([$$160, $$171])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                assign [$$171] <- [function-call: asterix:field-access-by-index, Args:[%0->$$27, AInt32: {2}]]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    replicate
                                                                                    -- REPLICATE  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        data-scan []<-[$$160, $$27] <- tpch_450:Nation
                                                                                        -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                          exchange
                                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                            empty-tuple-source
                                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              project ([$$161])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {1}], AString: {AMERICA}])
                                                                                -- STREAM_SELECT  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    data-scan []<-[$$161, $$28] <- tpch_450:Region
                                                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        empty-tuple-source
                                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$162])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$33, AInt32: {4}], AString: {ECONOMY ANODIZED STEEL}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$162, $$33] <- tpch_450:Part
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$163, $$201])
                              -- STREAM_PROJECT  |PARTITIONED|
                                assign [$$201] <- [function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {1}]]
                                -- ASSIGN  |PARTITIONED|
                                  project ([$$163, $$36])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$163, $$36] <- [%0->$$160, %0->$$27]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$160, $$27] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|

```