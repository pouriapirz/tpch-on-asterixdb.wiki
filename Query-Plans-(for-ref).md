## Q7 (AQL)

```
declare function q7_volume_shipping_tmp() {
  for $n1 in dataset('Nation') 
  for $n2 in dataset('Nation')
  where ($n1.n_name='FRANCE' and $n2.n_name='GERMANY') or ($n1.n_name='GERMANY' and $n2.n_name='FRANCE')
  return {
    "supp_nation": $n1.n_name, 
    "cust_nation": $n2.n_name, 
    "s_nationkey": $n1.n_nationkey,      
    "c_nationkey": $n2.n_nationkey
  }
}

for $locs in (
  for $loc in (
    for $lo in (
      for $l in dataset('LineItem')
      for $o in dataset('Orders')
      where $o.o_orderkey = $l.l_orderkey and $l.l_shipdate >= '1995-01-01' 
        and $l.l_shipdate <= '1996-12-31'
      return {
        "l_shipdate": $l.l_shipdate, 
        "l_extendedprice": $l.l_extendedprice, 
        "l_discount": $l.l_discount, 
        "l_suppkey": $l.l_suppkey, 
        "o_custkey": $o.o_custkey 
      }
    )
    for $c in dataset('Customer')
    where $c.c_custkey = $lo.o_custkey
    return {
      "l_shipdate": $lo.l_shipdate, 
      "l_extendedprice": $lo.l_extendedprice, 
      "l_discount": $lo.l_discount, 
      "l_suppkey": $lo.l_suppkey, 
      "c_nationkey": $c.c_nationkey 
    }
  )
  for $s in dataset('Supplier')
  where $s.s_suppkey = $loc.l_suppkey
  return {
    "l_shipdate": $loc.l_shipdate, 
    "l_extendedprice": $loc.l_extendedprice, 
    "l_discount": $loc.l_discount, 
    "c_nationkey": $loc.c_nationkey, 
    "s_nationkey": $s.s_nationkey
  }
)
for $t in q7_volume_shipping_tmp()
where $locs.c_nationkey = $t.c_nationkey
  and $locs.s_nationkey = $t.s_nationkey
let $l_year0 := get-year($locs.l_shipdate)
group by $supp_nation := $t.supp_nation, $cust_nation := $t.cust_nation, $l_year := $l_year0
with $locs
let $revenue := sum(for $i in $locs return $i.l_extendedprice * (1 - $i.l_discount))
order by $supp_nation, $cust_nation, $l_year
return {
  "supp_nation": $supp_nation, 
  "cust_nation": $cust_nation, 
  "l_year": $l_year,
  "revenue": $revenue
}



distribute result [%0->$$95]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$95])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$95] <- [function-call: asterix:closed-object-constructor, Args:[AString: {supp_nation}, %0->$$11, AString: {cust_nation}, %0->$$12, AString: {l_year}, %0->$$13, AString: {revenue}, %0->$$114]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$11(ASC), $$12(ASC), $$13(ASC) ]  |PARTITIONED|
          group by ([$$11 := %0->$$139; $$12 := %0->$$140; $$13 := %0->$$141]) decor ([]) {
                    aggregate [$$114] <- [function-call: asterix:agg-sum, Args:[%0->$$138]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$139, $$140, $$141]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$139, $$140, $$141]  |PARTITIONED|
              group by ([$$139 := %0->$$99; $$140 := %0->$$100; $$141 := %0->$$10]) decor ([]) {
                        aggregate [$$138] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$119, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$120]]]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$99, $$100, $$10]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$99, $$100, $$119, $$120, $$10])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$10] <- [function-call: asterix:get-year, Args:[%0->$$98]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$98, $$99, $$100, $$119, $$120])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$127, %0->$$107], function-call: algebricks:eq, Args:[%0->$$132, %0->$$106]])
                          -- HYBRID_HASH_JOIN [$$127, $$132][$$107, $$106]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$127, $$132]  |PARTITIONED|
                              project ([$$98, $$132, $$119, $$120, $$127])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$105, %0->$$121])
                                  -- HYBRID_HASH_JOIN [$$121][$$105]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$121]  |PARTITIONED|
                                      project ([$$98, $$119, $$120, $$121, $$127])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$104, %0->$$122])
                                          -- HYBRID_HASH_JOIN [$$122][$$104]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$122]  |PARTITIONED|
                                              project ([$$98, $$119, $$120, $$121, $$122])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$103, %0->$$101])
                                                  -- HYBRID_HASH_JOIN [$$101][$$103]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$101]  |PARTITIONED|
                                                      select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$98, AString: {1995-01-01}], function-call: algebricks:le, Args:[%0->$$98, AString: {1996-12-31}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        project ([$$98, $$101, $$119, $$120, $$121])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$121, $$120, $$119, $$98] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {10}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$2, $$101])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                unnest-map [$$101, $$102, $$2] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_300}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$145, %0->$$146, AInt32: {2}, %0->$$145, %0->$$146, TRUE, TRUE, TRUE]
                                                                -- BTREE_SEARCH  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    order (ASC, %0->$$145) (ASC, %0->$$146) 
                                                                    -- STABLE_SORT [$$145(ASC), $$146(ASC)]  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$145, $$146])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            unnest-map [$$144, $$145, $$146] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_300}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$142, AInt32: {1}, %0->$$143, TRUE, TRUE, FALSE]
                                                                            -- BTREE_SEARCH  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                assign [$$142, $$143] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      project ([$$103, $$122])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$122] <- [function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$103, $$3] <- tpch_300:Orders
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$104, $$127])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$127] <- [function-call: asterix:field-access-by-index, Args:[%0->$$5, AInt32: {3}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$104, $$5] <- tpch_300:Customer
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$132, $$105])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$132] <- [function-call: asterix:field-access-by-index, Args:[%0->$$7, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$105, $$7] <- tpch_300:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$107, $$106]  |PARTITIONED|
                              join (function-call: algebricks:or, Args:[function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$99, AString: {FRANCE}], function-call: algebricks:eq, Args:[%0->$$100, AString: {GERMANY}]], function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$99, AString: {GERMANY}], function-call: algebricks:eq, Args:[%0->$$100, AString: {FRANCE}]]])
                              -- NESTED_LOOP  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  project ([$$99, $$106])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$99, $$106] <- [%0->$$100, %0->$$107]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$100, $$107])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$100] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$107, $$18] <- tpch_300:Nation
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                exchange
                                -- BROADCAST_EXCHANGE  |PARTITIONED|
                                  replicate
                                  -- REPLICATE  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$100, $$107])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$100] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$107, $$18] <- tpch_300:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|

```

## Q7 (Nested)
```
declare function q7_volume_shipping_tmp() {
  for $n1 in dataset Nation
  for $n2 in dataset Nation
  where ($n1.n_name = 'FRANCE' and $n2.n_name = 'GERMANY') or ($n1.n_name = 'GERMANY' and $n2.n_name = 'FRANCE')
  return {
    "supp_nation": $n1.n_name, 
    "cust_nation": $n2.n_name, 
    "s_nationkey": $n1.n_nationkey,      
    "c_nationkey": $n2.n_nationkey
  }
}

for $locs in (
  for $loc in (
    for $lo in (
      for $o in dataset NestedOrders
      for $l in $o. o_lineitems
      where $l.l_shipdate >= '1995-01-01' 
        and $l.l_shipdate <= '1996-12-31'
      return {
        "l_shipdate": $l.l_shipdate, 
        "l_extendedprice": $l.l_extendedprice, 
        "l_discount": $l.l_discount, 
        "l_suppkey": $l.l_suppkey, 
        "o_custkey": $o.o_custkey 
      }
    )
    for $c in dataset Customer
    where $c.c_custkey = $lo.o_custkey
    return {
      "l_shipdate": $lo.l_shipdate, 
      "l_extendedprice": $lo.l_extendedprice, 
      "l_discount": $lo.l_discount, 
      "l_suppkey": $lo.l_suppkey, 
      "c_nationkey": $c.c_nationkey 
    }
  )
  for $s in dataset Supplier
  where $s.s_suppkey = $loc.l_suppkey
  return {
    "l_shipdate": $loc.l_shipdate, 
    "l_extendedprice": $loc.l_extendedprice, 
    "l_discount": $loc.l_discount, 
    "c_nationkey": $loc.c_nationkey, 
    "s_nationkey": $s.s_nationkey
  }
)

for $t in q7_volume_shipping_tmp()
where $locs.c_nationkey = $t.c_nationkey
  and $locs.s_nationkey = $t.s_nationkey
let $l_year0 := get-year($locs.l_shipdate)
group by $supp_nation := $t.supp_nation, $cust_nation := $t.cust_nation, $l_year := $l_year0
with $locs
let $revenue := sum(for $i in $locs return $i.l_extendedprice * (1 - $i.l_discount))
order by $supp_nation, $cust_nation, $l_year
return {
  "supp_nation": $supp_nation, 
  "cust_nation": $cust_nation, 
  "l_year": $l_year,
  "revenue": $revenue
}



distribute result [%0->$$92]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$92])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$92] <- [function-call: asterix:closed-object-constructor, Args:[AString: {supp_nation}, %0->$$11, AString: {cust_nation}, %0->$$12, AString: {l_year}, %0->$$13, AString: {revenue}, %0->$$107]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$11(ASC), $$12(ASC), $$13(ASC) ]  |PARTITIONED|
          group by ([$$11 := %0->$$133; $$12 := %0->$$134; $$13 := %0->$$135]) decor ([]) {
                    aggregate [$$107] <- [function-call: asterix:agg-sum, Args:[%0->$$132]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$133, $$134, $$135]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$133, $$134, $$135]  |PARTITIONED|
              group by ([$$133 := %0->$$96; $$134 := %0->$$97; $$135 := %0->$$10]) decor ([]) {
                        aggregate [$$132] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$113, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$114]]]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$96, $$97, $$10]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$96, $$113, $$97, $$114, $$10])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$10] <- [function-call: asterix:get-year, Args:[%0->$$95]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$96, $$113, $$97, $$114, $$95])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$121, %0->$$102], function-call: algebricks:eq, Args:[%0->$$126, %0->$$101]])
                          -- HYBRID_HASH_JOIN [$$121, $$126][$$102, $$101]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$121, $$126]  |PARTITIONED|
                              project ([$$113, $$114, $$121, $$126, $$95])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$100, %0->$$115])
                                  -- HYBRID_HASH_JOIN [$$115][$$100]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$115]  |PARTITIONED|
                                      project ([$$113, $$114, $$115, $$121, $$95])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$99, %0->$$116])
                                          -- HYBRID_HASH_JOIN [$$116][$$99]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$116]  |PARTITIONED|
                                              select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$95, AString: {1995-01-01}], function-call: algebricks:le, Args:[%0->$$95, AString: {1996-12-31}]])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                project ([$$113, $$114, $$115, $$116, $$95])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  assign [$$115, $$114, $$113, $$95] <- [function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {9}]]
                                                  -- ASSIGN  |PARTITIONED|
                                                    project ([$$3, $$116])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      unnest $$3 <- function-call: asterix:scan-collection, Args:[%0->$$112]
                                                      -- UNNEST  |PARTITIONED|
                                                        project ([$$112, $$116])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$116, $$112] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {9}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$2])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                data-scan []<-[$$98, $$2] <- tpch_300:NestedOrders
                                                                -- DATASOURCE_SCAN  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    empty-tuple-source
                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$99, $$121])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$121] <- [function-call: asterix:field-access-by-index, Args:[%0->$$5, AInt32: {3}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$99, $$5] <- tpch_300:Customer
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$100, $$126])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$126] <- [function-call: asterix:field-access-by-index, Args:[%0->$$7, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$100, $$7] <- tpch_300:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$102, $$101]  |PARTITIONED|
                              join (function-call: algebricks:or, Args:[function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$96, AString: {FRANCE}], function-call: algebricks:eq, Args:[%0->$$97, AString: {GERMANY}]], function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$96, AString: {GERMANY}], function-call: algebricks:eq, Args:[%0->$$97, AString: {FRANCE}]]])
                              -- NESTED_LOOP  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  project ([$$96, $$101])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$96, $$101] <- [%0->$$97, %0->$$102]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$97, $$102])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$97] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$102, $$18] <- tpch_300:Nation
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                exchange
                                -- BROADCAST_EXCHANGE  |PARTITIONED|
                                  replicate
                                  -- REPLICATE  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$97, $$102])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$97] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$102, $$18] <- tpch_300:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```