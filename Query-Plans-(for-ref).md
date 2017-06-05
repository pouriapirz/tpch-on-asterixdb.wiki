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

## Q18 (AQL)
```
use dataverse tpch_300;

for $c in dataset('Customer')
for $o in dataset('Orders')
where $c.c_custkey = $o.o_custkey
for $t in (
  for $l in dataset('LineItem')
  group by $l_orderkey := $l.l_orderkey with $l
  return {
    "l_orderkey": $l_orderkey, 
    "t_sum_quantity": sum(for $i in $l return $i.l_quantity)
  }
) 
where $o.o_orderkey = $t.l_orderkey and $t.t_sum_quantity > 300
for $l in dataset('LineItem')
where $l.l_orderkey = $o.o_orderkey 
group by $c_name := $c.c_name, $c_custkey := $c.c_custkey, $o_orderkey := $o.o_orderkey, 
         $o_orderdate := $o.o_orderdate, $o_totalprice := $o.o_totalprice with $l
order by $o_totalprice desc, $o_orderdate 
limit 100
return {  
  "c_name": $c_name,
  "c_custkey": $c_custkey,
  "o_orderkey": $o_orderkey,
  "o_orderdate": $o_orderdate,
  "o_totalprice": $o_totalprice,
  "sum_quantity": sum(for $j in $l return $j.l_quantity)  
}



distribute result [%0->$$44]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$44])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$44] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_name}, %0->$$8, AString: {c_custkey}, %0->$$9, AString: {o_orderkey}, %0->$$10, AString: {o_orderdate}, %0->$$11, AString: {o_totalprice}, %0->$$12, AString: {sum_quantity}, %0->$$64]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$12(DESC), $$11(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$12) (topK: 100) (ASC, %0->$$11) 
                -- STABLE_SORT [topK: 100] [$$12(DESC), $$11(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$9 := %0->$$72; $$10 := %0->$$73]) decor ([$$8 := %0->$$71; $$11 := %0->$$74; $$12 := %0->$$75]) {
                              aggregate [$$64] <- [function-call: asterix:agg-sum, Args:[%0->$$70]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- SORT_GROUP_BY[$$72, $$73]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$72, $$73]  |PARTITIONED|
                        group by ([$$72 := %0->$$56; $$73 := %0->$$57]) decor ([$$71 := %0->$$49; $$74 := %0->$$52; $$75 := %0->$$53]) {
                                  aggregate [$$70] <- [function-call: asterix:agg-local-sum, Args:[%0->$$46]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- SORT_GROUP_BY[$$56, $$57]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$49, $$52, $$53, $$56, $$57, $$46])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$60, %0->$$57])
                                -- HYBRID_HASH_JOIN [$$57][$$60]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$49, $$52, $$53, $$56, $$57])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$57, %0->$$3])
                                        -- HYBRID_HASH_JOIN [$$57][$$3]  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$57]  |PARTITIONED|
                                            project ([$$49, $$52, $$53, $$56, $$57])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$56, %0->$$62])
                                                -- HYBRID_HASH_JOIN [$$56][$$62]  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    project ([$$49, $$56])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      assign [$$49] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {1}]]
                                                      -- ASSIGN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          data-scan []<-[$$56, $$0] <- tpch_300:Customer
                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              empty-tuple-source
                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$62]  |PARTITIONED|
                                                    project ([$$52, $$53, $$57, $$62])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      assign [$$53, $$52, $$62] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {3}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}]]
                                                      -- ASSIGN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          data-scan []<-[$$57, $$1] <- tpch_300:Orders
                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              empty-tuple-source
                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$3]  |PARTITIONED|
                                            project ([$$3])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:gt, Args:[%0->$$66, AInt64: {300}])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  group by ([$$3 := %0->$$69]) decor ([]) {
                                                            aggregate [$$66] <- [function-call: asterix:agg-sum, Args:[%0->$$68]]
                                                            -- AGGREGATE  |LOCAL|
                                                              nested tuple source
                                                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                         }
                                                  -- SORT_GROUP_BY[$$69]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$69]  |PARTITIONED|
                                                      group by ([$$69 := %0->$$58]) decor ([]) {
                                                                aggregate [$$68] <- [function-call: asterix:agg-local-sum, Args:[%0->$$25]]
                                                                -- AGGREGATE  |LOCAL|
                                                                  nested tuple source
                                                                  -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                             }
                                                      -- PRE_CLUSTERED_GROUP_BY[$$58]  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          replicate
                                                          -- REPLICATE  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              project ([$$25, $$58])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                assign [$$25] <- [function-call: asterix:field-access-by-index, Args:[%0->$$4, AInt32: {4}]]
                                                                -- ASSIGN  |PARTITIONED|
                                                                  project ([$$4, $$58])
                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$58, $$59, $$4] <- tpch_300:LineItem
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$60]  |PARTITIONED|
                                    project ([$$46, $$60])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      assign [$$46, $$60] <- [%0->$$25, %0->$$58]
                                      -- ASSIGN  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          replicate
                                          -- REPLICATE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$25, $$58])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$25] <- [function-call: asterix:field-access-by-index, Args:[%0->$$4, AInt32: {4}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  project ([$$4, $$58])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$58, $$59, $$4] <- tpch_300:LineItem
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## Q18 (Nested)
```
use dataverse tpch_300;
 
 
for $c in dataset Customer
for $o in dataset NestedOrders
where $c.c_custkey = $o.o_custkey
and sum(for $t in $o.o_lineitems return $t.l_quantity) > 300
for $l in $o.o_lineitems
group by $c_name := $c.c_name, $c_custkey := $c.c_custkey, $o_orderkey := $o.o_orderkey, 
         $o_orderdate := $o.o_orderdate, $o_totalprice := $o.o_totalprice with $l
order by $o_totalprice desc, $o_orderdate 
limit 100
return {  
  "c_name": $c_name,
  "c_custkey": $c_custkey,
  "o_orderkey": $o_orderkey,
  "o_orderdate": $o_orderdate,
  "o_totalprice": $o_totalprice,
  "sum_quantity": sum(for $j in $l return $j.l_quantity)  
}



distribute result [%0->$$29]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$29])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$29] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_name}, %0->$$4, AString: {c_custkey}, %0->$$5, AString: {o_orderkey}, %0->$$6, AString: {o_orderdate}, %0->$$7, AString: {o_totalprice}, %0->$$8, AString: {sum_quantity}, %0->$$42]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$8(DESC), $$7(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$8) (topK: 100) (ASC, %0->$$7) 
                -- STABLE_SORT [topK: 100] [$$8(DESC), $$7(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$5 := %0->$$48; $$6 := %0->$$49; $$7 := %0->$$50; $$8 := %0->$$51]) decor ([$$4 := %0->$$47]) {
                              aggregate [$$42] <- [function-call: asterix:agg-sum, Args:[%0->$$46]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- SORT_GROUP_BY[$$48, $$49, $$50, $$51]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$48, $$49, $$50, $$51]  |PARTITIONED|
                        group by ([$$48 := %0->$$39; $$49 := %0->$$40; $$50 := %0->$$36; $$51 := %0->$$37]) decor ([$$47 := %0->$$33]) {
                                  aggregate [$$46] <- [function-call: asterix:agg-local-sum, Args:[%0->$$31]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- SORT_GROUP_BY[$$39, $$40, $$36, $$37]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$33, $$36, $$37, $$39, $$40, $$31])
                            -- STREAM_PROJECT  |PARTITIONED|
                              assign [$$31] <- [function-call: asterix:field-access-by-index, Args:[%0->$$9, AInt32: {3}]]
                              -- ASSIGN  |PARTITIONED|
                                project ([$$33, $$36, $$37, $$39, $$40, $$9])
                                -- STREAM_PROJECT  |PARTITIONED|
                                  unnest $$9 <- function-call: asterix:scan-collection, Args:[%0->$$44]
                                  -- UNNEST  |PARTITIONED|
                                    project ([$$33, $$36, $$37, $$39, $$40, $$44])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$39, %0->$$43])
                                        -- HYBRID_HASH_JOIN [$$39][$$43]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$33, $$39])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$33] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$39, $$0] <- tpch_300:Customer
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$43]  |PARTITIONED|
                                            project ([$$36, $$37, $$40, $$43, $$44])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:gt, Args:[%0->$$41, AInt64: {300}])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                subplan {
                                                          aggregate [$$41] <- [function-call: asterix:agg-sum, Args:[%0->$$18]]
                                                          -- AGGREGATE  |LOCAL|
                                                            assign [$$18] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {3}]]
                                                            -- ASSIGN  |LOCAL|
                                                              unnest $$2 <- function-call: asterix:scan-collection, Args:[%0->$$44]
                                                              -- UNNEST  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                       }
                                                -- SUBPLAN  |PARTITIONED|
                                                  project ([$$36, $$37, $$40, $$43, $$44])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    assign [$$37, $$36, $$43, $$44] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {3}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {9}]]
                                                    -- ASSIGN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        data-scan []<-[$$40, $$1] <- tpch_300:NestedOrders
                                                        -- DATASOURCE_SCAN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            empty-tuple-source
                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|

```

## Q21 (AQL)
```
use dataverse tpch_300;

declare function tmp1() {
  for $l2 in (
    for $l in dataset('LineItem')
    group by $l_orderkey1 := $l.l_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1
    } 
  )
  group by $l_orderkey := $l2.l_orderkey with $l2
  return {
    "l_orderkey": $l_orderkey, 
    "count_suppkey": count(for $i in $l2 return $i.l_suppkey), 
    "max_suppkey": max(for $i in $l2 return $i.l_suppkey)
  }
}

declare function tmp2() {
  for $l2 in (
    for $l in dataset('LineItem')
    group by $l_orderkey1 := $l.l_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1,
      "count": count(for $i in $l return $i.l_suppkey)
    } 
  )
  for $l3 in (
    for $l in dataset('LineItem')
    where $l.l_receiptdate <= $l.l_commitdate
    group by $l_orderkey1 := $l.l_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1,
      "count": count(for $i in $l return $i.l_suppkey)
    }
  )
  where $l2.l_orderkey = $l3.l_orderkey
    and $l2.l_suppkey = $l3.l_suppkey
    and $l2.count = $l3.count
  group by $l_orderkey := $l2.l_orderkey with $l2
  return {
    "l_orderkey": $l_orderkey,     
    "count_suppkey": count(for $i in $l2 return $i.l_suppkey), 
    "max_suppkey": max(for $i in $l2 return $i.l_suppkey)
  }
}

for $t4 in (
  for $t3 in (
    for $l in dataset('LineItem')
    for $ns in (
      for $n in dataset('Nation')
      for $s in dataset('Supplier')
      where $s.s_nationkey = $n.n_nationkey
        and $n.n_name = 'SAUDI ARABIA'
      return {
        "s_name": $s.s_name,
        "s_suppkey": $s.s_suppkey
      }
    )
    where $ns.s_suppkey = $l.l_suppkey and $l.l_receiptdate > $l.l_commitdate
    for $o in dataset('Orders')
    where $o.o_orderkey = $l.l_orderkey
      and $o.o_orderstatus = 'F'
    for $t1 in tmp1()
    where $l.l_orderkey = $t1.l_orderkey
      and $t1.count_suppkey > 1
    return {
      "s_name": $ns.s_name,
      "l_orderkey": $t1.l_orderkey,
      "l_suppkey": $l.l_suppkey,
      "t1_count_suppkey": $t1.count_suppkey
    }
  )
  for $t2 in tmp2() 
  where $t3.l_orderkey = $t2.l_orderkey
    and $t2.count_suppkey = $t3.t1_count_suppkey - 1
  return {
    "s_name": $t3.s_name,
    "l_suppkey": $t3.l_suppkey,
    "l_orderkey": $t2.l_orderkey,
    "count_suppkey": $t2.count_suppkey, 
    "max_suppkey": $t2.max_suppkey
  }
)
group by $s_name := $t4.s_name with $t4
let $numwait := count($t4)
order by $numwait desc, $s_name
limit 100
return {
  "s_name": $s_name,
  "numwait": $numwait
}



distribute result [%0->$$176]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$176])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$176] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_name}, %0->$$34, AString: {numwait}, %0->$$205]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$205(DESC), $$34(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$205) (topK: 100) (ASC, %0->$$34) 
                -- STABLE_SORT [topK: 100] [$$205(DESC), $$34(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$34 := %0->$$238]) decor ([]) {
                              aggregate [$$205] <- [function-call: asterix:agg-sum, Args:[%0->$$237]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- SORT_GROUP_BY[$$238]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$238]  |PARTITIONED|
                        group by ([$$238 := %0->$$225]) decor ([]) {
                                  aggregate [$$237] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- SORT_GROUP_BY[$$225]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$225])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$42, %0->$$58], function-call: algebricks:eq, Args:[%0->$$212, %0->$$216]])
                                -- HYBRID_HASH_JOIN [$$42, $$216][$$58, $$212]  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$42, $$216]  |PARTITIONED|
                                    project ([$$225, $$216, $$42])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      assign [$$216] <- [function-call: asterix:numeric-subtract, Args:[%0->$$208, AInt64: {1}]]
                                      -- ASSIGN  |PARTITIONED|
                                        project ([$$208, $$225, $$42])
                                        -- STREAM_PROJECT  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            join (function-call: algebricks:eq, Args:[%0->$$188, %0->$$42])
                                            -- HYBRID_HASH_JOIN [$$188][$$42]  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                project ([$$225, $$188])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    join (function-call: algebricks:eq, Args:[%0->$$192, %0->$$188])
                                                    -- HYBRID_HASH_JOIN [$$188][$$192]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$188]  |PARTITIONED|
                                                        project ([$$225, $$188])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            join (function-call: algebricks:eq, Args:[%0->$$191, %0->$$201])
                                                            -- HYBRID_HASH_JOIN [$$201][$$191]  |PARTITIONED|
                                                              exchange
                                                              -- HASH_PARTITION_EXCHANGE [$$201]  |PARTITIONED|
                                                                project ([$$201, $$188])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  select (function-call: algebricks:gt, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {12}], function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {11}]])
                                                                  -- STREAM_SELECT  |PARTITIONED|
                                                                    project ([$$188, $$25, $$201])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$188, $$25, $$201] <- [%0->$$195, %0->$$46, %0->$$181]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          replicate
                                                                          -- REPLICATE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              assign [$$181] <- [function-call: asterix:field-access-by-index, Args:[%0->$$46, AInt32: {2}]]
                                                                              -- ASSIGN  |PARTITIONED|
                                                                                project ([$$195, $$46])
                                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    data-scan []<-[$$195, $$196, $$46] <- tpch_300:LineItem
                                                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        empty-tuple-source
                                                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                              exchange
                                                              -- HASH_PARTITION_EXCHANGE [$$191]  |PARTITIONED|
                                                                project ([$$225, $$191])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    join (function-call: algebricks:eq, Args:[%0->$$206, %0->$$190])
                                                                    -- HYBRID_HASH_JOIN [$$190][$$206]  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$190])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$26, AInt32: {1}], AString: {SAUDI ARABIA}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$190, $$26] <- tpch_300:Nation
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                      exchange
                                                                      -- HASH_PARTITION_EXCHANGE [$$206]  |PARTITIONED|
                                                                        project ([$$225, $$206, $$191])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          assign [$$225, $$206] <- [function-call: asterix:field-access-by-index, Args:[%0->$$27, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$27, AInt32: {3}]]
                                                                          -- ASSIGN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$191, $$27] <- tpch_300:Supplier
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        project ([$$192])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {2}], AString: {F}])
                                                          -- STREAM_SELECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$192, $$29] <- tpch_300:Orders
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                              exchange
                                              -- HASH_PARTITION_EXCHANGE [$$42]  |PARTITIONED|
                                                select (function-call: algebricks:gt, Args:[%0->$$208, AInt64: {1}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    group by ([$$42 := %0->$$236]) decor ([]) {
                                                              aggregate [$$208] <- [function-call: asterix:agg-sum, Args:[%0->$$235]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$236]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$236]  |PARTITIONED|
                                                        group by ([$$236 := %0->$$38]) decor ([]) {
                                                                  aggregate [$$235] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- PRE_CLUSTERED_GROUP_BY[$$38]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$38])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                group by ([$$38 := %0->$$193; $$39 := %0->$$178]) decor ([]) {
                                                                          aggregate [] <- []
                                                                          -- AGGREGATE  |LOCAL|
                                                                            nested tuple source
                                                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                                       }
                                                                -- SORT_GROUP_BY[$$193, $$178]  |PARTITIONED|
                                                                  exchange
                                                                  -- HASH_PARTITION_EXCHANGE [$$193, $$178]  |PARTITIONED|
                                                                    project ([$$193, $$178])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$193, $$178] <- [%0->$$195, %0->$$181]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          replicate
                                                                          -- REPLICATE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              project ([$$195, $$181])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  replicate
                                                                                  -- REPLICATE  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      assign [$$181] <- [function-call: asterix:field-access-by-index, Args:[%0->$$46, AInt32: {2}]]
                                                                                      -- ASSIGN  |PARTITIONED|
                                                                                        project ([$$195, $$46])
                                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                                          exchange
                                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                            data-scan []<-[$$195, $$196, $$46] <- tpch_300:LineItem
                                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                              exchange
                                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                                empty-tuple-source
                                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$58, $$212]  |PARTITIONED|
                                    group by ([$$58 := %0->$$244]) decor ([]) {
                                              aggregate [$$212] <- [function-call: asterix:agg-sum, Args:[%0->$$243]]
                                              -- AGGREGATE  |LOCAL|
                                                nested tuple source
                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                           }
                                    -- SORT_GROUP_BY[$$244]  |PARTITIONED|
                                      exchange
                                      -- HASH_PARTITION_EXCHANGE [$$244]  |PARTITIONED|
                                        group by ([$$244 := %0->$$47]) decor ([]) {
                                                  aggregate [$$243] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                  -- AGGREGATE  |LOCAL|
                                                    nested tuple source
                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                               }
                                        -- SORT_GROUP_BY[$$47]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$47])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$47, %0->$$53], function-call: algebricks:eq, Args:[%0->$$210, %0->$$211], function-call: algebricks:eq, Args:[%0->$$48, %0->$$54]])
                                                -- HYBRID_HASH_JOIN [$$47, $$210, $$48][$$53, $$211, $$54]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$47, $$210, $$48]  |PARTITIONED|
                                                    group by ([$$47 := %0->$$240; $$48 := %0->$$241]) decor ([]) {
                                                              aggregate [$$210] <- [function-call: asterix:agg-sum, Args:[%0->$$239]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$240, $$241]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$240, $$241]  |PARTITIONED|
                                                        group by ([$$240 := %0->$$195; $$241 := %0->$$181]) decor ([]) {
                                                                  aggregate [$$239] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- SORT_GROUP_BY[$$195, $$181]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            replicate
                                                            -- REPLICATE  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                project ([$$195, $$181])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    replicate
                                                                    -- REPLICATE  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        assign [$$181] <- [function-call: asterix:field-access-by-index, Args:[%0->$$46, AInt32: {2}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          project ([$$195, $$46])
                                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$195, $$196, $$46] <- tpch_300:LineItem
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$53, $$211, $$54]  |PARTITIONED|
                                                    group by ([$$53 := %0->$$246; $$54 := %0->$$247]) decor ([]) {
                                                              aggregate [$$211] <- [function-call: asterix:agg-sum, Args:[%0->$$245]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$246, $$247]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$246, $$247]  |PARTITIONED|
                                                        group by ([$$246 := %0->$$197; $$247 := %0->$$183]) decor ([]) {
                                                                  aggregate [$$245] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- SORT_GROUP_BY[$$197, $$183]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$197, $$183])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              select (function-call: algebricks:le, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$52, AInt32: {12}], function-call: asterix:field-access-by-index, Args:[%0->$$52, AInt32: {11}]])
                                                              -- STREAM_SELECT  |PARTITIONED|
                                                                project ([$$197, $$52, $$183])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$197, $$52, $$183] <- [%0->$$195, %0->$$46, %0->$$181]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          assign [$$181] <- [function-call: asterix:field-access-by-index, Args:[%0->$$46, AInt32: {2}]]
                                                                          -- ASSIGN  |PARTITIONED|
                                                                            project ([$$195, $$46])
                                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                data-scan []<-[$$195, $$196, $$46] <- tpch_300:LineItem
                                                                                -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    empty-tuple-source
                                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## Q21 (Nested)
```
use dataverse tpch_300;
 
 
declare function tmp1() {
  for $l2 in (
    for $o in dataset NestedOrders
    for $l in $o.o_lineitems
    group by $l_orderkey1 := $o.o_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1
    } 
  )
  group by $l_orderkey := $l2.l_orderkey with $l2
  return {
    "l_orderkey": $l_orderkey, 
    "count_suppkey": count(for $i in $l2 return $i.l_suppkey), 
    "max_suppkey": max(for $i in $l2 return $i.l_suppkey)
  }
}

declare function tmp2() {
  for $l2 in (
    for $o in dataset NestedOrders
    for $l in $o.o_lineitems
    group by $l_orderkey1 := $o.o_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1,
      "count": count(for $i in $l return $i.l_suppkey)
    } 
  )
  for $l3 in (
    for $o in dataset NestedOrders
    for $l in $o.o_lineitems
    where $l.l_receiptdate <= $l.l_commitdate
    group by $l_orderkey1 := $o.o_orderkey, $l_suppkey1 := $l.l_suppkey with $l
    return {
      "l_orderkey": $l_orderkey1,
      "l_suppkey": $l_suppkey1,
      "count": count(for $i in $l return $i.l_suppkey)
    }
  )
  where $l2.l_orderkey = $l3.l_orderkey
    and $l2.l_suppkey = $l3.l_suppkey
    and $l2.count = $l3.count
  group by $l_orderkey := $l2.l_orderkey with $l2
  return {
    "l_orderkey": $l_orderkey,     
    "count_suppkey": count(for $i in $l2 return $i.l_suppkey), 
    "max_suppkey": max(for $i in $l2 return $i.l_suppkey)
  }
}

for $t4 in (
  for $t3 in (
    for $o in dataset NestedOrders
    for $l in $o.o_lineitems
    for $ns in (
      for $n in dataset('Nation')
      for $s in dataset('Supplier')
      where $s.s_nationkey = $n.n_nationkey
        and $n.n_name = 'SAUDI ARABIA'
      return {
        "s_name": $s.s_name,
        "s_suppkey": $s.s_suppkey
      }
    )
    where $ns.s_suppkey = $l.l_suppkey and $l.l_receiptdate > $l.l_commitdate
    and $o.o_orderstatus = 'F'
    for $t1 in tmp1()
    where $o.o_orderkey = $t1.l_orderkey
      and $t1.count_suppkey > 1
    return {
      "s_name": $ns.s_name,
      "l_orderkey": $t1.l_orderkey,
      "l_suppkey": $l.l_suppkey,
      "t1_count_suppkey": $t1.count_suppkey
    }
  )

  for $t2 in tmp2() 
  where $t3.l_orderkey = $t2.l_orderkey
    and $t2.count_suppkey = $t3.t1_count_suppkey - 1
  return {
    "s_name": $t3.s_name,
    "l_suppkey": $t3.l_suppkey,
    "l_orderkey": $t2.l_orderkey,
    "count_suppkey": $t2.count_suppkey, 
    "max_suppkey": $t2.max_suppkey
  }
)
group by $s_name := $t4.s_name with $t4
let $numwait := count($t4)
order by $numwait desc, $s_name
limit 100
return {
  "s_name": $s_name,
  "numwait": $numwait
}



distribute result [%0->$$181]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$181])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$181] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_name}, %0->$$37, AString: {numwait}, %0->$$203]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$203(DESC), $$37(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$203) (topK: 100) (ASC, %0->$$37) 
                -- STABLE_SORT [topK: 100] [$$203(DESC), $$37(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$37 := %0->$$241]) decor ([]) {
                              aggregate [$$203] <- [function-call: asterix:agg-sum, Args:[%0->$$240]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- SORT_GROUP_BY[$$241]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$241]  |PARTITIONED|
                        group by ([$$241 := %0->$$226]) decor ([]) {
                                  aggregate [$$240] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- SORT_GROUP_BY[$$226]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$226])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$46, %0->$$64], function-call: algebricks:eq, Args:[%0->$$210, %0->$$215]])
                                -- HYBRID_HASH_JOIN [$$46, $$215][$$64, $$210]  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$46, $$215]  |PARTITIONED|
                                    project ([$$226, $$215, $$46])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      assign [$$215] <- [function-call: asterix:numeric-subtract, Args:[%0->$$206, AInt64: {1}]]
                                      -- ASSIGN  |PARTITIONED|
                                        project ([$$226, $$206, $$46])
                                        -- STREAM_PROJECT  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            join (function-call: algebricks:eq, Args:[%0->$$193, %0->$$46])
                                            -- HYBRID_HASH_JOIN [$$193][$$46]  |PARTITIONED|
                                              exchange
                                              -- HASH_PARTITION_EXCHANGE [$$193]  |PARTITIONED|
                                                project ([$$193, $$226])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    join (function-call: algebricks:eq, Args:[%0->$$195, %0->$$200])
                                                    -- HYBRID_HASH_JOIN [$$200][$$195]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$200]  |PARTITIONED|
                                                        project ([$$193, $$200])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          select (function-call: algebricks:gt, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {11}], function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {10}]])
                                                          -- STREAM_SELECT  |PARTITIONED|
                                                            assign [$$200] <- [function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {1}]]
                                                            -- ASSIGN  |PARTITIONED|
                                                              project ([$$193, $$29])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                unnest $$29 <- function-call: asterix:scan-collection, Args:[%0->$$222]
                                                                -- UNNEST  |PARTITIONED|
                                                                  project ([$$193, $$222])
                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                    select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {2}], AString: {F}])
                                                                    -- STREAM_SELECT  |PARTITIONED|
                                                                      assign [$$222] <- [function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {9}]]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          data-scan []<-[$$193, $$28] <- tpch_300:NestedOrders
                                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              empty-tuple-source
                                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$195]  |PARTITIONED|
                                                        project ([$$226, $$195])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            join (function-call: algebricks:eq, Args:[%0->$$204, %0->$$194])
                                                            -- HYBRID_HASH_JOIN [$$194][$$204]  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                project ([$$194])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$30, AInt32: {1}], AString: {SAUDI ARABIA}])
                                                                  -- STREAM_SELECT  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$194, $$30] <- tpch_300:Nation
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                              exchange
                                                              -- HASH_PARTITION_EXCHANGE [$$204]  |PARTITIONED|
                                                                project ([$$226, $$195, $$204])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$226, $$204] <- [function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {3}]]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$195, $$31] <- tpch_300:Supplier
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                              exchange
                                              -- HASH_PARTITION_EXCHANGE [$$46]  |PARTITIONED|
                                                select (function-call: algebricks:gt, Args:[%0->$$206, AInt64: {1}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    group by ([$$46 := %0->$$239]) decor ([]) {
                                                              aggregate [$$206] <- [function-call: asterix:agg-sum, Args:[%0->$$238]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$239]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$239]  |PARTITIONED|
                                                        group by ([$$239 := %0->$$42]) decor ([]) {
                                                                  aggregate [$$238] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- PRE_CLUSTERED_GROUP_BY[$$42]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$42])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                group by ([$$42 := %0->$$196; $$43 := %0->$$183]) decor ([]) {
                                                                          aggregate [] <- []
                                                                          -- AGGREGATE  |LOCAL|
                                                                            nested tuple source
                                                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                                       }
                                                                -- PRE_CLUSTERED_GROUP_BY[$$196, $$183]  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    project ([$$196, $$183])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$196, $$183] <- [%0->$$197, %0->$$186]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          replicate
                                                                          -- REPLICATE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              order (ASC, %0->$$197) (ASC, %0->$$186) 
                                                                              -- STABLE_SORT [$$197(ASC), $$186(ASC)]  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  project ([$$197, $$186])
                                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      replicate
                                                                                      -- REPLICATE  |PARTITIONED|
                                                                                        exchange
                                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                          assign [$$186] <- [function-call: asterix:field-access-by-index, Args:[%0->$$51, AInt32: {1}]]
                                                                                          -- ASSIGN  |PARTITIONED|
                                                                                            project ([$$51, $$197])
                                                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                                                              unnest $$51 <- function-call: asterix:scan-collection, Args:[%0->$$231]
                                                                                              -- UNNEST  |PARTITIONED|
                                                                                                project ([$$197, $$231])
                                                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                                                  assign [$$231] <- [function-call: asterix:field-access-by-index, Args:[%0->$$50, AInt32: {9}]]
                                                                                                  -- ASSIGN  |PARTITIONED|
                                                                                                    exchange
                                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                                      data-scan []<-[$$197, $$50] <- tpch_300:NestedOrders
                                                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                                        exchange
                                                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                                          empty-tuple-source
                                                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$64, $$210]  |PARTITIONED|
                                    group by ([$$64 := %0->$$247]) decor ([]) {
                                              aggregate [$$210] <- [function-call: asterix:agg-sum, Args:[%0->$$246]]
                                              -- AGGREGATE  |LOCAL|
                                                nested tuple source
                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                           }
                                    -- SORT_GROUP_BY[$$247]  |PARTITIONED|
                                      exchange
                                      -- HASH_PARTITION_EXCHANGE [$$247]  |PARTITIONED|
                                        group by ([$$247 := %0->$$52]) decor ([]) {
                                                  aggregate [$$246] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                  -- AGGREGATE  |LOCAL|
                                                    nested tuple source
                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                               }
                                        -- SORT_GROUP_BY[$$52]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$52])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$52, %0->$$59], function-call: algebricks:eq, Args:[%0->$$208, %0->$$209], function-call: algebricks:eq, Args:[%0->$$53, %0->$$60]])
                                                -- HYBRID_HASH_JOIN [$$52, $$208, $$53][$$59, $$209, $$60]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$52, $$208, $$53]  |PARTITIONED|
                                                    group by ([$$52 := %0->$$243; $$53 := %0->$$244]) decor ([]) {
                                                              aggregate [$$208] <- [function-call: asterix:agg-sum, Args:[%0->$$242]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$243, $$244]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$243, $$244]  |PARTITIONED|
                                                        group by ([$$243 := %0->$$197; $$244 := %0->$$186]) decor ([]) {
                                                                  aggregate [$$242] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- PRE_CLUSTERED_GROUP_BY[$$197, $$186]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            replicate
                                                            -- REPLICATE  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                order (ASC, %0->$$197) (ASC, %0->$$186) 
                                                                -- STABLE_SORT [$$197(ASC), $$186(ASC)]  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    project ([$$197, $$186])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        replicate
                                                                        -- REPLICATE  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            assign [$$186] <- [function-call: asterix:field-access-by-index, Args:[%0->$$51, AInt32: {1}]]
                                                                            -- ASSIGN  |PARTITIONED|
                                                                              project ([$$51, $$197])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                unnest $$51 <- function-call: asterix:scan-collection, Args:[%0->$$231]
                                                                                -- UNNEST  |PARTITIONED|
                                                                                  project ([$$197, $$231])
                                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                                    assign [$$231] <- [function-call: asterix:field-access-by-index, Args:[%0->$$50, AInt32: {9}]]
                                                                                    -- ASSIGN  |PARTITIONED|
                                                                                      exchange
                                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                        data-scan []<-[$$197, $$50] <- tpch_300:NestedOrders
                                                                                        -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                          exchange
                                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                            empty-tuple-source
                                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$59, $$209, $$60]  |PARTITIONED|
                                                    group by ([$$59 := %0->$$249; $$60 := %0->$$250]) decor ([]) {
                                                              aggregate [$$209] <- [function-call: asterix:agg-sum, Args:[%0->$$248]]
                                                              -- AGGREGATE  |LOCAL|
                                                                nested tuple source
                                                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                           }
                                                    -- SORT_GROUP_BY[$$249, $$250]  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$249, $$250]  |PARTITIONED|
                                                        group by ([$$249 := %0->$$198; $$250 := %0->$$188]) decor ([]) {
                                                                  aggregate [$$248] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                                                                  -- AGGREGATE  |LOCAL|
                                                                    nested tuple source
                                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                               }
                                                        -- SORT_GROUP_BY[$$198, $$188]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$198, $$188])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              select (function-call: algebricks:le, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$58, AInt32: {11}], function-call: asterix:field-access-by-index, Args:[%0->$$58, AInt32: {10}]])
                                                              -- STREAM_SELECT  |PARTITIONED|
                                                                project ([$$58, $$198, $$188])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$58, $$198, $$188] <- [%0->$$51, %0->$$197, %0->$$186]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          assign [$$186] <- [function-call: asterix:field-access-by-index, Args:[%0->$$51, AInt32: {1}]]
                                                                          -- ASSIGN  |PARTITIONED|
                                                                            project ([$$51, $$197])
                                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                                              unnest $$51 <- function-call: asterix:scan-collection, Args:[%0->$$231]
                                                                              -- UNNEST  |PARTITIONED|
                                                                                project ([$$197, $$231])
                                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                                  assign [$$231] <- [function-call: asterix:field-access-by-index, Args:[%0->$$50, AInt32: {9}]]
                                                                                  -- ASSIGN  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      data-scan []<-[$$197, $$50] <- tpch_300:NestedOrders
                                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                        exchange
                                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                          empty-tuple-source
                                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

