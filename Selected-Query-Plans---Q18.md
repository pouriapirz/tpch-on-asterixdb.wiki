## Q18 (AQL)

```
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
```

Optimized query plan for Q18 in Aql
```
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
                                                          data-scan []<-[$$56, $$0] <- tpch_450:Customer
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
                                                          data-scan []<-[$$57, $$1] <- tpch_450:Orders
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
                                                                      data-scan []<-[$$58, $$59, $$4] <- tpch_450:LineItem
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
                                                      data-scan []<-[$$58, $$59, $$4] <- tpch_450:LineItem
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## Q18 (Sqlpp)

```
WITH tmp AS
(
    SELECT l_orderkey l_orderkey, sum(l.l_quantity) t_sum_quantity
    FROM  LineItem AS l
    GROUP BY l.l_orderkey as l_orderkey
)

SELECT c_name c_name, c_custkey c_custkey, o_orderkey o_orderkey,
       o_orderdate o_orderdate, o_totalprice o_totalprice,
       sum(l.l_quantity) sum_quantity
FROM  Customer c,
      Orders o,
      tmp t,
      LineItem l
WHERE c.c_custkey = o.o_custkey AND o.o_orderkey = t.l_orderkey AND t.t_sum_quantity > 300
      AND l.l_orderkey = t.l_orderkey
GROUP BY c.c_name AS c_name,c.c_custkey AS c_custkey,
         o.o_orderkey AS o_orderkey,o.o_orderdate AS o_orderdate,
         o.o_totalprice AS o_totalprice
ORDER BY o_totalprice DESC,o_orderdate
LIMIT 100
;
```

Optimized query plan for Q18 in Sqlpp
```
distribute result [%0->$$95]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    limit AInt64: {100}
    -- STREAM_LIMIT  |UNPARTITIONED|
      project ([$$95])
      -- STREAM_PROJECT  |PARTITIONED|
        assign [$$95] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_name}, %0->$$40, AString: {c_custkey}, %0->$$41, AString: {o_orderkey}, %0->$$42, AString: {o_orderdate}, %0->$$43, AString: {o_totalprice}, %0->$$44, AString: {sum_quantity}, %0->$$112]]
        -- ASSIGN  |PARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$44(DESC), $$43(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$44) (topK: 100) (ASC, %0->$$43) 
                -- STABLE_SORT [topK: 100] [$$44(DESC), $$43(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$41 := %0->$$122; $$42 := %0->$$123]) decor ([$$40 := %0->$$121; $$43 := %0->$$124; $$44 := %0->$$125]) {
                              aggregate [$$112] <- [function-call: asterix:agg-sql-sum, Args:[%0->$$120]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- SORT_GROUP_BY[$$122, $$123]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$122, $$123]  |PARTITIONED|
                        group by ([$$122 := %0->$$105; $$123 := %0->$$106]) decor ([$$121 := %0->$$97; $$124 := %0->$$100; $$125 := %0->$$101]) {
                                  aggregate [$$120] <- [function-call: asterix:agg-local-sql-sum, Args:[%0->$$93]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- SORT_GROUP_BY[$$105, $$106]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$97, $$100, $$101, $$105, $$106, $$93])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$109, %0->$$33])
                                -- HYBRID_HASH_JOIN [$$33][$$109]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$97, $$33, $$100, $$101, $$105, $$106])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$105, %0->$$114], function-call: algebricks:eq, Args:[%0->$$106, %0->$$33]])
                                        -- HYBRID_HASH_JOIN [$$105, $$33][$$114, $$106]  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$33]  |PARTITIONED|
                                            join (TRUE)
                                            -- NESTED_LOOP  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                project ([$$97, $$105])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  assign [$$97] <- [function-call: asterix:field-access-by-index, Args:[%0->$$30, AInt32: {1}]]
                                                  -- ASSIGN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$105, $$30] <- tpch_450:Customer
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                              exchange
                                              -- BROADCAST_EXCHANGE  |PARTITIONED|
                                                project ([$$33])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  select (function-call: algebricks:gt, Args:[%0->$$113, AInt64: {300}])
                                                  -- STREAM_SELECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      group by ([$$33 := %0->$$119]) decor ([]) {
                                                                aggregate [$$113] <- [function-call: asterix:agg-sql-sum, Args:[%0->$$118]]
                                                                -- AGGREGATE  |LOCAL|
                                                                  nested tuple source
                                                                  -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                             }
                                                      -- SORT_GROUP_BY[$$119]  |PARTITIONED|
                                                        exchange
                                                        -- HASH_PARTITION_EXCHANGE [$$119]  |PARTITIONED|
                                                          group by ([$$119 := %0->$$107]) decor ([]) {
                                                                    aggregate [$$118] <- [function-call: asterix:agg-local-sql-sum, Args:[%0->$$62]]
                                                                    -- AGGREGATE  |LOCAL|
                                                                      nested tuple source
                                                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                                 }
                                                          -- PRE_CLUSTERED_GROUP_BY[$$107]  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              replicate
                                                              -- REPLICATE  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  project ([$$107, $$62])
                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                    assign [$$62] <- [function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {4}]]
                                                                    -- ASSIGN  |PARTITIONED|
                                                                      project ([$$32, $$107])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          data-scan []<-[$$107, $$108, $$32] <- tpch_450:LineItem
                                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              empty-tuple-source
                                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$114, $$100, $$101, $$106])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$101, $$100, $$114] <- [function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {3}], function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$106, $$31] <- tpch_450:Orders
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$109]  |PARTITIONED|
                                    project ([$$109, $$93])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      assign [$$109, $$93] <- [%0->$$107, %0->$$62]
                                      -- ASSIGN  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          replicate
                                          -- REPLICATE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$107, $$62])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$62] <- [function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {4}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  project ([$$32, $$107])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$107, $$108, $$32] <- tpch_450:LineItem
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```