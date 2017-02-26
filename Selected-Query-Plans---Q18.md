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

Optimized query plan for Q18 in Sqlpp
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