## AQL
```
distribute result [%0->$$36]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$36])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$36] <- [function-call: asterix:closed-object-constructor, Args:[AString: {l_orderkey}, %0->$$3, AString: {revenue}, %0->$$49, AString: {o_orderdate}, %0->$$4, AString: {o_shippriority}, %0->$$5]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {10}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$49(DESC), $$4(ASC) ]  |PARTITIONED|
            limit AInt64: {10}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 10) (DESC, %0->$$49) (topK: 10) (ASC, %0->$$4) 
                -- STABLE_SORT [topK: 10] [$$49(DESC), $$4(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    group by ([$$3 := %0->$$55; $$4 := %0->$$56; $$5 := %0->$$57]) decor ([]) {
                              aggregate [$$49] <- [function-call: asterix:sum-serial, Args:[%0->$$54]]
                              -- AGGREGATE  |LOCAL|
                                nested tuple source
                                -- NESTED_TUPLE_SOURCE  |LOCAL|
                           }
                    -- EXTERNAL_GROUP_BY[$$55, $$56, $$57]  |PARTITIONED|
                      exchange
                      -- HASH_PARTITION_EXCHANGE [$$55, $$56, $$57]  |PARTITIONED|
                        group by ([$$55 := %0->$$44; $$56 := %0->$$41; $$57 := %0->$$39]) decor ([]) {
                                  aggregate [$$54] <- [function-call: asterix:local-sum-serial, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$52, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$53]]]]
                                  -- AGGREGATE  |LOCAL|
                                    nested tuple source
                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                               }
                        -- EXTERNAL_GROUP_BY[$$44, $$41, $$39]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$52, $$53, $$39, $$41, $$44])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$44, %0->$$43])
                                -- HYBRID_HASH_JOIN [$$43][$$44]  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$43]  |PARTITIONED|
                                    project ([$$39, $$41, $$43])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$42, %0->$$47])
                                        -- HYBRID_HASH_JOIN [$$42][$$47]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$42])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {6}], AString: {BUILDING}])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$42, $$0] <- tpch_450:Customer
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$47]  |PARTITIONED|
                                            select (function-call: algebricks:lt, Args:[%0->$$41, AString: {1995-03-15}])
                                            -- STREAM_SELECT  |PARTITIONED|
                                              project ([$$39, $$41, $$43, $$47])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$39, $$41, $$47] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {7}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$43, $$1] <- tpch_450:Orders
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$44]  |PARTITIONED|
                                    project ([$$52, $$53, $$44])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      select (function-call: algebricks:gt, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {10}], AString: {1995-03-15}])
                                      -- STREAM_SELECT  |PARTITIONED|
                                        assign [$$53, $$52] <- [function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {5}]]
                                        -- ASSIGN  |PARTITIONED|
                                          project ([$$6, $$44])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              data-scan []<-[$$44, $$45, $$6] <- tpch_450:LineItem
                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  empty-tuple-source
                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## SQLPP
```
distribute result [%0->$$60]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    limit AInt64: {10}
    -- STREAM_LIMIT  |UNPARTITIONED|
      project ([$$60])
      -- STREAM_PROJECT  |PARTITIONED|
        assign [$$60] <- [function-call: asterix:closed-object-constructor, Args:[AString: {l_orderkey}, %0->$$17, AString: {revenue}, %0->$$83, AString: {o_orderdate}, %0->$$18, AString: {o_shippriority}, %0->$$19]]
        -- ASSIGN  |PARTITIONED|
          project ([$$17, $$18, $$83, $$19])
          -- STREAM_PROJECT  |PARTITIONED|
            exchange
            -- SORT_MERGE_EXCHANGE [$$84(DESC), $$18(ASC) ]  |PARTITIONED|
              limit AInt64: {10}
              -- STREAM_LIMIT  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  order (topK: 10) (DESC, %0->$$84) (topK: 10) (ASC, %0->$$18) 
                  -- STABLE_SORT [topK: 10] [$$84(DESC), $$18(ASC)]  |PARTITIONED|
                    exchange
                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                      group by ([$$17 := %0->$$95; $$18 := %0->$$96; $$19 := %0->$$97]) decor ([]) {
                                aggregate [$$83, $$84] <- [function-call: asterix:sql-sum-serial, Args:[%0->$$93], function-call: asterix:sql-sum-serial, Args:[%0->$$94]]
                                -- AGGREGATE  |LOCAL|
                                  nested tuple source
                                  -- NESTED_TUPLE_SOURCE  |LOCAL|
                             }
                      -- EXTERNAL_GROUP_BY[$$95, $$96, $$97]  |PARTITIONED|
                        exchange
                        -- HASH_PARTITION_EXCHANGE [$$95, $$96, $$97]  |PARTITIONED|
                          group by ([$$95 := %0->$$78; $$96 := %0->$$75; $$97 := %0->$$72]) decor ([]) {
                                    aggregate [$$93, $$94] <- [function-call: asterix:local-sql-sum-serial, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$89, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$90]]], function-call: asterix:local-sql-sum-serial, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$89, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$90]]]]
                                    -- AGGREGATE  |LOCAL|
                                      nested tuple source
                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                 }
                          -- EXTERNAL_GROUP_BY[$$78, $$75, $$72]  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$72, $$89, $$90, $$75, $$78])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$78, %0->$$77])
                                  -- HYBRID_HASH_JOIN [$$77][$$78]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$77]  |PARTITIONED|
                                      project ([$$72, $$75, $$77])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$76, %0->$$86])
                                          -- HYBRID_HASH_JOIN [$$76][$$86]  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$76])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$14, AInt32: {6}], AString: {BUILDING}])
                                                -- STREAM_SELECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$76, $$14] <- tpch_450:Customer
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$86]  |PARTITIONED|
                                              select (function-call: algebricks:lt, Args:[%0->$$75, AString: {1995-03-15}])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                project ([$$86, $$72, $$75, $$77])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  assign [$$72, $$86, $$75] <- [function-call: asterix:field-access-by-index, Args:[%0->$$15, AInt32: {7}], function-call: asterix:field-access-by-index, Args:[%0->$$15, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$15, AInt32: {4}]]
                                                  -- ASSIGN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      unnest-map [$$77, $$15] <- function-call: asterix:index-search, Args:[AString: {Orders}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$100, AInt32: {1}, %0->$$100, TRUE, TRUE, TRUE]
                                                      -- BTREE_SEARCH  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          order (ASC, %0->$$100) 
                                                          -- STABLE_SORT [$$100(ASC)]  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              project ([$$100])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  unnest-map [$$99, $$100] <- function-call: asterix:index-search, Args:[AString: {orders_orderdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {Orders}, ABoolean: {false}, ABoolean: {false}, AInt32: {0}, AInt32: {1}, %0->$$98, TRUE, FALSE, FALSE]
                                                                  -- BTREE_SEARCH  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          assign [$$98] <- [AString: {1995-03-15}]
                                                                          -- ASSIGN  |PARTITIONED|
                                                                            empty-tuple-source
                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$78]  |PARTITIONED|
                                      project ([$$89, $$90, $$78])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        select (function-call: algebricks:gt, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$16, AInt32: {10}], AString: {1995-03-15}])
                                        -- STREAM_SELECT  |PARTITIONED|
                                          assign [$$90, $$89] <- [function-call: asterix:field-access-by-index, Args:[%0->$$16, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$16, AInt32: {5}]]
                                          -- ASSIGN  |PARTITIONED|
                                            project ([$$16, $$78])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                unnest-map [$$78, $$79, $$16] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$103, %0->$$104, AInt32: {2}, %0->$$103, %0->$$104, TRUE, TRUE, TRUE]
                                                -- BTREE_SEARCH  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    order (ASC, %0->$$103) (ASC, %0->$$104) 
                                                    -- STABLE_SORT [$$103(ASC), $$104(ASC)]  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        project ([$$103, $$104])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            unnest-map [$$102, $$103, $$104] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$101, AInt32: {0}, FALSE, TRUE, FALSE]
                                                            -- BTREE_SEARCH  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                project ([$$101])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$101] <- [%0->$$98]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          assign [$$98] <- [AString: {1995-03-15}]
                                                                          -- ASSIGN  |PARTITIONED|
                                                                            empty-tuple-source
                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```