## AQL
```
distribute result [%0->$$62]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$62])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$62] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_suppkey}, %0->$$75, AString: {s_name}, %0->$$89, AString: {s_address}, %0->$$90, AString: {s_phone}, %0->$$91, AString: {total_revenue}, %0->$$81]]
      -- ASSIGN  |PARTITIONED|
        project ([$$81, $$89, $$90, $$75, $$91])
        -- STREAM_PROJECT  |PARTITIONED|
          select (function-call: algebricks:and, Args:[function-call: algebricks:lt, Args:[%0->$$81, %0->$$83], function-call: algebricks:gt, Args:[%0->$$81, %0->$$84]])
          -- STREAM_SELECT  |PARTITIONED|
            project ([$$81, $$83, $$84, $$89, $$90, $$75, $$91])
            -- STREAM_PROJECT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                join (function-call: algebricks:eq, Args:[%0->$$75, %0->$$13])
                -- HYBRID_HASH_JOIN [$$75][$$13]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    project ([$$83, $$84, $$89, $$90, $$75, $$91])
                    -- STREAM_PROJECT  |PARTITIONED|
                      assign [$$84, $$83, $$91, $$90, $$89] <- [function-call: asterix:numeric-subtract, Args:[%0->$$72, ADouble: {1.0E-9}], function-call: algebricks:numeric-add, Args:[%0->$$72, ADouble: {1.0E-9}], function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {1}]]
                      -- ASSIGN  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          data-scan []<-[$$75, $$6] <- tpch_450:Supplier
                          -- DATASOURCE_SCAN  |PARTITIONED|
                            exchange
                            -- BROADCAST_EXCHANGE  |PARTITIONED|
                              aggregate [$$72] <- [function-call: asterix:agg-max, Args:[%0->$$94]]
                              -- AGGREGATE  |UNPARTITIONED|
                                exchange
                                -- RANDOM_MERGE_EXCHANGE  |PARTITIONED|
                                  aggregate [$$94] <- [function-call: asterix:agg-local-max, Args:[%0->$$80]]
                                  -- AGGREGATE  |PARTITIONED|
                                    project ([$$80])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            group by ([$$9 := %0->$$93]) decor ([]) {
                                                      aggregate [$$80] <- [function-call: asterix:agg-sum, Args:[%0->$$92]]
                                                      -- AGGREGATE  |LOCAL|
                                                        nested tuple source
                                                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                   }
                                            -- SORT_GROUP_BY[$$93]  |PARTITIONED|
                                              exchange
                                              -- HASH_PARTITION_EXCHANGE [$$93]  |PARTITIONED|
                                                group by ([$$93 := %0->$$68]) decor ([]) {
                                                          aggregate [$$92] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$85, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$86]]]]
                                                          -- AGGREGATE  |LOCAL|
                                                            nested tuple source
                                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                       }
                                                -- SORT_GROUP_BY[$$68]  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    project ([$$68, $$85, $$86])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$78, AString: {1996-01-01}], function-call: algebricks:lt, Args:[%0->$$78, AString: {1996-04-01}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        project ([$$68, $$85, $$86, $$78])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$86, $$85, $$68, $$78] <- [function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {10}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$8])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                unnest-map [$$73, $$74, $$8] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$100, %0->$$101, AInt32: {2}, %0->$$100, %0->$$101, TRUE, TRUE, TRUE]
                                                                -- BTREE_SEARCH  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    order (ASC, %0->$$100) (ASC, %0->$$101) 
                                                                    -- STABLE_SORT [$$100(ASC), $$101(ASC)]  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$100, $$101])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            unnest-map [$$99, $$100, $$101] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$97, AInt32: {1}, %0->$$98, TRUE, FALSE, FALSE]
                                                                            -- BTREE_SEARCH  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                assign [$$97, $$98] <- [AString: {1996-01-01}, AString: {1996-04-01}]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                  exchange
                  -- HASH_PARTITION_EXCHANGE [$$13]  |PARTITIONED|
                    project ([$$81, $$13])
                    -- STREAM_PROJECT  |PARTITIONED|
                      assign [$$81, $$13] <- [%0->$$80, %0->$$9]
                      -- ASSIGN  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          replicate
                          -- REPLICATE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              group by ([$$9 := %0->$$93]) decor ([]) {
                                        aggregate [$$80] <- [function-call: asterix:agg-sum, Args:[%0->$$92]]
                                        -- AGGREGATE  |LOCAL|
                                          nested tuple source
                                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- SORT_GROUP_BY[$$93]  |PARTITIONED|
                                exchange
                                -- HASH_PARTITION_EXCHANGE [$$93]  |PARTITIONED|
                                  group by ([$$93 := %0->$$68]) decor ([]) {
                                            aggregate [$$92] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$85, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$86]]]]
                                            -- AGGREGATE  |LOCAL|
                                              nested tuple source
                                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                                         }
                                  -- SORT_GROUP_BY[$$68]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$68, $$85, $$86])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$78, AString: {1996-01-01}], function-call: algebricks:lt, Args:[%0->$$78, AString: {1996-04-01}]])
                                        -- STREAM_SELECT  |PARTITIONED|
                                          project ([$$68, $$85, $$86, $$78])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            assign [$$86, $$85, $$68, $$78] <- [function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {10}]]
                                            -- ASSIGN  |PARTITIONED|
                                              project ([$$8])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  unnest-map [$$73, $$74, $$8] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$100, %0->$$101, AInt32: {2}, %0->$$100, %0->$$101, TRUE, TRUE, TRUE]
                                                  -- BTREE_SEARCH  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      order (ASC, %0->$$100) (ASC, %0->$$101) 
                                                      -- STABLE_SORT [$$100(ASC), $$101(ASC)]  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          project ([$$100, $$101])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              unnest-map [$$99, $$100, $$101] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$97, AInt32: {1}, %0->$$98, TRUE, FALSE, FALSE]
                                                              -- BTREE_SEARCH  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  assign [$$97, $$98] <- [AString: {1996-01-01}, AString: {1996-04-01}]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    empty-tuple-source
                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## Nested
```
distribute result [%0->$$67]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$67])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$67] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_suppkey}, %0->$$79, AString: {s_name}, %0->$$94, AString: {s_address}, %0->$$95, AString: {s_phone}, %0->$$96, AString: {total_revenue}, %0->$$84]]
      -- ASSIGN  |PARTITIONED|
        project ([$$96, $$84, $$94, $$79, $$95])
        -- STREAM_PROJECT  |PARTITIONED|
          select (function-call: algebricks:and, Args:[function-call: algebricks:lt, Args:[%0->$$84, %0->$$86], function-call: algebricks:gt, Args:[%0->$$84, %0->$$87]])
          -- STREAM_SELECT  |PARTITIONED|
            project ([$$96, $$84, $$86, $$87, $$94, $$79, $$95])
            -- STREAM_PROJECT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                join (function-call: algebricks:eq, Args:[%0->$$79, %0->$$16])
                -- HYBRID_HASH_JOIN [$$79][$$16]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    project ([$$96, $$86, $$87, $$94, $$79, $$95])
                    -- STREAM_PROJECT  |PARTITIONED|
                      assign [$$87, $$86, $$96, $$95, $$94] <- [function-call: asterix:numeric-subtract, Args:[%0->$$77, ADouble: {1.0E-9}], function-call: algebricks:numeric-add, Args:[%0->$$77, ADouble: {1.0E-9}], function-call: asterix:field-access-by-index, Args:[%0->$$7, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$7, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$7, AInt32: {1}]]
                      -- ASSIGN  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          data-scan []<-[$$79, $$7] <- tpch_450:Supplier
                          -- DATASOURCE_SCAN  |PARTITIONED|
                            exchange
                            -- BROADCAST_EXCHANGE  |PARTITIONED|
                              aggregate [$$77] <- [function-call: asterix:agg-max, Args:[%0->$$99]]
                              -- AGGREGATE  |UNPARTITIONED|
                                exchange
                                -- RANDOM_MERGE_EXCHANGE  |PARTITIONED|
                                  aggregate [$$99] <- [function-call: asterix:agg-local-max, Args:[%0->$$83]]
                                  -- AGGREGATE  |PARTITIONED|
                                    project ([$$83])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            group by ([$$11 := %0->$$98]) decor ([]) {
                                                      aggregate [$$83] <- [function-call: asterix:agg-sum, Args:[%0->$$97]]
                                                      -- AGGREGATE  |LOCAL|
                                                        nested tuple source
                                                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                   }
                                            -- SORT_GROUP_BY[$$98]  |PARTITIONED|
                                              exchange
                                              -- HASH_PARTITION_EXCHANGE [$$98]  |PARTITIONED|
                                                group by ([$$98 := %0->$$73]) decor ([]) {
                                                          aggregate [$$97] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$89, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$90]]]]
                                                          -- AGGREGATE  |LOCAL|
                                                            nested tuple source
                                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                                       }
                                                -- SORT_GROUP_BY[$$73]  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    project ([$$89, $$73, $$90])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$81, AString: {1996-01-01}], function-call: algebricks:lt, Args:[%0->$$81, AString: {1996-04-01}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        project ([$$81, $$89, $$73, $$90])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$90, $$89, $$73, $$81] <- [function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {9}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$10])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              unnest $$10 <- function-call: asterix:scan-collection, Args:[%0->$$88]
                                                              -- UNNEST  |PARTITIONED|
                                                                project ([$$88])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$88] <- [function-call: asterix:field-access-by-index, Args:[%0->$$9, AInt32: {9}]]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    project ([$$9])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        data-scan []<-[$$78, $$9] <- tpch_450:NestedOrders
                                                                        -- DATASOURCE_SCAN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            empty-tuple-source
                                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                  exchange
                  -- HASH_PARTITION_EXCHANGE [$$16]  |PARTITIONED|
                    project ([$$84, $$16])
                    -- STREAM_PROJECT  |PARTITIONED|
                      assign [$$84, $$16] <- [%0->$$83, %0->$$11]
                      -- ASSIGN  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          replicate
                          -- REPLICATE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              group by ([$$11 := %0->$$98]) decor ([]) {
                                        aggregate [$$83] <- [function-call: asterix:agg-sum, Args:[%0->$$97]]
                                        -- AGGREGATE  |LOCAL|
                                          nested tuple source
                                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- SORT_GROUP_BY[$$98]  |PARTITIONED|
                                exchange
                                -- HASH_PARTITION_EXCHANGE [$$98]  |PARTITIONED|
                                  group by ([$$98 := %0->$$73]) decor ([]) {
                                            aggregate [$$97] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$89, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$90]]]]
                                            -- AGGREGATE  |LOCAL|
                                              nested tuple source
                                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                                         }
                                  -- SORT_GROUP_BY[$$73]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$89, $$73, $$90])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$81, AString: {1996-01-01}], function-call: algebricks:lt, Args:[%0->$$81, AString: {1996-04-01}]])
                                        -- STREAM_SELECT  |PARTITIONED|
                                          project ([$$81, $$89, $$73, $$90])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            assign [$$90, $$89, $$73, $$81] <- [function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {9}]]
                                            -- ASSIGN  |PARTITIONED|
                                              project ([$$10])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                unnest $$10 <- function-call: asterix:scan-collection, Args:[%0->$$88]
                                                -- UNNEST  |PARTITIONED|
                                                  project ([$$88])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    assign [$$88] <- [function-call: asterix:field-access-by-index, Args:[%0->$$9, AInt32: {9}]]
                                                    -- ASSIGN  |PARTITIONED|
                                                      project ([$$9])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          data-scan []<-[$$78, $$9] <- tpch_450:NestedOrders
                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              empty-tuple-source
                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```