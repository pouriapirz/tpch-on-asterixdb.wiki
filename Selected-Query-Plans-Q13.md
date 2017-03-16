## AQL
```
distribute result [%0->$$35]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$35])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$35] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_count}, %0->$$7, AString: {custdist}, %0->$$42]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$42(DESC), $$7(DESC) ]  |PARTITIONED|
          order (DESC, %0->$$42) (DESC, %0->$$7) 
          -- STABLE_SORT [$$42(DESC), $$7(DESC)]  |PARTITIONED|
            exchange
            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
              group by ([$$7 := %0->$$54]) decor ([]) {
                        aggregate [$$42] <- [function-call: asterix:agg-sum, Args:[%0->$$53]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$54]  |PARTITIONED|
                exchange
                -- HASH_PARTITION_EXCHANGE [$$54]  |PARTITIONED|
                  group by ([$$54 := %0->$$41]) decor ([]) {
                            aggregate [$$53] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                            -- AGGREGATE  |LOCAL|
                              nested tuple source
                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                         }
                  -- SORT_GROUP_BY[$$41]  |PARTITIONED|
                    exchange
                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                      project ([$$41])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          group by ([$$3 := %0->$$52]) decor ([]) {
                                    aggregate [$$41] <- [function-call: asterix:agg-sum, Args:[%0->$$51]]
                                    -- AGGREGATE  |LOCAL|
                                      nested tuple source
                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                 }
                          -- SORT_GROUP_BY[$$52]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$52]  |PARTITIONED|
                              group by ([$$52 := %0->$$48]) decor ([]) {
                                        aggregate [$$51] <- [function-call: asterix:agg-local-sum, Args:[%0->$$40]]
                                        -- AGGREGATE  |LOCAL|
                                          nested tuple source
                                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- PRE_CLUSTERED_GROUP_BY[$$48]  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  group by ([$$48 := %0->$$50]) decor ([]) {
                                            aggregate [$$40] <- [function-call: asterix:agg-sum, Args:[%0->$$49]]
                                            -- AGGREGATE  |LOCAL|
                                              nested tuple source
                                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                                         }
                                  -- SORT_GROUP_BY[$$50]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$50]  |PARTITIONED|
                                      group by ([$$50 := %0->$$38]) decor ([]) {
                                                aggregate [$$49] <- [function-call: asterix:agg-count, Args:[%0->$$39]]
                                                -- AGGREGATE  |LOCAL|
                                                  select (function-call: algebricks:not, Args:[function-call: algebricks:is-missing, Args:[%0->$$47]])
                                                  -- STREAM_SELECT  |LOCAL|
                                                    nested tuple source
                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                             }
                                      -- PRE_CLUSTERED_GROUP_BY[$$38]  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          project ([$$38, $$39, $$47])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              left outer join (function-call: algebricks:eq, Args:[%0->$$38, %0->$$44])
                                              -- HYBRID_HASH_JOIN [$$38][$$44]  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  project ([$$38])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$38, $$0] <- tpch_450:Customer
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                exchange
                                                -- HASH_PARTITION_EXCHANGE [$$44]  |PARTITIONED|
                                                  assign [$$47] <- [TRUE]
                                                  -- ASSIGN  |PARTITIONED|
                                                    project ([$$39, $$44])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      select (function-call: algebricks:not, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {8}], AString: {%special%requests%}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        assign [$$44] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$39, $$1] <- tpch_450:Orders
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## Nested
```
distribute result [%0->$$35]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$35])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$35] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_count}, %0->$$7, AString: {custdist}, %0->$$42]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$42(DESC), $$7(DESC) ]  |PARTITIONED|
          order (DESC, %0->$$42) (DESC, %0->$$7) 
          -- STABLE_SORT [$$42(DESC), $$7(DESC)]  |PARTITIONED|
            exchange
            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
              group by ([$$7 := %0->$$54]) decor ([]) {
                        aggregate [$$42] <- [function-call: asterix:agg-sum, Args:[%0->$$53]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$54]  |PARTITIONED|
                exchange
                -- HASH_PARTITION_EXCHANGE [$$54]  |PARTITIONED|
                  group by ([$$54 := %0->$$41]) decor ([]) {
                            aggregate [$$53] <- [function-call: asterix:agg-count, Args:[AInt64: {1}]]
                            -- AGGREGATE  |LOCAL|
                              nested tuple source
                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                         }
                  -- SORT_GROUP_BY[$$41]  |PARTITIONED|
                    exchange
                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                      project ([$$41])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          group by ([$$3 := %0->$$52]) decor ([]) {
                                    aggregate [$$41] <- [function-call: asterix:agg-sum, Args:[%0->$$51]]
                                    -- AGGREGATE  |LOCAL|
                                      nested tuple source
                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                 }
                          -- SORT_GROUP_BY[$$52]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$52]  |PARTITIONED|
                              group by ([$$52 := %0->$$48]) decor ([]) {
                                        aggregate [$$51] <- [function-call: asterix:agg-local-sum, Args:[%0->$$40]]
                                        -- AGGREGATE  |LOCAL|
                                          nested tuple source
                                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- PRE_CLUSTERED_GROUP_BY[$$48]  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  group by ([$$48 := %0->$$50]) decor ([]) {
                                            aggregate [$$40] <- [function-call: asterix:agg-sum, Args:[%0->$$49]]
                                            -- AGGREGATE  |LOCAL|
                                              nested tuple source
                                              -- NESTED_TUPLE_SOURCE  |LOCAL|
                                         }
                                  -- SORT_GROUP_BY[$$50]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$50]  |PARTITIONED|
                                      group by ([$$50 := %0->$$38]) decor ([]) {
                                                aggregate [$$49] <- [function-call: asterix:agg-count, Args:[%0->$$39]]
                                                -- AGGREGATE  |LOCAL|
                                                  select (function-call: algebricks:not, Args:[function-call: algebricks:is-missing, Args:[%0->$$47]])
                                                  -- STREAM_SELECT  |LOCAL|
                                                    nested tuple source
                                                    -- NESTED_TUPLE_SOURCE  |LOCAL|
                                             }
                                      -- PRE_CLUSTERED_GROUP_BY[$$38]  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          project ([$$38, $$39, $$47])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              left outer join (function-call: algebricks:eq, Args:[%0->$$38, %0->$$44])
                                              -- HYBRID_HASH_JOIN [$$38][$$44]  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  project ([$$38])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$38, $$0] <- tpch_450:Customer
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                exchange
                                                -- HASH_PARTITION_EXCHANGE [$$44]  |PARTITIONED|
                                                  assign [$$47] <- [TRUE]
                                                  -- ASSIGN  |PARTITIONED|
                                                    project ([$$39, $$44])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      select (function-call: algebricks:not, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {8}], AString: {%special%requests%}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        assign [$$44] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$39, $$1] <- tpch_450:NestedOrders
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```