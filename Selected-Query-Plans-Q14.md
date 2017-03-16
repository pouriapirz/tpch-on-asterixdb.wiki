## AQL
```
distribute result [%0->$$37]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$37])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$37] <- [function-call: asterix:numeric-divide, Args:[function-call: asterix:numeric-multiply, Args:[ADouble: {100.0}, %0->$$45], %0->$$46]]
      -- ASSIGN  |PARTITIONED|
        project ([$$45, $$46])
        -- STREAM_PROJECT  |PARTITIONED|
          exchange
          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
            group by ([$$3 := %0->$$58]) decor ([]) {
                      aggregate [$$45, $$46] <- [function-call: asterix:agg-sum, Args:[%0->$$56], function-call: asterix:agg-sum, Args:[%0->$$57]]
                      -- AGGREGATE  |LOCAL|
                        nested tuple source
                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                   }
            -- SORT_GROUP_BY[$$58]  |PARTITIONED|
              exchange
              -- HASH_PARTITION_EXCHANGE [$$58]  |PARTITIONED|
                group by ([$$58 := %0->$$38]) decor ([]) {
                          aggregate [$$56, $$57] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:switch-case, Args:[function-call: asterix:like, Args:[%0->$$49, AString: {PROMO%}], ABoolean: {true}, function-call: asterix:numeric-multiply, Args:[%0->$$47, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$48]], ABoolean: {false}, ADouble: {0.0}]], function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$47, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$48]]]]
                          -- AGGREGATE  |LOCAL|
                            nested tuple source
                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                       }
                -- SORT_GROUP_BY[$$38]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    assign [$$38] <- [AInt64: {1}]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$48, $$49, $$47])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:eq, Args:[%0->$$43, %0->$$42])
                          -- HYBRID_HASH_JOIN [$$43][$$42]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$43]  |PARTITIONED|
                              project ([$$48, $$43, $$47])
                              -- STREAM_PROJECT  |PARTITIONED|
                                select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$39, AString: {1995-09-01}], function-call: algebricks:lt, Args:[%0->$$39, AString: {1995-10-01}]])
                                -- STREAM_SELECT  |PARTITIONED|
                                  project ([$$48, $$39, $$43, $$47])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$48, $$47, $$43, $$39] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {10}]]
                                    -- ASSIGN  |PARTITIONED|
                                      project ([$$0])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          unnest-map [$$40, $$41, $$0] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$62, %0->$$63, AInt32: {2}, %0->$$62, %0->$$63, TRUE, TRUE, TRUE]
                                          -- BTREE_SEARCH  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              order (ASC, %0->$$62) (ASC, %0->$$63) 
                                              -- STABLE_SORT [$$62(ASC), $$63(ASC)]  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  project ([$$62, $$63])
                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      unnest-map [$$61, $$62, $$63] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$59, AInt32: {1}, %0->$$60, TRUE, FALSE, FALSE]
                                                      -- BTREE_SEARCH  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          assign [$$59, $$60] <- [AString: {1995-09-01}, AString: {1995-10-01}]
                                                          -- ASSIGN  |PARTITIONED|
                                                            empty-tuple-source
                                                            -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$49, $$42])
                              -- STREAM_PROJECT  |PARTITIONED|
                                assign [$$49] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}]]
                                -- ASSIGN  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    data-scan []<-[$$42, $$1] <- tpch_450:Part
                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        empty-tuple-source
                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## Nested
```
distribute result [%0->$$39]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$39])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$39] <- [function-call: asterix:numeric-divide, Args:[function-call: asterix:numeric-multiply, Args:[ADouble: {100.0}, %0->$$46], %0->$$47]]
      -- ASSIGN  |PARTITIONED|
        project ([$$46, $$47])
        -- STREAM_PROJECT  |PARTITIONED|
          exchange
          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
            group by ([$$4 := %0->$$60]) decor ([]) {
                      aggregate [$$46, $$47] <- [function-call: asterix:agg-sum, Args:[%0->$$58], function-call: asterix:agg-sum, Args:[%0->$$59]]
                      -- AGGREGATE  |LOCAL|
                        nested tuple source
                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                   }
            -- SORT_GROUP_BY[$$60]  |PARTITIONED|
              exchange
              -- HASH_PARTITION_EXCHANGE [$$60]  |PARTITIONED|
                group by ([$$60 := %0->$$40]) decor ([]) {
                          aggregate [$$58, $$59] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:switch-case, Args:[function-call: asterix:like, Args:[%0->$$51, AString: {PROMO%}], ABoolean: {true}, function-call: asterix:numeric-multiply, Args:[%0->$$49, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$50]], ABoolean: {false}, ADouble: {0.0}]], function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$49, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$50]]]]
                          -- AGGREGATE  |LOCAL|
                            nested tuple source
                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                       }
                -- SORT_GROUP_BY[$$40]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    assign [$$40] <- [AInt64: {1}]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$49, $$50, $$51])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:eq, Args:[%0->$$44, %0->$$43])
                          -- HYBRID_HASH_JOIN [$$44][$$43]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$44]  |PARTITIONED|
                              project ([$$49, $$50, $$44])
                              -- STREAM_PROJECT  |PARTITIONED|
                                select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$41, AString: {1995-09-01}], function-call: algebricks:lt, Args:[%0->$$41, AString: {1995-10-01}]])
                                -- STREAM_SELECT  |PARTITIONED|
                                  project ([$$49, $$50, $$41, $$44])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$50, $$49, $$44, $$41] <- [function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {0}], function-call: asterix:field-access-by-index, Args:[%0->$$1, AInt32: {9}]]
                                    -- ASSIGN  |PARTITIONED|
                                      project ([$$1])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        unnest $$1 <- function-call: asterix:scan-collection, Args:[%0->$$48]
                                        -- UNNEST  |PARTITIONED|
                                          project ([$$48])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            assign [$$48] <- [function-call: asterix:field-access-by-index, Args:[%0->$$0, AInt32: {9}]]
                                            -- ASSIGN  |PARTITIONED|
                                              project ([$$0])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$42, $$0] <- tpch_450:NestedOrders
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                              project ([$$51, $$43])
                              -- STREAM_PROJECT  |PARTITIONED|
                                assign [$$51] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {4}]]
                                -- ASSIGN  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    data-scan []<-[$$43, $$2] <- tpch_450:Part
                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        empty-tuple-source
                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```