## AQL
```
distribute result [%0->$$56]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$56])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$56] <- [function-call: asterix:closed-object-constructor, Args:[AString: {cntrycode}, %0->$$7, AString: {numcust}, %0->$$70, AString: {totacctbal}, %0->$$71]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$7(ASC) ]  |PARTITIONED|
          group by ([$$7 := %0->$$87]) decor ([]) {
                    aggregate [$$70, $$71] <- [function-call: asterix:agg-sum, Args:[%0->$$85], function-call: asterix:agg-sum, Args:[%0->$$86]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$87]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$87]  |PARTITIONED|
              group by ([$$87 := %0->$$11]) decor ([]) {
                        aggregate [$$85, $$86] <- [function-call: asterix:agg-count, Args:[%0->$$40], function-call: asterix:agg-local-sum, Args:[%0->$$77]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$11]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$40, $$11, $$77])
                  -- STREAM_PROJECT  |PARTITIONED|
                    select (function-call: algebricks:eq, Args:[%0->$$69, AInt64: {0}])
                    -- STREAM_SELECT  |PARTITIONED|
                      project ([$$69, $$40, $$11, $$77])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          group by ([$$82 := %0->$$84]) decor ([%0->$$40; %0->$$11; %0->$$77]) {
                                    aggregate [$$69] <- [function-call: asterix:agg-sum, Args:[%0->$$83]]
                                    -- AGGREGATE  |LOCAL|
                                      nested tuple source
                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                 }
                          -- SORT_GROUP_BY[$$84]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$84]  |PARTITIONED|
                              group by ([$$84 := %0->$$80]) decor ([%0->$$40; %0->$$11; %0->$$77]) {
                                        aggregate [$$83] <- [function-call: asterix:agg-count, Args:[%0->$$6]]
                                        -- AGGREGATE  |LOCAL|
                                          select (function-call: algebricks:not, Args:[function-call: algebricks:is-missing, Args:[%0->$$81]])
                                          -- STREAM_SELECT  |LOCAL|
                                            nested tuple source
                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- PRE_CLUSTERED_GROUP_BY[$$80]  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  order (ASC, %0->$$80) 
                                  -- STABLE_SORT [$$80(ASC)]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$80, $$81, $$6, $$40, $$11, $$77])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          left outer join (function-call: algebricks:eq, Args:[%0->$$65, %0->$$74])
                                          -- HYBRID_HASH_JOIN [$$65][$$74]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$65]  |PARTITIONED|
                                              assign [$$80] <- [function-call: asterix:create-query-uid, Args:[]]
                                              -- ASSIGN  |PARTITIONED|
                                                project ([$$65, $$40, $$11, $$77])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    join (function-call: algebricks:gt, Args:[%0->$$77, %0->$$63])
                                                    -- NESTED_LOOP  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        assign [$$40] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_acctbal}, %0->$$77, AString: {c_custkey}, %0->$$65, AString: {cntrycode}, %0->$$11]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          project ([$$65, $$11, $$77])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              join (function-call: algebricks:eq, Args:[%0->$$68, %0->$$11])
                                                              -- HYBRID_HASH_JOIN [$$68][$$11]  |PARTITIONED|
                                                                exchange
                                                                -- HASH_PARTITION_EXCHANGE [$$68]  |PARTITIONED|
                                                                  unnest $$68 <- function-call: asterix:scan-collection, Args:[AOrderedList: [ AString: {23}, AString: {13}, AString: {17}, AString: {29}, AString: {18}, AString: {30}, AString: {31} ]]
                                                                  -- UNNEST  |UNPARTITIONED|
                                                                    empty-tuple-source
                                                                    -- EMPTY_TUPLE_SOURCE  |UNPARTITIONED|
                                                                exchange
                                                                -- HASH_PARTITION_EXCHANGE [$$11]  |PARTITIONED|
                                                                  project ([$$65, $$11, $$77])
                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                    assign [$$11, $$77] <- [function-call: asterix:substring, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {4}], AInt64: {1}, AInt64: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {5}]]
                                                                    -- ASSIGN  |PARTITIONED|
                                                                      project ([$$65, $$10])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$65, $$10] <- [%0->$$64, %0->$$2]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            replicate
                                                                            -- REPLICATE  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                data-scan []<-[$$64, $$2] <- tpch_450:Customer
                                                                                -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    empty-tuple-source
                                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                      exchange
                                                      -- BROADCAST_EXCHANGE  |PARTITIONED|
                                                        aggregate [$$63] <- [function-call: asterix:agg-global-avg, Args:[%0->$$88]]
                                                        -- AGGREGATE  |UNPARTITIONED|
                                                          exchange
                                                          -- RANDOM_MERGE_EXCHANGE  |PARTITIONED|
                                                            aggregate [$$88] <- [function-call: asterix:agg-local-avg, Args:[%0->$$62]]
                                                            -- AGGREGATE  |PARTITIONED|
                                                              project ([$$62])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  join (function-call: algebricks:eq, Args:[%0->$$67, %0->$$3])
                                                                  -- HYBRID_HASH_JOIN [$$67][$$3]  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$67]  |PARTITIONED|
                                                                      unnest $$67 <- function-call: asterix:scan-collection, Args:[AOrderedList: [ AString: {23}, AString: {13}, AString: {17}, AString: {29}, AString: {18}, AString: {30}, AString: {31} ]]
                                                                      -- UNNEST  |UNPARTITIONED|
                                                                        empty-tuple-source
                                                                        -- EMPTY_TUPLE_SOURCE  |UNPARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$3]  |PARTITIONED|
                                                                      project ([$$3, $$62])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$3] <- [function-call: asterix:substring, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {4}], AInt64: {1}, AInt64: {2}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          select (function-call: algebricks:gt, Args:[%0->$$62, ADouble: {0.0}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            assign [$$62] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {5}]]
                                                                            -- ASSIGN  |PARTITIONED|
                                                                              project ([$$2])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  replicate
                                                                                  -- REPLICATE  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      data-scan []<-[$$64, $$2] <- tpch_450:Customer
                                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                        exchange
                                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                          empty-tuple-source
                                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$74]  |PARTITIONED|
                                              assign [$$81, $$74] <- [TRUE, function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                project ([$$6])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$66, $$6] <- tpch_450:Orders
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## Nested
```
distribute result [%0->$$56]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$56])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$56] <- [function-call: asterix:closed-object-constructor, Args:[AString: {cntrycode}, %0->$$7, AString: {numcust}, %0->$$70, AString: {totacctbal}, %0->$$71]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$7(ASC) ]  |PARTITIONED|
          group by ([$$7 := %0->$$87]) decor ([]) {
                    aggregate [$$70, $$71] <- [function-call: asterix:agg-sum, Args:[%0->$$85], function-call: asterix:agg-sum, Args:[%0->$$86]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$87]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$87]  |PARTITIONED|
              group by ([$$87 := %0->$$11]) decor ([]) {
                        aggregate [$$85, $$86] <- [function-call: asterix:agg-count, Args:[%0->$$40], function-call: asterix:agg-local-sum, Args:[%0->$$77]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$11]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$40, $$11, $$77])
                  -- STREAM_PROJECT  |PARTITIONED|
                    select (function-call: algebricks:eq, Args:[%0->$$69, AInt64: {0}])
                    -- STREAM_SELECT  |PARTITIONED|
                      project ([$$69, $$40, $$11, $$77])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          group by ([$$82 := %0->$$84]) decor ([%0->$$40; %0->$$11; %0->$$77]) {
                                    aggregate [$$69] <- [function-call: asterix:agg-sum, Args:[%0->$$83]]
                                    -- AGGREGATE  |LOCAL|
                                      nested tuple source
                                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                                 }
                          -- SORT_GROUP_BY[$$84]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$84]  |PARTITIONED|
                              group by ([$$84 := %0->$$80]) decor ([%0->$$40; %0->$$11; %0->$$77]) {
                                        aggregate [$$83] <- [function-call: asterix:agg-count, Args:[%0->$$6]]
                                        -- AGGREGATE  |LOCAL|
                                          select (function-call: algebricks:not, Args:[function-call: algebricks:is-missing, Args:[%0->$$81]])
                                          -- STREAM_SELECT  |LOCAL|
                                            nested tuple source
                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                     }
                              -- PRE_CLUSTERED_GROUP_BY[$$80]  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  order (ASC, %0->$$80) 
                                  -- STABLE_SORT [$$80(ASC)]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$80, $$81, $$6, $$40, $$11, $$77])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          left outer join (function-call: algebricks:eq, Args:[%0->$$65, %0->$$74])
                                          -- HYBRID_HASH_JOIN [$$65][$$74]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$65]  |PARTITIONED|
                                              assign [$$80] <- [function-call: asterix:create-query-uid, Args:[]]
                                              -- ASSIGN  |PARTITIONED|
                                                project ([$$65, $$40, $$11, $$77])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    join (function-call: algebricks:gt, Args:[%0->$$77, %0->$$63])
                                                    -- NESTED_LOOP  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        assign [$$40] <- [function-call: asterix:closed-object-constructor, Args:[AString: {c_acctbal}, %0->$$77, AString: {c_custkey}, %0->$$65, AString: {cntrycode}, %0->$$11]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          project ([$$65, $$11, $$77])
                                                          -- STREAM_PROJECT  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              join (function-call: algebricks:eq, Args:[%0->$$68, %0->$$11])
                                                              -- HYBRID_HASH_JOIN [$$68][$$11]  |PARTITIONED|
                                                                exchange
                                                                -- HASH_PARTITION_EXCHANGE [$$68]  |PARTITIONED|
                                                                  unnest $$68 <- function-call: asterix:scan-collection, Args:[AOrderedList: [ AString: {23}, AString: {13}, AString: {17}, AString: {29}, AString: {18}, AString: {30}, AString: {31} ]]
                                                                  -- UNNEST  |UNPARTITIONED|
                                                                    empty-tuple-source
                                                                    -- EMPTY_TUPLE_SOURCE  |UNPARTITIONED|
                                                                exchange
                                                                -- HASH_PARTITION_EXCHANGE [$$11]  |PARTITIONED|
                                                                  project ([$$65, $$11, $$77])
                                                                  -- STREAM_PROJECT  |PARTITIONED|
                                                                    assign [$$11, $$77] <- [function-call: asterix:substring, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {4}], AInt64: {1}, AInt64: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$10, AInt32: {5}]]
                                                                    -- ASSIGN  |PARTITIONED|
                                                                      project ([$$65, $$10])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$65, $$10] <- [%0->$$64, %0->$$2]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            replicate
                                                                            -- REPLICATE  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                data-scan []<-[$$64, $$2] <- tpch_450:Customer
                                                                                -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                  exchange
                                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                    empty-tuple-source
                                                                                    -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                      exchange
                                                      -- BROADCAST_EXCHANGE  |PARTITIONED|
                                                        aggregate [$$63] <- [function-call: asterix:agg-global-avg, Args:[%0->$$88]]
                                                        -- AGGREGATE  |UNPARTITIONED|
                                                          exchange
                                                          -- RANDOM_MERGE_EXCHANGE  |PARTITIONED|
                                                            aggregate [$$88] <- [function-call: asterix:agg-local-avg, Args:[%0->$$62]]
                                                            -- AGGREGATE  |PARTITIONED|
                                                              project ([$$62])
                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  join (function-call: algebricks:eq, Args:[%0->$$67, %0->$$3])
                                                                  -- HYBRID_HASH_JOIN [$$67][$$3]  |PARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$67]  |PARTITIONED|
                                                                      unnest $$67 <- function-call: asterix:scan-collection, Args:[AOrderedList: [ AString: {23}, AString: {13}, AString: {17}, AString: {29}, AString: {18}, AString: {30}, AString: {31} ]]
                                                                      -- UNNEST  |UNPARTITIONED|
                                                                        empty-tuple-source
                                                                        -- EMPTY_TUPLE_SOURCE  |UNPARTITIONED|
                                                                    exchange
                                                                    -- HASH_PARTITION_EXCHANGE [$$3]  |PARTITIONED|
                                                                      project ([$$3, $$62])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        assign [$$3] <- [function-call: asterix:substring, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {4}], AInt64: {1}, AInt64: {2}]]
                                                                        -- ASSIGN  |PARTITIONED|
                                                                          select (function-call: algebricks:gt, Args:[%0->$$62, ADouble: {0.0}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            assign [$$62] <- [function-call: asterix:field-access-by-index, Args:[%0->$$2, AInt32: {5}]]
                                                                            -- ASSIGN  |PARTITIONED|
                                                                              project ([$$2])
                                                                              -- STREAM_PROJECT  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  replicate
                                                                                  -- REPLICATE  |PARTITIONED|
                                                                                    exchange
                                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                      data-scan []<-[$$64, $$2] <- tpch_450:Customer
                                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                        exchange
                                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                          empty-tuple-source
                                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$74]  |PARTITIONED|
                                              assign [$$81, $$74] <- [TRUE, function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                project ([$$6])
                                                -- STREAM_PROJECT  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$66, $$6] <- tpch_450:NestedOrders
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```