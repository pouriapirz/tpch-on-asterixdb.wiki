## AQL
```
distribute result [%0->$$165]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$165])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$165] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_acctbal}, %0->$$236, AString: {s_name}, %0->$$235, AString: {n_name}, %0->$$232, AString: {p_partkey}, %0->$$183, AString: {p_mfgr}, %0->$$252, AString: {s_address}, %0->$$237, AString: {s_phone}, %0->$$238, AString: {s_comment}, %0->$$239]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$236(DESC), $$232(ASC), $$235(ASC), $$183(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$236) (topK: 100) (ASC, %0->$$232) (topK: 100) (ASC, %0->$$235) (topK: 100) (ASC, %0->$$183) 
                -- STABLE_SORT [topK: 100] [$$236(DESC), $$232(ASC), $$235(ASC), $$183(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    project ([$$183, $$232, $$235, $$236, $$252, $$237, $$238, $$239])
                    -- STREAM_PROJECT  |PARTITIONED|
                      exchange
                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                        join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$183, %0->$$29], function-call: algebricks:eq, Args:[%0->$$242, %0->$$190]])
                        -- HYBRID_HASH_JOIN [$$29, $$190][$$183, $$242]  |PARTITIONED|
                          exchange
                          -- HASH_PARTITION_EXCHANGE [$$29]  |PARTITIONED|
                            group by ([$$29 := %0->$$268]) decor ([]) {
                                      aggregate [$$190] <- [function-call: asterix:agg-min, Args:[%0->$$267]]
                                      -- AGGREGATE  |LOCAL|
                                        nested tuple source
                                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                                   }
                            -- SORT_GROUP_BY[$$268]  |PARTITIONED|
                              exchange
                              -- HASH_PARTITION_EXCHANGE [$$268]  |PARTITIONED|
                                group by ([$$268 := %0->$$178]) decor ([]) {
                                          aggregate [$$267] <- [function-call: asterix:agg-local-min, Args:[%0->$$222]]
                                          -- AGGREGATE  |LOCAL|
                                            nested tuple source
                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                       }
                                -- SORT_GROUP_BY[$$178]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$178, $$222])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$177, %0->$$178])
                                        -- HYBRID_HASH_JOIN [$$177][$$178]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$177])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$21, AInt32: {5}], AInt64: {15}], function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$21, AInt32: {4}], AString: {%BRASS}]])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  replicate
                                                  -- REPLICATE  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$177, $$21] <- tpch_450:Part
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$178]  |PARTITIONED|
                                            project ([$$178, $$222])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$180, %0->$$179])
                                                -- HYBRID_HASH_JOIN [$$179][$$180]  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    replicate
                                                    -- REPLICATE  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$179]  |PARTITIONED|
                                                        project ([$$178, $$179, $$222])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$222] <- [function-call: asterix:field-access-by-index, Args:[%0->$$22, AInt32: {3}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$178, $$179, $$22] <- tpch_450:Partsupp
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$180]  |PARTITIONED|
                                                    project ([$$180])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$193, %0->$$182])
                                                        -- HYBRID_HASH_JOIN [$$193][$$182]  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$193]  |PARTITIONED|
                                                            project ([$$193, $$180])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$193] <- [function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {3}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$180, $$23] <- tpch_450:Supplier
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$182]  |PARTITIONED|
                                                            project ([$$182])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                join (function-call: algebricks:eq, Args:[%0->$$191, %0->$$181])
                                                                -- HYBRID_HASH_JOIN [$$181][$$191]  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    replicate
                                                                    -- REPLICATE  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$181])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {1}], AString: {EUROPE}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$181, $$24] <- tpch_450:Region
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                  exchange
                                                                  -- HASH_PARTITION_EXCHANGE [$$191]  |PARTITIONED|
                                                                    project ([$$182, $$191])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$191] <- [function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {2}]]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          replicate
                                                                          -- REPLICATE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$182, $$25] <- tpch_450:Nation
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$242, $$183, $$232, $$235, $$236, $$252, $$237, $$238, $$239])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$183, %0->$$184])
                                -- HYBRID_HASH_JOIN [$$183][$$184]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$183, $$252])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      select (function-call: algebricks:and, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {4}], AString: {%BRASS}], function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {5}], AInt64: {15}]])
                                      -- STREAM_SELECT  |PARTITIONED|
                                        assign [$$252] <- [function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {2}]]
                                        -- ASSIGN  |PARTITIONED|
                                          project ([$$183, $$32])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            assign [$$183, $$32] <- [%0->$$177, %0->$$21]
                                            -- ASSIGN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                replicate
                                                -- REPLICATE  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$177, $$21] <- tpch_450:Part
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$184]  |PARTITIONED|
                                    project ([$$242, $$232, $$184, $$235, $$236, $$237, $$238, $$239])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$186, %0->$$185])
                                        -- HYBRID_HASH_JOIN [$$185][$$186]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$184, $$185, $$242])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$184, $$185, $$242] <- [%0->$$178, %0->$$179, %0->$$222]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  replicate
                                                  -- REPLICATE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$179]  |PARTITIONED|
                                                      project ([$$178, $$179, $$222])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$222] <- [function-call: asterix:field-access-by-index, Args:[%0->$$22, AInt32: {3}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$178, $$179, $$22] <- tpch_450:Partsupp
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$186]  |PARTITIONED|
                                            project ([$$232, $$186, $$235, $$236, $$237, $$238, $$239])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$203, %0->$$188])
                                                -- HYBRID_HASH_JOIN [$$203][$$188]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$203]  |PARTITIONED|
                                                    project ([$$186, $$235, $$203, $$236, $$237, $$238, $$239])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      assign [$$239, $$238, $$237, $$236, $$235, $$203] <- [function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {3}]]
                                                      -- ASSIGN  |PARTITIONED|
                                                        project ([$$186, $$34])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$186, $$34] <- [%0->$$180, %0->$$23]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              replicate
                                                              -- REPLICATE  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  data-scan []<-[$$180, $$23] <- tpch_450:Supplier
                                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      empty-tuple-source
                                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$188]  |PARTITIONED|
                                                    project ([$$232, $$188])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$201, %0->$$187])
                                                        -- HYBRID_HASH_JOIN [$$187][$$201]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$187])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$187] <- [%0->$$181]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      project ([$$181])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$24, AInt32: {1}], AString: {EUROPE}])
                                                                        -- STREAM_SELECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$181, $$24] <- tpch_450:Region
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$201]  |PARTITIONED|
                                                            project ([$$232, $$201, $$188])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$232, $$201] <- [function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {2}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                project ([$$188, $$36])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$188, $$36] <- [%0->$$182, %0->$$25]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          data-scan []<-[$$182, $$25] <- tpch_450:Nation
                                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              empty-tuple-source
                                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## SQLPP
```
distribute result [%0->$$151]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    limit AInt64: {100}
    -- STREAM_LIMIT  |UNPARTITIONED|
      project ([$$151])
      -- STREAM_PROJECT  |PARTITIONED|
        assign [$$151] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_acctbal}, %0->$$193, AString: {s_name}, %0->$$194, AString: {n_name}, %0->$$195, AString: {p_partkey}, %0->$$164, AString: {p_mfgr}, %0->$$197, AString: {s_address}, %0->$$198, AString: {s_phone}, %0->$$199, AString: {s_comment}, %0->$$200]]
        -- ASSIGN  |PARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$193(DESC), $$195(ASC), $$194(ASC), $$164(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$193) (topK: 100) (ASC, %0->$$195) (topK: 100) (ASC, %0->$$194) (topK: 100) (ASC, %0->$$164) 
                -- STABLE_SORT [topK: 100] [$$193(DESC), $$195(ASC), $$194(ASC), $$164(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    project ([$$193, $$194, $$195, $$164, $$197, $$198, $$199, $$200])
                    -- STREAM_PROJECT  |PARTITIONED|
                      exchange
                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                        join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$164, %0->$$44], function-call: algebricks:eq, Args:[%0->$$196, %0->$$182]])
                        -- HYBRID_HASH_JOIN [$$164, $$196][$$44, $$182]  |PARTITIONED|
                          exchange
                          -- HASH_PARTITION_EXCHANGE [$$164, $$196]  |PARTITIONED|
                            project ([$$193, $$194, $$195, $$164, $$196, $$197, $$198, $$199, $$200])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$164, %0->$$162])
                                -- HYBRID_HASH_JOIN [$$162][$$164]  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$162]  |PARTITIONED|
                                    project ([$$193, $$194, $$162, $$195, $$196, $$198, $$199, $$200])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$161, %0->$$163])
                                        -- HYBRID_HASH_JOIN [$$161][$$163]  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$161]  |PARTITIONED|
                                            project ([$$193, $$161, $$194, $$195, $$198, $$199, $$200])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$174, %0->$$159])
                                                -- HYBRID_HASH_JOIN [$$159][$$174]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$159]  |PARTITIONED|
                                                    project ([$$195, $$159])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$172, %0->$$160])
                                                        -- HYBRID_HASH_JOIN [$$172][$$160]  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$172]  |PARTITIONED|
                                                            project ([$$195, $$172, $$159])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$195, $$172] <- [function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {2}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  data-scan []<-[$$159, $$32] <- tpch_450:Nation
                                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      empty-tuple-source
                                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$160])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$160] <- [%0->$$166]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      project ([$$166])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$39, AInt32: {1}], AString: {EUROPE}])
                                                                        -- STREAM_SELECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$166, $$39] <- tpch_450:Region
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$174]  |PARTITIONED|
                                                    project ([$$193, $$161, $$194, $$198, $$199, $$200, $$174])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      assign [$$200, $$199, $$198, $$194, $$193, $$174] <- [function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$34, AInt32: {3}]]
                                                      -- ASSIGN  |PARTITIONED|
                                                        project ([$$161, $$34])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$161, $$34] <- [%0->$$167, %0->$$40]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              replicate
                                                              -- REPLICATE  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  data-scan []<-[$$167, $$40] <- tpch_450:Supplier
                                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      empty-tuple-source
                                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$162, $$163, $$196])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$162, $$163, $$196] <- [%0->$$168, %0->$$169, %0->$$207]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  replicate
                                                  -- REPLICATE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$169]  |PARTITIONED|
                                                      project ([$$168, $$169, $$207])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$207] <- [function-call: asterix:field-access-by-index, Args:[%0->$$41, AInt32: {3}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$168, $$169, $$41] <- tpch_450:Partsupp
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$164, $$197])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      select (function-call: algebricks:and, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {4}], AString: {%BRASS}], function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {5}], AInt64: {15}]])
                                      -- STREAM_SELECT  |PARTITIONED|
                                        assign [$$197] <- [function-call: asterix:field-access-by-index, Args:[%0->$$36, AInt32: {2}]]
                                        -- ASSIGN  |PARTITIONED|
                                          project ([$$164, $$36])
                                          -- STREAM_PROJECT  |PARTITIONED|
                                            assign [$$164, $$36] <- [%0->$$170, %0->$$42]
                                            -- ASSIGN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                replicate
                                                -- REPLICATE  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$170, $$42] <- tpch_450:Part
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                          exchange
                          -- HASH_PARTITION_EXCHANGE [$$44, $$182]  |PARTITIONED|
                            group by ([$$44 := %0->$$225]) decor ([]) {
                                      aggregate [$$182] <- [function-call: asterix:agg-sql-min, Args:[%0->$$224]]
                                      -- AGGREGATE  |LOCAL|
                                        nested tuple source
                                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                                   }
                            -- SORT_GROUP_BY[$$225]  |PARTITIONED|
                              exchange
                              -- HASH_PARTITION_EXCHANGE [$$225]  |PARTITIONED|
                                group by ([$$225 := %0->$$170]) decor ([]) {
                                          aggregate [$$224] <- [function-call: asterix:agg-local-sql-min, Args:[%0->$$207]]
                                          -- AGGREGATE  |LOCAL|
                                            nested tuple source
                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                       }
                                -- SORT_GROUP_BY[$$170]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$170, $$207])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$170, %0->$$168])
                                        -- HYBRID_HASH_JOIN [$$168][$$170]  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$168]  |PARTITIONED|
                                            project ([$$168, $$207])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$167, %0->$$169])
                                                -- HYBRID_HASH_JOIN [$$167][$$169]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$167]  |PARTITIONED|
                                                    project ([$$167])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$185, %0->$$165])
                                                        -- HYBRID_HASH_JOIN [$$165][$$185]  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$165]  |PARTITIONED|
                                                            project ([$$165])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                join (function-call: algebricks:eq, Args:[%0->$$183, %0->$$166])
                                                                -- HYBRID_HASH_JOIN [$$183][$$166]  |PARTITIONED|
                                                                  exchange
                                                                  -- HASH_PARTITION_EXCHANGE [$$183]  |PARTITIONED|
                                                                    project ([$$165, $$183])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$183] <- [function-call: asterix:field-access-by-index, Args:[%0->$$38, AInt32: {2}]]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          data-scan []<-[$$165, $$38] <- tpch_450:Nation
                                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              empty-tuple-source
                                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    replicate
                                                                    -- REPLICATE  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$166])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$39, AInt32: {1}], AString: {EUROPE}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$166, $$39] <- tpch_450:Region
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$185]  |PARTITIONED|
                                                            project ([$$167, $$185])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$185] <- [function-call: asterix:field-access-by-index, Args:[%0->$$40, AInt32: {3}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$167, $$40] <- tpch_450:Supplier
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    replicate
                                                    -- REPLICATE  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$169]  |PARTITIONED|
                                                        project ([$$168, $$169, $$207])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$207] <- [function-call: asterix:field-access-by-index, Args:[%0->$$41, AInt32: {3}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$168, $$169, $$41] <- tpch_450:Partsupp
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$170])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:and, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$42, AInt32: {4}], AString: {%BRASS}], function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$42, AInt32: {5}], AInt64: {15}]])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  replicate
                                                  -- REPLICATE  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      data-scan []<-[$$170, $$42] <- tpch_450:Part
                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                        exchange
                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                          empty-tuple-source
                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## AQL (with SWAP)

for $t1 in tmp1()  
for $t2 in tmp2()  
where $t1.p_partkey = $t2.p_partkey  

```
distribute result [%0->$$165]
-- DISTRIBUTE_RESULT  |UNPARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |UNPARTITIONED|
    project ([$$165])
    -- STREAM_PROJECT  |UNPARTITIONED|
      assign [$$165] <- [function-call: asterix:closed-object-constructor, Args:[AString: {s_acctbal}, %0->$$216, AString: {s_name}, %0->$$215, AString: {n_name}, %0->$$212, AString: {p_partkey}, %0->$$177, AString: {p_mfgr}, %0->$$232, AString: {s_address}, %0->$$217, AString: {s_phone}, %0->$$218, AString: {s_comment}, %0->$$219]]
      -- ASSIGN  |UNPARTITIONED|
        limit AInt64: {100}
        -- STREAM_LIMIT  |UNPARTITIONED|
          exchange
          -- SORT_MERGE_EXCHANGE [$$216(DESC), $$212(ASC), $$215(ASC), $$177(ASC) ]  |PARTITIONED|
            limit AInt64: {100}
            -- STREAM_LIMIT  |PARTITIONED|
              exchange
              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                order (topK: 100) (DESC, %0->$$216) (topK: 100) (ASC, %0->$$212) (topK: 100) (ASC, %0->$$215) (topK: 100) (ASC, %0->$$177) 
                -- STABLE_SORT [topK: 100] [$$216(DESC), $$212(ASC), $$215(ASC), $$177(ASC)]  |PARTITIONED|
                  exchange
                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                    project ([$$177, $$212, $$215, $$216, $$232, $$217, $$218, $$219])
                    -- STREAM_PROJECT  |PARTITIONED|
                      exchange
                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                        join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$177, %0->$$37], function-call: algebricks:eq, Args:[%0->$$222, %0->$$190]])
                        -- HYBRID_HASH_JOIN [$$177, $$222][$$37, $$190]  |PARTITIONED|
                          exchange
                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                            project ([$$177, $$212, $$215, $$216, $$232, $$217, $$218, $$219, $$222])
                            -- STREAM_PROJECT  |PARTITIONED|
                              exchange
                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                join (function-call: algebricks:eq, Args:[%0->$$177, %0->$$178])
                                -- HYBRID_HASH_JOIN [$$177][$$178]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$177, $$232])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      select (function-call: algebricks:and, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$21, AInt32: {4}], AString: {%BRASS}], function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$21, AInt32: {5}], AInt64: {15}]])
                                      -- STREAM_SELECT  |PARTITIONED|
                                        assign [$$232] <- [function-call: asterix:field-access-by-index, Args:[%0->$$21, AInt32: {2}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$177, $$21] <- tpch_450:Part
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                  exchange
                                  -- HASH_PARTITION_EXCHANGE [$$178]  |PARTITIONED|
                                    project ([$$178, $$212, $$215, $$216, $$217, $$218, $$219, $$222])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$180, %0->$$179])
                                        -- HYBRID_HASH_JOIN [$$179][$$180]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$178, $$179, $$222])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$178, $$179, $$222] <- [%0->$$184, %0->$$185, %0->$$250]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  replicate
                                                  -- REPLICATE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$185]  |PARTITIONED|
                                                      project ([$$184, $$185, $$250])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$250] <- [function-call: asterix:field-access-by-index, Args:[%0->$$30, AInt32: {3}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$184, $$185, $$30] <- tpch_450:Partsupp
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$180]  |PARTITIONED|
                                            project ([$$212, $$180, $$215, $$216, $$217, $$218, $$219])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$193, %0->$$182])
                                                -- HYBRID_HASH_JOIN [$$193][$$182]  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$193]  |PARTITIONED|
                                                    project ([$$193, $$180, $$215, $$216, $$217, $$218, $$219])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      assign [$$219, $$218, $$217, $$216, $$215, $$193] <- [function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {4}], function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {3}]]
                                                      -- ASSIGN  |PARTITIONED|
                                                        project ([$$180, $$23])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$180, $$23] <- [%0->$$186, %0->$$31]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              replicate
                                                              -- REPLICATE  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  data-scan []<-[$$186, $$31] <- tpch_450:Supplier
                                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      empty-tuple-source
                                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$182]  |PARTITIONED|
                                                    project ([$$212, $$182])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$191, %0->$$181])
                                                        -- HYBRID_HASH_JOIN [$$181][$$191]  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            project ([$$181])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$181] <- [%0->$$187]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      project ([$$187])
                                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                                        select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {1}], AString: {EUROPE}])
                                                                        -- STREAM_SELECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            data-scan []<-[$$187, $$32] <- tpch_450:Region
                                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                empty-tuple-source
                                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$191]  |PARTITIONED|
                                                            project ([$$212, $$182, $$191])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$212, $$191] <- [function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {1}], function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {2}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                project ([$$182, $$25])
                                                                -- STREAM_PROJECT  |PARTITIONED|
                                                                  assign [$$182, $$25] <- [%0->$$188, %0->$$33]
                                                                  -- ASSIGN  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      replicate
                                                                      -- REPLICATE  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          data-scan []<-[$$188, $$33] <- tpch_450:Nation
                                                                          -- DATASOURCE_SCAN  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              empty-tuple-source
                                                                              -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                          exchange
                          -- HASH_PARTITION_EXCHANGE [$$37]  |PARTITIONED|
                            group by ([$$37 := %0->$$268]) decor ([]) {
                                      aggregate [$$190] <- [function-call: asterix:agg-min, Args:[%0->$$267]]
                                      -- AGGREGATE  |LOCAL|
                                        nested tuple source
                                        -- NESTED_TUPLE_SOURCE  |LOCAL|
                                   }
                            -- SORT_GROUP_BY[$$268]  |PARTITIONED|
                              exchange
                              -- HASH_PARTITION_EXCHANGE [$$268]  |PARTITIONED|
                                group by ([$$268 := %0->$$184]) decor ([]) {
                                          aggregate [$$267] <- [function-call: asterix:agg-local-min, Args:[%0->$$250]]
                                          -- AGGREGATE  |LOCAL|
                                            nested tuple source
                                            -- NESTED_TUPLE_SOURCE  |LOCAL|
                                       }
                                -- SORT_GROUP_BY[$$184]  |PARTITIONED|
                                  exchange
                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                    project ([$$184, $$250])
                                    -- STREAM_PROJECT  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        join (function-call: algebricks:eq, Args:[%0->$$183, %0->$$184])
                                        -- HYBRID_HASH_JOIN [$$183][$$184]  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$183])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              select (function-call: algebricks:and, Args:[function-call: asterix:like, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {4}], AString: {%BRASS}], function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$29, AInt32: {5}], AInt64: {15}]])
                                              -- STREAM_SELECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$183, $$29] <- tpch_450:Part
                                                  -- DATASOURCE_SCAN  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      empty-tuple-source
                                                      -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                          exchange
                                          -- HASH_PARTITION_EXCHANGE [$$184]  |PARTITIONED|
                                            project ([$$184, $$250])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                join (function-call: algebricks:eq, Args:[%0->$$186, %0->$$185])
                                                -- HYBRID_HASH_JOIN [$$185][$$186]  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    replicate
                                                    -- REPLICATE  |PARTITIONED|
                                                      exchange
                                                      -- HASH_PARTITION_EXCHANGE [$$185]  |PARTITIONED|
                                                        project ([$$184, $$185, $$250])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$250] <- [function-call: asterix:field-access-by-index, Args:[%0->$$30, AInt32: {3}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            exchange
                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                              data-scan []<-[$$184, $$185, $$30] <- tpch_450:Partsupp
                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  empty-tuple-source
                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                  exchange
                                                  -- HASH_PARTITION_EXCHANGE [$$186]  |PARTITIONED|
                                                    project ([$$186])
                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        join (function-call: algebricks:eq, Args:[%0->$$203, %0->$$188])
                                                        -- HYBRID_HASH_JOIN [$$203][$$188]  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$203]  |PARTITIONED|
                                                            project ([$$186, $$203])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              assign [$$203] <- [function-call: asterix:field-access-by-index, Args:[%0->$$31, AInt32: {3}]]
                                                              -- ASSIGN  |PARTITIONED|
                                                                exchange
                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                  replicate
                                                                  -- REPLICATE  |PARTITIONED|
                                                                    exchange
                                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                      data-scan []<-[$$186, $$31] <- tpch_450:Supplier
                                                                      -- DATASOURCE_SCAN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          empty-tuple-source
                                                                          -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                          exchange
                                                          -- HASH_PARTITION_EXCHANGE [$$188]  |PARTITIONED|
                                                            project ([$$188])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                join (function-call: algebricks:eq, Args:[%0->$$201, %0->$$187])
                                                                -- HYBRID_HASH_JOIN [$$187][$$201]  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    replicate
                                                                    -- REPLICATE  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$187])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          select (function-call: algebricks:eq, Args:[function-call: asterix:field-access-by-index, Args:[%0->$$32, AInt32: {1}], AString: {EUROPE}])
                                                                          -- STREAM_SELECT  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$187, $$32] <- tpch_450:Region
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                                  exchange
                                                                  -- HASH_PARTITION_EXCHANGE [$$201]  |PARTITIONED|
                                                                    project ([$$201, $$188])
                                                                    -- STREAM_PROJECT  |PARTITIONED|
                                                                      assign [$$201] <- [function-call: asterix:field-access-by-index, Args:[%0->$$33, AInt32: {2}]]
                                                                      -- ASSIGN  |PARTITIONED|
                                                                        exchange
                                                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                          replicate
                                                                          -- REPLICATE  |PARTITIONED|
                                                                            exchange
                                                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                              data-scan []<-[$$188, $$33] <- tpch_450:Nation
                                                                              -- DATASOURCE_SCAN  |PARTITIONED|
                                                                                exchange
                                                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```