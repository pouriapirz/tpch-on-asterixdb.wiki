## AQL
```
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
                                                                unnest-map [$$101, $$102, $$2] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$145, %0->$$146, AInt32: {2}, %0->$$145, %0->$$146, TRUE, TRUE, TRUE]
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
                                                                            unnest-map [$$144, $$145, $$146] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$142, AInt32: {1}, %0->$$143, TRUE, TRUE, FALSE]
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
                                                            data-scan []<-[$$103, $$3] <- tpch_450:Orders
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
                                                    data-scan []<-[$$104, $$5] <- tpch_450:Customer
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
                                            data-scan []<-[$$105, $$7] <- tpch_450:Supplier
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
                                                  data-scan []<-[$$107, $$18] <- tpch_450:Nation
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
                                            data-scan []<-[$$107, $$18] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```
## SQLPP
```
distribute result [%0->$$130]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$130])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$130] <- [function-call: asterix:closed-object-constructor, Args:[AString: {supp_nation}, %0->$$33, AString: {cust_nation}, %0->$$34, AString: {l_year}, %0->$$35, AString: {revenue}, %0->$$154]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$33(ASC), $$34(ASC), $$35(ASC) ]  |PARTITIONED|
          group by ([$$33 := %0->$$179; $$34 := %0->$$180; $$35 := %0->$$181]) decor ([]) {
                    aggregate [$$154] <- [function-call: asterix:agg-sql-sum, Args:[%0->$$178]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$179, $$180, $$181]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$179, $$180, $$181]  |PARTITIONED|
              group by ([$$179 := %0->$$134; $$180 := %0->$$135; $$181 := %0->$$177]) decor ([]) {
                        aggregate [$$178] <- [function-call: asterix:agg-local-sql-sum, Args:[%0->$$128]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$134, $$135, $$177]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$128, $$177, $$134, $$135])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$128, $$177] <- [function-call: asterix:numeric-multiply, Args:[%0->$$157, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$158]], function-call: asterix:get-year, Args:[%0->$$136]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$134, $$135, $$136, $$157, $$158])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$137, %0->$$170], function-call: algebricks:eq, Args:[%0->$$138, %0->$$165]])
                          -- HYBRID_HASH_JOIN [$$137, $$138][$$170, $$165]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$137, $$138]  |PARTITIONED|
                              join (function-call: algebricks:or, Args:[function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$134, AString: {FRANCE}], function-call: algebricks:eq, Args:[%0->$$135, AString: {GERMANY}]], function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$134, AString: {GERMANY}], function-call: algebricks:eq, Args:[%0->$$135, AString: {FRANCE}]]])
                              -- NESTED_LOOP  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  project ([$$134, $$137])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$134, $$137] <- [%0->$$135, %0->$$138]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$135, $$138])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$135] <- [function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$138, $$23] <- tpch_450:Nation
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
                                      project ([$$135, $$138])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$135] <- [function-call: asterix:field-access-by-index, Args:[%0->$$23, AInt32: {1}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$138, $$23] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$170, $$165]  |PARTITIONED|
                              project ([$$165, $$136, $$170, $$157, $$158])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$139, %0->$$159])
                                  -- HYBRID_HASH_JOIN [$$139][$$159]  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$170, $$139])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$170] <- [function-call: asterix:field-access-by-index, Args:[%0->$$25, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$139, $$25] <- tpch_450:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$159]  |PARTITIONED|
                                      project ([$$165, $$136, $$157, $$158, $$159])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$140, %0->$$160])
                                          -- HYBRID_HASH_JOIN [$$140][$$160]  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$165, $$140])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$165] <- [function-call: asterix:field-access-by-index, Args:[%0->$$26, AInt32: {3}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$140, $$26] <- tpch_450:Customer
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$160]  |PARTITIONED|
                                              project ([$$160, $$136, $$157, $$158, $$159])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$141, %0->$$142])
                                                  -- HYBRID_HASH_JOIN [$$141][$$142]  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      project ([$$160, $$141])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$160] <- [function-call: asterix:field-access-by-index, Args:[%0->$$27, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$141, $$27] <- tpch_450:Orders
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$142]  |PARTITIONED|
                                                      select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$136, AString: {1995-01-01}], function-call: algebricks:le, Args:[%0->$$136, AString: {1996-12-31}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        project ([$$136, $$157, $$142, $$158, $$159])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$159, $$158, $$157, $$136] <- [function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$28, AInt32: {10}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$28, $$142])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                unnest-map [$$142, $$143, $$28] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$185, %0->$$186, AInt32: {2}, %0->$$185, %0->$$186, TRUE, TRUE, TRUE]
                                                                -- BTREE_SEARCH  |PARTITIONED|
                                                                  exchange
                                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                    order (ASC, %0->$$185) (ASC, %0->$$186) 
                                                                    -- STABLE_SORT [$$185(ASC), $$186(ASC)]  |PARTITIONED|
                                                                      exchange
                                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                        project ([$$185, $$186])
                                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                                          exchange
                                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                            unnest-map [$$184, $$185, $$186] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$182, AInt32: {1}, %0->$$183, TRUE, TRUE, FALSE]
                                                                            -- BTREE_SEARCH  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                assign [$$182, $$183] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```

## AQL (with SWAP)
for $t in q7_volume_shipping_tmp()  
for $locs in (...)  
```
distribute result [%0->$$95]
-- DISTRIBUTE_RESULT  |PARTITIONED|
  exchange
  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
    project ([$$95])
    -- STREAM_PROJECT  |PARTITIONED|
      assign [$$95] <- [function-call: asterix:closed-object-constructor, Args:[AString: {supp_nation}, %0->$$11, AString: {cust_nation}, %0->$$12, AString: {l_year}, %0->$$13, AString: {revenue}, %0->$$112]]
      -- ASSIGN  |PARTITIONED|
        exchange
        -- SORT_MERGE_EXCHANGE [$$11(ASC), $$12(ASC), $$13(ASC) ]  |PARTITIONED|
          group by ([$$11 := %0->$$139; $$12 := %0->$$140; $$13 := %0->$$141]) decor ([]) {
                    aggregate [$$112] <- [function-call: asterix:agg-sum, Args:[%0->$$138]]
                    -- AGGREGATE  |LOCAL|
                      nested tuple source
                      -- NESTED_TUPLE_SOURCE  |LOCAL|
                 }
          -- SORT_GROUP_BY[$$139, $$140, $$141]  |PARTITIONED|
            exchange
            -- HASH_PARTITION_EXCHANGE [$$139, $$140, $$141]  |PARTITIONED|
              group by ([$$139 := %0->$$98; $$140 := %0->$$99; $$141 := %0->$$10]) decor ([]) {
                        aggregate [$$138] <- [function-call: asterix:agg-local-sum, Args:[function-call: asterix:numeric-multiply, Args:[%0->$$121, function-call: asterix:numeric-subtract, Args:[AInt64: {1}, %0->$$122]]]]
                        -- AGGREGATE  |LOCAL|
                          nested tuple source
                          -- NESTED_TUPLE_SOURCE  |LOCAL|
                     }
              -- SORT_GROUP_BY[$$98, $$99, $$10]  |PARTITIONED|
                exchange
                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                  project ([$$98, $$99, $$121, $$122, $$10])
                  -- STREAM_PROJECT  |PARTITIONED|
                    assign [$$10] <- [function-call: asterix:get-year, Args:[%0->$$107]]
                    -- ASSIGN  |PARTITIONED|
                      project ([$$98, $$99, $$121, $$122, $$107])
                      -- STREAM_PROJECT  |PARTITIONED|
                        exchange
                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                          join (function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$129, %0->$$101], function-call: algebricks:eq, Args:[%0->$$134, %0->$$100]])
                          -- HYBRID_HASH_JOIN [$$101, $$100][$$129, $$134]  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$101, $$100]  |PARTITIONED|
                              join (function-call: algebricks:or, Args:[function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$98, AString: {FRANCE}], function-call: algebricks:eq, Args:[%0->$$99, AString: {GERMANY}]], function-call: algebricks:and, Args:[function-call: algebricks:eq, Args:[%0->$$98, AString: {GERMANY}], function-call: algebricks:eq, Args:[%0->$$99, AString: {FRANCE}]]])
                              -- NESTED_LOOP  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  project ([$$98, $$100])
                                  -- STREAM_PROJECT  |PARTITIONED|
                                    assign [$$98, $$100] <- [%0->$$99, %0->$$101]
                                    -- ASSIGN  |PARTITIONED|
                                      exchange
                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                        replicate
                                        -- REPLICATE  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            project ([$$99, $$101])
                                            -- STREAM_PROJECT  |PARTITIONED|
                                              assign [$$99] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                              -- ASSIGN  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  data-scan []<-[$$101, $$18] <- tpch_450:Nation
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
                                      project ([$$99, $$101])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$99] <- [function-call: asterix:field-access-by-index, Args:[%0->$$18, AInt32: {1}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$101, $$18] <- tpch_450:Nation
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                            exchange
                            -- HASH_PARTITION_EXCHANGE [$$129, $$134]  |PARTITIONED|
                              project ([$$129, $$134, $$121, $$122, $$107])
                              -- STREAM_PROJECT  |PARTITIONED|
                                exchange
                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                  join (function-call: algebricks:eq, Args:[%0->$$106, %0->$$123])
                                  -- HYBRID_HASH_JOIN [$$123][$$106]  |PARTITIONED|
                                    exchange
                                    -- HASH_PARTITION_EXCHANGE [$$123]  |PARTITIONED|
                                      project ([$$129, $$121, $$122, $$107, $$123])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        exchange
                                        -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                          join (function-call: algebricks:eq, Args:[%0->$$105, %0->$$124])
                                          -- HYBRID_HASH_JOIN [$$124][$$105]  |PARTITIONED|
                                            exchange
                                            -- HASH_PARTITION_EXCHANGE [$$124]  |PARTITIONED|
                                              project ([$$121, $$122, $$107, $$123, $$124])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                exchange
                                                -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                  join (function-call: algebricks:eq, Args:[%0->$$104, %0->$$102])
                                                  -- HYBRID_HASH_JOIN [$$102][$$104]  |PARTITIONED|
                                                    exchange
                                                    -- HASH_PARTITION_EXCHANGE [$$102]  |PARTITIONED|
                                                      select (function-call: algebricks:and, Args:[function-call: algebricks:ge, Args:[%0->$$107, AString: {1995-01-01}], function-call: algebricks:le, Args:[%0->$$107, AString: {1996-12-31}]])
                                                      -- STREAM_SELECT  |PARTITIONED|
                                                        project ([$$102, $$121, $$122, $$123, $$107])
                                                        -- STREAM_PROJECT  |PARTITIONED|
                                                          assign [$$123, $$122, $$121, $$107] <- [function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {2}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {6}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {5}], function-call: asterix:field-access-by-index, Args:[%0->$$3, AInt32: {10}]]
                                                          -- ASSIGN  |PARTITIONED|
                                                            project ([$$3, $$102])
                                                            -- STREAM_PROJECT  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                unnest-map [$$102, $$103, $$3] <- function-call: asterix:index-search, Args:[AString: {LineItem}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {2}, %0->$$145, %0->$$146, AInt32: {2}, %0->$$145, %0->$$146, TRUE, TRUE, TRUE]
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
                                                                            unnest-map [$$144, $$145, $$146] <- function-call: asterix:index-search, Args:[AString: {lineitem_shipdateIx}, AInt32: {0}, AString: {tpch_450}, AString: {LineItem}, ABoolean: {false}, ABoolean: {false}, AInt32: {1}, %0->$$142, AInt32: {1}, %0->$$143, TRUE, TRUE, FALSE]
                                                                            -- BTREE_SEARCH  |PARTITIONED|
                                                                              exchange
                                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                                assign [$$142, $$143] <- [AString: {1995-01-01}, AString: {1996-12-31}]
                                                                                -- ASSIGN  |PARTITIONED|
                                                                                  empty-tuple-source
                                                                                  -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                                    exchange
                                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                      project ([$$104, $$124])
                                                      -- STREAM_PROJECT  |PARTITIONED|
                                                        assign [$$124] <- [function-call: asterix:field-access-by-index, Args:[%0->$$4, AInt32: {1}]]
                                                        -- ASSIGN  |PARTITIONED|
                                                          exchange
                                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                            data-scan []<-[$$104, $$4] <- tpch_450:Orders
                                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                                              exchange
                                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                                empty-tuple-source
                                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                            exchange
                                            -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                              project ([$$129, $$105])
                                              -- STREAM_PROJECT  |PARTITIONED|
                                                assign [$$129] <- [function-call: asterix:field-access-by-index, Args:[%0->$$6, AInt32: {3}]]
                                                -- ASSIGN  |PARTITIONED|
                                                  exchange
                                                  -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                    data-scan []<-[$$105, $$6] <- tpch_450:Customer
                                                    -- DATASOURCE_SCAN  |PARTITIONED|
                                                      exchange
                                                      -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                        empty-tuple-source
                                                        -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
                                    exchange
                                    -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                      project ([$$134, $$106])
                                      -- STREAM_PROJECT  |PARTITIONED|
                                        assign [$$134] <- [function-call: asterix:field-access-by-index, Args:[%0->$$8, AInt32: {3}]]
                                        -- ASSIGN  |PARTITIONED|
                                          exchange
                                          -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                            data-scan []<-[$$106, $$8] <- tpch_450:Supplier
                                            -- DATASOURCE_SCAN  |PARTITIONED|
                                              exchange
                                              -- ONE_TO_ONE_EXCHANGE  |PARTITIONED|
                                                empty-tuple-source
                                                -- EMPTY_TUPLE_SOURCE  |PARTITIONED|
```