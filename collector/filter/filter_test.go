package filter

import (
	"fmt"
	"testing"
	"time"

	"github.com/getlantern/deepcopy"
	"github.com/mongodb/mongo-tools-common/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

func TestNamespaceFilter(t *testing.T) {
	// test NamespaceFilter

	var nr int
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter([]string{"gogo.test1", "gogo.test2"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "gogo.$cmd",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter(nil, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "zz.mm",
				Operation: "i",
			},
		}

		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter(nil, []string{"zz", "cc.x"})
		log1 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "zz.mm",
				Operation: "i",
			},
		}
		assert.Equal(t, true, filter.Filter(log1), "should be equal")

		log2 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "cc.$cmd",
				Operation: "i",
			},
		}
		assert.Equal(t, false, filter.Filter(log2), "should be equal")

		log3 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "cc.x",
				Operation: "i",
			},
		}
		assert.Equal(t, true, filter.Filter(log3), "should be equal")

		log4 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "cc.y",
				Operation: "i",
			},
		}
		assert.Equal(t, false, filter.Filter(log4), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter(nil, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
			},
		}

		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	// applyOps
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter([]string{"zz"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "a", Value: 1},
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.x"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "xyz", Value: "ff"},
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.(bson.A)), "should be equal")

		log1 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zl.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "a", Value: 1},
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zl.x"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "xyz", Value: "ff"},
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, true, filter.Filter(log1), "should be equal")
	}

	// applyOps with black list and rewrite 'o.applyOps' field
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter([]string{"zz.mmm"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "a", Value: 1},
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.x"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "xyz", Value: "ff"},
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 1, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter(nil, []string{"ff"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "a", Value: 1},
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "ff.x"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "xyz", Value: "ff"},
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 1, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter([]string{"zz.mmm"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []any{
							bson.D{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "a", Value: 1},
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							bson.D{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.x"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "xyz", Value: "ff"},
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 1, len(log.Object[0].Value.(bson.A)), "should be equal")
		assert.Equal(t, "zz.mmm", oplog.GetKey(log.Object[0].Value.(bson.A)[0].(bson.D), "ns"), "should be equal")
	}

	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++

		filter := NewNamespaceFilter([]string{"zz.mmm"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "applyOps",
						Value: []any{"illegal"},
					},
				},
			},
		}
		assert.NotPanics(t, func() {
			assert.Equal(t, false, filter.Filter(log), "should be equal")
		}, "should be equal")
		assert.Equal(t, []any{"illegal"}, log.Object[0].Value, "should be equal")
	}

	// applyOps with inner delete ops for 'config.system.sessions'
	// NamespaceFilter will not handle it, it's handled by AutologousFilter
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++
		filter := NewNamespaceFilter(nil, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.sessions"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.sessions"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "yyy"},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.(bson.A)), "should be equal")
	}
	// applyOps with {multiOpType:1}
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"zz"}, nil)
		txnN := []int64{0, 1}
		term := []int64{1}
		multiOpType := []int{0, 1}
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "c",
				Namespace: "admin.$cmd",
				TxnNumber: &txnN[0],
				Object: bson.D{
					bson.E{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "ns", Value: "zz.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.M{
									"_id": int64(4),
									"x":   json.NumberLong(-20),
									"y":   json.NumberLong(5)}},
							},
							{
								bson.E{Key: "ns", Value: "zz.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: int64(5)},
									bson.E{Key: "x", Value: json.NumberLong(-30)},
									bson.E{Key: "y", Value: json.NumberLong(11)},
								}},
							},
						},
					},
				},
				Timestamp:   utils.TimeToTimestamp(time.Now().Unix()),
				Term:        &term[0],
				Version:     2,
				PrevOpTime:  utils.MarshalData(bson.D{{"ts", utils.Int64ToTimestamp(0)}}),
				MultiOpType: &multiOpType[1], // 1 for vectored insert oplog format
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.(bson.A)), "should be equal")
		log1 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "c",
				Namespace: "admin.$cmd",
				TxnNumber: &txnN[0],
				Object: bson.D{
					bson.E{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "ns", Value: "zl.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.M{
									"_id": int64(4),
									"x":   json.NumberLong(-20),
									"y":   json.NumberLong(5)}},
							},
							{
								bson.E{Key: "ns", Value: "zl.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: int64(5)},
									bson.E{Key: "x", Value: json.NumberLong(-30)},
									bson.E{Key: "y", Value: json.NumberLong(11)},
								}},
							},
						},
					},
				},
				Timestamp:   utils.TimeToTimestamp(time.Now().Unix()),
				Term:        &term[0],
				Version:     2,
				PrevOpTime:  utils.MarshalData(bson.D{{"ts", utils.Int64ToTimestamp(0)}}),
				MultiOpType: &multiOpType[1], // 1 for vectored insert oplog format
			},
		}
		assert.Equal(t, true, filter.Filter(log1), "should be equal")

		log2 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "c",
				Namespace: "admin.$cmd",
				TxnNumber: &txnN[0],
				Object: bson.D{
					bson.E{
						Key: "applyOps",
						Value: []any{
							bson.D{
								bson.E{Key: "ns", Value: "zl.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.M{
									"_id": int64(4),
									"x":   json.NumberLong(-20),
									"y":   json.NumberLong(5)}},
							},
							bson.D{
								bson.E{Key: "ns", Value: "zl.y"},
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: int64(5)},
									bson.E{Key: "x", Value: json.NumberLong(-30)},
									bson.E{Key: "y", Value: json.NumberLong(11)},
								}},
							},
						},
					},
				},
				Timestamp:   utils.TimeToTimestamp(time.Now().Unix()),
				Term:        &term[0],
				Version:     2,
				PrevOpTime:  utils.MarshalData(bson.D{{"ts", utils.Int64ToTimestamp(0)}}),
				MultiOpType: &multiOpType[1], // 1 for vectored insert oplog format
			},
		}
		assert.Equal(t, true, filter.Filter(log2), "should be equal")
	}

	// applyOps with inner delete ops for 'config.system.preimages'
	// NamespaceFilter will not handle it, it's handled by AutologousFilter
	{
		fmt.Printf("TestNamespaceFilter case %d.\n", nr)
		nr++
		filter := NewNamespaceFilter(nil, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []bson.D{
							{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.preimages"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: bson.D{
										bson.E{Key: "nsUUID", Value: primitive.Binary{
											Subtype: 4,
											Data:    []byte{0, 1, 3, 4, 5, 6, 7},
										}},
										bson.E{Key: "ts", Value: primitive.Timestamp{T: 1758155667, I: 24}},
										bson.E{Key: "applyOpsIndex", Value: 0},
									}},
								}},
							},
							{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.preimages"},
								bson.E{Key: "ui", Value: primitive.Binary{
									Subtype: 4,
									Data:    []byte{0, 1, 3, 4, 5, 6, 7},
								}},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: bson.D{
										bson.E{Key: "nsUUID", Value: primitive.Binary{
											Subtype: 4,
											Data:    []byte{0, 1, 3, 4, 5, 6, 7},
										}},
										bson.E{Key: "ts", Value: primitive.Timestamp{T: 175855668, I: 2}},
										bson.E{Key: "applyOpsIndex", Value: 0},
									}},
								}},
							},
						},
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	// ---- Time-series collection tests ----
	// Case1: whitelist test.weather, DML on test.system.buckets.weather should NOT be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] whitelist DML system.buckets pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.weather"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.buckets.weather",
				Operation: "i",
			},
		}
		assert.Equal(t, false, filter.Filter(log),
			"whitelist test.weather should pass system.buckets.weather DML")
	}
	// Case2: whitelist test.weather, DML on test.system.views should NOT be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] whitelist DML system.views pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.weather"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.views",
				Operation: "i",
			},
		}
		assert.Equal(t, false, filter.Filter(log),
			"whitelist test.weather should pass system.views DML")
	}
	// Case3: whitelist test.weather, DDL create on system.buckets.weather should NOT be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] whitelist DDL create system.buckets pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.weather"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.$cmd",
				Operation: "c",
				Object: bson.D{
					{Key: "create", Value: "system.buckets.weather"},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log),
			"whitelist test.weather should pass DDL create system.buckets.weather")
	}
	// Case4: whitelist test.weather, DDL commitIndexBuild on system.buckets.weather should NOT be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] whitelist DDL commitIndexBuild system.buckets pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.weather"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.$cmd",
				Operation: "c",
				Object: bson.D{
					{Key: "commitIndexBuild", Value: "system.buckets.weather"},
					{Key: "indexes", Value: bson.A{}},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log),
			"whitelist test.weather should pass DDL commitIndexBuild system.buckets.weather")
	}
	// Case5: blacklist test.weather, DML on test.system.buckets.weather SHOULD be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] blacklist DML system.buckets filtered\n", nr)
		nr++
		filter := NewNamespaceFilter(nil, []string{"test.weather"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.buckets.weather",
				Operation: "u",
			},
		}
		assert.Equal(t, true, filter.Filter(log),
			"blacklist test.weather should filter system.buckets.weather DML")
	}
	// Case6: whitelist test.other, DML on test.system.buckets.weather SHOULD be filtered
	{
		fmt.Printf("TestNamespaceFilter case %d. [timeseries] whitelist mismatch DML system.buckets filtered\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.other"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.buckets.weather",
				Operation: "i",
			},
		}
		assert.Equal(t, true, filter.Filter(log),
			"whitelist test.other should filter system.buckets.weather DML")
	}

	// ---- Literal namespace entries with regex metacharacters (#1076) ----
	// MongoDB accepts these collection names; the filter must treat them literally.
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] whitelist metachar DML pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "test.logs[2026]", Operation: "i"},
		}
		assert.Equal(t, false, filter.Filter(log), "literal bracket name must pass its own DML")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] bracket entry is not a character class\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "test.logs2", Operation: "i"},
		}
		assert.Equal(t, true, filter.Filter(log), "bracket entry must not behave as a character class")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] blacklist metachar DML filtered\n", nr)
		nr++
		filter := NewNamespaceFilter(nil, []string{"test.logs[2026]"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "test.logs[2026]", Operation: "u"},
		}
		assert.Equal(t, true, filter.Filter(log), "literal bracket name must be blocked")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] whitelist metachar DDL create pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.$cmd",
				Operation: "c",
				Object:    bson.D{{Key: "create", Value: "logs[2026]"}},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "DDL create on a literal bracket name must pass")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] blacklist metachar DDL create filtered\n", nr)
		nr++
		filter := NewNamespaceFilter(nil, []string{"test.logs[2026]"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.$cmd",
				Operation: "c",
				Object:    bson.D{{Key: "create", Value: "logs[2026]"}},
			},
		}
		assert.Equal(t, true, filter.Filter(log), "DDL create on a blacklisted bracket name must be filtered")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] renameCollection metachar source pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.$cmd",
				Operation: "c",
				Object: bson.D{
					{Key: "renameCollection", Value: "test.logs[2026]"},
					{Key: "to", Value: "test.logs2"},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "renameCollection is filtered on its source namespace")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] legacy index ns resolves to metachar name\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.indexes",
				Operation: "i",
				Object: bson.D{
					{Key: "ns", Value: "test.logs[2026]"},
					{Key: "key", Value: bson.D{{Key: "a", Value: 1}}},
					{Key: "name", Value: "a_1"},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "legacy index oplog must filter on the real namespace")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] applyOps keeps metachar inner op\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{Key: "applyOps", Value: []bson.D{
						{
							bson.E{Key: "op", Value: "i"},
							bson.E{Key: "ns", Value: "test.logs[2026]"},
							bson.E{Key: "o", Value: bson.D{bson.E{Key: "_id", Value: "a"}}},
						},
						{
							bson.E{Key: "op", Value: "i"},
							bson.E{Key: "ns", Value: "test.outsider"},
							bson.E{Key: "o", Value: bson.D{bson.E{Key: "_id", Value: "b"}}},
						},
					}},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "the whitelisted inner op keeps the transaction")
		require.NotEmpty(t, log.Object, "applyOps field must survive")
		remaining, ok := log.Object[0].Value.(bson.A)
		require.True(t, ok, "applyOps must remain an array")
		require.Len(t, remaining, 1, "only the whitelisted inner op survives")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] pipe entry must not widen at oplog level\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"app.a|b"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "app.aSECRET", Operation: "i"},
		}
		assert.Equal(t, true, filter.Filter(log), "a pipe in the entry must not widen the whitelist")
		log2 := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "b.c", Operation: "i"},
		}
		assert.Equal(t, true, filter.Filter(log2), "a pipe in the entry must not cross databases")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] malformed entry keeps the rest of the list\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"app.orders", "app.logs[2026"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "app.orders", Operation: "i"},
		}
		assert.Equal(t, false, filter.Filter(log), "an unclosed bracket must not disable the whole whitelist")
		blackFilter := NewNamespaceFilter(nil, []string{"secret.a", "secret.logs[2026"})
		blackLog := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "secret.a", Operation: "i"},
		}
		assert.Equal(t, true, blackFilter.Filter(blackLog), "an unclosed bracket must not disable the whole blacklist")
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] multi entry prefix boundary at oplog level\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"gogo.test1", "gogo.test2"}, nil)
		for _, ns := range []string{"gogo.test1X", "gogo.test2X"} {
			log := &oplog.PartialLog{
				ParsedLog: oplog.ParsedLog{Namespace: ns, Operation: "i"},
			}
			assert.Equal(t, true, filter.Filter(log), "multi entry prefix boundary must hold for "+ns)
		}
		for _, ns := range []string{"gogo.test1", "gogo.test2.archive"} {
			log := &oplog.PartialLog{
				ParsedLog: oplog.ParsedLog{Namespace: ns, Operation: "i"},
			}
			assert.Equal(t, false, filter.Filter(log), "multi entry match must hold for "+ns)
		}
	}
	{
		fmt.Printf("TestNamespaceFilter case %d. [literal] metachar timeseries bucket pass\n", nr)
		nr++
		filter := NewNamespaceFilter([]string{"test.logs[2026]"}, nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{Namespace: "test.system.buckets.logs[2026]", Operation: "i"},
		}
		assert.Equal(t, false, filter.Filter(log), "bucket must resolve to the literal logical name")
	}
}

func TestGidFilter(t *testing.T) {
	// test GidFilter

	var nr int
	{
		fmt.Printf("TestGidFilter case %d.\n", nr)
		nr++

		filter := NewGidFilter([]string{})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Gid: "1",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	{
		fmt.Printf("TestGidFilter case %d.\n", nr)
		nr++

		filter := NewGidFilter([]string{"5", "6", "7"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Gid: "1",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Gid: "5",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Gid: "8",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")
	}
}

func TestOpTypeFilter(t *testing.T) {
	// test OpTypeFilter

	var nr int
	newApplyOpsLog := func(ops []bson.D) *oplog.PartialLog {
		return &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "applyOps",
						Value: ops,
					},
				},
			},
		}
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter(nil)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "d",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"d", "i"})

		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "d",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "i",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Operation: "u",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"d"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "xxx"},
				}},
			},
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "yyy"},
				}},
			},
		})

		assert.Equal(t, true, filter.Filter(log), "should be equal")
		assert.Equal(t, 0, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"i"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: []any{
							bson.D{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "generic-slice-doc"},
								}},
							},
						},
					},
				},
			},
		}

		assert.Equal(t, true, filter.Filter(log), "should be equal")
		assert.Equal(t, 0, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"d"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "xxx"},
				}},
			},
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "zzz"},
				}},
			},
		})

		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 1, len(log.Object[0].Value.(bson.A)), "should be equal")
		assert.Equal(t, "i", oplog.GetKey(log.Object[0].Value.(bson.A)[0].(bson.D), "op"), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"i"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "xxx"},
				}},
			},
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "zzz"},
				}},
			},
		})

		assert.Equal(t, true, filter.Filter(log), "should be equal")
		assert.Equal(t, 0, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"i"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: primitive.A{
							bson.D{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "primitive-array-doc"},
								}},
							},
						},
					},
				},
			},
		}

		assert.Equal(t, true, filter.Filter(log), "should be equal")
		assert.Equal(t, 0, len(log.Object[0].Value.(bson.A)), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"c", "d"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "xxx"},
				}},
			},
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "zzz"},
				}},
			},
		})

		assert.Equal(t, true, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.([]bson.D)), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"u"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "insert-doc"},
				}},
			},
			{
				bson.E{Key: "op", Value: "u"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o2", Value: bson.D{
					bson.E{Key: "_id", Value: "update-doc"},
				}},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}},
				}},
			},
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "delete-doc"},
				}},
			},
		})

		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 2, len(log.Object[0].Value.(bson.A)), "should be equal")
		assert.Equal(t, "i", oplog.GetKey(log.Object[0].Value.(bson.A)[0].(bson.D), "op"), "should be equal")
		assert.Equal(t, "d", oplog.GetKey(log.Object[0].Value.(bson.A)[1].(bson.D), "op"), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"i", "u"})
		log := newApplyOpsLog([]bson.D{
			{
				bson.E{Key: "op", Value: "i"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "insert-doc"},
				}},
			},
			{
				bson.E{Key: "op", Value: "u"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o2", Value: bson.D{
					bson.E{Key: "_id", Value: "update-doc"},
				}},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}},
				}},
			},
			{
				bson.E{Key: "op", Value: "d"},
				bson.E{Key: "ns", Value: "zz.mmm"},
				bson.E{Key: "o", Value: bson.D{
					bson.E{Key: "_id", Value: "delete-doc"},
				}},
			},
		})

		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, 1, len(log.Object[0].Value.(bson.A)), "should be equal")
		assert.Equal(t, "d", oplog.GetKey(log.Object[0].Value.(bson.A)[0].(bson.D), "op"), "should be equal")
	}

	{
		fmt.Printf("TestOpTypeFilter case %d.\n", nr)
		nr++

		filter := NewOpTypeFilter([]string{"i"})
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "applyOps",
						Value: []any{"illegal"},
					},
				},
			},
		}

		assert.Equal(t, false, filter.Filter(log), "should be equal")
		assert.Equal(t, []any{"illegal"}, log.Object[0].Value, "should be equal")
	}
}

func TestAutologousFilter(t *testing.T) {
	// test AutologousFilter

	var nr int
	{
		fmt.Printf("TestAutologousFilter case %d.\n", nr)
		nr++

		filter := new(AutologousFilter)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.b",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "mongoshake.x",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "mongoshake_conflict.x",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "local.x.z.y",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.system.views",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.system.view",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.x",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.system.sessions",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.cache.databases",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.transactions",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.system.profile",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.system.preimages",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.migrationCoordinators",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.rangeDeletions",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.shards",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.preimages",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "config.someNewCollection",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")
	}

	rec := make(map[string]bool)
	_ = deepcopy.Copy(&rec, &NsShouldBeIgnore)

	{
		fmt.Printf("TestAutologousFilter case %d.\n", nr)
		nr++

		InitNs([]string{"admin", "system.views"})

		filter := new(AutologousFilter)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.b",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "mongoshake.x",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "local.x.z.y",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.system.views",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "a.system.view",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.x",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	fmt.Println(rec, NsShouldBeIgnore)

	// test cmd
	{
		fmt.Printf("TestAutologousFilter case %d.\n", nr)
		nr++

		InitNs([]string{})
		filter := new(AutologousFilter)

		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "zz.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "drop",
						Value: "xxx",
					},
				},
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "zz.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "startIndexBuild",
						Value: "xxx",
					},
				},
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "zz.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key:   "abortIndexBuild",
						Value: "xxx",
					},
				},
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")
	}

	// test transaction
	{
		fmt.Printf("TestAutologousFilter case %d.\n", nr)
		nr++

		_ = deepcopy.Copy(&NsShouldBeIgnore, &rec)

		InitNs([]string{})
		filter := new(AutologousFilter)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.xx",
				Operation: "c",
			},
		}
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "adminx",
				Operation: "d",
			},
		}
		assert.Equal(t, false, filter.Filter(log), "should be equal")

		// txn with config.system.sessions
		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: bson.A{
							bson.D{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.sessions"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: primitive.Binary{
										Subtype: 4,
										Data:    []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10},
									}},
								}},
							},
							bson.D{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.sessions"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
						},
					},
				},
			},
		}
		ns, err := oplog.ExtractInnerNs(&log.ParsedLog)
		assert.NoError(t, err, "should be equal")
		assert.Equal(t, "config.system.sessions", ns, "should be equal")
		assert.Equal(t, true, filter.Filter(log), "should be equal")

		log = &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "admin.$cmd",
				Operation: "c",
				Object: bson.D{
					{
						Key: "applyOps",
						Value: bson.A{
							bson.D{
								bson.E{Key: "op", Value: "i"},
								bson.E{Key: "ns", Value: "zz.mmm"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
							bson.D{
								bson.E{Key: "op", Value: "d"},
								bson.E{Key: "ns", Value: "config.system.sessions"},
								bson.E{Key: "o", Value: bson.D{
									bson.E{Key: "_id", Value: "xxx"},
								}},
							},
						},
					},
				},
			},
		}
		ns, err = oplog.ExtractInnerNs(&log.ParsedLog)
		assert.NoError(t, err, "should be equal")
		assert.Equal(t, "zz.mmm", ns, "should be equal")
		assert.Equal(t, false, filter.Filter(log), "should be equal")
	}

	// Time-series: system.buckets.xxx should NOT be filtered by AutologousFilter
	{
		fmt.Printf("TestAutologousFilter case %d. [timeseries] system.buckets not filtered\n", nr)
		nr++
		deepcopy.Copy(&NsShouldBeIgnore, &rec)
		InitNs([]string{})
		filter := new(AutologousFilter)
		log := &oplog.PartialLog{
			ParsedLog: oplog.ParsedLog{
				Namespace: "test.system.buckets.weather",
				Operation: "i",
			},
		}
		assert.Equal(t, false, filter.Filter(log),
			"system.buckets.weather should not be filtered by AutologousFilter")
	}
}

// only for print
func TestComputeHash(t *testing.T) {
	// test ComputeHash

	var nr int
	{
		fmt.Printf("TestComputeHash case %d.\n", nr)
		nr++

		v1 := ComputeHash(106402199)
		v2 := ComputeHash(106296614)
		fmt.Println(v1, v2)
	}
}
