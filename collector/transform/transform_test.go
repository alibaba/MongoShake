package transform

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTransform(t *testing.T) {
	var nr int
	{
		fmt.Printf("TestTransform case %d.\n", nr)
		nr++
		transRule := []string{"fromDB1:toDB1", "fromDB2.fromCol2:toDB2.toCol2"}
		trans := NewNamespaceTransform(transRule)
		assert.Equal(t, "toDB1.fromCol1", trans.Transform("fromDB1.fromCol1"), "should be equal")
		assert.Equal(t, "toDB1", trans.Transform("fromDB1"), "should be equal")
		assert.Equal(t, "fromDB2", trans.Transform("fromDB2"), "should be equal")
		assert.Equal(t, "toDB2.toCol2", trans.Transform("fromDB2.fromCol2"), "should be equal")
	}
	{
		fmt.Printf("TestTransform case %d.\n", nr)
		nr++
		transRule := []string{"fromDB1.fromCol2:toDB2.toCol2", "fromDB1:toDB1"}
		trans := NewNamespaceTransform(transRule)
		assert.Equal(t, "toDB1.fromCol1", trans.Transform("fromDB1.fromCol1"), "should be equal")
		assert.Equal(t, "toDB2.toCol2", trans.Transform("fromDB1.fromCol2"), "should be equal")
	}
	{
		fmt.Printf("TestTransform case %d.\n", nr)
		nr++
		transRule := []string{"fromDB1:toDB1", "fromDB2.fromCol2:toDB2.toCol2"}
		trans := NewDBTransform(transRule)
		assert.Equal(t, []string{"toDB1"}, trans.Transform("fromDB1"), "should be equal")
		assert.Equal(t, []string{"toDB2"}, trans.Transform("fromDB2"), "should be equal")
		assert.Equal(t, []string{"fromDB3"}, trans.Transform("fromDB3"), "should be equal")
	}
	{
		fmt.Printf("TestTransform case %d.\n", nr)
		nr++
		transRule := []string{"fromDB1:toDB1", "fromDB1.fromCol1:toDB2.toCol2"}
		trans := NewDBTransform(transRule)
		assert.Equal(t, []string{"toDB1", "toDB2"}, trans.Transform("fromDB1"), "should be equal")
		assert.Equal(t, []string{"fromDB2"}, trans.Transform("fromDB2"), "should be equal")
	}
	{
		// the source namespace is literal: regexp metacharacters must not be interpreted
		trans := NewNamespaceTransform([]string{"db.logs[2026]:other.logs[2026]", "db.a|b:other.c"})
		assert.Equal(t, "other.logs[2026]", trans.Transform("db.logs[2026]"))
		assert.Equal(t, "other.logs[2026].sub", trans.Transform("db.logs[2026].sub"))
		assert.Equal(t, "db.logs2", trans.Transform("db.logs2"))
		assert.Equal(t, "other.c", trans.Transform("db.a|b"))
		assert.Equal(t, "db.coll1", trans.Transform("db.coll1"))
		assert.Equal(t, "db.ab", trans.Transform("db.ab"))
	}
	{
		// an unbalanced bracket is a legal literal name and must not panic while transforming
		trans := NewNamespaceTransform([]string{"db.logs[2026:other.x"})
		assert.NotPanics(t, func() {
			assert.Equal(t, "other.x", trans.Transform("db.logs[2026"))
			assert.Equal(t, "db.logs2", trans.Transform("db.logs2"))
		})
	}
	{
		// prefix boundary and cross-database isolation
		trans := NewNamespaceTransform([]string{"db.logs[2026]:other.logs[2026]"})
		assert.Equal(t, "db.logs[2026]X", trans.Transform("db.logs[2026]X"))
		assert.Equal(t, "db.logs[20260]", trans.Transform("db.logs[20260]"))

		pipe := NewNamespaceTransform([]string{"db.a|b:other.c"})
		assert.Equal(t, "b.c", pipe.Transform("b.c"))
		assert.Equal(t, "b", pipe.Transform("b"))
	}
	{
		// invalid UTF-8 survives QuoteMeta and still fails to compile; it must be
		// rejected while building the transform, not on the first oplog
		assert.Panics(t, func() {
			NewNamespaceTransform([]string{"db.bad\xffname:other.x"})
		})
	}
}
