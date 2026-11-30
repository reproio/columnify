package columnifier

import (
	"bytes"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/reproio/columnify/schema"
)

func TestAppendJSONRecord(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "boolean", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "int", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "long", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "double", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bytes", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "timestamp", Type: schema.TimestampMillis, Nullable: true},
		{Name: "record", Type: arrow.StructOf(arrow.Field{Name: "string", Type: arrow.BinaryTypes.String}), Nullable: true},
		{Name: "array", Type: arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int64), Nullable: false},
		{Name: "nested_array", Type: arrow.ListOfNonNullable(arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int64)), Nullable: false},
	}, nil)

	cases := []struct {
		input    string
		expected string
		err      error
	}{
		// values matching field types
		{
			input:    `{"boolean": true, "int": -1, "long": 9007199254740993, "double": 1.5, "string": "s", "bytes": "b", "timestamp": 1000, "record": {"string": "nested"}, "array": [1, 2]}`,
			expected: `[{"array":[1,2],"boolean":true,"bytes":"Yg==","double":1.5,"int":-1,"long":9007199254740993,"nested_array":[],"record":{"string":"nested"},"string":"s","timestamp":"1970-01-01T00:00:01"}]`,
		},
		// values converted to field types
		{
			input:    `{"boolean": "true", "int": "12", "long": 1.9, "double": "2.5", "string": 123, "bytes": 5, "timestamp": "1000", "array": []}`,
			expected: `[{"array":[],"boolean":true,"bytes":"NQ==","double":2.5,"int":12,"long":1,"nested_array":[],"record":null,"string":"123","timestamp":"1970-01-01T00:00:01"}]`,
		},
		// missing fields; non-nullable list is written as an empty list
		{
			input:    `{}`,
			expected: `[{"array":[],"boolean":null,"bytes":null,"double":null,"int":null,"long":null,"nested_array":[],"record":null,"string":null,"timestamp":null}]`,
		},
		// missing non-nullable field in a nested record
		{
			input: `{"record": {}}`,
			err:   ErrUnconvertibleValue,
		},
		// invalid number
		{
			input: `{"int": "abc"}`,
			err:   ErrUnconvertibleValue,
		},
		// overflow
		{
			input: `{"int": 3000000000}`,
			err:   ErrUnconvertibleValue,
		},
		// object for a primitive field
		{
			input: `{"string": {"a": 1}}`,
			err:   ErrUnconvertibleValue,
		},
		// non-object for a record field
		{
			input: `{"record": "x"}`,
			err:   ErrUnconvertibleValue,
		},
		// non-array for a list field
		{
			input: `{"array": 1}`,
			err:   ErrUnconvertibleValue,
		},
		// null in a list
		{
			input: `{"array": [null]}`,
			err:   ErrUnconvertibleValue,
		},
		// null in a nested list
		{
			input: `{"nested_array": [[1], null]}`,
			err:   ErrUnconvertibleValue,
		},
		// non-object record
		{
			input: `[1]`,
			err:   ErrUnconvertibleValue,
		},
	}

	for _, c := range cases {
		b := array.NewRecordBuilder(memory.DefaultAllocator, sc)

		err := appendJSONRecord(b, c.input)
		if !errors.Is(err, c.err) {
			t.Errorf("%s: expected %v, but actual %v", c.input, c.err, err)
		}

		if err == nil {
			rec := b.NewRecordBatch()
			actual, err := rec.MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(bytes.ReplaceAll(actual, []byte("\n"), nil), []byte(c.expected)) {
				t.Errorf("%s: expected %s, but actual %s", c.input, c.expected, actual)
			}
			rec.Release()
		}

		b.Release()
	}
}
