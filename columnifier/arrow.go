package columnifier

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

var (
	ErrUnconvertibleValue = errors.New("value is unable to convert")
)

// appendJSONRecord decodes a JSON object and appends it to the record builder as a row.
func appendJSONRecord(b *array.RecordBuilder, data string) error {
	d := json.NewDecoder(bytes.NewReader([]byte(data)))
	d.UseNumber()

	var v interface{}
	if err := d.Decode(&v); err != nil {
		return err
	}

	m, ok := v.(map[string]interface{})
	if !ok {
		return fmt.Errorf("record must be an object %v: %w", v, ErrUnconvertibleValue)
	}

	sc := b.Schema()
	for i := 0; i < sc.NumFields(); i++ {
		f := sc.Field(i)
		if err := appendValue(b.Field(i), f, m[f.Name]); err != nil {
			return err
		}
	}

	return nil
}

// appendValue appends a value decoded from JSON to the builder for the field.
// Primitive values are formatted by "%v" and scanned to the field type,
// so that numbers can be written to string fields and numeric strings to number fields.
func appendValue(b array.Builder, f arrow.Field, v interface{}) error {
	if v == nil {
		// Missing lists are written as empty lists unless the field is nullable
		if lb, ok := b.(*array.ListBuilder); ok && !f.Nullable {
			lb.Append(true)
			return nil
		}
		if !f.Nullable {
			return fmt.Errorf("required field %s is missing or null: %w", f.Name, ErrUnconvertibleValue)
		}
		b.AppendNull()
		return nil
	}

	switch bb := b.(type) {
	case *array.StructBuilder:
		m, ok := v.(map[string]interface{})
		if !ok {
			return fmt.Errorf("field %s must be an object %v: %w", f.Name, v, ErrUnconvertibleValue)
		}
		bb.Append(true)
		st := f.Type.(*arrow.StructType)
		for i := 0; i < st.NumFields(); i++ {
			child := st.Field(i)
			if err := appendValue(bb.FieldBuilder(i), child, m[child.Name]); err != nil {
				return err
			}
		}
		return nil

	case *array.ListBuilder:
		l, ok := v.([]interface{})
		if !ok {
			return fmt.Errorf("field %s must be an array %v: %w", f.Name, v, ErrUnconvertibleValue)
		}
		bb.Append(true)
		elem := f.Type.(*arrow.ListType).ElemField()
		elem.Name = f.Name
		for _, e := range l {
			if e == nil {
				return fmt.Errorf("field %s has a null element: %w", f.Name, ErrUnconvertibleValue)
			}
			if err := appendValue(bb.ValueBuilder(), elem, e); err != nil {
				return err
			}
		}
		return nil
	}

	switch v.(type) {
	case map[string]interface{}, []interface{}:
		return fmt.Errorf("field %s must be a primitive value %v: %w", f.Name, v, ErrUnconvertibleValue)
	}

	s := fmt.Sprintf("%v", v)

	switch bb := b.(type) {
	case *array.BooleanBuilder:
		var vv bool
		if err := scan(f, s, "%t", &vv); err != nil {
			return err
		}
		bb.Append(vv)

	case *array.Int32Builder:
		var vv int32
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(vv)

	case *array.Int64Builder:
		var vv int64
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(vv)

	case *array.Float32Builder:
		var vv float32
		if err := scan(f, s, "%f", &vv); err != nil {
			return err
		}
		bb.Append(vv)

	case *array.Float64Builder:
		var vv float64
		if err := scan(f, s, "%f", &vv); err != nil {
			return err
		}
		bb.Append(vv)

	case *array.StringBuilder:
		bb.Append(s)

	case *array.BinaryBuilder:
		bb.Append([]byte(s))

	case *array.Date32Builder:
		var vv int32
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(arrow.Date32(vv))

	case *array.Time32Builder:
		var vv int32
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(arrow.Time32(vv))

	case *array.Time64Builder:
		var vv int64
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(arrow.Time64(vv))

	case *array.TimestampBuilder:
		var vv int64
		if err := scan(f, s, "%d", &vv); err != nil {
			return err
		}
		bb.Append(arrow.Timestamp(vv))

	default:
		return fmt.Errorf("unsupported field %v: %w", f, ErrUnconvertibleValue)
	}

	return nil
}

func scan(f arrow.Field, s, format string, v interface{}) error {
	if _, err := fmt.Sscanf(s, format, v); err != nil {
		return fmt.Errorf("field %s has invalid value %s: %v: %w", f.Name, s, err, ErrUnconvertibleValue)
	}
	return nil
}
