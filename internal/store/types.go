package store

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
)

// Column kinds.
const (
	KindInt = iota
	KindString
)

// Physical accounting constants. They model the bytes a page-backed engine
// pays for each stored item. They are deliberately explicit so the UI and the
// comparison against an append-only baseline use the same numbers.
const (
	// EntryHeaderBytes = revision (8) + previous-version pointer (8) +
	// liveness/history flags (8, padded).
	EntryHeaderBytes = 24
	// PrimaryKeyBytes is stored once per row image.
	PrimaryKeyBytes = 8
	// IntValueBytes is an encoded integer value.
	IntValueBytes = 8
	// StringValueBytes is the fixed part preceding a string value.
	StringValueBytes = 4
	// IndexKeyOverhead is the per distinct key tuple bookkeeping stored in a
	// page's index memory (counters, flags, hash link).
	IndexKeyOverhead = 32
	// IndexPointerBytes is the row pointer carried by each physical index
	// entry.
	IndexPointerBytes = 8
	// NaiveIndexEntryOverhead is the bookkeeping of an append-only index
	// entry that stores one key tuple plus a row pointer.
	NaiveIndexEntryOverhead = 24
)

// Column describes one non-primary-key column.
type Column struct {
	Name string
	Kind int
}

// Schema is the fixed column layout of a table.
type Schema []Column

// Col returns the schema position of a column, or -1.
func (s Schema) Col(name string) int {
	for i := range s {
		if s[i].Name == name {
			return i
		}
	}
	return -1
}

// Value is one cell. Exactly one field applies, selected by the column kind.
type Value struct {
	I int64
	S string
}

// IntVal builds an integer value.
func IntVal(i int64) Value { return Value{I: i} }

// StrVal builds a string value.
func StrVal(s string) Value { return Value{S: s} }

// String renders a value for diagnostics and the explorer UI.
func (v Value) String() string {
	if v.S != "" || v.I == 0 {
		// A string value is distinguishable from the zero integer because the
		// caller knows the column kind; this is only a display helper.
		if v.S != "" {
			return strconv.Quote(v.S)
		}
	}
	return strconv.FormatInt(v.I, 10)
}

// Row is a logical row image. PK is independent of Cols; Cols has one entry per
// non-PK schema column.
type Row struct {
	PK   int64
	Cols []Value
}

// Clone deep-copies a row.
func (r Row) Clone() Row {
	c := make([]Value, len(r.Cols))
	copy(c, r.Cols)
	return Row{PK: r.PK, Cols: c}
}

// Equal reports whether two row images hold identical values.
func (r Row) Equal(o Row) bool {
	if r.PK != o.PK || len(r.Cols) != len(o.Cols) {
		return false
	}
	for i := range r.Cols {
		if r.Cols[i] != o.Cols[i] {
			return false
		}
	}
	return true
}

// IndexDef defines one secondary index over schema columns.
type IndexDef struct {
	Name string
	Cols []int
}

// ValueBytes returns the encoded size of one value.
func ValueBytes(v Value, kind int) int {
	if kind == KindInt {
		return IntValueBytes
	}
	return StringValueBytes + len(v.S)
}

// RowImageBytes returns the size of one physical row image in a page.
func RowImageBytes(row Row, schema Schema) int {
	n := PrimaryKeyBytes
	for i, v := range row.Cols {
		n += ValueBytes(v, schema[i].Kind)
	}
	return n
}

// IndexEntryBytes returns the physical size of one distinct index key tuple in
// a page's index memory.
func IndexEntryBytes(key []Value, kinds []int) int {
	return len(EncodeKey(key, kinds)) + IndexKeyOverhead + IndexPointerBytes
}

// NaiveIndexEntryBytes returns the physical size an append-only index pays per
// update: every update appends one entry containing the key and a row pointer.
func NaiveIndexEntryBytes(key []Value, kinds []int) int {
	return len(EncodeKey(key, kinds)) + PrimaryKeyBytes + NaiveIndexEntryOverhead
}

// EncodeKey produces a collision-free byte encoding for a projected key.
func EncodeKey(key []Value, kinds []int) string {
	var b strings.Builder
	b.Grow(len(key) * 12)
	var buf [8]byte
	for i, v := range key {
		if kinds[i] == KindInt {
			binary.BigEndian.PutUint64(buf[:], uint64(v.I))
			b.Write(buf[:])
			continue
		}
		// String: length prefix disambiguates concatenated values.
		binary.BigEndian.PutUint32(buf[:4], uint32(len(v.S)))
		b.Write(buf[:4])
		b.WriteString(v.S)
	}
	return b.String()
}

func validateRow(row Row, schema Schema) error {
	if len(row.Cols) != len(schema) {
		return fmt.Errorf("row has %d values, schema has %d columns", len(row.Cols), len(schema))
	}
	return nil
}
