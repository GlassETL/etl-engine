package dataset

import "strings"

// Reference types for a Dataset.
const (
	RefTable   = "table"
	RefView    = "view"
	RefQuery   = "query"
	RefParquet = "parquet"
)

// Field is a column in a DuckDB-oriented schema.
type Field struct {
	Name      string  `json:"name"`
	Type      string  `json:"type"`
	Nullable  bool    `json:"nullable"`
	Precision int     `json:"precision,omitempty"`
	Scale     int     `json:"scale,omitempty"`
	Children  []Field `json:"children,omitempty"`
}

// Schema is an ordered list of fields.
type Schema struct {
	Fields []Field `json:"fields"`
}

// DataReference points at data in a session or on disk. It is not a platform asset.
type DataReference struct {
	Type      string `json:"type"`
	SessionID string `json:"session_id,omitempty"`
	Name      string `json:"name,omitempty"`
	Query     string `json:"query,omitempty"`
	URI       string `json:"uri,omitempty"`
}

// Dataset is a typed reference passed between nodes. The payload is not a Go array of rows.
type Dataset struct {
	ID        string        `json:"id"`
	Schema    Schema        `json:"schema"`
	Reference DataReference `json:"reference"`
}

// Inputs maps port name to one or more datasets. Multiple is reserved for union-like ports.
type Inputs map[string][]Dataset

// Outputs maps port name to a single dataset.
type Outputs map[string]Dataset

// Field names by order.
func (s Schema) Names() []string {
	out := make([]string, 0, len(s.Fields))
	for _, f := range s.Fields {
		out = append(out, f.Name)
	}
	return out
}

// Lookup returns a field by name.
func (s Schema) Lookup(name string) (Field, bool) {
	for _, f := range s.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return Field{}, false
}

// First returns the first dataset on a port.
func (in Inputs) First(port string) (Dataset, bool) {
	ds, ok := in[port]
	if !ok || len(ds) == 0 {
		return Dataset{}, false
	}
	return ds[0], true
}

// QualifiedType renders a field type with optional precision and scale.
func (f Field) QualifiedType() string {
	t := strings.TrimSpace(f.Type)
	if f.Precision > 0 && looksDecimal(t) && !strings.Contains(t, "(") {
		return t + "(" + itoa(f.Precision) + "," + itoa(f.Scale) + ")"
	}
	return t
}

func looksDecimal(t string) bool {
	u := strings.ToUpper(t)
	return u == "DECIMAL" || u == "NUMERIC"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
