package node

import "encoding/json"

// Category values for built-in nodes.
const (
	CategorySource    = "source"
	CategoryTransform = "transform"
	CategorySink      = "sink"
)

// Port describes a named input or output on a node definition.
type Port struct {
	Name        string `json:"name"`
	Required    bool   `json:"required"`
	Multiple    bool   `json:"multiple"`
	TitleZH     string `json:"title_zh,omitempty"`
	Description string `json:"description,omitempty"`
}

// UIHints describes how Studio should render a node form.
// Widget values are declarative only; remote JavaScript or HTML is not accepted.
type UIHints struct {
	PaletteGroup   string                 `json:"palette_group"`
	PaletteGroupZH string                 `json:"palette_group_zh"`
	Controls       map[string]ControlHint `json:"controls,omitempty"`
	CustomEditor   string                 `json:"custom_editor,omitempty"`
}

// ControlHint describes a single config field's visual control.
type ControlHint struct {
	Widget      string `json:"widget"`
	LabelZH     string `json:"label_zh,omitempty"`
	HelpZH      string `json:"help_zh,omitempty"`
	Example     string `json:"example,omitempty"`
	FieldSource string `json:"field_source,omitempty"`
	Group       string `json:"group,omitempty"`
	Advanced    bool   `json:"advanced,omitempty"`
}

// Definition is the static contract of a node type and version.
type Definition struct {
	Type          string          `json:"type"`
	Version       int             `json:"version"`
	Category      string          `json:"category"`
	Title         string          `json:"title"`
	TitleZH       string          `json:"title_zh"`
	Description   string          `json:"description"`
	DescriptionZH string          `json:"description_zh"`
	Inputs        []Port          `json:"inputs"`
	Outputs       []Port          `json:"outputs"`
	ConfigSchema  json.RawMessage `json:"config_schema"`
	UIHints       UIHints         `json:"ui_hints"`
}

// Input returns the named input port, if it exists.
func (d *Definition) Input(name string) (Port, bool) {
	for _, p := range d.Inputs {
		if p.Name == name {
			return p, true
		}
	}
	return Port{}, false
}

// Output returns the named output port, if it exists.
func (d *Definition) Output(name string) (Port, bool) {
	for _, p := range d.Outputs {
		if p.Name == name {
			return p, true
		}
	}
	return Port{}, false
}
