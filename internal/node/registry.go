package node

import (
	"fmt"
	"sort"
	"sync"
)

// Registry holds explicitly registered node definitions.
// Registration is done at process start; there is no init-time hook.
type Registry struct {
	mu        sync.RWMutex
	defs      map[key]*Definition
	factories map[key]Factory
}

type key struct {
	typ string
	ver int
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{defs: make(map[key]*Definition), factories: make(map[key]Factory)}
}

// Register adds a definition. Duplicate type+version is rejected.
func (r *Registry) Register(def Definition) error {
	if def.Type == "" {
		return fmt.Errorf("节点类型不能为空")
	}
	if def.Version < 1 {
		return fmt.Errorf("节点 %s 的版本必须大于等于 1，实际为 %d", def.Type, def.Version)
	}
	if def.Category == "" {
		return fmt.Errorf("节点 %s@%d 缺少分类", def.Type, def.Version)
	}
	if len(def.ConfigSchema) == 0 {
		return fmt.Errorf("节点 %s@%d 缺少配置 JSON Schema", def.Type, def.Version)
	}
	k := key{typ: def.Type, ver: def.Version}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.defs[k]; exists {
		return fmt.Errorf("节点 %s@%d 已注册，不能重复注册", def.Type, def.Version)
	}
	cp := def
	cp.ConfigSchema = jsonRawCopy(cp.ConfigSchema)
	r.defs[k] = &cp
	return nil
}

func jsonRawCopy(in []byte) []byte {
	out := make([]byte, len(in))
	copy(out, in)
	return out
}

// Lookup returns a definition by type and version.
func (r *Registry) Lookup(typ string, version int) (*Definition, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	def, ok := r.defs[key{typ: typ, ver: version}]
	if !ok {
		return nil, fmt.Errorf("未注册的节点类型 %s@%d", typ, version)
	}
	return def, nil
}

// List returns all definitions sorted by type then version.
func (r *Registry) List() []Definition {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Definition, 0, len(r.defs))
	for _, def := range r.defs {
		out = append(out, *def)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Type == out[j].Type {
			return out[i].Version < out[j].Version
		}
		return out[i].Type < out[j].Type
	})
	return out
}

// Versions returns registered versions for a type, sorted ascending.
func (r *Registry) Versions(typ string) []int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var vers []int
	for k := range r.defs {
		if k.typ == typ {
			vers = append(vers, k.ver)
		}
	}
	sort.Ints(vers)
	return vers
}

// RegisterFactory attaches an execution factory to an already registered definition.
func (r *Registry) RegisterFactory(typ string, version int, factory Factory) error {
	if factory == nil {
		return fmt.Errorf("节点 %s@%d 的执行工厂不能为空", typ, version)
	}
	k := key{typ: typ, ver: version}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.defs[k]; !ok {
		return fmt.Errorf("不能为未注册的节点类型 %s@%d 登记执行工厂", typ, version)
	}
	if _, ok := r.factories[k]; ok {
		return fmt.Errorf("节点 %s@%d 的执行工厂已登记，不能重复登记", typ, version)
	}
	r.factories[k] = factory
	return nil
}

// NewOperator constructs an operator if a factory is registered.
func (r *Registry) NewOperator(spec NodeSpec) (Operator, *Definition, error) {
	def, err := r.Lookup(spec.Type, spec.Version)
	if err != nil {
		return nil, nil, err
	}
	r.mu.RLock()
	f, ok := r.factories[key{typ: spec.Type, ver: spec.Version}]
	r.mu.RUnlock()
	if !ok {
		return nil, def, fmt.Errorf("节点 %s@%d（%s）尚未实现执行，不能开始运行", spec.Type, spec.Version, spec.ID)
	}
	op, err := f(spec, def)
	if err != nil {
		return nil, def, err
	}
	return op, def, nil
}

// HasFactory reports whether an execution factory exists.
func (r *Registry) HasFactory(typ string, version int) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.factories[key{typ: typ, ver: version}]
	return ok
}
