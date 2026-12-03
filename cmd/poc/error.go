package main

import "fmt"

// OpError annotates an error with the node and operation that failed.
type OpError struct {
	Node string
	Op   string
	Err  error
}

func (e *OpError) Error() string {
	return fmt.Sprintf("node=%s op=%s: %v", e.Node, e.Op, e.Err)
}

func (e *OpError) Unwrap() error {
	return e.Err
}

func opErr(node, op string, err error) error {
	if err == nil {
		return nil
	}
	return &OpError{Node: node, Op: op, Err: err}
}
