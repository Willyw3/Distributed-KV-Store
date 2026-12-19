package kv

import (
	"fmt"
	"sync"
	"testing"
)

func TestStore(t *testing.T) {
	var store Store
	if _, ok := store.Get("key"); ok {
		t.Fatal("missing key reported present")
	}
	store.Put("key", "")
	if value, ok := store.Get("key"); !ok || value != "" {
		t.Fatalf("empty value: got %q, %v", value, ok)
	}
	store.Put("key", "updated")
	if value, ok := store.Get("key"); !ok || value != "updated" {
		t.Fatalf("updated value: got %q, %v", value, ok)
	}
	store.Delete("key")
	store.Delete("key")
	if _, ok := store.Get("key"); ok {
		t.Fatal("deleted key reported present")
	}
}

func TestApply(t *testing.T) {
	var store Store
	for _, op := range []Operation{{Type: OpPut, Key: "a", Value: "one"}, {Type: OpPut, Key: "a", Value: "two"}} {
		if err := store.Apply(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Apply(Operation{Type: "UNKNOWN", Key: "a"}); err == nil {
		t.Fatal("expected error for unknown operation")
	}
	if value, ok := store.Get("a"); !ok || value != "two" {
		t.Fatalf("after invalid operation: got %q, %v", value, ok)
	}
	if err := store.Apply(Operation{Type: OpDelete, Key: "a"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Get("a"); ok {
		t.Fatal("applied delete left key present")
	}
}

func TestConcurrentAccess(t *testing.T) {
	var store Store
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprint(i)
			for j := 0; j < 100; j++ {
				store.Put(key, "value")
				store.Get(key)
				store.Delete(key)
			}
		}(i)
	}
	wg.Wait()
}
