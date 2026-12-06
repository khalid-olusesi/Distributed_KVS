package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestConcurrentSetAndGet(t *testing.T) {
	s := NewStore()

	workers := 100

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			key := fmt.Sprintf("key%d", i)

			value := fmt.Sprintf("value%d", i)

			s.SetStore(key, value)
		}(i)
	}

	wg.Wait()

	for i := 0; i < workers; i++ {
		key := fmt.Sprintf("key%d", i)

		expected := fmt.Sprintf("value%d", i)

		got, exists := s.GetStore(key)

		if !exists {
			t.Errorf("expected key %q to exist", key)
			continue
		}

		if got != expected {
			t.Errorf("key %q: expected %q, got %q", key, expected, got)
		}
	}
}

func TestConcurrentUpdatesSameKey(t *testing.T) {
	s := NewStore()
	const workers = 100

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			value := fmt.Sprintf("value%d", i)
			s.SetStore("shared", value)
		}(i)
	}

	wg.Wait()

	got, exists := s.GetStore("shared")

	if !exists {
		t.Fatal("expected key to exist")
	}

	valid := false

	for i := 0; i < workers; i++ {
		expected := fmt.Sprintf("value%d", i)

		if got == expected {
			valid = true
			break
		}
	}

	if !valid {
		t.Errorf("unexpected final value: %q", got)
	}

	t.Logf("Final value: %s", got)

}

func TestConcurrentReadsAndWrites(t *testing.T) {
	s := NewStore()

	s.SetStore("shared", "initial")

	const workers = 100

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(2)

		go func(i int) {
			defer wg.Done()

			value := fmt.Sprintf("value%d", i)

			s.SetStore("shared", value)
		}(i)

		go func() {
			defer wg.Done()

			_, exists := s.GetStore("shared")

			if !exists {
				t.Error("expected key to exist")
			}
		}()
	}

	wg.Wait()

}
