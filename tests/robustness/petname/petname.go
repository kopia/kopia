/*
  petname: library for generating human-readable, random names
           for objects (e.g. hostnames, containers, blobs)

  Copyright 2014 Dustin Kirkland <dustin.kirkland@gmail.com>

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

// Package petname is a library for generating human-readable, random
// names for objects (e.g. hostnames, containers, blobs).
package petname

import (
	"math/rand"
	"strings"
)

// End word lists

// Generator generates random petnames using a specific random source.
// This allows for deterministic generation (e.g., for testing).
//
// A Generator is not safe for concurrent use by multiple goroutines: its
// *rand.Rand is unsynchronized. For concurrent generation, create a
// separate Generator (each with its own rand.Rand) per goroutine — see
// ExampleNew_concurrent.
type Generator struct {
	rnd *rand.Rand
}

// New creates a new Generator with the specified random source.
// If rnd is nil, the global math/rand functions are used (same as package-level functions),
// which are safe for concurrent use.
// For deterministic generation, pass rand.New(rand.NewSource(seed)).
func New(rnd *rand.Rand) *Generator {
	return &Generator{rnd: rnd}
}

// Adverb returns a random adverb from the generator's random source.
func (g *Generator) Adverb() string {
	if g.rnd == nil {
		return adverbs[rand.Intn(len(adverbs))]
	}

	return adverbs[g.rnd.Intn(len(adverbs))]
}

// Adjective returns a random adjective from the generator's random source.
func (g *Generator) Adjective() string {
	if g.rnd == nil {
		return adjectives[rand.Intn(len(adjectives))]
	}

	return adjectives[g.rnd.Intn(len(adjectives))]
}

// Name returns a random name from the generator's random source.
func (g *Generator) Name() string {
	if g.rnd == nil {
		return names[rand.Intn(len(names))]
	}

	return names[g.rnd.Intn(len(names))]
}

// Generate generates a random pet name with the specified number of words and separator.
// If a single word is requested, simply a Name() is returned.
// If two words are requested, an Adjective() and a Name() are returned.
// If three or more words are requested, a variable number of Adverb()s, an Adjective(), and a Name() are returned.
// The separator can be any character, string, or the empty string.
func (g *Generator) Generate(words int, separator string) string {
	switch words {
	case 1:
		return g.Name()
	case 2:
		return g.Adjective() + separator + g.Name()
	}

	var petname []string
	for range words - 2 {
		petname = append(petname, g.Adverb())
	}

	petname = append(petname, g.Adjective(), g.Name())

	return strings.Join(petname, separator)
}

// defaultGenerator is used by package-level functions for backward compatibility.
var defaultGenerator = New(nil)

// NonDeterministicMode seeds the random number generator with the current time.
//
// Deprecated: As of Go 1.20, the global random generator is automatically seeded
// at program startup, making this function unnecessary. It is maintained for
// backward compatibility but has no effect when using Go 1.20+.
// See: https://go.dev/doc/go1.20#math/rand
func NonDeterministicMode() {
	// No-op in Go 1.20+ where rand is auto-seeded
	// Kept for backward compatibility
}

// Adverb returns a random adverb from a list of petname adverbs.
// It uses the global random source (automatically seeded in Go 1.20+).
func Adverb() string {
	return defaultGenerator.Adverb()
}

// Adjective returns a random adjective from a list of petname adjectives.
// It uses the global random source (automatically seeded in Go 1.20+).
func Adjective() string {
	return defaultGenerator.Adjective()
}

// Name returns a random name from a list of petname names.
// It uses the global random source (automatically seeded in Go 1.20+).
func Name() string {
	return defaultGenerator.Name()
}

// Generate generates and returns a random pet name.
// It takes two parameters: the number of words in the name, and a separator token.
// If a single word is requested, simply a Name() is returned.
// If two words are requested, an Adjective() and a Name() are returned.
// If three or more words are requested, a variable number of Adverb()s, an Adjective(), and a Name() are returned.
// The separator can be any character, string, or the empty string.
// It uses the global random source (automatically seeded in Go 1.20+),
// which is already safe for concurrent use.
//
// For deterministic use, create a Generator with New() instead — give each
// goroutine its own Generator if you need concurrent deterministic generation.
func Generate(words int, separator string) string {
	return defaultGenerator.Generate(words, separator)
}
