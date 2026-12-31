package wcmatch

import (
	"unicode"
	"unicode/utf8"
)

type runeScanner struct {
	pos        int
	text       []rune
	ignoreCase bool
}

func newRuneScanner(text string, ignoreCase bool) *runeScanner {
	return &runeScanner{0, []rune(text), ignoreCase}
}

//		peek returns the character at the current position plus the specified index.
//	 If ignoreCase was specified when creating the reader, any uppercase character is
//	 converted to lowercase. If outside the bounds of the text, 0 is returned.
func (s *runeScanner) peek(index int) rune {
	if s.pos+index < len(s.text) && s.pos+index >= 0 {
		ch := s.text[s.pos+index]
		if s.ignoreCase && unicode.IsUpper(ch) {
			ch = unicode.ToLower(ch)
		}

		return ch
	}

	return 0
}

// read performs the same function as peek, but also advances the position by 1
// unless we have already reached the end of the source text.
func (s *runeScanner) read() rune {
	if c := s.peek(0); c != 0 {
		s.pos++
		return c
	}

	return 0
}

// eos returns true if we have reached the end of the string.
func (s *runeScanner) eos() bool {
	return s.pos >= len(s.text)
}

// indexOf returns the index of the specified character starting at the current position. (i.e. a
// subsequent call to peek() with this index returns the given character.)
func (s *runeScanner) indexOf(ch rune) int {
	if s.eos() {
		return -1
	}

	return indexOf(s.text[s.pos:], ch)
}

// stringScanner reads runes from a string by byte offset, so that matching does not need to convert
// the text to []rune first. It behaves like runeScanner, but pos is a byte offset and read advances
// by the width of the current rune.
type stringScanner struct {
	pos        int
	text       string
	ignoreCase bool
}

// peek returns the rune at the current position, lowercased if ignoreCase was specified.
// If outside the bounds of the text, 0 is returned.
func (s *stringScanner) peek() (ch rune, width int) {
	if s.pos < 0 || s.pos >= len(s.text) {
		return 0, 0
	}

	ch, width = rune(s.text[s.pos]), 1
	if ch >= utf8.RuneSelf {
		ch, width = utf8.DecodeRuneInString(s.text[s.pos:])
	}

	if s.ignoreCase && unicode.IsUpper(ch) {
		ch = unicode.ToLower(ch)
	}

	return ch, width
}

// read performs the same function as peek, but also advances past the rune
// unless we have already reached the end of the source text.
func (s *stringScanner) read() rune {
	c, width := s.peek()
	if c != 0 {
		s.pos += width
	}

	return c
}

// eos returns true if we have reached the end of the string.
func (s *stringScanner) eos() bool {
	return s.pos >= len(s.text)
}
