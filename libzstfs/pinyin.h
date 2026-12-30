#ifndef PINYIN_H
#define PINYIN_H

// Query the toneless pinyin for HanZi character,
// supporting 7909 most commonly used Hanzi in Unicode BMP (code points below U+FFFF)
//
// The returned pointer addresses static storage and remains valid for the
// lifetime of the program. Readings are NUL-separated. Each reading has its own
// NUL terminator, and one additional NUL marks the end of the complete reading list.
// For example, querying U+4E07 (万) returns a pointer to the string:
//   "wan\0mo\0\0", containing two readings: "wan" and "mo".
// Returns nullptr when the character is not in the table.
const char *pinyin_lookup(wchar_t ch) noexcept;

// Query using a pointer to one UTF-8 encoded character. The character typically
// contains 3 bytes; a terminating NUL is not required for a valid UTF8 character.
// Returns nullptr for invalid UTF-8 or a missing code point.
const char *pinyin_lookup(const char *utf8_char) noexcept;

#endif  // PINYIN_H
