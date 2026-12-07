#pragma once

#include <cstdarg>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>

#include "../nlohmann-json/json.hpp"

// Dynamically growing printf buffer for fast JSON serialization.
class JsonOut
{
public:
	JsonOut() : data_(NULL), len_(0), cap_(0) {}
	explicit JsonOut(size_t initial_cap)
		: data_(NULL), len_(0), cap_(0)
	{
		reserve(initial_cap);
	}
	~JsonOut()
	{
		std::free(data_);
	}
	JsonOut(const JsonOut&) = delete;
	JsonOut& operator=(const JsonOut&) = delete;

	// Append printf-formatted string. Grows buffer as needed.
	void printf(const char *fmt, ...)
	{
		va_list ap;
		va_start(ap, fmt);
		int needed = std::vsnprintf(data_ + len_, cap_ - len_, fmt, ap);
		va_end(ap);
		if (needed < 0)
			return;
		if (static_cast<size_t>(needed) >= cap_ - len_)
		{
			// Buffer too small: grow and retry.
			ensure(len_ + needed + 1);
			va_start(ap, fmt);
			std::vsnprintf(data_ + len_, cap_ - len_, fmt, ap);
			va_end(ap);
		}
		len_ += needed;
	}
	// Append a raw string (no escaping — caller must ensure valid JSON).
	void put(const char *s)
	{
		size_t n = std::strlen(s);
		ensure(len_ + n + 1);
		std::memcpy(data_ + len_, s, n);
		len_ += n;
		data_[len_] = '\0';
	}
	void put(const std::string &s)
	{
		ensure(len_ + s.size() + 1);
		std::memcpy(data_ + len_, s.data(), s.size());
		len_ += s.size();
		data_[len_] = '\0';
	}
	// Append a JSON-escaped string (wraps in quotes, escapes special chars).
	void put_str(const char *s)
	{
		put("\"");
		for (; *s; ++s)
		{
			switch (*s)
			{
			case '"': put("\\\""); break;
			case '\\': put("\\\\"); break;
			case '\n': put("\\n"); break;
			case '\r': put("\\r"); break;
			case '\t': put("\\t"); break;
			case '\b': put("\\b"); break;
			case '\f': put("\\f"); break;
			default:
				if (static_cast<unsigned char>(*s) < 0x20)
					printf("\\u%04x", static_cast<unsigned char>(*s));
				else
					put_char(*s);
			}
		}
		put("\"");
	}
	void put_str(const std::string &s)
	{
		put_str(s.c_str());
	}
	// Append a single character.
	void put_char(char c)
	{
		ensure(len_ + 2);
		data_[len_++] = c;
		data_[len_] = '\0';
	}
	// Append a float using nlohmann's to_chars
	void put_float(float value)
	{
		char buf[32];
		char *end = nlohmann::detail::to_chars(buf, buf + sizeof(buf), static_cast<double>(value));
		size_t n = static_cast<size_t>(end - buf);
		ensure(len_ + n + 1);
		std::memcpy(data_ + len_, buf, n);
		len_ += n;
		data_[len_] = '\0';
	}
	void reserve(size_t n)
	{
		ensure(n);
	}
	const char *c_str() const { return data_ ? data_ : ""; }
	size_t size() const { return len_; }
	std::string str() const { return std::string(data_, len_); }

private:
	char *data_;
	size_t len_;
	size_t cap_;

	void ensure(size_t needed)
	{
		if (cap_ >= needed)
			return;
		size_t new_cap = cap_ == 0 ? 256 : cap_;
		while (new_cap < needed)
			new_cap *= 2;
		char *new_data = static_cast<char*>(std::realloc(data_, new_cap));
		if (new_data == NULL)
			throw std::bad_alloc();
		data_ = new_data;
		cap_ = new_cap;
		if (len_ == 0 && data_)
			data_[0] = '\0';
	}
};
