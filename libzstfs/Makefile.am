lib_LIBRARIES = libzstfs.a

libzstfs_a_CPPFLAGS = -I$(top_srcdir)/libconfig -I$(top_srcdir)/include
libzstfs_a_SOURCES = \
	status.cpp \
	calendar.cpp \
	symbols.cpp \
	actions.cpp \
	store.cpp \
	igniter.cpp \
	history.cpp \
	market.cpp \
	markets.cpp \
	pinyin.cpp \
	search.cpp \
	codec.cpp pe_log.cpp

nobase_include_HEADERS = \
	$(top_srcdir)/include/zstfs/status.h \
	$(top_srcdir)/include/zstfs/data.h \
	$(top_srcdir)/include/zstfs/market.h \
	$(top_srcdir)/include/zstfs/pe_log.h
