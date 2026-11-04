GO ?= go
PREFIX ?= /usr/local
BINDIR ?= $(PREFIX)/bin
DESTDIR ?=

.PHONY: build test install

build:
	CGO_ENABLED=0 GOWORK=off $(GO) build -trimpath -o bin/compactfs .

test:
	CGO_ENABLED=0 GOWORK=off $(GO) test ./...

install: build
	install -d "$(DESTDIR)$(BINDIR)"
	install -m 0755 bin/compactfs "$(DESTDIR)$(BINDIR)/compactfs"
	ln -sfn compactfs "$(DESTDIR)$(BINDIR)/cpfs"
