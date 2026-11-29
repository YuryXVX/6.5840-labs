# MapReduce lab: build and test (from 6.5840).
# Example: make RUN="-run TestWc" mr

VERB=-v
RACE=-race
VER=$(shell go version | grep -q 'go1.17.[012345]'; echo $$?)

.PHONY: .FORCE check-version mr mr-build kvsrv1 kvsrv1-build lock1 lock1-build

all: mr kvsrv1

kvsrv1: .FORCE check-version kvsrv1-build
	cd kvsrv1; go test $(VERB) $(RACE) $(RUN)

kvsrv1-build: .FORCE check-version
	go build $(RACE) -o main/kvsrv1d main/kvsrv1d.go

lock1-build: .FORCE kvsrv1-build

lock1: .FORCE check-version lock1-build
	cd kvsrv1/lock; go test $(VERB) $(RACE) $(RUN)

mr: .FORCE check-version mr-build
	cd mr; go test $(VERB) $(RACE) $(RUN)

mr-build: .FORCE check-version
	go build $(RACE) -o main/mrsequential main/mrsequential.go
	go build $(RACE) -o main/mrcoordinator main/mrcoordinator.go
	go build $(RACE) -o main/mrworker main/mrworker.go&
	(cd mrapps && go build $(RACE) -buildmode=plugin wc.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin indexer.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin mtiming.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin rtiming.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin jobcount.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin early_exit.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin crash.go) || exit 1
	(cd mrapps && go build $(RACE) -buildmode=plugin nocrash.go) || exit 1

.PHONY: .FORCE

check-version:
ifeq ($(VER), 0)
	@echo '*** Turning off -race since it may not work on a Mac'
	$(eval RACE := $(shell echo ""))
endif

.FORCE: