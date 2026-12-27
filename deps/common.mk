# The common Makefile rules of a Julia package. A package Makefile includes it, then adds any package-only rules.

# A build goes on after a stage fails, so it shows the errors of every stage which can run. A stage which needs a failed
# one still doesn't run.
MAKEFLAGS += --keep-going

# Julia keeps at most this many compiled cache files of each package and deletes the oldest. The default of 10 is less
# than the copies a few source trees and their flags need, so a compilation would delete a file another process is
# still using.
export JULIA_MAX_NUM_PRECOMPILE_FILES := 100

# Runs a tool with its output in `deps/<name>.log`, so the outputs of tools which run in parallel don't mix. The log
# grows while the tool runs. If the tool fails, the log is printed, next to make's error.
RUN_LOGGED = echo "$(1) > deps/$(2).log"; $(1) > deps/$(2).log 2>&1 || { cat deps/$(2).log; false; }

TODO = todo
TODO_X = $(TODO)x

.PHONY: ci
ci: format ascii check coverage docs $(TODO_X) unindexed_files check_tools shared_manifest

$(TODO_X): deps/.did.$(TODO_X)

deps/.did.$(TODO_X): $(shell git ls-files | grep -v docs)
	@$(call RUN_LOGGED,deps/$(TODO_X).sh,$(TODO_X))
	@touch deps/.did.$(TODO_X)

.PHONY: unindexed_files
unindexed_files:
	@deps/unindexed_files.sh

.PHONY: check_tools
check_tools:
	@deps/check_tools.sh

.PHONY: shared_manifest
shared_manifest:
	@deps/shared_manifest.sh

# The check that the sources are ASCII lists each line which has a non-ASCII character.
.PHONY: ascii
ascii: deps/.did.ascii

deps/.did.ascii: $(shell git ls-files)
	@$(call RUN_LOGGED,deps/ascii.sh,ascii)
	@touch deps/.did.ascii

# Use `make fetch_tools TOOLS=../JuliaPackageTools` to fetch from a local clone instead of GitHub.
.PHONY: fetch_tools
fetch_tools:
	deps/fetch_tools.sh $(TOOLS)

# Use `make worktree TAG=<tag>` to create a worktree of the package in a gate directory, and add `COMMIT=<commit>` to
# check out another commit than `HEAD`. Its name beside the package is a link to it.
.PHONY: worktree
worktree:
	deps/worktree.sh $(TAG) $(COMMIT)

# Use `make remove_worktree TAG=<tag>` to remove a worktree of the package. A worktree in a gate directory keeps its
# compiled files for the live tree, and its gate directory becomes a link. A worktree beside the package goes with the
# cache files Julia compiled for its projects. It refuses if the worktree has uncommitted changes, or commits on no
# branch. Add `FORCE=1` to remove it anyway.
.PHONY: remove_worktree
remove_worktree:
	deps/remove_worktree.sh $(TAG) $(if $(FORCE),--force)

# The formatter rewrites the Julia files. Then it checks that the lines of every text file which `ascii` checks fit the
# width, unless `reflow.py` allows them to be longer.
.PHONY: format
format: deps/.did.format
deps/.did.format: *.md */*.jl $(shell deps/text_files.sh) deps/format.sh deps/format.jl deps/reflow.py \
    deps/text_files.sh
	@$(call RUN_LOGGED,deps/format.sh,format)
	@touch deps/.did.format

# The workspace is resolved and compiled once, before the stages which use it, so that none of them writes it while
# another reads it, and none compiles what another is compiling. It runs every time: a change in another package of the
# workspace makes the compiled files stale without changing any file of this one.
.PHONY: precompile
precompile:
	@$(call RUN_LOGGED,deps/precompile.sh,precompile)

deps/.did.lint deps/.did.floss deps/.did.jet deps/.did.aqua deps/.did.test deps/.did.code_lines \
    deps/.did.docs: | precompile

# The state of what the package is checked against: the workspace's manifest and the upstream lab packages. The rule
# runs every time, but rewrites the file only when the state changed. So the stages which depend on it run again after a
# change upstream, even when none of the package's own files changed.
deps/.did.upstream: FORCE | precompile
	@julia --project=. --startup-file=no deps/upstream.jl > deps/.did.upstream.new
	@if cmp -s deps/.did.upstream.new deps/.did.upstream; then rm deps/.did.upstream.new; \
	else mv deps/.did.upstream.new deps/.did.upstream; fi

FORCE:

deps/.did.lint deps/.did.floss deps/.did.jet deps/.did.aqua deps/.did.test deps/.did.code_lines \
    deps/.did.docs: deps/.did.upstream

# In a full build (`ci`, which is also the default goal), the stages are ordered so they can run in parallel (`make
# -j`). The formatter rewrites the sources, so it runs first. The check that everything is staged runs after everything
# which writes files, and the check of the tools runs last. A stage run by itself is not affected.
ifeq ($(if $(MAKECMDGOALS),$(filter ci,$(MAKECMDGOALS)),ci),ci)
precompile: | deps/.did.format
deps/.did.$(TODO_X) deps/.did.ascii: | deps/.did.format
unindexed_files: format ascii check coverage docs $(TODO_X)
check_tools: unindexed_files
endif

.PHONY: check
check: lint floss jet aqua untested_lines

.PHONY: lint
lint: deps/.did.lint

deps/.did.lint: *.toml src/*.jl test/*.toml test/*.jl deps/lint.sh deps/lint.jl deps/JuliaLint.toml
	@$(call RUN_LOGGED,deps/lint.sh,lint)
	@touch deps/.did.lint

.PHONY: floss
floss: deps/.did.floss

deps/.did.floss: *.toml src/*.jl test/*.toml test/*.jl deps/floss.sh deps/floss.jl deps/package_methods.jl \
    deps/package_paths.jl
	@$(call RUN_LOGGED,deps/floss.sh,floss)
	@touch deps/.did.floss

.PHONY: jet
jet: deps/.did.jet

deps/.did.jet: *.toml src/*.jl test/*.toml test/*.jl deps/jet.sh deps/jet.jl deps/jet.py
	@$(call RUN_LOGGED,deps/jet.sh,jet)
	@touch deps/.did.jet

.PHONY: aqua
aqua: deps/.did.aqua

deps/.did.aqua: *.toml src/*.jl test/*.toml test/*.jl deps/aqua.sh deps/aqua.jl
	@$(call RUN_LOGGED,deps/aqua.sh,aqua)
	@touch deps/.did.aqua

.PHONY: test
test: deps/.did.test

# The target is a marker. A run of only some of the tests (`deps/test.sh <prefix>`) deletes it, so the next build runs
# all the tests again.
deps/.did.test: *.toml src/*.jl test/*.toml test/*.jl deps/test.sh deps/test.jl deps/package_paths.jl \
    deps/coverage_files.jl
	@$(call RUN_LOGGED,deps/test.sh,test)
	@touch deps/.did.test

.PHONY: line_coverage
line_coverage: deps/.did.coverage

deps/.did.coverage: deps/.did.test deps/line_coverage.sh deps/line_coverage.jl
	@$(call RUN_LOGGED,deps/line_coverage.sh,line_coverage)
	@touch deps/.did.coverage

.PHONY: code_lines
code_lines: deps/.did.code_lines

# The code lines of the sources, in `deps/code_lines_table.log`, tell the untested lines check which lines without a
# coverage count are code which the tests never compiled.
deps/.did.code_lines: *.toml src/*.jl deps/code_lines.sh deps/code_lines.jl deps/package_methods.jl \
    deps/package_paths.jl
	@$(call RUN_LOGGED,deps/code_lines.sh,code_lines)
	@touch deps/.did.code_lines

.PHONY: untested_lines
untested_lines: deps/.did.untested

deps/.did.untested: deps/.did.coverage deps/.did.code_lines deps/untested_lines.sh
	@$(call RUN_LOGGED,deps/untested_lines.sh,untested_lines)
	@touch deps/.did.untested

.PHONY: coverage
coverage: untested_lines line_coverage

.PHONY: docs
docs: deps/.did.docs

# The target is a marker, not the generated `index.html`. A `git checkout` of `docs` gives that file a new time, so
# make would take it as newer than the sources and skip the build.
deps/.did.docs: src/*.jl src/*.md deps/document.sh deps/document.jl deps/document.py \
    docs/metadata.toml docs/make.jl deps/modules_to_dot.py
	@$(call RUN_LOGGED,deps/document.sh,document)
	@# The manual (`docs/v<version>`) is ignored by git, but the diagrams this very rule wrote are committed, so the
	@# check that nothing is left unstaged would otherwise trip over them.
	@git add -A docs $(wildcard src/assets)
	@touch deps/.did.docs

# Use `make publish_docs` after pushing a commit, to publish the manual its gate built to the branch `gh-pages`, which
# GitHub serves as the package's pages. It doesn't build the manual, since a build after the push could stage files.
.PHONY: publish_docs
publish_docs:
	deps/publish_docs.sh

.PHONY: clean
clean:
	deps/clean.sh

.PHONY: add_pkgs
add_pkgs:
	deps/add_pkgs.sh

tags: */*.jl
	ctags */*.jl
	sed -i 's/!\t/\t/' tags
