#
#  Makefile
#

.PHONY: etl docs full lab test-default publish grapher dot watch clean clobber deploy activate vsce-compile vsce-sync install-hooks setup.worktree

include default.mk

SRC = etl snapshots apps api_search tests docs owl_steps lib/owl/owl
PYTHON_PLATFORM = $(shell python -c "import sys; print(sys.platform)")
LIBS = lib/catalog lib/datautils lib/owl lib/repack

help:
	@echo 'Available commands:'
	@echo
	@echo '  make clean     	Delete all non-reference data in the data/ folder'
	@echo '  make clobber   	Delete non-reference data and .venv'
	@echo '  make deploy    	Re-run the full ETL on production'
	@echo '  make docs.build    Build documentation'
	@echo '  make docs.serve    Serve documentation locally'
	@echo '  make docs.post     Transform non-md files in docs/ after build (e.g. notebooks)'
	@echo '  make dot       	Build a visual graph of the dependencies'
	@echo '  make etl       	Fetch data and run all transformations for garden'
	@echo '  make format    	Format code'
	@echo '  make format-all 	Format code (including modules in lib/)'
	@echo '  make full      	Fetch all data and run full transformations'
	@echo '  make grapher   	Publish supported datasets to Grapher'
	@echo '  make sync.catalog  Sync catalog from R2 into local data/ folder'
	@echo '  make lab       	Start a Jupyter Lab server'
	@echo '  make publish   	Publish the generated catalog to S3'
	@echo '  make api-search   	Start the Search API on port 8084'
	@echo '  make fasttrack 	Start Fast-track on port 8082'
	@echo '  make chart-sync 	Start Chart-sync on port 8083'
	@echo '  make query SQL="..." Run SQL query on staging MySQL for current branch'
	@echo '  make install-hooks	Activate pre-commit hook (auto-runs with make .venv)'
	@echo '  make setup.worktree	Give this worktree the main checkout .env + a copy-on-write clone of data/ (auto-runs with make .venv)'
	@echo '                     	DATA_CLONE=hardlink: hardlink data/ instead, where the filesystem has no copy-on-write'
	@echo '  make test      	Run all linting and unit tests'
	@echo '  make test-all  	Run all linting and unit tests (including for modules in lib/)'
	@echo '  make check-all 	Format, lint, and typecheck (including for modules in lib/)'
	@echo '  make vsce-sync 	Sync VS Code extensions (install missing, upgrade outdated)'
# 	@echo '  make vsce-compile EXT=name [BUMP=patch|minor|major] [INSTALL=1]  Compile and package VS Code extension'
	@echo '  make watch     	Run all tests, watching for changes'
	@echo '  make watch-all 	Run all tests, watching for changes (including for modules in lib/)'
	@echo

docs.pre: .venv
	@echo '==> Fetching external documentation files'
	@.venv/bin/python docs/ignore/pre-build/bake_catalog_api.py
	@echo '==> Generating dynamic documentation files'
	@.venv/bin/python docs/ignore/pre-build/bake_metadata_reference.py
	@.venv/bin/python -m docs.ignore.pre-build.bake_search_api
	@.venv/bin/python -m docs.ignore.pre-build.bake_chart_api
	@.venv/bin/python -m docs.ignore.pre-build.bake_semantic_search_api

docs.llms: .venv
	@echo '==> Generating llms.txt'
	@.venv/bin/python docs/ignore/others/bake_llms_txt.py

docs.post: .venv
	@echo '==> Converting Jupyter Notebooks to HTML'
	.venv/bin/python docs/ignore/post-build/convert_notebooks.py

docs.build: .venv
	@echo '==> Cleaning previous build'
	@rm -rf site/ .cache/
	@mkdir -p .cache
	@echo '==> Pre-processing documentation files'
	@$(MAKE) --no-print-directory docs.pre
	@echo '==> Building documentation with Zensical'
	@DOCS_BUILD=1 .venv/bin/python -c "import zensical.config as c; o=c._list_sources; c._list_sources=lambda cfg,p:type(r:=o(cfg,p))(x for x in r if '/.venv' not in x[0]); __import__('zensical').build(__import__('os').path.abspath('zensical.toml'),{'clean':True,'strict':False})"
	@echo '==> Post-processing documentation files'
	@$(MAKE) --no-print-directory docs.post

docs.serve: .venv
	DOCS_BUILD=1 .venv/bin/python -c "import zensical.config as c; o=c._list_sources; c._list_sources=lambda cfg,p:type(r:=o(cfg,p))(x for x in r if '/.venv' not in x[0]); __import__('zensical').serve(__import__('os').path.abspath('zensical.toml'),{'dev_addr':'localhost:9010','open':False,'strict':False})"

watch-all:
	.venv/bin/watchmedo shell-command -c 'clear; make unittest; for lib in $(LIBS); do (cd $$lib && make unittest); done' --recursive --drop .

test-all:
	@echo '================ etl ================='
	@make test
	@for lib in $(LIBS); do \
		echo "================ $$lib ================="; \
		(cd $$lib && make test); \
	done

check-all:
	@echo '================ etl ================='
	@make check
	@for lib in $(LIBS); do \
		echo "================ $$lib ================="; \
		(cd $$lib && make check); \
	done

format-all:
	@echo '================ etl ================='
	@make format
	@for lib in $(LIBS); do \
		echo "================ $$lib ================="; \
		(cd $$lib && make format); \
	done

watch: .venv
	.venv/bin/watchmedo shell-command -c 'clear; make check-formatting lint check-typing coverage' --recursive --drop .

# Cap at 4 workers: beyond 4, per-worker import/collection overhead outweighs wall-clock
# gains and risks oversubscribing shared CI runners running multi-Python matrices.
unittest: .venv
	@echo '==> Running unit tests'
	.venv/bin/pytest -n auto --maxprocesses=4 --dist=worksteal -m "not integration" tests

test: check-formatting check-linting check-typing unittest version-tracker

check-typing: .venv
	@echo '==> Checking types'
	.venv/bin/ty check $(SRC) --exclude "etl/steps/data/*/**" --exclude "etl/steps/export/**" --exclude "etl/steps/viz/**" --exclude "snapshots/**" --python .venv

test-integration: .venv
	@echo '==> Running integration tests'
	.venv/bin/pytest -m integration tests

coverage: .venv
	@echo '==> Unit testing with coverage'
	.venv/bin/pytest --cov=etl --cov-report=term-missing tests

etl: .venv
	@echo '==> Running etl on garden'
	.venv/bin/etl run garden

full: .venv
	@echo '==> Running full etl'
	.venv/bin/etl run

clean:
	@echo '==> Cleaning data/ folder'
	rm -rf data && mkdir data

clobber: clean
	find . -name .venv | xargs rm -rf
	find . -name .pytest_cache | xargs rm -rf
	find . -name .cachedir | xargs rm -rf

lab: .venv
	@echo '==> Starting Jupyter server'
	.venv/bin/jupyter lab

publish: etl reindex
	@echo '==> Publishing the catalog'
	.venv/bin/etl d publish --private

reindex: .venv
	@echo '==> Creating a catalog index'
	.venv/bin/etl d reindex

prune: .venv
	@echo '==> Prune datasets with no recipe from catalog'
	.venv/bin/etl d prune

# Syncing catalog is useful if you want to avoid rebuilding it locally from scratch
# which could take a few hours. This will download ~10gb from the main channels
# (meadow, garden, open_numbers) and is especially useful when we increase ETL_EPOCH
# or update regions.
sync.catalog: .venv
	@echo '==> Sync catalog from R2 into local data/ folder (~10gb)'
	rclone copy owid-r2:owid-catalog/ data/ --verbose --fast-list --transfers=64 --checkers=64 --include "/meadow/**" --include "/garden/**" --include "/open_numbers/**"

grapher: .venv
	@echo '==> Running full etl with grapher upsert'
	.venv/bin/etl run --grapher

dot: dependencies.pdf

dependencies.pdf: .venv dag/main.yml etl/to_graphviz.py
	.venv/bin/etl graphviz dependencies.dot
	dot -Tpdf dependencies.dot >$@.tmp
	mv -f $@.tmp $@

deploy:
	@echo '==> Rebuilding the production ETL from origin/master'
	ssh -t owid@analytics.owid.io /home/owid/analytics/ops/scripts/etl-prod.sh

version-tracker: .venv
	@echo '==> Check that no archive dataset is used by an active dataset, and that all active datasets are used'
	.venv/bin/etl d version-tracker

query:
	@if [ -z "$(SQL)" ]; then \
		echo "Usage: make query SQL=\"SELECT ...\""; \
		exit 1; \
	fi
	@BRANCH=$$(git rev-parse --abbrev-ref HEAD); \
	NORMALIZED=$$(echo "$$BRANCH" | sed 's/[\/\._]/-/g' | sed 's/^staging-site-//' | cut -c1-28 | sed 's/-*$$//'); \
	HOST="staging-site-$$NORMALIZED"; \
	mysql -h "$$HOST" -u owid --port 3306 -D owid -e "$(SQL)"

api-search: .venv
	@echo '==> Starting Search API on http://localhost:8084/indicators'
	.venv/bin/uvicorn api_search.main:app --reload --port 8084 --host 0.0.0.0 --reload-exclude '.cache/*'

fasttrack: .venv
	@echo '==> Starting Fast-track on http://localhost:8082/'
	.venv/bin/fasttrack --skip-auto-open --port 8082

wizard: .venv
	@echo '==> Starting Wizard on http://localhost:8053/'
	.venv/bin/etlwiz

# Sync VS Code extensions: installs missing ones and upgrades outdated ones (version-aware)
# Test edit for the ETL PR Review extension.
vsce-sync:
	@unset NODE_OPTIONS; \
	if command -v code > /dev/null; then \
		INSTALLED=$$(code --list-extensions --show-versions); \
		EXTENSIONS="ms-toolsai.jupyter"; \
		for EXT in $$EXTENSIONS; do \
			if ! echo "$$INSTALLED" | grep -q "$$EXT"; then \
				echo "Installing $$EXT"; \
				code --install-extension $$EXT; \
			fi; \
		done; \
		EXTENSIONS_PATH="vscode_extensions"; \
		for EXT_DIR in $$EXTENSIONS_PATH/*/; do \
			EXT=$$(basename $$EXT_DIR); \
			VSIX_FILE=$$(ls -v $$EXT_DIR/install/$$EXT-*.vsix 2>/dev/null | tail -n 1); \
			if [ -z "$$VSIX_FILE" ]; then continue; fi; \
			REPO_VER=$$(echo "$$VSIX_FILE" | sed 's/.*-\([0-9].*\)\.vsix/\1/'); \
			INSTALLED_VER=$$(echo "$$INSTALLED" | grep "owid\.$$EXT@" | sed 's/.*@//'); \
			if [ "$$INSTALLED_VER" != "$$REPO_VER" ]; then \
				echo "Installing owid.$$EXT $$REPO_VER (was: $${INSTALLED_VER:-not installed})"; \
				code --install-extension "$$VSIX_FILE" --force; \
			fi; \
		done; \
	else \
		echo "⚠️ VS Code CLI (code) is not installed. Skipping extension sync."; \
	fi

# Activate the tracked pre-commit hook by symlinking it into the repo's hooks
# directory. Idempotent; runs as a dependency of .venv so a fresh clone gets the
# hook the first time anyone sets up the environment.
#
# Deliberately NOT `git config core.hooksPath scripts/hooks`, which is what this
# target used to do. `core.hooksPath` *replaces* the hooks directory rather than
# adding to it, and a repo-local setting beats a global one — so on a machine that
# points `core.hooksPath` at a directory of its own hooks, this repo silently
# disabled all of them and kept only ours. That is easy to miss, because a hook
# that never runs looks exactly like a hook that passed; the one that bit was a
# `post-checkout` giving each new worktree its gitignored `.env`, whose absence
# surfaces much later as a confusing connection error.
#
# `$GIT_DIR/hooks` is git's own default, so the symlink needs no config at all, and
# a machine-wide hooks directory that forwards to `$GIT_DIR/hooks` still finds it.
# A pre-commit that is already a symlink somewhere else is left alone: `ln -sfn` would
# happily replace it, which would be this target hijacking someone's hook — the very
# thing it stopped doing. Only our own link (into a `scripts/hooks/pre-commit`) is
# re-pointed, so a moved checkout still gets repaired.
#
# `--git-common-dir` resolves to the primary `.git` from a linked worktree, so one
# install covers every worktree, and the link points at the primary checkout's copy
# of the script so it survives that worktree being removed.
install-hooks:
	@if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then \
		COMMON="$$(cd "$$(git rev-parse --git-common-dir)" && pwd)"; \
		HOOK="$$COMMON/hooks/pre-commit"; \
		TARGET="$$(dirname "$$COMMON")/scripts/hooks/pre-commit"; \
		chmod +x scripts/hooks/pre-commit; \
		mkdir -p "$$COMMON/hooks"; \
		LINK="$$(readlink "$$HOOK" 2>/dev/null)"; \
		if [ -e "$$HOOK" ] && [ ! -L "$$HOOK" ]; then \
			echo "⚠️ $$HOOK already exists and is not a symlink — leaving it alone."; \
		elif [ -n "$$LINK" ] && [ "$$LINK" != "$$TARGET" ] && \
		     [ "$${LINK%/scripts/hooks/pre-commit}" = "$$LINK" ]; then \
			echo "⚠️ $$HOOK is a symlink to $$LINK, which isn't ours — leaving it alone."; \
			echo "   Remove it and re-run 'make install-hooks' if you want this repo's hook."; \
		elif [ "$$LINK" != "$$TARGET" ]; then \
			ln -sfn "$$TARGET" "$$HOOK"; \
			echo "==> pre-commit hook active ($$HOOK)"; \
		fi; \
		if [ "$$(git config --local --get core.hooksPath 2>/dev/null)" = "scripts/hooks" ]; then \
			git config --local --unset core.hooksPath; \
			echo "==> removed the core.hooksPath override earlier versions of this target set"; \
		fi; \
	fi

# Give this checkout the two things a worktree can't inherit from git: the
# gitignored config, and `data/`. Idempotent — anything already present is left
# alone, so it is safe to re-run and safe to adjust a worktree's own `.env` after.
#
# `setup.worktree` is the agreed name for "make this checkout usable", so anything
# that creates a worktree can provision it without knowing what this repo needs: a
# worktree manager's setup script, a machine-wide `post-checkout` hook, or a person.
# Everything it does is offline and effectively free, which is what makes it safe to
# run from a hook.
#
# It is also a prerequisite of `.venv`, so a worktree nobody provisioned fixes its
# own config on the first `make` — nothing depends on a hook having fired.
#
# Config is *copied*, not symlinked, so a worktree can diverge from the main
# checkout (a different `STAGING`, a scratch credential) without editing everyone's
# config. The cost is that a rotated secret doesn't reach worktrees that already
# exist — delete the file and re-run to pick it up.
#
# `data/` is copied too, which sounds absurd for 16 GB and isn't: `cp -c` clones on
# a copy-on-write filesystem, sharing the original's blocks until something writes.
# Measured on this repo's 16 GB / ~32k-file `data/`: 4 seconds, ~0 bytes. A real
# copy is therefore *better* than symlinking it (what `etl pr --share-data` does) —
# each worktree gets an independent `data/`, so two of them running the same step
# can no longer overwrite each other's output. Without it every step recomputes
# from snapshots.
#
# Guarded by checking the filesystem *first*, because `cp -c` does NOT fail when it
# can't clone — across volumes it silently makes a real copy (verified: APFS -> an
# HFS+ image succeeded). Getting a surprise 16 GB copy is exactly what we're
# avoiding, so we require one filesystem and a copy-on-write one. GNU `cp` has no
# `-c` at all, hence the `--reflink=always` branch, which does fail honestly.
#
# `DATA_CLONE=hardlink` is the opt-in for filesystems that can't clone (ext4, or
# ZFS with block cloning off): `cp -Rl` hardlinks every file, which is instant and
# costs no disk. It is safe for data/ because steps never edit a dataset's files in
# place: `Dataset.create_empty` moves the old directory aside and deletes it, so a
# rebuild writes new files and leaves the main checkout's untouched. The few writers
# that edit a file in place (a snapshot copied from a local file, a metadata-only
# `INSTANT`/`--watch` run, the index.json of a PREFER_DOWNLOAD download) unlink it or
# copy it first. Anything else that edits a file under data/ in place (the local
# catalog index `etl compare` rewrites, for one) changes it in every checkout, which
# is why it isn't the default. Hardlinks can't cross filesystems, so the same-
# filesystem check still applies.
#
# The venv is deliberately NOT built here. It is the one network-dependent step
# (~3s from a warm uv cache, much longer when packages must be downloaded), most
# worktrees never need one, and building it from a `post-checkout` hook makes
# `git worktree add` block on a network install. Any
# make target depends on `.venv`, so it gets built the moment something actually
# needs it — see the note in CLAUDE.md for what to do when `.venv/bin/...` is
# missing. It also *can't* live here: this target is a prerequisite of `.venv`, so
# that would be a dependency cycle.
setup.worktree:
	@PRIMARY="$$(dirname "$$(cd "$$(git rev-parse --git-common-dir)" && pwd)")"; \
	if [ "$$PRIMARY" = "$$PWD" ]; then \
		echo '==> This is the main checkout, nothing to provision'; \
	else \
		for SRC in "$$PRIMARY"/.env "$$PRIMARY"/.env.prod*; do \
			[ -e "$$SRC" ] || continue; \
			NAME="$$(basename "$$SRC")"; \
			[ -e "$$NAME" ] && continue; \
			cp -p "$$SRC" "$$NAME" || { echo "ERROR: could not copy $$NAME into $$PWD"; exit 1; }; \
			echo "==> copied $$NAME from the main checkout"; \
		done; \
		SRC_DEV="$$(df -P "$$PRIMARY" | awk 'NR==2{print $$1}')"; \
		DST_DEV="$$(df -P . | awk 'NR==2{print $$1}')"; \
		if [ "$$(uname)" = Darwin ]; then \
			FSTYPE="$$(mount | sed -n "s|^$$DST_DEV on .* (\([a-z0-9]*\).*|\1|p" | head -1)"; \
			CLONE='cp -Rc'; \
		else \
			FSTYPE="$$(stat -f -c %T . 2>/dev/null)"; \
			CLONE='cp -R --reflink=always'; \
		fi; \
		if [ -e data ]; then \
			:; \
		elif [ ! -d "$$PRIMARY/data" ]; then \
			echo "==> No data/ in $$PRIMARY to clone"; \
		elif [ "$$SRC_DEV" != "$$DST_DEV" ]; then \
			echo "==> Skipping data/: this worktree ($$DST_DEV) is on a different filesystem from the main checkout ($$SRC_DEV), so it could only be a real copy"; \
		elif [ "$(DATA_CLONE)" = hardlink ]; then \
			if cp -Rl "$$PRIMARY/data" data 2>/dev/null; then \
				echo "==> hardlinked data/ from the main checkout (DATA_CLONE=hardlink: no extra disk; steps write new files, never edit these)"; \
			else \
				rm -rf data; \
				echo '==> Could not hardlink data/ — left absent rather than making a real copy'; \
			fi; \
		elif ! echo " apfs xfs btrfs zfs " | grep -q " $$FSTYPE "; then \
			echo "==> Skipping data/: $$FSTYPE has no copy-on-write, so it could only be a real copy (DATA_CLONE=hardlink hardlinks it instead)"; \
		elif $$CLONE "$$PRIMARY/data" data 2>/dev/null; then \
			echo "==> cloned data/ from the main checkout (copy-on-write: no extra disk until written)"; \
		else \
			rm -rf data; \
			echo '==> Could not clone data/ — left absent rather than making a real copy'; \
		fi; \
	fi

.venv: .venv-default install-hooks setup.worktree
	@true

# Backward-compatible alias
install-vscode-extensions: vsce-sync

# Compile and package a VS Code extension
# Usage: make vsce-compile EXT=detect-outdated-practices [BUMP=patch|minor|major] [INSTALL=1]
vsce-compile:
	@if [ -z "$(EXT)" ]; then \
		echo "❌ Error: EXT parameter is required."; \
		echo "Usage: make vsce-compile EXT=extension-name [BUMP=patch|minor|major] [INSTALL=1]"; \
		echo ""; \
		echo "Available extensions:"; \
		find vscode_extensions -maxdepth 1 -type d ! -name vscode_extensions ! -name '.*' -exec basename {} \; | sed 's/^/  - /'; \
		exit 1; \
	fi; \
	EXT_PATH="vscode_extensions/$(EXT)"; \
	if [ ! -d "$$EXT_PATH" ]; then \
		echo "❌ Error: Extension '$(EXT)' not found at $$EXT_PATH"; \
		exit 1; \
	fi; \
	echo "🔧 Building extension: $(EXT)"; \
	cd "$$EXT_PATH" && \
	if [ -n "$(BUMP)" ]; then \
		echo "📦 Bumping version ($(BUMP))..."; \
		npm version $(BUMP) --no-git-tag-version; \
	else \
		CURRENT_VERSION=$$(node -p "require('./package.json').version"); \
		echo "📦 Using current version ($$CURRENT_VERSION)..."; \
	fi; \
	echo "⚙️  Compiling TypeScript..."; \
	npm run compile && \
	echo "📦 Packaging VSIX..."; \
	npx @vscode/vsce package && \
	mkdir -p install install/archived && \
	if [ -n "$(BUMP)" ]; then \
		OLD_VSIX_COUNT=$$(ls -1 install/*.vsix 2>/dev/null | wc -l); \
		if [ "$$OLD_VSIX_COUNT" -gt 0 ]; then \
			echo "📦 Archiving $$OLD_VSIX_COUNT old version(s)..."; \
			mv install/*.vsix install/archived/ 2>/dev/null || true; \
		fi; \
	fi; \
	mv *.vsix install/ && \
	VSIX_FILE=$$(ls -t install/*.vsix | head -n 1); \
	VSIX_PATH=$$(pwd)/$$VSIX_FILE; \
	echo "✅ Extension packaged: $$VSIX_FILE"; \
	if [ "$(INSTALL)" = "1" ]; then \
		echo ""; \
		echo "🔄 Installing extension..."; \
		cd - > /dev/null && code --install-extension "$$VSIX_PATH" --force; \
		echo "✅ Extension installed!"; \
	else \
		echo ""; \
		echo "To install, run: make vsce-compile EXT=$(EXT) INSTALL=1"; \
		echo "Or install directly: code --install-extension $$VSIX_PATH --force"; \
	fi
