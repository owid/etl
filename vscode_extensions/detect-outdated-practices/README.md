# Detect Outdated Practices

A VS Code extension that detects and highlights outdated code practices in Python files and YAML metadata.

## Features

- Real-time detection of outdated code patterns
- Configurable warning messages for each pattern
- Easy to extend with new patterns

## Detected Patterns

Currently, the extension detects the following outdated practices. Unless noted otherwise, each pattern is scoped to data step files (`etl/steps/data/**`), and checks only Python files.

### 1. `dest_dir` Usage
Detects use of this outdated variable in various contexts:
- Function parameters: `create_dataset(dest_dir,` or `func(dest_dir)`
- Type annotations: `dest_dir: str` or `dest_dir: Path`
- Variable usage: `dest_dir,` or `dest_dir)`
- String literals: `"dest_dir"` or `'dest_dir'`

**Recommended alternative:** Use `paths.create_dataset`, which does not need `dest_dir`

### 2. `geo.harmonize_countries()`
Detects calls to the outdated country harmonization function:
- `geo.harmonize_countries(tb, countries_file=...)`
- `tb = geo.harmonize_countries(...)`

**Recommended alternative:** Use `paths.regions.harmonize_names(tb)` instead

### 3. `geo.add_population_to_table()`
Detects calls to the deprecated population helper.

**Recommended alternative:** Use `paths.regions.add_population(tb)` (auto-resolves the population dataset from the DAG); for per-capita indicators, prefer `paths.regions.add_per_capita(tb)`

### 4. `geo.add_regions_to_table()`
Detects calls to the deprecated region-aggregation helper.

**Recommended alternative:** Use `paths.regions.add_aggregates(tb, ...)` (auto-resolves regions and income_groups from the DAG)

### 5. `geo.add_region_aggregates()`
Detects calls to the older sibling of `add_regions_to_table()`.

**Recommended alternative:** Use `paths.regions.add_aggregates(tb, ...)` (auto-resolves regions and income_groups from the DAG)

### 6. `geo.list_countries_in_region()`
Detects calls to the deprecated region-membership helper (excludes `geo.list_countries_in_region_that_must_have_data()`, which has its own pattern).

**Recommended alternative:** Use `paths.regions.get_region(<name>)` (auto-resolves regions from the DAG)

### 7. `geo.list_countries_in_region_that_must_have_data()`
Detects calls to this deprecated helper. No replacement is currently implemented.

**Recommended action:** Inline the country-selection logic locally and flag it for follow-up

### 8. `geo.interpolate_table()`
Detects calls to the deprecated interpolation helper.

**Recommended alternative:** Use `etl.data_helpers.misc.interpolate_table` instead

### 9. `paths.load_dependency()`
Detects calls to the deprecated dependency loader:
- `paths.load_dependency("namespace/version/dataset")`
- `ds = paths.load_dependency(...)`

**Recommended alternatives:**
- Use `paths.load_dataset()` for loading datasets
- Use `paths.load_snapshot()` for loading snapshots

### 10. `if __name__ == "__main__"` in Snapshots
Detects outdated main block patterns in snapshot files:
- `if __name__ == "__main__":`
- `if __name__=="__main__":`
- `if "__main__" == __name__:`

**Scope:** Only applies to files in `snapshots/**`

**Recommended action:** Remove this pattern — snapshots run directly via `etls` (or `etl snapshot`)

### 11. `.set_index()` to finalize a table
Detects calls that set the index manually before `create_dataset`:
- `tb = tb.set_index(["country", "year"])`
- `tb = tb.set_index(["disease", "Year"], verify_integrity=False)`

**Recommended alternative:** Use `tb.format()`, which sets the index and also sorts rows, checks the key is unique, and normalizes column names/types. `format()` expects `country` and `year` by default; pass custom keys with `tb.format(["disease", "year"])`. For year-less tables use `set_index("country")` plus `tb.metadata.short_name`

### 12. `@click` decorators in Snapshots
Detects the `@click.command` decorator on a snapshot script's entry point.

**Scope:** Only applies to files in `snapshots/**`

**Recommended action:** Remove the whole decorator stack and leave a plain `def run(upload: bool = True) -> None:`. `etls` imports the module and calls `run()` itself.

### 13. Reading a table by Dataset subscript
Detects table reads written as a subscript on a Dataset:
- `tb = ds_meadow["table"]` or `ds_meadow["table"].reset_index()`, where `ds_meadow = paths.load_dataset(...)`
- `paths.load_dataset("x")["table"]`
- `ds["table"]` inside a function whose parameter is annotated `ds: Dataset`

This rule is stateful rather than a per-line regex: it tracks which variables currently hold a Dataset, so column access on a Table (`tb["col"]`) is never flagged.

**Recommended alternative:** `ds.read("table")`. It already resets the index, so drop a trailing `.reset_index()`; use `ds.read("table", reset_index=False)` where the index must be kept (e.g. in a grapher step).

### 14. `display.entityAnnotationsMap`
Detects the deprecated entity-annotations field, in both YAML metadata (`.meta.yml`, `.meta.override.yml`) and Python:
- `entityAnnotationsMap: |-` under `display:` in a `.meta.yml`
- `"entityAnnotationsMap": ENTITY_ANNOTATIONS` in a display dict
- `tb[col].display["entityAnnotationsMap"] = ...`

**Recommended alternative:** the indicator field `annotations`, a list next to `display`. Each `Entity: text` line becomes an item with `entities` and `text`, and entities that share a text go into one item:

```yaml
annotations:
  - entities: [France, Spain]
    text: Some annotation.
```

In Python, `tb[col].metadata.annotations = [Annotation(entities=[...], text="...")]` (`from owid.catalog import Annotation`). Setting both fields on one indicator makes the grapher step fail.

## Command-line checker

The same rules run outside VS Code, which is what the `/check-outdated-practices` skill uses:

```bash
node vscode_extensions/detect-outdated-practices/src/cli.mts etl/steps/data/garden/<ns>/<version>/ [more paths...] [--json]
```

Paths can be files or directories (searched recursively for `.py`, `.yml` and `.yaml` files). It prints `file:line:column: problem`, and `--json` adds the full fix guidance of each rule, once, with how many findings it covers. It runs on Node's built-in TypeScript support (Node 22.18 or later), so it needs no build step and no `npm install`.

## Adding New Patterns

To add new patterns, edit `src/detector.mts` and add entries to the `OUTDATED_PATTERNS` array. Both the extension and the command-line checker read rules from there, so a rule added in one place is enforced in both. Rules that need more than a per-line regex (like #13) go in `detect()` in the same file.

```typescript
const OUTDATED_PATTERNS: OutdatedPattern[] = [
    {
        pattern: /\bdest_dir\b/,
        message: 'Use of "dest_dir" is outdated. Please use the recommended alternative.',
        scope: 'etl/steps/data/**'  // Optional: restrict to specific paths
    },
    // Add more patterns here
    {
        pattern: /\bold_function\b/,
        message: 'old_function is deprecated, use new_function instead'
        // No scope = applies to all Python files
    }
];
```

### Scope Configuration

Each pattern can optionally include a `scope` field to restrict where it applies:

- **No scope** (undefined): Pattern applies to all Python files in the workspace
- **Single glob pattern**: `scope: 'etl/steps/data/**'` - Applies only to files matching this pattern
- **Multiple patterns**: `scope: ['etl/steps/**', 'apps/**']` - Applies to files matching any pattern

**Glob pattern syntax:**
- `*` - Matches any characters except `/` (single directory level)
- `**` - Matches any characters including `/` (multiple directory levels)
- Examples:
  - `etl/steps/data/**` - All files under `etl/steps/data/`
  - `etl/**/*.py` - All Python files under `etl/`
  - `apps/*/utils.py` - `utils.py` files in any direct subdirectory of `apps/`

## Development Workflow

After making changes to the extension code:

### Option 1: Compile and Install in One Command (Fastest)
```bash
# From project root - compile, package, and install immediately
make vsce-compile EXT=detect-outdated-practices INSTALL=1

# Or bump version first (patch, minor, major)
make vsce-compile EXT=detect-outdated-practices BUMP=patch INSTALL=1
```

### Option 2: Compile Then Sync All Extensions
```bash
# Step 1: Compile and package (without version bump)
make vsce-compile EXT=detect-outdated-practices

# Step 2: Install all custom extensions with latest versions
make vsce-sync
```

### Option 3: Manual Method
```bash
# From extension directory
cd vscode_extensions/detect-outdated-practices
npm run compile
npx @vscode/vsce package
mkdir -p install
mv *.vsix install/

# Then install
cd ../..
make vsce-sync
```

**Notes:**
- Without `BUMP`, the current version is kept
- `INSTALL=1` installs immediately after compilation
- `make vsce-sync` force-reinstalls all custom extensions with their latest versions

## Pattern Configuration

Each pattern can specify (every finding is shown as a warning):

- **pattern**: A string or RegExp to match against code
- **message**: The warning message to display
- **scope**: Optional path restriction (glob pattern or array of patterns)
- **fileTypes**: Optional file types the rule checks, `['python']` by default; add `'yaml'` for a rule on YAML metadata (like #14)

## Testing the Scope Feature

To test the scope functionality, open these files in VS Code:

1. **`etl/steps/data/test_scope/inside_scope.py`** - Inside scope, all patterns will be detected
2. **`outside_scope.py`** - Outside scope, no patterns will be detected

Both files contain the same outdated code patterns, but only the file inside `etl/steps/data/**` will show warnings.

## Development

```bash
# Install dependencies
npm install

# Build the extension
npm run compile

# Watch for changes (auto-rebuild)
npm run watch

# Package into VSIX
npx @vscode/vsce package
```

## Installation

This extension is installed automatically via `make vsce-sync` from the project root.

To manually install:
```bash
# install/ holds only the current build — older versions are moved to install/archived/
code --install-extension vscode_extensions/detect-outdated-practices/install/detect-outdated-practices-*.vsix
```
