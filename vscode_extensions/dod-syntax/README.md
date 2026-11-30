# DoD Syntax

A VS Code extension for syntax highlighting of Definition of Data (DoD) references in YAML and Python files with intelligent pre-loading and batch database fetching.

## Features

- **Syntax Highlighting**: Automatically highlights text blocks with the pattern `[title](#dod:key)` with an underline
- **Intelligent Autocomplete**: Type `#dod` or `#dod:` to get a dropdown of all available DoD names with filtering
- **Multi-Language Support**: Works in YAML files and Python strings (both raw and regular)  
- **Intelligent Pre-loading**: Scans files on open and pre-fetches all DoD definitions for immediate hover access
- **Batch Database Fetching**: Efficiently fetches multiple DoD definitions in a single database query
- **Smart Caching**: Caches database results for 5 minutes to improve performance (configurable)
- **Hover Details**: Shows detailed information including definition content, last updated by, and update date
- **Blue Color**: Uses VS Code's standard blue color (`#0078d4`) for consistency

## How It Works

1. **DoD Names Pre-loading**: On activation, loads all available DoD names from database for autocomplete
2. **File Scanning**: When you open a YAML or Python file, automatically scans for all DoD references
3. **Batch Pre-loading**: All unique DoD keys are fetched from the database in a single batch request
4. **Immediate Hover**: Hover over any DoD reference to see the definition instantly (no loading time!)
5. **Smart Autocomplete**: Type `#dod` to trigger intelligent completion with filtering
6. **Smart Caching**: Results are cached to avoid redundant database calls

## Usage

The extension automatically activates when you open YAML or Python files. It provides:

### 🔍 Syntax Highlighting
1. Scans files for DoD patterns matching `[title](#dod:key)` format
2. Pre-loads all DoD definitions from the database
3. Applies underline styling to DoD references  
4. Shows instant hover information with full definitions

### ⚡ Intelligent Autocomplete
1. Type `#dod` to trigger autocomplete dropdown
2. Type `#dod:` followed by text to filter available DoDs
3. Select a DoD from the dropdown to insert `[Title](#dod:name)` format
4. DoD names are automatically converted to readable titles

### YAML Files
```yaml
description_short: The [Gini index](#dod:gini) measures inequality on a scale from 0 to 100.
footnote: This metric is [age-standardized](#dod:age_standardized) for comparability.
```

### Python Files
DoD references inside strings (both raw and regular) are highlighted:
```python
# Raw string - highlighted
description = r"The [Gini index](#dod:gini) measures inequality."

# Regular string - highlighted  
description = "The [Gini index](#dod:gini) measures inequality."

# Not in string - ignored
# [Gini index](#dod:gini) - this comment is ignored
```

## 🚀 Autocomplete Examples

### Basic Usage
1. **Type `#dod`** → Dropdown appears with all DoD names
2. **Type `#dod:age`** → Filtered to DoDs containing "age" (e.g., `age_standardized`)
3. **Select from dropdown** → Inserts `[Age Standardized](#dod:age_standardized)`

### Smart Filtering
- `#dod:gini` → Shows `gini` DoD
- `#dod:standard` → Shows `age_standardized`, `age-specific-fertility-rate`, etc.
- `#dod:covid` → Shows all COVID-related DoDs

### Title Generation
DoD names are automatically converted to readable titles:
- `age_standardized` → `Age Standardized`
- `gross-domestic-product` → `Gross Domestic Product` 
- `hiv_aids` → `Hiv Aids`

## Configuration

The extension includes a top-level configuration variable:

```typescript
const ENABLE_CACHE = true;  // Set to false to disable caching and always fetch fresh DoDs
```

## Directory Structure

```
dod-syntax/
├── src/                 # TypeScript source code
│   ├── extension.ts     # Main extension logic
│   └── test/           # Extension tests
├── scripts/            # Python backend scripts  
│   └── fetch_dod.py   # Batch DoD fetching script
├── tests/             # Test files and debug scripts
├── install/           # Built extension packages (.vsix)
├── dist/              # Compiled JavaScript  
└── out/               # Test compilation output
```

## Development

### Building
```bash
npm run package         # Build the extension
npm run compile        # Compile TypeScript
npm run watch          # Watch for changes
```

### Packaging  
```bash
npx vsce package --out install/dod-syntax-x.x.x.vsix
```

## Database Integration

`scripts/fetch_dod.py` reads the production text from the first of these sources that answers:

1. **Internal Datasette, over Tailscale** (`analytics.owid.io`): a copy of production, up to a few days behind.
2. **Production MySQL**, when an env file points at it (`ENV_FILE_PROD`, `.env.prod`, or a `.env` with `DB_NAME=live_grapher`).
3. **Public `dods.json`** baked with the site (`ourworldindata.org/dods.json`): text only, no dates or authors.

Because the Datasette lags, the DoDs it lacks, or whose text differs from staging, are read again from the next source that answers, and the autocomplete list adds the names that source has. So a DoD synced to production in the last few days isn't reported as missing from production. If no later source answers, the hover says that production couldn't be confirmed.

When `STAGING` points at a branch (`STAGING=1` on a branch other than `master`), the script also reads that branch's staging server, where DoDs are edited before they are synced to production. The hover then shows the staging text first, since that is what the staging server's charts show. When production's text differs, it follows, under a banner that says which is newer:

- **Edited on staging, not on production yet**: the staging text is newer than production's.
- **Production has a newer version than this staging copy**: staging servers start from a copy of production, so production may have been edited since.
- **Staging and production differ, and it's unknown which is newer**: the production text came from the public `dods.json`, which has no dates.
- **Only on staging, not on production**: the DoD exists on staging only.

The hover names the source of each text. The script prints exactly one JSON line to stdout and sends ETL's log lines to stderr, so they can't break the extension's parsing. Results are cached for 5 minutes (30 seconds for errors).

## Performance Optimizations

1. **Batch Fetching**: Single database query for all DoDs in a file
2. **Pre-loading**: Definitions loaded when file opens, not on hover
3. **Smart Caching**: Only fetch uncached DoDs
4. **Virtual Environment**: Uses project's Python environment for database access