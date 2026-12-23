> built 2026-12-23 16:13 UTC from 06a3958 (main) · saying 0.0.4. Details: build_info.json

# index.html.md

# saying

AI-enabled quotes search

To install:	`pip install saying`


# api.html.md

# API reference

| [`saying`](_autosummary/saying.html.md#module-saying)   | AI tools for quotes and sayings.   |
|-------------------------------------------------------------------------|------------------------------------|


# _autosummary/saying.html.md

# saying

AI tools for quotes and sayings.

### Modules

| [`base`](_autosummary/saying.base.html.md#module-saying.base)           | Base functionality for saying package.   |
|------------------------------------------------------------------------------------|------------------------------------------|
| [`prep`](_autosummary/saying.prep.html.md#module-saying.prep)           | Data Preperation                         |
| [`util`](_autosummary/saying.util.html.md#module-saying.util)           | Utils for saying package.                |
| [`wikimedia`](_autosummary/saying.wikimedia.html.md#module-saying.wikimedia) | Get quotes data etc.                     |


# _autosummary/saying.base.html.md

# saying.base

Base functionality for saying package.

### Functions

| `identity`(x)                                                                   |                                                                                                                                              |
|---------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------|
| [`pipe`](_autosummary/saying.base.html.md#saying.base.pipe)(\*funcs, \*\*named_funcs) | Like `dol.Pipe(...)` but if first "func" is not a callable, will replace it with an argument-less function that will returning this argument |

### saying.base.pipe(\*funcs, \*\*named_funcs)

Like `dol.Pipe(...)` but if first “func” is not a callable,
will replace it with an argument-less function that will returning this argument


# _autosummary/saying.prep.html.md

# saying.prep

Data Preperation


# _autosummary/saying.util.html.md

# saying.util

Utils for saying package.

### Functions

| `clean_string`(s)                                                                            |                                                                                                                               |
|----------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------|
| [`clog`](_autosummary/saying.util.html.md#saying.util.clog)(condition, \*args[, log_func])         | Conditional log                                                                                                               |
| `dict_of_rows_and_columns`(rows, columns)                                                    |                                                                                                                               |
| `download_and_extract`(url, filename, \*[, verbose])                                         |                                                                                                                               |
| `download_bz2`(url, filename, \*[, verbose])                                                 |                                                                                                                               |
| `extension_of`(filename)                                                                     |                                                                                                                               |
| `extract_bz2`(bz_file[, extract_to_file, ...])                                               |                                                                                                                               |
| [`extract_sql_data`](_autosummary/saying.util.html.md#saying.util.extract_sql_data)(text, \*[, bytes_decoder]) | Extracts data from sql dump text: one `[field, ...]` list per row of each <br/><br/>```<br/>``<br/>```<br/><br/>INSERT INTO . |
| [`hash_text`](_autosummary/saying.util.html.md#saying.util.hash_text)(text)                             | Return a hash of the text, ignoring punctuation and capitalization.                                                           |
| `lenient_bytes_decoder`(bytes_)                                                              |                                                                                                                               |
| `lower_alphanumeric`(text)                                                                   |                                                                                                                               |
| `map_fields`(field_map[, d, strict])                                                         |                                                                                                                               |
| `register_graze_url`(name, url)                                                              |                                                                                                                               |
| `remove_duplicates`(list_of_dicts[, keys])                                                   |                                                                                                                               |
| `remove_surrounding_single_quotes`(s)                                                        |                                                                                                                               |
| `subdict`(keys[, d])                                                                         |                                                                                                                               |
| `without_extension`(filename)                                                                |                                                                                                                               |

### saying.util.clog(condition, \*args, log_func=<built-in function print>, \*\*kwargs)

Conditional log

```pycon
>>> clog(False, "logging this")
>>> clog(True, "logging this")
logging this
```

### saying.util.extract_sql_data(text, \*, bytes_decoder=<method 'decode' of 'bytes' objects>)

Extracts data from sql dump text: one `[field, ...]` list per row of each
`INSERT INTO ... VALUES (...),(...);` statement.

Rows are recognised even when the `),(` separators are pretty-printed
across lines (as MySQL dumps often are):

```pycon
>>> text = '''
... -- MySQL dump 10.13  ...
... ...
... INSERT INTO `quotes` (col1,col2,col3) VALUES
... (1,'One', 1.0),
... (2,'Two', 2.0),
... (3,'Three', 3.0);
... '''
>>> extract_sql_data(text)
[['1', "'One'", '1.0'], ['2', "'Two'", '2.0'], ['3', "'Three'", '3.0']]
```

Values are split with SQL quoting rules, so a comma, parenthesis or semicolon
inside a quoted value stays in it:

```pycon
>>> extract_sql_data("INSERT INTO `q` (a,b) VALUES (1,'Veni, vidi, vici');")
[['1', "'Veni, vidi, vici'"]]
```

### saying.util.hash_text(text)

Return a hash of the text, ignoring punctuation and capitalization.

```pycon
>>> hash_text('Hello, world!') == hash_text('hello world')
True
>>> hash_text('Hello, world!')
'5eb63bbbe01eeed093cb22bb8f5acdc3'
```


# _autosummary/saying.wikimedia.html.md

# saying.wikimedia

Get quotes data etc.

### Functions

| [`download_and_process_wiki_data`](_autosummary/saying.wikimedia.html.md#saying.wikimedia.download_and_process_wiki_data)([languages, ...])   | Downloads and processes quotation data from wikimedia and dbpedia.   |
|-----------------------------------------------------------------------------------------------------|----------------------------------------------------------------------|
| [`parse_wikimedia_xml`](_autosummary/saying.wikimedia.html.md#saying.wikimedia.parse_wikimedia_xml)(file_path)                     | Parse (author, quote_text) pairs from xml file.                      |

### saying.wikimedia.download_and_process_wiki_data(languages='en', data_dir='/home/runner/.config/saying/wikimedia', `*`, date='20231201', datedbpedia2='2022.12.01', verbose=True)

Downloads and processes quotation data from wikimedia and dbpedia.

If you have trouble with it, try running again, and if problems persist, download
the needed resources manually and place them in the data_dir.

You’ll find them here: [https://dumps.wikimedia.org/enwikiquote/](https://dumps.wikimedia.org/enwikiquote/)

### saying.wikimedia.parse_wikimedia_xml(file_path)

Parse (author, quote_text) pairs from xml file.
: The xml file is assumped to be one that has been downloaded from wikimedia
  ([https://dumps.wikimedia.org/enwikiquote/](https://dumps.wikimedia.org/enwikiquote/)).
  For example, using the `download_and_process_wiki_data` function.

Note the relative filepath has, at the time of writing this, the format
`"{language}/pages.xml"` (e.g. `"en/pages.xml"`)


# about-this-build.html.md

# About this build

This documentation was built on **2026-12-23 16:13 UTC** from commit 06a3958 on branch main, for **saying 0.0.4** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 06a3958fff01c1479ee9b98867bfb9d16d85f082 |
| Branch              | main                                     |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/thorwhalen/saying     |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | thorwhalen/saying                                                             |
| Run          | 51378405305                                                                   |
| Ref          | refs/heads/main                                                               |
| Event commit | 06a3958fff01c1479ee9b98867bfb9d16d85f082 (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.28  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                                         |
|---------------|-----------------------------------------|
| theme         | auto (Sphinx theme pydata_sphinx_theme) |
| accent        | #6c408f                                 |
| api_generator | autosummary                             |
| ignore        | tests/, scrap/, examples/               |
| agent_outputs | true                                    |
| aggregates    | md                                      |
| ai_artifacts  | true                                    |

## Package on PyPI

Latest release: 0.0.4, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/thorwhalen/saying && cd saying
git checkout 06a3958fff01c1479ee9b98867bfb9d16d85f082
pip install "epythet==0.2.28"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).


