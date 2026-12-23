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
