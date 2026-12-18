# Third-party dependencies and licensing

This source-only release does not vendor Python, SQLite, dependency wheels, Node.js, fonts or proprietary product assets. Installing dependencies separately obtains them under their respective original terms. The MIT License in this repository applies to the project's own distributable material, not to third-party software, external linked publications or fonts.

## Direct dependencies and runtime tools

| Component | Role | License / upstream source |
| --- | --- | --- |
| Python 3.12 | Runtime and standard library | [Python license](https://docs.python.org/3/license.html) |
| python-docx 1.2.0 | Optional document features; included full test suite | [MIT — exact release source](https://github.com/python-openxml/python-docx/blob/v1.2.0/LICENSE) |
| Matplotlib 3.10.8 | Optional charts; included full test suite | [Matplotlib license — exact release source](https://github.com/matplotlib/matplotlib/blob/v3.10.8/LICENSE/LICENSE) |
| SQLite | Accessed through Python's `sqlite3` standard module | [Public domain / copyright information](https://www.sqlite.org/copyright.html) |
| Node.js | Optional cross-language benchmark | [Node.js and bundled-component licenses](https://github.com/nodejs/node/blob/main/LICENSE) |
| Noto Sans CJK JP | Font used by Japanese artifact tests | [Noto CJK font project and license](https://github.com/notofonts/noto-cjk/tree/main/Sans) |

The two direct package versions are pinned in `requirements.txt`. The Python standard library is sufficient for the local Bus example.

## Indirect dependencies

The upstream release metadata for python-docx 1.2.0 declares lxml and typing_extensions. Matplotlib 3.10.8 declares contourpy, cycler, fonttools, kiwisolver, numpy, packaging, pillow, pyparsing and python-dateutil. Those packages may have their own dependencies and bundled components. Indirect versions are resolved by the install environment rather than pinned in this source-only distribution.

- [python-docx 1.2.0 dependency declaration](https://github.com/python-openxml/python-docx/blob/v1.2.0/pyproject.toml)
- [Matplotlib 3.10.8 dependency declaration](https://github.com/matplotlib/matplotlib/blob/v3.10.8/pyproject.toml)

If this source is later distributed together with dependency wheels, compiled binaries, embedded fonts or a frozen runtime, review the licenses and notices for the particular shipped artifacts. The current release does not include those artifacts.
