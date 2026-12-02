# Rust migration plan: guerite (Python)

1 package, 6 source files (3061 lines), 21 test files, 0 UI files, grouped into 1 unit.

| Ready | Caution | Blocked | Keep in source language |
| ---: | ---: | ---: | ---: |
| 0 | 1 | 0 | 0 |

## Start here

Best first ports: safe to port (readiness) and worth porting (loops and string work, tests, size).

| # | Unit | Lines | Priority | Readiness | Tests | Bridge | Main risks |
| ---: | --- | ---: | ---: | ---: | ---: | --- | --- |
| 1 | `guerite/` | 3061 | 25 | 0 | 20 | PyO3 | Hash iteration order (48); String offsets and slicing (8); Regex features the `regex` crate lacks (1) |

### `guerite/`

3061 lines in 6 files, wave 0, priority 25, readiness 0, bridge **PyO3**.

- 2 PyPI dependencies not in the crate table: check them by hand.
- Leaf: imports no other unit.
- 20 test files import it directly.
- Status caution: listed under start here only because fewer than three units are ready. Read its risks before you pick it.
- Hash iteration order x48: `guerite/__main__.py:93`, `guerite/config.py:56`, `guerite/config.py:78`
- String offsets and slicing x8: `guerite/__main__.py:151`, `guerite/monitor.py:809`, `guerite/monitor.py:813`
- Regex features the `regex` crate lacks x1: `guerite/monitor.py:1073`
- Dynamic typing x52: `guerite/__main__.py:35`, `guerite/__main__.py:127`, `guerite/__main__.py:130`
- State outside the arguments (globals, environment) x38: `guerite/config.py:125`, `guerite/config.py:126`, `guerite/config.py:127`
- Async and promises x7: `guerite/monitor.py:115`, `guerite/monitor.py:120`, `guerite/monitor.py:122`
- Integer width and overflow x3: `guerite/__main__.py:82`, `guerite/monitor.py:86`, `guerite/monitor.py:87`
- Concurrency x2: `guerite/__main__.py:185`, `guerite/monitor.py:104`
- Exceptions x91: `guerite/__main__.py:64`, `guerite/__main__.py:67`, `guerite/__main__.py:76`
- Number semantics x10: `guerite/config.py:17`, `guerite/config.py:18`, `guerite/config.py:19`
- Clock and random numbers x4: `guerite/monitor.py:1114`, `guerite/utils.py:20`, `guerite/utils.py:25`

## Order by package

Packages come after the workspace packages they use. Inside a package, port by wave: a unit's imports are in earlier waves.

### 1. guerite (`.`, portable, 21 test files)

| Wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 0 | `guerite/` | caution | 3061 | 0 | PyO3 | Hash iteration order (48); String offsets and slicing (8) |

## PyPI dependencies

| Package | Units | Rust | Fit | Note |
| --- | ---: | --- | --- | --- |
| `croniter` | 1 | ? | unknown |  |
| `docker` | 1 | ? | unknown |  |
| `aiohttp` | 1 | reqwest | good |  |
| `requests` | 1 | reqwest | good |  |
| `urllib3` | 1 | reqwest | good |  |

## Risk guide

- **String offsets and slicing** (High): Rust slices strings at UTF-8 byte offsets that fall on character boundaries. Convert offsets from the source's indexing units as needed and test with non-ASCII text.
- **Regex features the `regex` crate lacks** (High): Lookaround, backreferences and the `y` flag are not in the `regex` crate. Use `fancy-regex` for those patterns, or rewrite them, and test them on non-ASCII text: `\w`, `\b` and case-insensitive matching differ between engines even where a pattern compiles. JS `/i` without `u` never matches a non-ASCII letter to an ASCII one, Rust `(?i)` does (`ſ` matches `s`, the Kelvin sign `K` matches `k`): write `(?i-u)` or compare with `eq_ignore_ascii_case`.
- **Dynamic typing** (Medium): Values whose shape is checked at runtime need an explicit Rust enum or `serde_json::Value`.
- **Exceptions** (Low): Represent source exceptions with `Result`. Preserve the original exception type and message when errors cross the bridge.
- **Async and promises** (Medium): Promises become futures. Bridge with napi-rs `async fn` or `wasm-bindgen-futures`, or keep the async shell in JS and port the sync core.
- **Number semantics** (Low): JS numbers are f64; bitwise ops truncate to i32; parseInt is lenient. Pick Rust integer types deliberately. Printing differs: `${n}` gives `1e+21`, `1e-7` and `0` for -0 where Rust's `{}` does not, so use `js::number_to_string`. `Math.round` rounds halves up (-2.5 gives -2), Rust's `round` away from zero: use `js::math_round`. `toFixed` rounds exact halves up ((2.5).toFixed(0) is "3"), Rust's `{:.0}` to even.
- **Integer width and overflow** (Medium): Python ints never overflow; C, Go and Java ints wrap or are undefined on overflow. Pick i64, i128 or a bignum crate deliberately, and use wrapping_* where the source wraps.
- **Hash iteration order** (High): Set and map iteration order comes from the source language's hash function. A port cannot reproduce it: sort before output, or make the order part of the contract.
- **Concurrency** (Medium): Threads, goroutines and locks need a design in Rust (channels, Send/Sync), not a line-by-line translation; keep concurrency in the caller where possible.
- **Clock and random numbers** (Low): Results that depend on the time or on random numbers differ on every run, so a plain recording cannot pin them down. Record with `record --pin-clock` (TS/JS with the napi bridge, Python): `Date.now()`, `new Date()` and `Math.random` (`time.time`, `datetime.now` and `random`) then return fixed values during record, diff and gate, and the port reads the same ones from `src/port/pinned.rs` (`now_ms()`, `random()`, a documented mulberry32). Or pass the time and the seed in as parameters.
- **State outside the arguments (globals, environment)** (Medium): A function that reads or changes a module, package or global variable, or reads the environment, does not depend on its arguments alone: a port owns a second copy of the variable (other code of the source module no longer sees its changes) and a recording holds this machine's value. `bridge` keeps such an export in the source language; port it together with the state, or pass the state in as a parameter.

## Whole app

Shape: **cli**.

| Entry point | Kind | Found from |
| --- | --- | --- |
| guerite: `guerite.__main__:main` | cli | pyproject.toml scripts |
| `guerite/__main__.py` | cli | `if __name__ == "__main__"` at guerite/__main__.py:270 |

### Every dependency

| Dependency | Declared | Used by | Rust | Fit | Note |
| --- | --- | --- | --- | --- | --- |
| `croniter` | yes | 1 | ? | unknown |  |
| `docker` | yes | 1 | ? | unknown |  |
| `aiohttp` (also `requests`, `urllib3`) | yes | 1 | reqwest | good |  |

### Pieces, in port order

- wave 0: `guerite/` (3061 lines)

### Decisions for the user

**D1** (shape): The app is a cli, entered through guerite (guerite.__main__:main), guerite/__main__.py. Port every entry point, in that shape?

> Yes: a clap front door (`app front-door`) takes every command over first

**D2** (dependency croniter): Which crate replaces croniter (used by 1 unit)?

> Research it against primary sources into rust/research/croniter.md before porting what uses it

**D3** (dependency docker): Which crate replaces docker (used by 1 unit)?

> Research it against primary sources into rust/research/docker.md before porting what uses it
