# Working on ploom

Read and apply [.agents/skills/ploom-design/SKILL.md](.agents/skills/ploom-design/SKILL.md)
before designing, implementing, reviewing, or refactoring Python code in this repository.
That skill owns the project's design and testing conventions.

The README owns setup commands and project scope. `pyproject.toml` owns dependency
and tool configuration, including the supported Python versions in
`requires-python`; commit `uv.lock` when dependencies change. Use uv with standard
CPython. Support both standard and free-threaded CPython; deterministic exploration
must not require parallel execution.

Before handing off code, run `make check` (or its individual uv commands on Windows).
Run `uv build` after packaging changes. Report checks that could not run.
Do not implement a scheduler or infer a Python memory model solely from Rust Loom;
specify the supported Python operations and exploration guarantees first.
