# Agent instructions for this repository

This is a fork of `openreplay/openreplay` (see git remotes). Treat license and provenance as sensitive.

## License boundaries (must follow)

Read [LICENSE-MAP.md](./LICENSE-MAP.md) before making changes that touch licensing, redistribution, or "relicensing".

- **Do not** remove, replace, or "MIT-relicense" upstream license files, copyright notices, or SPDX headers.
- **Do not** copy code from `ee/` (commercial) or ELv2 areas (`assist/`, `sourcemapreader/`) into AGPL/MIT areas in a way that changes their license status.
- **Do not** claim the whole repository is MIT/Apache/AGPL-only; it is mixed-license.
- **Do not** implement license-key bypasses or disable license checks.

## Where to put new original work

- Prefer adding new product-specific code in a clearly separate directory (e.g. `shahrman/`, `custom/`) owned by the repo maintainer.
- New original files may carry the maintainer's chosen license header (including MIT) when they are not derived from upstream files.
- When editing an upstream file, keep the file's existing license; add a brief note only if needed, never remove upstream notices.

## When unsure

- Assume the upstream license applies.
- Prefer small, isolated changes over copying large upstream blocks.
- For ELv2/EE/commercial questions, flag the risk and suggest a clean-room reimplementation or a permissively licensed alternative instead of copying code.
